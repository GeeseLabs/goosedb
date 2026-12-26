# Copyright 2026 GooseDB Developers
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Distributed Flock benchmark runner for D-64, D-128, and D-256 (m8gd.4xlarge + c8g.xlarge).

Dogfoods the official GooseDB product surfaces end-to-end:
  - Declarative `benchmarks/workspaces/*.Goosefile.toml` validated via `goose workspace check -w`.
  - Official `pygoose.RemoteSession` (`token`, `workspace`, `tenant_id`) instead of raw HTTP.
  - One-shot `goose sql --connect` CLI smoke + Wave 7 `RemoteSession.register` remote upload smoke
    (excluded from query timings).
  - P5 Flock-Concurrency with independent per-tenant `RemoteSession` clients (`tenant_id`).
  - Pre/post `GET /metrics` scraping + per-job `GET /api/v1/jobs/{id}` summary + Dogfooding Health Gate.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import decimal
import gzip
import json
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

BENCH_ROOT = Path(__file__).resolve().parent.parent
REPO_ROOT = BENCH_ROOT.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
PYTHON_SDK_SRC = REPO_ROOT / "python/src"
if PYTHON_SDK_SRC.is_dir() and str(PYTHON_SDK_SRC) not in sys.path:
    sys.path.insert(0, str(PYTHON_SDK_SRC))

from benchmarks.datasets.manifest import dataset_s3_uri, load_suite_queries
from benchmarks.datasets.tpcds_ds39_split import rollup_ds39_results
from benchmarks.datasets.workspaces import materialize_and_check_workspace, render_workspace_toml
from benchmarks.profiles.metrics import (
    compute_suite_scorecard,
    load_profiles_config,
    percentile,
    render_scorecard_markdown,
)
from benchmarks.profiles.telemetry import (
    evaluate_dogfooding_health_gate,
    extract_profile_io_and_spill,
    scrape_prometheus_metrics,
    summarize_metrics_delta,
    verify_observability_metrics,
)
from benchmarks.runners.flock_cluster import (
    fetch_cluster_snapshot,
    read_host_memory_bytes,
    scan_orphan_spill_files,
    validate_worker_memory_budgets,
)
from benchmarks.verify.oracle import normalized_rows_digest, verify_query_results


def _is_loopback_addr(addr: str) -> bool:
    host = addr.strip().lower()
    return (
        host.startswith("127.0.0.1:")
        or host.startswith("localhost:")
        or host.startswith("[::1]:")
        or host in ("127.0.0.1", "localhost", "::1")
    )


def inspect_worker_memory_budgets(
    origin: str,
    *,
    token: str | None = None,
    worker_host_memory_bytes: int | None = None,
    tier: str = "",
) -> dict[str, Any]:
    """Query `GET /api/v1/cluster` and validate worker `memory_budget_bytes` (78%–82%)."""
    snap = fetch_cluster_snapshot(origin, token=token)
    healthy = [
        w for w in snap.get("workers", []) if str(w.get("state", "")).lower() == "healthy"
    ]
    if not healthy:
        return {
            "skipped": True,
            "reason": "no healthy workers registered",
            "healthy_workers": 0,
            "passed": None,
        }

    host_mem = worker_host_memory_bytes if (worker_host_memory_bytes and worker_host_memory_bytes > 0) else None
    if host_mem is None:
        rpc_addrs = [str(w.get("rpc_addr", "")) for w in healthy if w.get("rpc_addr")]
        all_local = bool(rpc_addrs) and all(_is_loopback_addr(a) for a in rpc_addrs)
        if all_local or tier.startswith("S-"):
            host_mem = read_host_memory_bytes()

    if host_mem is None or host_mem <= 0:
        return {
            "skipped": True,
            "reason": "remote workers detected; pass --worker-host-memory-bytes to validate 78%-82% budget",
            "healthy_workers": len(healthy),
            "passed": None,
        }
    return validate_worker_memory_budgets(snap, host_mem)


def build_distributed_goosefile(
    source_uri: str,
    *,
    suite: str = "tpcds",
    fmt: str = "parquet",
    region: str = "us-east-1",
    s3_scope: str | None = None,
) -> str:
    """Render a declarative benchmark Goosefile.toml for local NVMe or S3 `aws_chain`."""
    return render_workspace_toml(
        suite,
        source_uri,
        fmt=fmt,
        region=region,
        s3_scope=s3_scope,
    )


def build_job_payload(sql: str, *, timeout_ms: int = 1_800_000, stage_mode: str = "auto") -> dict[str, Any]:
    """Build a strict `/api/v1/jobs` request payload without manual memory overrides."""
    return {
        "sql": sql,
        "stage_execution_mode": stage_mode,
        "wait_ms": 5000,
        "limits": {
            "timeout_ms": timeout_ms,
        },
    }


def open_remote_session(
    origin: str,
    *,
    token: str | None = None,
    workspace: str | Path | dict[str, Any] | None = None,
    tenant_id: str | None = None,
    timeout: float = 120.0,
) -> Any:
    """Open an official `pygoose.RemoteSession` targeting a Flock coordinator."""
    import pygoose

    return pygoose.connect(
        origin,
        token=token,
        workspace=workspace,
        tenant_id=tenant_id,
        timeout=timeout,
    )


def _fetch_job_record(
    origin: str,
    job_id: str,
    *,
    token: str | None = None,
    timeout: float = 30.0,
) -> dict[str, Any] | None:
    headers = {"Accept": "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(
        f"{origin.rstrip('/')}/api/v1/jobs/{job_id}",
        headers=headers,
        method="GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, TimeoutError, OSError, ValueError):
        return None


def run_cli_connect_smoke(
    goose_bin: str | Path | None,
    origin: str,
    *,
    token: str | None = None,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    """Run one `goose sql --connect` smoke query to verify the CLI remote path."""
    binary = str(goose_bin) if goose_bin else shutil.which("goose")
    if not binary:
        return {"skipped": True, "passed": True, "reason": "goose binary not found"}
    cmd = [binary, "sql", "--connect", origin, "--format", "json"]
    if token:
        cmd.extend(["--token", token])
    cmd.extend(["-c", "SELECT 1 AS smoke_ok"])
    t0 = time.monotonic()
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_s, check=False)
    elapsed = round(time.monotonic() - t0, 4)
    return {
        "skipped": False,
        "passed": proc.returncode == 0 and "1" in proc.stdout,
        "returncode": proc.returncode,
        "elapsed_s": elapsed,
        "stderr": proc.stderr.strip()[:400],
    }


def run_remote_upload_smoke(session: Any) -> dict[str, Any]:
    """Verify Wave 7 remote upload via `RemoteSession.register` (excluded from query timings)."""
    t0 = time.monotonic()
    alias = "bench_upload_smoke"
    with tempfile.TemporaryDirectory(prefix="goose-upload-smoke-") as tmp:
        csv_path = Path(tmp) / "smoke.csv"
        csv_path.write_text("k,v\n1,alpha\n2,beta\n3,gamma\n")
        try:
            session.register(alias, csv_path)
            rows = session.sql(f"SELECT COUNT(*) FROM {alias}").fetchall()
            count = int(rows[0][0]) if rows and rows[0] else -1
            passed = count == 3
            return {
                "passed": passed,
                "row_count": count,
                "elapsed_s": round(time.monotonic() - t0, 4),
            }
        except Exception as exc:
            return {
                "passed": False,
                "error": str(exc),
                "elapsed_s": round(time.monotonic() - t0, 4),
            }
        finally:
            try:
                session.unregister(alias)
            except Exception:
                pass


def submit_flock_query(
    session_or_origin: Any,
    sql: str,
    *,
    token: str | None = None,
    workspace: str | Path | dict[str, Any] | None = None,
    tenant_id: str | None = None,
    timeout_ms: int = 1_800_000,
    fetch_rows: bool = False,
    stage_mode: str = "auto",
) -> tuple[dict[str, Any], list[list[Any]] | None]:
    """Execute one SQL statement through `pygoose.RemoteSession` and return telemetry + optional rows."""
    owns_session = isinstance(session_or_origin, str)
    origin = session_or_origin if owns_session else None
    session = (
        open_remote_session(
            session_or_origin,
            token=token,
            workspace=workspace,
            tenant_id=tenant_id,
            timeout=max(30.0, min(120.0, timeout_ms / 1000.0 + 15.0)),
        )
        if owns_session
        else session_or_origin
    )
    t0 = time.monotonic()
    http_status: int | None = None
    try:
        job = session.submit(
            sql,
            stage_execution_mode=stage_mode,
            limits={"timeout_ms": timeout_ms},
        )
        job.wait(timeout=(timeout_ms / 1000.0) + 30.0)
        finished = time.monotonic()
        if job.state != "SUCCEEDED":
            raise RuntimeError(f"Job {job.job_id} ended in {job.state}")
        rows = [list(r) for r in job.result().fetchall()] if fetch_rows else None
        fetch_s = time.monotonic() - finished if fetch_rows else None
        rec = getattr(job, "_record", {}) or {}
        if origin is None and hasattr(session, "_endpoint"):
            ep = session._endpoint
            origin = f"{ep.scheme}://{ep.netloc}"
        if origin and job.job_id and not rec.get("profile"):
            fetched = _fetch_job_record(origin, job.job_id, token=token)
            if isinstance(fetched, dict):
                if fetched.get("state", job.state) != "SUCCEEDED":
                    raise RuntimeError(f"Job {job.job_id} ended in {fetched['state']}")
                rec = fetched

        profile = rec.get("profile") or getattr(job, "profile", None)
        io_stats = extract_profile_io_and_spill(profile)
        bytes_scanned = int(getattr(job, "bytes_scanned", 0) or rec.get("bytes_scanned", 0) or 0)
        row_count = len(rows) if rows is not None else int(rec.get("total_rows", 0) or 0)

        out = {
            "status": "ok",
            "job_id": job.job_id,
            "wall_s": round(finished - t0, 6),
            "fetch_s": round(fetch_s, 6) if fetch_s is not None else None,
            "server_wall_ms": getattr(job, "wall_ms", None),
            "queue_ms": getattr(job, "queue_ms", None),
            "routing_mode": getattr(job, "routing_mode", None),
            "needed_workers": getattr(job, "needed_workers", None),
            "rows": row_count,
            "digest": normalized_rows_digest(rows, ordered=True) if rows is not None else None,
            "spill_bytes": io_stats["spill_bytes"],
            "io_read_bytes": max(io_stats["bytes_read"], bytes_scanned),
            "s3_get_requests": io_stats["s3_get_requests"],
            "shuffle_wire_bytes": io_stats["shuffle_wire_bytes"],
            "http_5xx": False,
        }
        return out, rows
    except TimeoutError as exc:
        return (
            {
                "status": "timeout",
                "wall_s": None,
                "error": str(exc),
                "http_5xx": False,
            },
            None,
        )
    except Exception as exc:
        http_status = getattr(exc, "status", None)
        is_5xx = isinstance(http_status, int) and 500 <= http_status < 600
        return (
            {
                "status": "error",
                "wall_s": None,
                "error": str(exc),
                "http_status": http_status,
                "http_5xx": is_5xx,
            },
            None,
        )
    finally:
        if owns_session:
            try:
                session.close()
            except Exception:
                pass


def run_flock_rounds(
    session: Any, qid: str, sql: str, *, suite: str, rounds: int,
    token: str | None, timeout_ms: int, expected: Any, fetch_rows: bool = False,
) -> dict[str, Any]:
    """Measure submission through completion, then fetch and verify each result."""
    samples = []
    for _ in range(rounds):
        sample, rows = submit_flock_query(
            session, sql, token=token, timeout_ms=timeout_ms,
            fetch_rows=fetch_rows or expected is not None,
        )
        samples.append(sample)
        sample.update(verified=False, verify_mode="unverified")
        if sample["status"] != "ok" or sample["wall_s"] is None:
            return {**sample, "rounds": samples}
        if isinstance(expected, list):
            try:
                if rows is None:
                    raise ValueError("missing result rows")
                sample["verify_mode"] = verify_query_results(qid, sql, expected, rows, suite=suite)
                sample["verified"] = True
            except (ValueError, TypeError, IndexError) as exc:
                sample.update(status="mismatch", verify_error=str(exc))
        elif isinstance(expected, dict) and "rows" in expected:
            sample["verify_mode"] = "oracle_row_count"
            if sample["rows"] != int(expected["rows"]):
                sample.update(status="mismatch", verify_mode="row_count_mismatch")
        if sample["status"] == "mismatch":
            return {**sample, "wall_s": None, "rounds": samples}

    rec = {**samples[0], "rounds": samples}
    for field in ("wall_s", "fetch_s", "server_wall_ms"):
        if all(s.get(field) is not None for s in samples):
            rec[field] = statistics.median(s[field] for s in samples)
        else:
            rec[field] = None
    return rec


def run_flock_concurrency(
    origin: str,
    queries: dict[str, str],
    *,
    token: str | None = None,
    workspace: str | Path | dict[str, Any] | None = None,
    levels: list[int],
    duration_s: int,
    timeout_ms: int = 300_000,
) -> dict[str, Any]:
    """Run P5 Flock-Concurrency with distinct per-tenant `RemoteSession` clients."""
    q_items = list(queries.items())
    out: dict[str, Any] = {}
    for conc in levels:
        latencies: list[float] = []
        errors = 0
        http_5xx = 0
        tenants: list[str] = []
        t_start = time.monotonic()
        t_end = t_start + duration_s

        def worker(idx: int) -> tuple[list[float], int, int, str]:
            tenant = f"bench_tenant_{idx:02d}"
            local_lat: list[float] = []
            local_err = 0
            local_5xx = 0
            step = idx
            with open_remote_session(
                origin,
                token=token,
                workspace=workspace,
                tenant_id=tenant,
                timeout=max(30.0, timeout_ms / 1000.0 + 15.0),
            ) as sess:
                while time.monotonic() < t_end:
                    _, sql = q_items[step % len(q_items)]
                    step += 1
                    res, _ = submit_flock_query(sess, sql, token=token, timeout_ms=timeout_ms, fetch_rows=False)
                    if res["status"] == "ok" and res["wall_s"] is not None:
                        local_lat.append(float(res["wall_s"]))
                    else:
                        local_err += 1
                        if res.get("http_5xx"):
                            local_5xx += 1
            return local_lat, local_err, local_5xx, tenant

        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as pool:
            for lats, errs, e5xx, tenant in pool.map(worker, range(conc)):
                latencies.extend(lats)
                errors += errs
                http_5xx += e5xx
                tenants.append(tenant)

        elapsed = max(time.monotonic() - t_start, 1e-6)
        out[str(conc)] = {
            "concurrency": conc,
            "distinct_tenants": len(set(tenants)),
            "duration_s": round(elapsed, 2),
            "completed_queries": len(latencies),
            "errors": errors,
            "http_5xx": http_5xx,
            "qps": round(len(latencies) / elapsed, 3),
            "p50_s": round(percentile(latencies, 50.0), 4),
            "p95_s": round(percentile(latencies, 95.0), 4),
            "p99_s": round(percentile(latencies, 99.0), 4),
        }
    return out


def _decode_oracle_val(v: Any) -> Any:
    if isinstance(v, dict) and "__dec__" in v:
        return decimal.Decimal(v["__dec__"])
    return v


def load_oracle_json(path: Path | None) -> dict[str, Any]:
    if path is None or not path.exists():
        return {}
    raw = gzip.decompress(path.read_bytes()).decode("utf-8") if path.suffix == ".gz" else path.read_text()
    data = json.loads(raw)
    if isinstance(data, dict) and "queries" in data and isinstance(data["queries"], dict):
        data = data["queries"]
    out: dict[str, Any] = {}
    for qid, val in data.items():
        if isinstance(val, list):
            out[qid] = [[_decode_oracle_val(c) for c in row] for row in val]
        else:
            out[qid] = val
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="GooseDB Flock distributed benchmark runner (D-64 / D-128 / D-256)")
    ap.add_argument("--tier", default="D-128", choices=["S-64", "D-64", "D-128", "D-256"])
    ap.add_argument("--profile", default="P3", choices=["P1", "P2", "P3", "P4", "P5"])
    ap.add_argument("--suite", default="tpcds", choices=["tpch", "tpcds", "clickbench"])
    ap.add_argument("--scale", default="1000")
    ap.add_argument("--format", dest="data_fmt", default="parquet", choices=["parquet", "goose"])
    ap.add_argument("--origin", default="http://127.0.0.1:8080")
    ap.add_argument("--token", default="")
    ap.add_argument("--tenant-id", default="bench_primary")
    ap.add_argument("--workspace", type=Path, default=None)
    ap.add_argument("--goose-bin", type=Path, default=None)
    ap.add_argument("--data-dir", type=Path, default=None, help="Optional directory containing queries.json")
    ap.add_argument("--oracle-json", type=Path, default=None, help="Optional oracle JSON(.gz) for result verification")
    ap.add_argument("--s3-uri", default="", help="Dataset S3/local URI for --print-goosefile or workspace rendering")
    ap.add_argument("--print-goosefile", action="store_true")
    ap.add_argument("--rounds", type=int, default=0)
    ap.add_argument("--concurrency", default="")
    ap.add_argument("--duration-s", type=int, default=0)
    ap.add_argument("--fetch-rows", action="store_true")
    ap.add_argument("--skip-smoke", action="store_true")
    ap.add_argument(
        "--worker-host-memory-bytes",
        type=int,
        default=0,
        help="Worker host/cgroup usable RAM bytes for 78%-82% memory_budget_bytes validation",
    )
    ap.add_argument(
        "--scratch-dir",
        default="",
        help="Optional comma-separated local scratch directories to scan for orphan spill files",
    )
    ap.add_argument("--out", type=Path, default=Path("results/distributed_flock.json"))
    args = ap.parse_args()

    if args.print_goosefile:
        uri = args.s3_uri or dataset_s3_uri(
            f"{args.suite}-sf{args.scale}" if args.suite != "clickbench" else "clickbench-hits",
            fmt=args.data_fmt,
        )
        print(build_distributed_goosefile(uri, suite=args.suite, fmt=args.data_fmt))
        return

    workspace_path: Path | None = args.workspace
    workspace_check: dict[str, Any] | None = None
    if workspace_path is None and args.s3_uri:
        tmp_ws = args.out.parent / f".{args.suite}-{args.data_fmt}.Goosefile.toml"
        workspace_path, workspace_check = materialize_and_check_workspace(
            args.suite,
            args.s3_uri,
            tmp_ws,
            fmt=args.data_fmt,
            goose_bin=args.goose_bin,
        )
    elif workspace_path is not None and args.goose_bin is not None:
        from benchmarks.datasets.workspaces import run_workspace_check

        workspace_check = run_workspace_check(workspace_path, goose_bin=args.goose_bin)

    prof_all = load_profiles_config()
    prof_cfg = prof_all["profiles"][args.profile]
    queries = load_suite_queries(args.suite, args.data_dir)
    oracle = load_oracle_json(args.oracle_json)
    timeout_ms = int(prof_all["query_timeout_s"]) * 1000
    token = args.token or None
    logical_q_count = len(rollup_ds39_results({k: {"status": "ok", "wall_s": 0.0} for k in queries}))

    report: dict[str, Any] = {
        "tier": args.tier,
        "profile": args.profile,
        "profile_name": prof_cfg["name"],
        "suite": args.suite,
        "scale": args.scale,
        "format": args.data_fmt,
        "client": "pygoose.RemoteSession",
        "zero_tuning": True,
        "statement_count": len(queries),
        "query_count": logical_q_count,
        "workspace_check": workspace_check,
    }

    metrics_before = ""
    metrics_after = ""
    try:
        metrics_before = scrape_prometheus_metrics(args.origin, token=token)
    except Exception:
        metrics_before = ""

    cli_smoke = None
    upload_smoke = None
    unexpected_http_5xx = 0

    if not args.skip_smoke:
        cli_smoke = run_cli_connect_smoke(args.goose_bin, args.origin, token=token)
        with open_remote_session(
            args.origin,
            token=token,
            workspace=workspace_path,
            tenant_id=args.tenant_id,
            timeout=60.0,
        ) as smoke_sess:
            upload_smoke = run_remote_upload_smoke(smoke_sess)
        report["cli_connect_smoke"] = cli_smoke
        report["remote_upload_smoke"] = upload_smoke

    if args.profile == "P5":
        levels = [int(x) for x in args.concurrency.split(",")] if args.concurrency else prof_cfg["concurrency_levels"]
        duration_s = int(args.duration_s or prof_cfg["duration_s"])
        conc_res = run_flock_concurrency(
            args.origin,
            queries,
            token=token,
            workspace=workspace_path,
            levels=levels,
            duration_s=duration_s,
        )
        unexpected_http_5xx = sum(int(v.get("http_5xx", 0)) for v in conc_res.values())
        report["concurrency"] = conc_res
    else:
        rounds = int(args.rounds or prof_cfg.get("timed_rounds", 1))
        warmup = int(prof_cfg.get("warmup_runs", 0))
        q_results: dict[str, dict[str, Any]] = {}

        with open_remote_session(
            args.origin,
            token=token,
            workspace=workspace_path,
            tenant_id=args.tenant_id,
            timeout=max(60.0, min(180.0, timeout_ms / 1000.0)),
        ) as session:
            for qid, sql in queries.items():
                for _ in range(warmup):
                    submit_flock_query(session, sql, token=token, timeout_ms=timeout_ms, fetch_rows=False)

                compile_s = None
                if prof_cfg.get("split_compile_time"):
                    exp_res, _ = submit_flock_query(
                        session, f"EXPLAIN {sql}", token=token, timeout_ms=timeout_ms, fetch_rows=False
                    )
                    if exp_res["status"] == "ok" and exp_res["wall_s"] is not None:
                        compile_s = round(float(exp_res["wall_s"]), 6)

                rec = run_flock_rounds(
                    session, qid, sql, suite=args.suite, rounds=rounds, token=token,
                    timeout_ms=timeout_ms, expected=oracle.get(qid), fetch_rows=args.fetch_rows,
                )
                unexpected_http_5xx += int(rec.get("http_5xx", False))
                if compile_s is not None and rec["wall_s"] is not None:
                    rec["compile_s"] = compile_s
                    rec["execute_est_s"] = round(max(0.0, rec["wall_s"] - compile_s), 6)
                q_results[qid] = rec

        rolled = rollup_ds39_results(q_results) if args.suite == "tpcds" else q_results
        report["queries"] = rolled
        report["scorecard"] = compute_suite_scorecard(
            rolled, tier_name=args.tier, total_expected_queries=logical_q_count
        )

    metrics_coverage_ok: bool | None = None
    worker_disconnects = 0
    try:
        metrics_after = scrape_prometheus_metrics(args.origin, token=token)
        if metrics_after:
            cov = verify_observability_metrics(metrics_after)
            delta = summarize_metrics_delta(metrics_before, metrics_after)
            report["observability_metrics"] = {"coverage": cov, "delta": delta}
            metrics_coverage_ok = bool(cov["passed"])
            if delta["healthy_workers_before"] > delta["healthy_workers_after"]:
                worker_disconnects = delta["healthy_workers_before"] - delta["healthy_workers_after"]
    except Exception as exc:
        report["observability_metrics"] = {"error": str(exc)}
        metrics_coverage_ok = False

    worker_memory_budget_ok: bool | None = None
    try:
        budget_res = inspect_worker_memory_budgets(
            args.origin,
            token=token,
            worker_host_memory_bytes=(args.worker_host_memory_bytes or None),
            tier=args.tier,
        )
        report["worker_memory_budget_check"] = budget_res
        if budget_res.get("passed") is not None:
            worker_memory_budget_ok = bool(budget_res["passed"])
    except Exception as exc:
        report["worker_memory_budget_check"] = {"error": str(exc), "passed": False}
        worker_memory_budget_ok = False

    orphan_spill_count: int | None = None
    if args.scratch_dir:
        scratch_paths = [Path(p.strip()) for p in args.scratch_dir.split(",") if p.strip()]
        orphans = scan_orphan_spill_files(scratch_paths)
        orphan_spill_count = len(orphans)
        report["orphan_spill_files"] = orphans

    report["dogfooding_health_gate"] = evaluate_dogfooding_health_gate(
        unexpected_http_5xx=unexpected_http_5xx,
        worker_disconnects=worker_disconnects,
        orphan_spill_count=orphan_spill_count,
        worker_memory_budget_ok=worker_memory_budget_ok,
        metrics_coverage_ok=metrics_coverage_ok,
        upload_smoke_ok=(None if upload_smoke is None else bool(upload_smoke.get("passed"))),
        cli_connect_smoke_ok=(
            None if (cli_smoke is None or cli_smoke.get("skipped")) else bool(cli_smoke.get("passed"))
        ),
    )

    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(report, indent=2) + "\n")
    if "scorecard" in report:
        md = render_scorecard_markdown(
            f"{args.tier} · {args.suite.upper()} SF{args.scale} · {args.profile} ({prof_cfg['name']})",
            [(f"GooseDB ({args.tier})", report["scorecard"])],
        )
        args.out.with_suffix(".md").write_text(md)
        print(md)


if __name__ == "__main__":
    main()
