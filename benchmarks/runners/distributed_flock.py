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

Uses GooseDB's TOML Goosefile format (`aws_chain` for P3 Cold-S3-Direct) and the strict
`/api/v1/jobs` envelope without manual memory overrides so workers execute under the
default 80% host/container memory envelope.
"""

from __future__ import annotations

import argparse
import concurrent.futures
import decimal
import gzip
import json
import statistics
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

BENCH_ROOT = Path(__file__).resolve().parent.parent
if str(BENCH_ROOT.parent) not in sys.path:
    sys.path.insert(0, str(BENCH_ROOT.parent))

from benchmarks.datasets.manifest import dataset_s3_uri, load_suite_queries
from benchmarks.datasets.tpcds_ds39_split import rollup_ds39_results
from benchmarks.profiles.metrics import (
    compute_suite_scorecard,
    load_profiles_config,
    percentile,
    render_scorecard_markdown,
)
from benchmarks.profiles.telemetry import extract_profile_io_and_spill
from benchmarks.verify.oracle import normalized_rows_digest, verify_query_results


def build_distributed_goosefile(
    source_uri: str,
    *,
    region: str = "us-east-1",
    s3_scope: str | None = None,
) -> str:
    """Build a TOML Goosefile for local directory or S3 `aws_chain` catalogs."""
    if source_uri.startswith("s3://"):
        bucket = source_uri[5:].split("/", 1)[0]
        scope = s3_scope or f"s3://{bucket}/"
        return (
            '[defaults]\n'
            'catalog = "data"\n\n'
            '[auth.bench_s3]\n'
            'type = "aws_chain"\n'
            f'region = {json.dumps(region)}\n'
            f'scope = {json.dumps(scope)}\n\n'
            '[catalogs.data]\n'
            'type = "directory"\n'
            f'uri = {json.dumps(source_uri)}\n'
            'auth = "bench_s3"\n'
        )
    return (
        '[defaults]\n'
        'catalog = "data"\n\n'
        '[catalogs.data]\n'
        'type = "directory"\n'
        f'uri = {json.dumps(source_uri)}\n'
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


def http_json(
    url: str,
    *,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    token: str | None = None,
    timeout: int = 120,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def submit_flock_query(
    origin: str,
    sql: str,
    *,
    token: str | None = None,
    timeout_ms: int = 1_800_000,
    fetch_rows: bool = False,
) -> tuple[dict[str, Any], list[list[Any]] | None]:
    """Submit a SQL job to a GooseDB Flock coordinator with client-side deadline and error handling."""
    payload = build_job_payload(sql, timeout_ms=timeout_ms)
    t0 = time.monotonic()
    deadline = t0 + (timeout_ms / 1000.0) + 30.0
    try:
        raw = http_json(
            f"{origin}/api/v1/jobs",
            method="POST",
            payload=payload,
            token=token,
            timeout=min(120, max(10, timeout_ms // 1000 + 15)),
        )
        rec = raw.get("job", raw)
        jid = rec["job_id"]
        while rec.get("state", "").upper() not in ("SUCCEEDED", "FAILED", "CANCELLED"):
            if time.monotonic() >= deadline:
                return (
                    {
                        "status": "timeout",
                        "verified": False,
                        "error": f"client poll deadline exceeded ({timeout_ms}ms)",
                        "wall_s": None,
                        "spill_bytes": 0,
                        "io_read_bytes": 0,
                        "s3_get_requests": 0,
                    },
                    None,
                )
            raw = http_json(f"{origin}/api/v1/jobs/{jid}?wait_ms=1000", token=token, timeout=30)
            rec = raw.get("job", raw)
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError) as exc:
        return (
            {
                "status": "error",
                "verified": False,
                "error": f"{type(exc).__name__}: {exc}",
                "wall_s": None,
                "spill_bytes": 0,
                "io_read_bytes": 0,
                "s3_get_requests": 0,
            },
            None,
        )

    wall_s = time.monotonic() - t0
    state = rec.get("state", "").upper()
    prof = rec.get("profile") or {}
    io_stats = extract_profile_io_and_spill(prof)
    if state != "SUCCEEDED":
        return (
            {
                "status": "error",
                "verified": False,
                "error": rec.get("error") or f"state={state}",
                "wall_s": None,
                "spill_bytes": io_stats["spill_bytes"],
                "io_read_bytes": io_stats["bytes_read"],
                "s3_get_requests": io_stats["s3_get_requests"],
            },
            None,
        )

    res_meta = rec.get("result") or {}
    total_rows = int(res_meta.get("total_rows", rec.get("total_rows", 0)) or 0)
    rows: list[list[Any]] | None = None
    digest = None
    if fetch_rows:
        headers = {"Accept": "application/json"}
        if token:
            headers["Authorization"] = f"Bearer {token}"
        rows = []
        chunk_count = max(1, int(res_meta.get("chunk_count", 1) or 1))
        try:
            for ci in range(chunk_count):
                req = urllib.request.Request(f"{origin}/api/v1/jobs/{jid}/results?chunk={ci}", headers=headers)
                with urllib.request.urlopen(req, timeout=300) as resp:
                    page = json.loads(resp.read().decode("utf-8"), parse_float=decimal.Decimal)
                rows.extend(page.get("rows", []))
            total_rows = len(rows)
            digest = normalized_rows_digest(rows)
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, OSError) as exc:
            return (
                {
                    "status": "error",
                    "verified": False,
                    "error": f"result fetch failed: {type(exc).__name__}: {exc}",
                    "wall_s": None,
                    "spill_bytes": io_stats["spill_bytes"],
                    "io_read_bytes": io_stats["bytes_read"],
                    "s3_get_requests": io_stats["s3_get_requests"],
                },
                None,
            )

    return (
        {
            "status": "ok",
            "verified": False,
            "wall_s": wall_s,
            "rows": total_rows,
            "digest": digest,
            "peak_rss_bytes": 0,
            "spill_bytes": io_stats["spill_bytes"],
            "io_read_bytes": io_stats["bytes_read"],
            "s3_get_requests": io_stats["s3_get_requests"],
            "shuffle_raw_bytes": io_stats["shuffle_raw_bytes"],
            "shuffle_wire_bytes": io_stats["shuffle_wire_bytes"],
        },
        rows,
    )


def load_oracle_json(oracle_path: Path | None) -> dict[str, Any]:
    if oracle_path is None or not oracle_path.exists():
        return {}
    raw = gzip.decompress(oracle_path.read_bytes()) if oracle_path.suffix == ".gz" else oracle_path.read_bytes()
    data = json.loads(raw.decode("utf-8"))
    return data if isinstance(data, dict) else {}


def run_flock_concurrency(
    origin: str,
    queries: dict[str, str],
    *,
    token: str | None,
    levels: list[int],
    duration_s: int,
) -> dict[str, Any]:
    q_list = list(queries.items())
    out: dict[str, Any] = {}
    for conc in levels:
        latencies: list[float] = []
        errors = 0
        deadline = time.monotonic() + duration_s

        def worker(wid: int) -> tuple[list[float], int]:
            lats: list[float] = []
            errs = 0
            idx = wid
            while time.monotonic() < deadline:
                _, sql = q_list[idx % len(q_list)]
                idx += 1
                res, _ = submit_flock_query(origin, sql, token=token, timeout_ms=300_000, fetch_rows=False)
                if res["status"] == "ok" and res["wall_s"] is not None:
                    lats.append(float(res["wall_s"]))
                else:
                    errs += 1
            return lats, errs

        t0 = time.monotonic()
        with concurrent.futures.ThreadPoolExecutor(max_workers=conc) as ex:
            for lats, errs in ex.map(worker, range(conc)):
                latencies.extend(lats)
                errors += errs
        elapsed = max(1e-6, time.monotonic() - t0)
        out[f"c{conc}"] = {
            "concurrency": conc,
            "duration_s": round(elapsed, 2),
            "completed_queries": len(latencies),
            "errors": errors,
            "qps": round(len(latencies) / elapsed, 3),
            "p50_s": round(percentile(latencies, 50.0), 4),
            "p95_s": round(percentile(latencies, 95.0), 4),
            "p99_s": round(percentile(latencies, 99.0), 4),
        }
    return out


def main() -> None:
    ap = argparse.ArgumentParser(description="GooseDB distributed Flock benchmark runner (D-64 / D-128 / D-256)")
    ap.add_argument("--tier", default="D-128", choices=["D-64", "D-128", "D-256"])
    ap.add_argument("--profile", default="P3", choices=["P1", "P2", "P3", "P4", "P5"])
    ap.add_argument("--suite", default="tpcds", choices=["tpch", "tpcds", "clickbench"])
    ap.add_argument("--scale", default="1000")
    ap.add_argument("--origin", default="http://127.0.0.1:8080")
    ap.add_argument("--token", default="")
    ap.add_argument("--data-dir", type=Path, default=None)
    ap.add_argument("--s3-uri", default="")
    ap.add_argument("--oracle-json", type=Path, default=None)
    ap.add_argument("--rounds", type=int, default=0)
    ap.add_argument("--fetch-rows", action="store_true")
    ap.add_argument("--concurrency", default="")
    ap.add_argument("--duration-s", type=int, default=0)
    ap.add_argument("--write-goosefile", type=Path, default=None)
    ap.add_argument("--out", type=Path, default=Path("results/distributed_flock.json"))
    args = ap.parse_args()

    if args.write_goosefile is not None:
        if args.profile == "P3":
            s3_uri = args.s3_uri or dataset_s3_uri(f"{args.suite}-sf{args.scale}" if args.suite != "clickbench" else "clickbench-hits")
            uri = s3_uri
        else:
            uri = str((args.data_dir or Path("/mnt/nvme/data")).resolve())
        args.write_goosefile.parent.mkdir(parents=True, exist_ok=True)
        args.write_goosefile.write_text(build_distributed_goosefile(uri))
        print(f"Wrote {args.write_goosefile}")
        return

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
        "zero_tuning": True,
        "statement_count": len(queries),
        "query_count": logical_q_count,
    }

    if args.profile == "P5":
        levels = [int(x) for x in args.concurrency.split(",")] if args.concurrency else prof_cfg["concurrency_levels"]
        duration_s = int(args.duration_s or prof_cfg["duration_s"])
        report["concurrency"] = run_flock_concurrency(
            args.origin, queries, token=token, levels=levels, duration_s=duration_s
        )
    else:
        rounds = int(args.rounds or prof_cfg.get("timed_rounds", 1))
        warmup = int(prof_cfg.get("warmup_runs", 0))
        q_results: dict[str, dict[str, Any]] = {}
        need_rows = args.fetch_rows or bool(oracle)

        for qid, sql in queries.items():
            for _ in range(warmup):
                submit_flock_query(args.origin, sql, token=token, timeout_ms=timeout_ms, fetch_rows=False)

            compile_s = None
            if prof_cfg.get("split_compile_time"):
                exp_res, _ = submit_flock_query(args.origin, f"EXPLAIN {sql}", token=token, timeout_ms=timeout_ms, fetch_rows=False)
                if exp_res["status"] == "ok" and exp_res["wall_s"] is not None:
                    compile_s = round(float(exp_res["wall_s"]), 6)

            samples: list[dict[str, Any]] = []
            first_rows: list[list[Any]] | None = None
            for r in range(rounds):
                res, rows = submit_flock_query(
                    args.origin, sql, token=token, timeout_ms=timeout_ms, fetch_rows=(need_rows and r == 0)
                )
                samples.append(res)
                if r == 0 and rows is not None:
                    first_rows = rows
                if res["status"] != "ok":
                    break

            failed = [s for s in samples if s["status"] != "ok" or s["wall_s"] is None]
            if failed:
                q_results[qid] = {**failed[0], "verified": False, "rounds": samples}
                continue

            med = statistics.median(float(s["wall_s"]) for s in samples)
            rec = {**samples[0], "wall_s": med, "rounds": samples}
            if compile_s is not None:
                rec["compile_s"] = compile_s
                rec["execute_est_s"] = round(max(0.0, med - compile_s), 6)

            if qid in oracle and first_rows is not None:
                exp = oracle[qid]
                if isinstance(exp, list):
                    try:
                        rec["verify_mode"] = verify_query_results(qid, sql, exp, first_rows, suite=args.suite)
                        rec["verified"] = True
                    except Exception as exc:
                        rec["verified"] = False
                        rec["status"] = "mismatch"
                        rec["verify_error"] = str(exc)
                elif isinstance(exp, dict) and "rows" in exp:
                    ok = rec["rows"] == int(exp["rows"])
                    rec["verified"] = ok
                    rec["verify_mode"] = "oracle_row_count" if ok else "row_count_mismatch"
                    if not ok:
                        rec["status"] = "mismatch"
            else:
                rec["verified"] = False
                rec["verify_mode"] = "unverified"
            q_results[qid] = rec

        rolled = rollup_ds39_results(q_results) if args.suite == "tpcds" else q_results
        report["queries"] = rolled
        report["scorecard"] = compute_suite_scorecard(
            rolled, tier_name=args.tier, total_expected_queries=logical_q_count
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
