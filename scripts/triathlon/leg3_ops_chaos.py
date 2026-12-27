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

"""GooseDB Triathlon Leg 3: Deployment Footprint, Cold-Start TTFQ & Day-2 Chaos Harness.

Measures objective operational footprint and executes three live Day-2 chaos drills
against real `goose serve` and `goose worker` processes with zero third-party Python
dependencies:

1. Deployment Footprint & Cold-Start TTFQ:
   - Binary size, version/git_sha, component count, idle RSS (coordinator + workers),
     and end-to-end time from process spawn to first distributed query completion
     (1 coordinator + 4 workers).
2. Drill A — Graceful Self-Drain (`SIGTERM`):
   - Sends `SIGTERM` to a worker while concurrent distributed queries are running;
     verifies the worker self-drains cleanly (exit 0, `worker_drain_completed`) with
     zero query failures and 100% result parity.
3. Drill B — Mid-Query Hard Kill (`SIGKILL`):
   - Hard-kills a worker mid-execution during concurrent distributed queries; verifies
     automatic coordinator fragment replay / recovery with zero query failures and
     100% result parity.
4. Drill C — Live Scale-Out (2 -> 4) Without Restart + `drain` / `undrain`:
   - Dynamically joins 2 new workers to a live 2-worker cluster with zero coordinator
     restarts, verifies via `goose worker list --format json`, confirms the next query
     fans out across all 4 workers, and exercises `goose worker drain --wait` and
     `goose worker undrain`.

Usage:
  python3 scripts/triathlon/leg3_ops_chaos.py --goose-bin ./target/release/goose --out scorecard.json
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from typing import Any

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
CLIENT_TOKEN = "triathlon-leg3-client-token-0123456789"
CLUSTER_TOKEN = "triathlon-leg3-cluster-token-9876543210"


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def read_rss_mib(pid: int) -> float | None:
    """Read resident set size (VmRSS) in MiB on Linux /proc."""
    status_path = pathlib.Path(f"/proc/{pid}/status")
    if not status_path.is_file():
        return None
    try:
        for line in status_path.read_text(encoding="utf-8").splitlines():
            if line.startswith("VmRSS:"):
                parts = line.split()
                if len(parts) >= 2:
                    return round(int(parts[1]) / 1024.0, 2)
    except OSError:
        return None
    return None


def http_json(
    method: str,
    url: str,
    *,
    token: str | None = None,
    payload: dict[str, Any] | None = None,
    timeout: float = 30.0,
) -> tuple[int, dict[str, Any], dict[str, str]]:
    headers: dict[str, str] = {}
    data: bytes | None = None
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if payload is not None:
        headers["Content-Type"] = "application/json"
        data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
            body = json.loads(raw) if raw.strip() else {}
            return resp.status, body, dict(resp.headers.items())
    except urllib.error.HTTPError as exc:
        raw = exc.read().decode("utf-8", errors="replace")
        try:
            body = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            body = {"raw": raw}
        return exc.code, body, dict(exc.headers.items())


def http_ndjson_rows(url: str, *, token: str, timeout: float = 120.0) -> list[dict[str, Any]]:
    req = urllib.request.Request(
        url,
        headers={
            "Authorization": f"Bearer {token}",
            "Accept": "application/x-ndjson",
        },
        method="GET",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
    return [json.loads(line) for line in raw.splitlines() if line.strip()]


def parse_json_events(log_path: pathlib.Path) -> list[dict[str, Any]]:
    if not log_path.is_file():
        return []
    events: list[dict[str, Any]] = []
    for line in log_path.read_text(encoding="utf-8", errors="replace").splitlines():
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            obj = json.loads(line)
        except json.JSONDecodeError:
            continue
        if isinstance(obj, dict) and "event" in obj:
            events.append(obj)
    return events


def count_non_empty_lines(paths: list[pathlib.Path]) -> int:
    total = 0
    for path in paths:
        if path.is_file():
            for line in path.read_text(encoding="utf-8").splitlines():
                stripped = line.strip()
                if stripped and not stripped.startswith("#"):
                    total += 1
    return total


def resolve_goose_binary(explicit: str | None) -> pathlib.Path:
    if explicit:
        p = pathlib.Path(explicit).expanduser().resolve()
        if not p.is_file():
            raise FileNotFoundError(f"goose binary not found at {p}")
        return p
    candidates: list[pathlib.Path] = []
    cargo_target = os.environ.get("CARGO_TARGET_DIR")
    if cargo_target:
        candidates.append(pathlib.Path(cargo_target) / "release" / "goose")
    candidates.append(REPO_ROOT / "target" / "release" / "goose")
    for cand in candidates:
        if cand.is_file():
            return cand.resolve()
    on_path = shutil.which("goose")
    if on_path:
        return pathlib.Path(on_path).resolve()
    raise FileNotFoundError(
        "Could not locate `goose` binary; pass --goose-bin <PATH> or build `cargo build --release -p goose-cli`."
    )


@dataclass
class ManagedProc:
    name: str
    proc: subprocess.Popen[bytes]
    log_path: pathlib.Path
    log_fh: Any


@dataclass
class ClusterHandle:
    goose_bin: pathlib.Path
    work_dir: pathlib.Path
    http_url: str
    client_token_file: pathlib.Path
    cluster_token_file: pathlib.Path
    coordinator: ManagedProc | None = None
    workers: dict[str, ManagedProc] = field(default_factory=dict)

    def start_coordinator(self, *, threads: int = 2, drain_timeout: str = "25s") -> None:
        port = int(self.http_url.rsplit(":", 1)[1])
        scratch = self.work_dir / "coord-scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        log_path = self.work_dir / "coordinator.stderr.log"
        fh = log_path.open("wb")
        cmd = [
            str(self.goose_bin),
            "serve",
            "--no-config",
            "--http",
            f"127.0.0.1:{port}",
            "--token-file",
            str(self.client_token_file),
            "--cluster-token-file",
            str(self.cluster_token_file),
            "--scratch-dir",
            str(scratch),
            "--allow-local-paths",
            "--threads",
            str(threads),
            "--scale-out-threshold",
            "1B",
            "--max-local-scan",
            "1B",
            "--drain-timeout",
            drain_timeout,
            "--log-format",
            "json",
        ]
        env = os.environ.copy()
        env.pop("GOOSE_CONFIG", None)
        env.pop("GOOSE_SERVER_CONFIG", None)
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fh, env=env)
        self.coordinator = ManagedProc(name="coordinator", proc=proc, log_path=log_path, log_fh=fh)

    def start_worker(self, worker_id: str, *, threads: int = 2, drain_timeout: str = "25s") -> ManagedProc:
        scratch = self.work_dir / f"{worker_id}-scratch"
        scratch.mkdir(parents=True, exist_ok=True)
        log_path = self.work_dir / f"{worker_id}.stderr.log"
        fh = log_path.open("wb")
        cmd = [
            str(self.goose_bin),
            "worker",
            "--no-config",
            "--join",
            self.http_url,
            "--id",
            worker_id,
            "--cluster-token-file",
            str(self.cluster_token_file),
            "--allow-local-paths",
            "--scratch-dir",
            str(scratch),
            "--direct-bind",
            "127.0.0.1:0",
            "--threads",
            str(threads),
            "--drain-timeout",
            drain_timeout,
            "--log-format",
            "json",
        ]
        env = os.environ.copy()
        env.pop("GOOSE_CONFIG", None)
        env.pop("GOOSE_SERVER_CONFIG", None)
        proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=fh, env=env)
        mp = ManagedProc(name=worker_id, proc=proc, log_path=log_path, log_fh=fh)
        self.workers[worker_id] = mp
        return mp

    def wait_coordinator_ready(self, timeout: float = 30.0) -> float:
        t0 = time.monotonic()
        deadline = t0 + timeout
        while time.monotonic() < deadline:
            if self.coordinator and self.coordinator.proc.poll() is not None:
                raise RuntimeError(
                    f"Coordinator exited prematurely (rc={self.coordinator.proc.returncode}): "
                    f"{self.coordinator.log_path.read_text(encoding='utf-8', errors='replace')[-1000:]}"
                )
            try:
                status, _, _ = http_json("GET", f"{self.http_url}/readyz", timeout=1.0)
                if status == 200:
                    return (time.monotonic() - t0) * 1000.0
            except OSError:
                pass
            time.sleep(0.02)
        raise TimeoutError(f"Coordinator did not become ready within {timeout}s")

    def get_cluster(self) -> dict[str, Any]:
        status, body, _ = http_json("GET", f"{self.http_url}/api/v1/cluster", token=CLIENT_TOKEN, timeout=5.0)
        if status != 200:
            raise RuntimeError(f"GET /api/v1/cluster failed ({status}): {body}")
        return body

    def wait_healthy_workers(self, expected: int, timeout: float = 30.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        last_body: dict[str, Any] = {}
        while time.monotonic() < deadline:
            for wid, mp in list(self.workers.items()):
                if mp.proc.poll() is not None:
                    raise RuntimeError(
                        f"Worker {wid} exited prematurely (rc={mp.proc.returncode}): "
                        f"{mp.log_path.read_text(encoding='utf-8', errors='replace')[-1000:]}"
                    )
            try:
                body = self.get_cluster()
                last_body = body
                healthy = sum(
                    1
                    for w in body.get("workers", [])
                    if str(w.get("state", "")).lower() == "healthy"
                )
                if healthy >= expected:
                    return body
            except Exception:
                pass
            time.sleep(0.03)
        raise TimeoutError(f"Expected {expected} healthy workers within {timeout}s; last={last_body}")

    def submit_and_wait_job(
        self,
        sql: str,
        *,
        stage_execution_mode: str = "auto",
        timeout: float = 120.0,
    ) -> dict[str, Any]:
        t0 = time.monotonic()
        status, body, headers = http_json(
            "POST",
            f"{self.http_url}/api/v1/jobs",
            token=CLIENT_TOKEN,
            payload={
                "sql": sql,
                "stage_execution_mode": stage_execution_mode,
            },
            timeout=30.0,
        )
        if status not in (200, 201, 202):
            raise RuntimeError(f"POST /api/v1/jobs failed ({status}): {body}")
        job_id = body["job_id"]
        coordinator_id = headers.get("X-Goose-Coordinator-Id") or headers.get("x-goose-coordinator-id")

        deadline = time.monotonic() + timeout
        job = body
        while time.monotonic() < deadline:
            state = str(job.get("state", "")).upper()
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            st, job, _ = http_json(
                "GET",
                f"{self.http_url}/api/v1/jobs/{job_id}?wait_ms=1000",
                token=CLIENT_TOKEN,
                timeout=15.0,
            )
            if st != 200:
                raise RuntimeError(f"GET /api/v1/jobs/{job_id} failed ({st}): {job}")

        elapsed_ms = (time.monotonic() - t0) * 1000.0
        state = str(job.get("state", "")).upper()
        if state != "SUCCEEDED":
            raise RuntimeError(f"Job {job_id} ended in state={state}: {job}")

        rows = http_ndjson_rows(
            f"{self.http_url}/api/v1/jobs/{job_id}/results",
            token=CLIENT_TOKEN,
            timeout=60.0,
        )
        return {
            "job_id": job_id,
            "coordinator_id": coordinator_id or job.get("coordinator_id"),
            "state": state,
            "routing_mode": job.get("routing_mode") or (job.get("progress") or {}).get("routing_mode"),
            "routing_reason": job.get("routing_reason") or (job.get("progress") or {}).get("routing_reason"),
            "needed_workers": job.get("needed_workers"),
            "elapsed_ms": round(elapsed_ms, 2),
            "rows": rows,
        }

    def run_cli(self, args: list[str], *, timeout: float = 60.0) -> subprocess.CompletedProcess[str]:
        cmd = [str(self.goose_bin), *args]
        env = os.environ.copy()
        env.pop("GOOSE_CONFIG", None)
        env.pop("GOOSE_SERVER_CONFIG", None)
        return subprocess.run(cmd, text=True, capture_output=True, timeout=timeout, env=env)

    def shutdown(self) -> None:
        for mp in list(self.workers.values()):
            if mp.proc.poll() is None:
                try:
                    mp.proc.kill()
                    mp.proc.wait(timeout=5)
                except Exception:
                    pass
            try:
                mp.log_fh.close()
            except Exception:
                pass
        if self.coordinator is not None:
            if self.coordinator.proc.poll() is None:
                try:
                    self.coordinator.proc.kill()
                    self.coordinator.proc.wait(timeout=5)
                except Exception:
                    pass
            try:
                self.coordinator.log_fh.close()
            except Exception:
                pass


def generate_parquet_dataset(goose_bin: pathlib.Path, dataset_dir: pathlib.Path, rows: int) -> tuple[pathlib.Path, dict[str, Any]]:
    """Create a 16-file partitioned Parquet dataset and compute its exact expected checksum."""
    dataset_dir.mkdir(parents=True, exist_ok=True)
    # 16 separate files give plenty of splits across 4 workers and keep disk footprint small (~15-30 MiB).
    per_part = max(10_000, rows // 16)
    stmts: list[str] = []
    for p in range(16):
        start = p * per_part
        end = start + per_part
        out_file = dataset_dir / f"part_{p:02d}.parquet"
        stmts.append(
            f"COPY ("
            f"SELECT "
            f"  CAST(x AS BIGINT) AS id, "
            f"  CAST(x % 50000 AS BIGINT) AS k, "
            f"  CAST((x * 37) % 1000 AS BIGINT) AS v, "
            f"  CONCAT('payload-', CAST(x % 2048 AS VARCHAR), '-', REPEAT('x', 24)) AS tag "
            f"FROM range({start}, {end}) AS t(x)"
            f") TO '{out_file.as_posix()}' WITH (FORMAT PARQUET);"
        )
    script = "\n".join(stmts)
    res = subprocess.run(
        [str(goose_bin), "sql", "--no-config", "--no-workspace", "--no-agent", "-c", script],
        text=True,
        capture_output=True,
        timeout=180,
    )
    if res.returncode != 0:
        raise RuntimeError(f"Dataset generation failed: {res.stderr}")

    glob_uri = (dataset_dir / "part_*.parquet").as_posix()
    total_bytes = sum(f.stat().st_size for f in dataset_dir.glob("*.parquet"))
    baseline_sql = build_distributed_query(glob_uri, tag="baseline")
    base_res = subprocess.run(
        [
            str(goose_bin),
            "sql",
            "--no-config",
            "--no-workspace",
            "--no-agent",
            "--format",
            "jsonl",
            "-c",
            baseline_sql,
        ],
        text=True,
        capture_output=True,
        timeout=180,
    )
    if base_res.returncode != 0:
        raise RuntimeError(f"Baseline query failed: {base_res.stderr}")
    rows_out = [json.loads(line) for line in base_res.stdout.splitlines() if line.strip()]
    if len(rows_out) != 1:
        raise RuntimeError(f"Expected 1 baseline checksum row, got {rows_out}")
    expected = rows_out[0]
    return dataset_dir, {
        "files": 16,
        "rows": per_part * 16,
        "dataset_mib": round(total_bytes / (1024 * 1024), 2),
        "expected": expected,
    }


def build_distributed_query(glob_uri: str, *, tag: str, salt: int = 0) -> str:
    """Multi-stage shuffle join + hash aggregate that fans out across all workers.

    The salt expression prevents server result-cache hits across concurrent chaos
    queries while preserving exact mathematical equivalence (`salt - salt = 0`).
    """
    return (
        f"/* {tag} */ "
        f"WITH agg AS ("
        f"  SELECT k, COUNT(*) AS c, SUM(v + {salt} - {salt}) AS sv, MIN(tag) AS min_tag "
        f"  FROM read_parquet('{glob_uri}') "
        f"  GROUP BY k"
        f"), "
        f"joined AS ("
        f"  SELECT a.k, a.c + b.c AS combined_c, a.sv + b.sv AS combined_sv "
        f"  FROM agg AS a "
        f"  JOIN agg AS b ON a.k = b.k "
        f"  WHERE a.min_tag IS NOT NULL"
        f") "
        f"SELECT COUNT(*) AS key_count, SUM(combined_c) AS total_c, SUM(combined_sv) AS total_sv "
        f"FROM joined"
    )


def rows_match_expected(rows: list[dict[str, Any]], expected: dict[str, Any]) -> bool:
    if len(rows) != 1:
        return False
    got = rows[0]
    return (
        int(got["key_count"]) == int(expected["key_count"])
        and int(got["total_c"]) == int(expected["total_c"])
        and int(got["total_sv"]) == int(expected["total_sv"])
    )


def workers_dispatched_for_job(coord_log: pathlib.Path, job_id: str) -> set[str]:
    events = parse_json_events(coord_log)
    return {
        str(e["rpc_addr"])
        for e in events
        if e.get("event") == "fragment_dispatch" and e.get("job_id") == job_id and e.get("rpc_addr")
    }


def make_cluster(goose_bin: pathlib.Path, base_dir: pathlib.Path, name: str) -> ClusterHandle:
    cdir = base_dir / name
    cdir.mkdir(parents=True, exist_ok=True)
    client_tok = cdir / "client.token"
    cluster_tok = cdir / "cluster.token"
    client_tok.write_text(CLIENT_TOKEN, encoding="utf-8")
    cluster_tok.write_text(CLUSTER_TOKEN, encoding="utf-8")
    os.chmod(client_tok, 0o600)
    os.chmod(cluster_tok, 0o600)
    port = pick_free_port()
    return ClusterHandle(
        goose_bin=goose_bin,
        work_dir=cdir,
        http_url=f"http://127.0.0.1:{port}",
        client_token_file=client_tok,
        cluster_token_file=cluster_tok,
    )


def run_phase1_footprint_and_ttfq(
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    glob_uri: str,
    expected: dict[str, Any],
    num_workers: int,
) -> tuple[dict[str, Any], ClusterHandle]:
    ver = subprocess.run([str(goose_bin), "--version"], text=True, capture_output=True, check=True).stdout.strip()
    binary_bytes = goose_bin.stat().st_size

    manifest_lines = {
        "compose_yaml": count_non_empty_lines([REPO_ROOT / "deploy" / "compose.yaml"]),
        "k8s_manifests": count_non_empty_lines(
            [
                REPO_ROOT / "deploy" / "k8s" / "coordinator.yaml",
                REPO_ROOT / "deploy" / "k8s" / "worker.yaml",
                REPO_ROOT / "deploy" / "k8s" / "networkpolicy.yaml",
            ]
        ),
        "ecs_manifests": count_non_empty_lines(
            [
                REPO_ROOT / "deploy" / "ecs" / "coordinator-task-definition.json",
                REPO_ROOT / "deploy" / "ecs" / "worker-task-definition.json",
                REPO_ROOT / "deploy" / "ecs" / "Goosefile.toml",
            ]
        ),
    }

    cluster = make_cluster(goose_bin, base_dir, "phase1-and-drill-a")
    try:
        t_spawn = time.monotonic()
        cluster.start_coordinator(threads=2, drain_timeout="25s")
        coord_ready_ms = cluster.wait_coordinator_ready(timeout=30.0)
        for idx in range(1, num_workers + 1):
            cluster.start_worker(f"worker-{idx}", threads=2, drain_timeout="25s")
        cluster.wait_healthy_workers(num_workers, timeout=30.0)
        cluster_ready_ms = (time.monotonic() - t_spawn) * 1000.0

        # Measure idle RSS before the first query.
        coord_rss = read_rss_mib(cluster.coordinator.proc.pid) if cluster.coordinator else None
        worker_rss_list = [
            r for r in (read_rss_mib(mp.proc.pid) for mp in cluster.workers.values()) if r is not None
        ]

        first_sql = build_distributed_query(glob_uri, tag="cold_start_ttfq", salt=1)
        first_job = cluster.submit_and_wait_job(first_sql, stage_execution_mode="batch")
        ttfq_ms = (time.monotonic() - t_spawn) * 1000.0

        if not rows_match_expected(first_job["rows"], expected):
            raise RuntimeError(f"Cold-start TTFQ result mismatch: got={first_job['rows']} expected={expected}")
        if first_job["routing_mode"] != "DistributedCluster":
            raise RuntimeError(f"Cold-start TTFQ did not run distributed: {first_job}")

        dispatched = workers_dispatched_for_job(cluster.coordinator.log_path, first_job["job_id"])

        footprint = {
            "goose_version": ver,
            "binary_size_bytes": binary_bytes,
            "binary_size_mb": round(binary_bytes / (1024 * 1024), 2),
            "components_required": 1,
            "external_dependencies": 0,
            "minimal_config_lines": 0,
            "deploy_manifest_lines": manifest_lines,
            "cold_start_cluster": {
                "coordinators": 1,
                "workers": num_workers,
                "coordinator_ready_ms": round(coord_ready_ms, 2),
                "cluster_ready_ms": round(cluster_ready_ms, 2),
                "first_query_ms": first_job["elapsed_ms"],
                "ttfq_ms": round(ttfq_ms, 2),
                "routing_mode": first_job["routing_mode"],
                "needed_workers": first_job["needed_workers"],
                "workers_dispatched": len(dispatched),
                "coordinator_idle_rss_mb": coord_rss,
                "worker_idle_rss_mb_avg": round(sum(worker_rss_list) / len(worker_rss_list), 2) if worker_rss_list else None,
                "worker_idle_rss_mb_max": max(worker_rss_list) if worker_rss_list else None,
                "total_cluster_idle_rss_mb": round((coord_rss or 0.0) + sum(worker_rss_list), 2),
            },
        }
        return footprint, cluster
    except BaseException:
        cluster.shutdown()
        raise


def run_drill_a_graceful_sigterm(
    cluster: ClusterHandle,
    glob_uri: str,
    expected: dict[str, Any],
    concurrency: int,
) -> dict[str, Any]:
    target_id = f"worker-{len(cluster.workers)}"
    target_mp = cluster.workers[target_id]
    info = cluster.get_cluster()
    target_rpc = next(
        (w.get("rpc_addr") for w in info.get("workers", []) if w.get("worker_id") == target_id),
        None,
    )
    if not target_rpc:
        raise RuntimeError(f"Could not resolve rpc_addr for {target_id} in /api/v1/cluster: {info}")
    before_events = len(parse_json_events(cluster.coordinator.log_path))

    def worker_query(idx: int) -> dict[str, Any]:
        sql = build_distributed_query(glob_uri, tag=f"drill_a_q{idx}", salt=100 + idx)
        return cluster.submit_and_wait_job(sql, stage_execution_mode="auto", timeout=120.0)

    sigterm_sent_at: float | None = None
    with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
        futures = [pool.submit(worker_query, i) for i in range(concurrency)]

        # Wait until at least one distributed fragment has been dispatched to target_worker.
        wait_deadline = time.monotonic() + 10.0
        saw_inflight = False
        while time.monotonic() < wait_deadline:
            events = parse_json_events(cluster.coordinator.log_path)[before_events:]
            if any(
                e.get("event") == "fragment_dispatch" and e.get("rpc_addr") == target_rpc
                for e in events
            ):
                saw_inflight = True
                break
            if all(f.done() for f in futures):
                break
            time.sleep(0.01)

        sigterm_sent_at = time.monotonic()
        target_mp.proc.send_signal(signal.SIGTERM)
        worker_rc = target_mp.proc.wait(timeout=35.0)
        drain_exit_ms = (time.monotonic() - sigterm_sent_at) * 1000.0

        results: list[dict[str, Any]] = []
        failures: list[str] = []
        mismatches = 0
        for fut in futures:
            try:
                res = fut.result()
                results.append(res)
                if not rows_match_expected(res["rows"], expected):
                    mismatches += 1
            except Exception as exc:
                failures.append(str(exc))

    target_mp.log_fh.flush()
    w_events = parse_json_events(target_mp.log_path)
    saw_drain_started = any(e.get("event") == "worker_drain_started" for e in w_events)
    saw_drain_completed = any(e.get("event") == "worker_drain_completed" for e in w_events)
    saw_drain_timeout = any(e.get("event") == "worker_drain_timeout" for e in w_events)

    passed = (
        len(failures) == 0
        and mismatches == 0
        and worker_rc == 0
        and saw_inflight
        and saw_drain_started
        and saw_drain_completed
        and not saw_drain_timeout
    )
    return {
        "passed": passed,
        "target_worker": target_id,
        "target_rpc_addr": target_rpc,
        "concurrency": concurrency,
        "inflight_confirmed_before_sigterm": saw_inflight,
        "worker_exit_code": worker_rc,
        "worker_drain_exit_ms": round(drain_exit_ms, 2),
        "saw_drain_started_log": saw_drain_started,
        "saw_drain_completed_log": saw_drain_completed,
        "saw_drain_timeout_log": saw_drain_timeout,
        "succeeded_queries": len(results),
        "failed_queries": len(failures),
        "result_mismatches": mismatches,
        "failures": failures,
    }


def run_drill_b_mid_query_sigkill(
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    glob_uri: str,
    expected: dict[str, Any],
    num_workers: int,
    concurrency: int,
) -> dict[str, Any]:
    cluster = make_cluster(goose_bin, base_dir, "drill-b-sigkill")
    try:
        cluster.start_coordinator(threads=2, drain_timeout="25s")
        cluster.wait_coordinator_ready(timeout=30.0)
        for idx in range(1, num_workers + 1):
            cluster.start_worker(f"worker-{idx}", threads=2, drain_timeout="25s")
        info = cluster.wait_healthy_workers(num_workers, timeout=30.0)

        target_id = f"worker-{num_workers}"
        target_mp = cluster.workers[target_id]
        target_rpc = next(
            (w.get("rpc_addr") for w in info.get("workers", []) if w.get("worker_id") == target_id),
            None,
        )
        if not target_rpc:
            raise RuntimeError(f"Could not resolve rpc_addr for {target_id} in /api/v1/cluster: {info}")

        # Launch a multi-wave concurrent workload in batch mode (enabling stage fragment replay)
        # so the kill strikes guaranteed in-flight fragments on target_worker.
        before_events = len(parse_json_events(cluster.coordinator.log_path))

        def worker_query(idx: int) -> dict[str, Any]:
            sql = build_distributed_query(glob_uri, tag=f"drill_b_q{idx}", salt=200 + idx)
            return cluster.submit_and_wait_job(sql, stage_execution_mode="batch", timeout=120.0)

        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
            futures = [pool.submit(worker_query, i) for i in range(concurrency)]

            wait_deadline = time.monotonic() + 15.0
            killed_mid_flight = False
            while time.monotonic() < wait_deadline:
                events = parse_json_events(cluster.coordinator.log_path)[before_events:]
                if any(
                    e.get("event") == "fragment_dispatch" and e.get("rpc_addr") == target_rpc
                    for e in events
                ):
                    killed_mid_flight = True
                    break
                if all(f.done() for f in futures):
                    break
                time.sleep(0.01)

            kill_t0 = time.monotonic()
            os.kill(target_mp.proc.pid, signal.SIGKILL)
            worker_rc = target_mp.proc.wait(timeout=10.0)

            results: list[dict[str, Any]] = []
            failures: list[str] = []
            mismatches = 0
            for fut in futures:
                try:
                    res = fut.result()
                    results.append(res)
                    if not rows_match_expected(res["rows"], expected):
                        mismatches += 1
                except Exception as exc:
                    failures.append(str(exc))
            recovery_window_ms = (time.monotonic() - kill_t0) * 1000.0

        cluster.coordinator.log_fh.flush()
        coord_events = parse_json_events(cluster.coordinator.log_path)[before_events:]
        replayed_fragments = sum(
            1 for e in coord_events if e.get("event") == "fragment_dispatch" and e.get("replay") is True
        )
        job_recoveries = sum(1 for e in coord_events if e.get("event") == "job_recovery")
        probe_or_offline = sum(
            1 for e in coord_events if e.get("event") in ("worker_offline", "worker_probe_failed")
        )

        passed = (
            len(failures) == 0
            and mismatches == 0
            and killed_mid_flight
            and (replayed_fragments > 0 or job_recoveries > 0)
        )
        return {
            "passed": passed,
            "target_worker": target_id,
            "target_rpc_addr": target_rpc,
            "concurrency": concurrency,
            "worker_killed_mid_flight": killed_mid_flight,
            "worker_exit_code": worker_rc,
            "recovery_completion_ms": round(recovery_window_ms, 2),
            "replayed_fragments": replayed_fragments,
            "job_recoveries": job_recoveries,
            "worker_fault_events": probe_or_offline,
            "succeeded_queries": len(results),
            "failed_queries": len(failures),
            "result_mismatches": mismatches,
            "failures": failures,
        }
    finally:
        cluster.shutdown()


def run_drill_c_live_scale_out_and_undrain(
    goose_bin: pathlib.Path,
    base_dir: pathlib.Path,
    glob_uri: str,
    expected: dict[str, Any],
) -> dict[str, Any]:
    cluster = make_cluster(goose_bin, base_dir, "drill-c-scale-out")
    try:
        cluster.start_coordinator(threads=2, drain_timeout="25s")
        cluster.wait_coordinator_ready(timeout=30.0)
        cluster.start_worker("worker-1", threads=2, drain_timeout="25s")
        cluster.start_worker("worker-2", threads=2, drain_timeout="25s")
        cluster.wait_healthy_workers(2, timeout=30.0)

        coord_pid_before = cluster.coordinator.proc.pid

        q_before = cluster.submit_and_wait_job(
            build_distributed_query(glob_uri, tag="drill_c_2w", salt=301),
            stage_execution_mode="batch",
        )
        if not rows_match_expected(q_before["rows"], expected):
            raise RuntimeError("Drill C pre-scale query result mismatch")
        coord_id_before = q_before["coordinator_id"]
        dispatched_before = workers_dispatched_for_job(cluster.coordinator.log_path, q_before["job_id"])

        # Live scale-out: add worker-3 and worker-4 with ZERO coordinator restart.
        t_scale = time.monotonic()
        cluster.start_worker("worker-3", threads=2, drain_timeout="25s")
        cluster.start_worker("worker-4", threads=2, drain_timeout="25s")
        cluster.wait_healthy_workers(4, timeout=30.0)
        scale_join_ms = (time.monotonic() - t_scale) * 1000.0

        # Verify via real `goose worker list --format json` CLI command.
        list_res = cluster.run_cli(
            [
                "worker",
                "list",
                "--no-config",
                "--connect",
                cluster.http_url,
                "--token",
                CLIENT_TOKEN,
                "--format",
                "json",
            ]
        )
        if list_res.returncode != 0:
            raise RuntimeError(f"`goose worker list --format json` failed: {list_res.stderr}")
        listed_workers = json.loads(list_res.stdout)
        workers_array = listed_workers if isinstance(listed_workers, list) else listed_workers.get("workers", [])
        cli_healthy_count = sum(
            1 for w in workers_array if str(w.get("state", "")).lower() == "healthy"
        )
        coord_git_sha = listed_workers.get("git_sha") if isinstance(listed_workers, dict) else None
        cli_git_sha_consistent = bool(
            coord_git_sha
            and workers_array
            and all(w.get("git_sha") == coord_git_sha for w in workers_array)
        )

        # Next query must schedule across all 4 workers with the same coordinator instance.
        q_after = cluster.submit_and_wait_job(
            build_distributed_query(glob_uri, tag="drill_c_4w", salt=302),
            stage_execution_mode="batch",
        )
        if not rows_match_expected(q_after["rows"], expected):
            raise RuntimeError("Drill C post-scale query result mismatch")
        coord_id_after = q_after["coordinator_id"]
        coord_pid_after = cluster.coordinator.proc.pid
        dispatched_after = workers_dispatched_for_job(cluster.coordinator.log_path, q_after["job_id"])

        # Drain worker-4 via CLI (`goose worker drain --wait`), verify Draining, then `undrain`, verify Healthy.
        drain_res = cluster.run_cli(
            [
                "worker",
                "drain",
                "worker-4",
                "--no-config",
                "--connect",
                cluster.http_url,
                "--token",
                CLIENT_TOKEN,
                "--wait",
                "--timeout",
                "30s",
                "--format",
                "json",
            ]
        )
        if drain_res.returncode != 0:
            raise RuntimeError(f"`goose worker drain` failed: {drain_res.stderr}")

        list_draining_res = cluster.run_cli(
            [
                "worker",
                "list",
                "--no-config",
                "--connect",
                cluster.http_url,
                "--token",
                CLIENT_TOKEN,
                "--format",
                "json",
            ]
        )
        if list_draining_res.returncode != 0:
            raise RuntimeError(f"`goose worker list` after drain failed: {list_draining_res.stderr}")
        list_draining = json.loads(list_draining_res.stdout)
        draining_arr = list_draining if isinstance(list_draining, list) else list_draining.get("workers", [])
        w4_state_draining = next(
            (str(w.get("state", "")).lower() for w in draining_arr if w.get("worker_id") == "worker-4"),
            None,
        )

        undrain_res = cluster.run_cli(
            [
                "worker",
                "undrain",
                "worker-4",
                "--no-config",
                "--connect",
                cluster.http_url,
                "--token",
                CLIENT_TOKEN,
                "--format",
                "json",
            ]
        )
        if undrain_res.returncode != 0:
            raise RuntimeError(f"`goose worker undrain` failed: {undrain_res.stderr}")

        list_restored_res = cluster.run_cli(
            [
                "worker",
                "list",
                "--no-config",
                "--connect",
                cluster.http_url,
                "--token",
                CLIENT_TOKEN,
                "--format",
                "json",
            ]
        )
        if list_restored_res.returncode != 0:
            raise RuntimeError(f"`goose worker list` after undrain failed: {list_restored_res.stderr}")
        list_restored = json.loads(list_restored_res.stdout)
        restored_arr = list_restored if isinstance(list_restored, list) else list_restored.get("workers", [])
        w4_state_restored = next(
            (str(w.get("state", "")).lower() for w in restored_arr if w.get("worker_id") == "worker-4"),
            None,
        )

        q_final = cluster.submit_and_wait_job(
            build_distributed_query(glob_uri, tag="drill_c_post_undrain", salt=303),
            stage_execution_mode="batch",
        )
        if not rows_match_expected(q_final["rows"], expected):
            raise RuntimeError("Drill C post-undrain query result mismatch")
        dispatched_final = workers_dispatched_for_job(cluster.coordinator.log_path, q_final["job_id"])

        zero_restarts = (
            coord_pid_before == coord_pid_after
            and bool(coord_id_before)
            and coord_id_before == coord_id_after
        )
        passed = (
            zero_restarts
            and cli_healthy_count == 4
            and cli_git_sha_consistent
            and len(dispatched_before) == 2
            and len(dispatched_after) == 4
            and w4_state_draining == "draining"
            and w4_state_restored == "healthy"
            and len(dispatched_final) == 4
        )
        return {
            "passed": passed,
            "coordinator_zero_restarts": zero_restarts,
            "scale_out_join_ms": round(scale_join_ms, 2),
            "cli_worker_list_healthy": cli_healthy_count,
            "cli_git_sha_consistent": cli_git_sha_consistent,
            "workers_dispatched_before_scale": len(dispatched_before),
            "workers_dispatched_after_scale": len(dispatched_after),
            "worker_4_state_after_drain": w4_state_draining,
            "worker_4_state_after_undrain": w4_state_restored,
            "workers_dispatched_after_undrain": len(dispatched_final),
        }
    finally:
        cluster.shutdown()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="GooseDB Triathlon Leg 3: Deployment Footprint, Cold-Start TTFQ & Day-2 Chaos Harness"
    )
    parser.add_argument("--goose-bin", default=None, help="Path to compiled goose binary")
    parser.add_argument("--workers", type=int, default=4, help="Worker count for TTFQ and Drills A/B (default: 4)")
    parser.add_argument("--concurrency", type=int, default=4, help="Concurrent queries in Drills A/B (default: 4)")
    parser.add_argument("--rows", type=int, default=2_400_000, help="Total synthetic Parquet rows across 16 files")
    parser.add_argument("--out", default=None, help="Optional path to write JSON scorecard")
    parser.add_argument("--keep-artifacts", action="store_true", help="Keep temporary workdir after run")
    args = parser.parse_args()
    if args.workers < 2:
        parser.error("--workers must be >= 2")

    goose_bin = resolve_goose_binary(args.goose_bin)
    tmp_root = pathlib.Path(tempfile.mkdtemp(prefix="goose-leg3-"))
    phase1_cluster: ClusterHandle | None = None
    try:
        dataset_dir, dataset_meta = generate_parquet_dataset(goose_bin, tmp_root / "dataset", args.rows)
        glob_uri = (dataset_dir / "part_*.parquet").as_posix()
        expected = dataset_meta["expected"]

        footprint, phase1_cluster = run_phase1_footprint_and_ttfq(
            goose_bin, tmp_root, glob_uri, expected, args.workers
        )
        drill_a = run_drill_a_graceful_sigterm(phase1_cluster, glob_uri, expected, args.concurrency)
        phase1_cluster.shutdown()
        phase1_cluster = None

        drill_b = run_drill_b_mid_query_sigkill(
            goose_bin, tmp_root, glob_uri, expected, args.workers, args.concurrency
        )
        drill_c = run_drill_c_live_scale_out_and_undrain(goose_bin, tmp_root, glob_uri, expected)

        all_passed = bool(drill_a["passed"] and drill_b["passed"] and drill_c["passed"])
        scorecard = {
            "suite": "goosedb-triathlon-leg3-ops-chaos",
            "all_passed": all_passed,
            "dataset": {
                "files": dataset_meta["files"],
                "rows": dataset_meta["rows"],
                "size_mib": dataset_meta["dataset_mib"],
            },
            "deployment_footprint": footprint,
            "chaos_drills": {
                "drill_a_graceful_sigterm_drain": drill_a,
                "drill_b_mid_query_sigkill_recovery": drill_b,
                "drill_c_live_scale_out_and_undrain": drill_c,
            },
        }

        rendered = json.dumps(scorecard, indent=2)
        if args.out:
            out_path = pathlib.Path(args.out)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(rendered + "\n", encoding="utf-8")
        print(rendered)
        return 0 if all_passed else 1
    finally:
        if phase1_cluster is not None:
            phase1_cluster.shutdown()
        if not args.keep_artifacts:
            shutil.rmtree(tmp_root, ignore_errors=True)


if __name__ == "__main__":
    raise SystemExit(main())
