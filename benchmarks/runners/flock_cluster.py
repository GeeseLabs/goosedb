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

"""Standardized Flock lifecycle orchestration for dogfooding benchmarks.

Starts real `goose serve` and `goose worker` processes with zero manual memory/thread tuning,
verifies `/healthz`, `GET /api/v1/cluster`, worker `memory_budget_bytes` (78%–82% of usable
host/cgroup RAM), P1 cross-node cold cache eviction (`drop_caches=3` + `mincore==0`), clean
`SIGTERM` teardown, and zero orphan spill files under NVMe scratch directories.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable

from benchmarks.profiles.cache import evict_and_verify_cold_by_path

DEFAULT_BUDGET_MIN_RATIO = 0.78
DEFAULT_BUDGET_MAX_RATIO = 0.82


def read_host_memory_bytes() -> int | None:
    """Return usable host/cgroup memory bytes on Linux (`min(cgroup, MemTotal)`)."""
    mem_total: int | None = None
    meminfo = Path("/proc/meminfo")
    if meminfo.is_file():
        for line in meminfo.read_text().splitlines():
            if line.startswith("MemTotal:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    mem_total = int(parts[1]) * 1024
                break

    cgroup_limit: int | None = None
    cg_v2 = Path("/sys/fs/cgroup/memory.max")
    if cg_v2.is_file():
        raw = cg_v2.read_text().strip()
        if raw.isdigit():
            val = int(raw)
            if 0 < val < (1 << 60):
                cgroup_limit = val

    if cgroup_limit is not None and mem_total is not None:
        return min(cgroup_limit, mem_total)
    return cgroup_limit or mem_total


def build_serve_command(
    goose_bin: str | Path,
    *,
    workspace: Path,
    http_addr: str = "127.0.0.1:8080",
    scratch_dir: Path = Path("/mnt/nvme/scratch"),
    token: str | None = None,
    cluster_token_file: Path | None = None,
    allow_local_paths: bool = True,
) -> list[str]:
    """Build a zero-tuning `goose serve` command (never passes `--memory-limit` or `--threads`)."""
    cmd = [
        str(goose_bin),
        "serve",
        "--http",
        http_addr,
        "--workspace",
        str(workspace),
        "--scratch-dir",
        str(scratch_dir),
        # Repeated iterations must measure execution, not cached results.
        "--result-cache-bytes",
        "0",
    ]
    if allow_local_paths:
        cmd.append("--allow-local-paths")
    if token:
        cmd.extend(["--token", token])
    else:
        cmd.append("--insecure-no-auth")
    if cluster_token_file is not None:
        cmd.extend(["--cluster-token-file", str(cluster_token_file)])
    return cmd


def build_worker_command(
    goose_bin: str | Path,
    *,
    join_url: str,
    scratch_dir: Path = Path("/mnt/nvme/scratch"),
    worker_id: str | None = None,
    cluster_token_file: Path | None = None,
) -> list[str]:
    """Build a zero-tuning `goose worker` command (never passes `--memory-limit` or `--threads`)."""
    cmd = [
        str(goose_bin),
        "worker",
        "--join",
        join_url,
        "--scratch-dir",
        str(scratch_dir),
    ]
    if worker_id:
        cmd.extend(["--id", worker_id])
    if cluster_token_file is not None:
        cmd.extend(["--cluster-token-file", str(cluster_token_file)])
    return cmd


def _http_get_text(url: str, *, token: str | None = None, timeout: float = 5.0) -> tuple[int, str]:
    headers = {"Accept": "application/json, text/plain"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(url, headers=headers, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return int(resp.status), resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        return int(exc.code), body


def fetch_cluster_snapshot(
    origin: str,
    *,
    token: str | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    """Fetch and parse `GET /api/v1/cluster` from a running Flock coordinator."""
    base = origin.rstrip("/")
    status, body = _http_get_text(f"{base}/api/v1/cluster", token=token, timeout=timeout)
    if status != 200:
        raise RuntimeError(f"GET /api/v1/cluster returned HTTP {status}: {body[:200]}")
    data = json.loads(body)
    if not isinstance(data, dict):
        raise ValueError("GET /api/v1/cluster returned non-object JSON payload")
    return data


def validate_worker_memory_budgets(
    cluster_snapshot: dict[str, Any],
    host_memory_bytes: int,
    *,
    min_ratio: float = DEFAULT_BUDGET_MIN_RATIO,
    max_ratio: float = DEFAULT_BUDGET_MAX_RATIO,
) -> dict[str, Any]:
    """Verify every healthy worker reports `memory_budget_bytes` within 78%–82% of usable RAM."""
    if host_memory_bytes <= 0:
        raise ValueError("host_memory_bytes must be positive")
    workers = [
        w
        for w in cluster_snapshot.get("workers", [])
        if str(w.get("state", "")).lower() == "healthy"
    ]
    checked: list[dict[str, Any]] = []
    violations: list[str] = []
    for w in workers:
        wid = str(w.get("worker_id", "unknown"))
        budget = w.get("memory_budget_bytes")
        if budget is None or int(budget) <= 0:
            violations.append(f"worker {wid}: missing or zero memory_budget_bytes")
            checked.append({"worker_id": wid, "memory_budget_bytes": budget, "ratio": None, "ok": False})
            continue
        ratio = float(budget) / float(host_memory_bytes)
        ok = min_ratio <= ratio <= max_ratio
        if not ok:
            violations.append(
                f"worker {wid}: memory_budget_bytes={budget} ({ratio * 100:.2f}% of {host_memory_bytes}) "
                f"outside [{min_ratio * 100:.0f}%, {max_ratio * 100:.0f}%]"
            )
        checked.append({
            "worker_id": wid,
            "memory_budget_bytes": int(budget),
            "ratio": round(ratio, 4),
            "ok": ok,
        })
    return {
        "host_memory_bytes": host_memory_bytes,
        "min_ratio": min_ratio,
        "max_ratio": max_ratio,
        "checked_workers": checked,
        "violations": violations,
        "passed": len(violations) == 0 and (len(checked) > 0 or len(workers) == 0),
    }


def wait_for_flock_ready(
    origin: str,
    *,
    expected_workers: int,
    token: str | None = None,
    timeout_s: float = 60.0,
    host_memory_bytes: int | None = None,
) -> dict[str, Any]:
    """Poll `/healthz` and `GET /api/v1/cluster` until healthy workers & slots are ready."""
    base = origin.rstrip("/")
    deadline = time.monotonic() + timeout_s
    last_err = "coordinator not reachable"

    while time.monotonic() < deadline:
        try:
            hz_status, _ = _http_get_text(f"{base}/healthz", timeout=3.0)
            if hz_status != 200:
                last_err = f"/healthz returned HTTP {hz_status}"
                time.sleep(0.5)
                continue
            cl_status, cl_body = _http_get_text(f"{base}/api/v1/cluster", token=token, timeout=5.0)
            if cl_status != 200:
                last_err = f"/api/v1/cluster returned HTTP {cl_status}"
                time.sleep(0.5)
                continue
            snap = json.loads(cl_body)
        except (OSError, ValueError) as exc:
            last_err = str(exc)
            time.sleep(0.5)
            continue

        healthy = [
            w for w in snap.get("workers", []) if str(w.get("state", "")).lower() == "healthy"
        ]
        total_slots = sum(int(w.get("slot_capacity", 0) or 0) for w in healthy)
        if len(healthy) >= expected_workers and (expected_workers == 0 or total_slots > 0):
            budget_check = None
            if expected_workers > 0 and host_memory_bytes is not None:
                budget_check = validate_worker_memory_budgets(snap, host_memory_bytes)
                if not budget_check["passed"]:
                    raise RuntimeError(
                        "Worker memory_budget_bytes outside 78%–82% contract: "
                        + "; ".join(budget_check["violations"])
                    )
            return {
                "origin": base,
                "healthy_workers": len(healthy),
                "total_slots": total_slots,
                "cluster": snap,
                "memory_budget_check": budget_check,
            }
        last_err = f"healthy_workers={len(healthy)}/{expected_workers}, total_slots={total_slots}"
        time.sleep(0.5)

    raise TimeoutError(f"Flock readiness timed out after {timeout_s}s ({last_err})")


def evict_cluster_cold_caches(
    data_files: list[Path],
    *,
    require_drop_caches: bool = True,
    remote_evict_fn: Callable[[], dict[str, int]] | None = None,
) -> dict[str, Any]:
    """Orchestrate P1 Cold-NVMe cache eviction (`sync && drop_caches=3` + `mincore==0`)."""
    if remote_evict_fn is not None:
        per_node = remote_evict_fn()
        total = sum(int(v) for v in per_node.values())
        return {"mode": "cluster_remote", "per_node_resident_bytes": per_node, "total_resident_bytes": total}
    per_file = evict_and_verify_cold_by_path(data_files, require_drop_caches=require_drop_caches)
    return {
        "mode": "local",
        "checked_files": len(per_file),
        "total_resident_bytes": sum(per_file.values()),
    }


def scan_orphan_spill_files(scratch_dirs: list[Path]) -> list[str]:
    """Return any leftover spill files across all coordinator/worker NVMe scratch directories."""
    orphans: list[str] = []
    for root in scratch_dirs:
        spill_dir = root / "spill"
        if not spill_dir.exists():
            continue
        for item in sorted(spill_dir.rglob("*")):
            if item.is_file():
                orphans.append(str(item))
    return orphans


def shutdown_and_verify_clean(
    processes: list[subprocess.Popen[Any]],
    scratch_dirs: list[Path],
    *,
    sigterm_timeout_s: float = 25.0,
) -> dict[str, Any]:
    """Send `SIGTERM` to Flock processes, verify clean exit, and check 0 orphan spill files."""
    exit_codes: list[dict[str, Any]] = []
    for proc in processes:
        if proc.poll() is None:
            proc.send_signal(signal.SIGTERM)

    deadline = time.monotonic() + sigterm_timeout_s
    for proc in processes:
        remaining = max(0.1, deadline - time.monotonic())
        clean = True
        try:
            rc = proc.wait(timeout=remaining)
            clean = rc in (0, -signal.SIGTERM, 128 + int(signal.SIGTERM))
        except subprocess.TimeoutExpired:
            proc.kill()
            rc = proc.wait(timeout=5.0)
            clean = False
        exit_codes.append({"pid": proc.pid, "returncode": rc, "clean_exit": clean})

    orphans = scan_orphan_spill_files(scratch_dirs)
    return {
        "processes": exit_codes,
        "all_clean_exit": all(item["clean_exit"] for item in exit_codes),
        "orphan_spill_files": orphans,
        "orphan_spill_count": len(orphans),
    }


class FlockClusterManager:
    """Context manager launching a local `goose serve` (+ optional `goose worker`s) with zero tuning."""

    def __init__(
        self,
        *,
        goose_bin: str | Path | None,
        workspace: Path,
        http_addr: str = "127.0.0.1:8080",
        scratch_dir: Path = Path("/mnt/nvme/scratch"),
        token: str | None = None,
        cluster_token_file: Path | None = None,
        worker_count: int = 0,
        host_memory_bytes: int | None = None,
        ready_timeout_s: float = 60.0,
    ) -> None:
        resolved_bin = str(goose_bin) if goose_bin else shutil.which("goose")
        if not resolved_bin:
            raise FileNotFoundError("goose binary not found on PATH; pass --goose-bin")
        self.goose_bin = Path(resolved_bin)
        self.workspace = workspace
        self.http_addr = http_addr
        self.origin = f"http://{http_addr}"
        self.scratch_dir = scratch_dir
        self.token = token
        self.cluster_token_file = cluster_token_file
        self.worker_count = worker_count
        self.host_memory_bytes = (
            host_memory_bytes
            if host_memory_bytes is not None
            else (read_host_memory_bytes() if worker_count > 0 else None)
        )
        self.ready_timeout_s = ready_timeout_s
        self.processes: list[subprocess.Popen[Any]] = []
        self.scratch_dirs: list[Path] = []
        self.log_files: list[Any] = []
        self.stderr_log_paths: list[Path] = []
        self.ready_info: dict[str, Any] = {}
        self.teardown_info: dict[str, Any] = {}

    def _cleanup(self) -> None:
        ordered = list(reversed(self.processes))
        if ordered:
            self.teardown_info = shutdown_and_verify_clean(ordered, self.scratch_dirs)
        for proc in self.processes:
            if proc.stderr is not None:
                proc.stderr.close()
        for fh in self.log_files:
            try:
                fh.close()
            except Exception:
                pass
        self.log_files.clear()

    def __enter__(self) -> "FlockClusterManager":
        coord_scratch = self.scratch_dir / "coord"
        coord_scratch.mkdir(parents=True, exist_ok=True)
        self.scratch_dirs.append(coord_scratch)

        cluster_key_file = self.cluster_token_file
        if cluster_key_file is None and self.token and self.worker_count > 0:
            cluster_key_file = self.scratch_dir / "cluster.token"
            cluster_key_file.write_text(f"{self.token}\n")
            os.chmod(cluster_key_file, 0o600)

        try:
            serve_cmd = build_serve_command(
                self.goose_bin,
                workspace=self.workspace,
                http_addr=self.http_addr,
                scratch_dir=coord_scratch,
                token=self.token,
                cluster_token_file=cluster_key_file,
            )
            coord_log_path = coord_scratch / "coord.stderr.log"
            coord_log = coord_log_path.open("w", encoding="utf-8")
            self.log_files.append(coord_log)
            self.stderr_log_paths.append(coord_log_path)
            coord_proc = subprocess.Popen(
                serve_cmd,
                stdout=subprocess.DEVNULL,
                stderr=coord_log,
                text=True,
            )
            self.processes.append(coord_proc)

            # Wait for coordinator `/healthz` before spawning workers.
            wait_for_flock_ready(
                self.origin,
                expected_workers=0,
                token=self.token,
                timeout_s=self.ready_timeout_s,
            )

            for idx in range(self.worker_count):
                w_scratch = self.scratch_dir / f"worker-{idx:02d}"
                w_scratch.mkdir(parents=True, exist_ok=True)
                self.scratch_dirs.append(w_scratch)
                w_cmd = build_worker_command(
                    self.goose_bin,
                    join_url=self.origin,
                    scratch_dir=w_scratch,
                    worker_id=f"bench-w{idx:02d}",
                    cluster_token_file=cluster_key_file,
                )
                w_log_path = w_scratch / f"worker-{idx:02d}.stderr.log"
                w_log = w_log_path.open("w", encoding="utf-8")
                self.log_files.append(w_log)
                self.stderr_log_paths.append(w_log_path)
                self.processes.append(
                    subprocess.Popen(
                        w_cmd,
                        stdout=subprocess.DEVNULL,
                        stderr=w_log,
                        text=True,
                    )
                )

            self.ready_info = wait_for_flock_ready(
                self.origin,
                expected_workers=self.worker_count,
                token=self.token,
                timeout_s=self.ready_timeout_s,
                host_memory_bytes=self.host_memory_bytes,
            )
            return self
        except Exception:
            self._cleanup()
            raise

    def __exit__(self, *args: object) -> None:
        self._cleanup()
