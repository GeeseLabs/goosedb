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

"""Strict zero-swap Docker cgroup v2 execution runner for survival testing."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
import http.client
import json
import os
from pathlib import Path
import shutil
import subprocess
import time
from typing import Any
import uuid


@dataclass
class RunMetrics:
    engine: str
    case: str
    status: str  # "passed", "oom_killed", "failed", "wrong_result", "timeout", "skipped"
    exit_code: int
    oom_killed: bool
    cgroup_oom_events: int
    cgroup_limit_bytes: int
    peak_rss_bytes: int
    peak_rss_ratio: float
    spill_bytes: int
    wall_secs: float
    verification: str
    sql: str
    peak_anon_bytes: int = 0
    stderr_tail: str = ""
    rows_preview: list[dict[str, Any]] | None = None
    extra: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_zero_swap_docker_cmd(
    *,
    name: str,
    image: str,
    mem_mib: int,
    cpus: float,
    mounts: list[tuple[str, str, str]],
    env: dict[str, str] | None = None,
    network: str | None = None,
    entrypoint: str = "/bin/sh",
    args: list[str] | None = None,
    detach: bool = False,
) -> list[str]:
    """Build a Docker command enforcing strict zero-swap cgroup memory limits.

    Setting ``--memory=<M>m --memory-swap=<M>m`` sets total memory+swap equal to
    memory, disabling swap completely inside the container.
    """
    if mem_mib <= 0:
        raise ValueError(f"mem_mib must be positive, got {mem_mib}")
    cmd = [
        "docker",
        "run",
        "--name",
        name,
        f"--memory={mem_mib}m",
        f"--memory-swap={mem_mib}m",
        f"--cpus={cpus}",
    ]
    if hasattr(os, "getuid") and hasattr(os, "getgid"):
        cmd.extend(["--user", f"{os.getuid()}:{os.getgid()}"])
    if detach:
        cmd.append("-d")
    if network:
        cmd.extend(["--network", network])
    for host_path, container_path, mode in mounts:
        cmd.extend(["-v", f"{host_path}:{container_path}:{mode}"])
    if env:
        for k, v in sorted(env.items()):
            cmd.extend(["-e", f"{k}={v}"])
    cmd.extend(["--entrypoint", entrypoint, image])
    if args:
        cmd.extend(args)
    return cmd


def _dir_size_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for root, _, files in os.walk(path):
        for fname in files:
            try:
                total += (Path(root) / fname).stat().st_size
            except OSError:
                pass
    return total


def _inspect_oom_killed(container_name: str) -> bool:
    res = subprocess.run(
        ["docker", "inspect", "--format", "{{.State.OOMKilled}}", container_name],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode == 0 and res.stdout.strip().lower() == "true"


def _rm_container(container_name: str) -> None:
    subprocess.run(
        ["docker", "rm", "-f", container_name],
        capture_output=True,
        text=True,
        check=False,
    )


def _read_cgroup_sidecar(path: Path) -> tuple[int, int, int, int]:
    """Return ``(peak_bytes, peak_anon_bytes, oom_kill_events, peak_spill_bytes)``."""
    if not path.is_file():
        return 0, 0, 0, 0
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        return (
            int(data.get("peak_bytes", 0)),
            int(data.get("peak_anon_bytes", 0)),
            int(data.get("oom_kill", 0)),
            int(data.get("peak_spill_bytes", 0)),
        )
    except Exception:
        return 0, 0, 0, 0


# Shell wrapper that runs a command, polls peak spill disk bytes and cgroup anon RSS
# alongside execution, and records cgroup v2 memory.peak + memory.events before exiting.
_CGROUP_WRAPPER_SH = r"""
set -u
METRICS_FILE="$1"
SPILL_DIR="$2"
shift 2

mkdir -p "$SPILL_DIR"
PEAK_SPILL=0
PEAK_ANON=0
"$@" &
CHILD_PID=$!

while kill -0 "$CHILD_PID" 2>/dev/null; do
    CUR_SPILL=$(du -sb "$SPILL_DIR" 2>/dev/null | awk '{print $1}')
    if [ -n "${CUR_SPILL:-}" ] && [ "$CUR_SPILL" -gt "$PEAK_SPILL" ] 2>/dev/null; then
        PEAK_SPILL=$CUR_SPILL
    fi
    if [ -r /sys/fs/cgroup/memory.stat ]; then
        CUR_ANON=$(awk '$1 == "anon" {print $2}' /sys/fs/cgroup/memory.stat 2>/dev/null || echo 0)
        if [ -n "${CUR_ANON:-}" ] && [ "$CUR_ANON" -gt "$PEAK_ANON" ] 2>/dev/null; then
            PEAK_ANON=$CUR_ANON
        fi
    fi
    sleep 0.1
done

wait "$CHILD_PID"
RC=$?

CUR_SPILL=$(du -sb "$SPILL_DIR" 2>/dev/null | awk '{print $1}')
if [ -n "${CUR_SPILL:-}" ] && [ "$CUR_SPILL" -gt "$PEAK_SPILL" ] 2>/dev/null; then
    PEAK_SPILL=$CUR_SPILL
fi

PEAK_BYTES=0
if [ -r /sys/fs/cgroup/memory.peak ]; then
    PEAK_BYTES=$(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo 0)
elif [ -r /sys/fs/cgroup/memory/memory.max_usage_in_bytes ]; then
    PEAK_BYTES=$(cat /sys/fs/cgroup/memory/memory.max_usage_in_bytes 2>/dev/null || echo 0)
fi

OOM_KILL=0
if [ -r /sys/fs/cgroup/memory.events ]; then
    OOM_KILL=$(awk '$1 == "oom_kill" {print $2}' /sys/fs/cgroup/memory.events 2>/dev/null || echo 0)
fi

printf '{"peak_bytes": %s, "peak_anon_bytes": %s, "oom_kill": %s, "peak_spill_bytes": %s, "rc": %s}\n' \
    "${PEAK_BYTES:-0}" "${PEAK_ANON:-0}" "${OOM_KILL:-0}" "${PEAK_SPILL:-0}" "$RC" > "$METRICS_FILE"
exit "$RC"
""".strip()


def _parse_json_rows(stdout: str) -> list[dict[str, Any]]:
    text = stdout.strip()
    if not text:
        return []
    parsed = json.loads(text)
    if isinstance(parsed, list):
        return parsed
    if isinstance(parsed, dict) and isinstance(parsed.get("rows"), list):
        raw_rows = parsed["rows"]
        if not raw_rows or isinstance(raw_rows[0], dict):
            return raw_rows
        col_defs = parsed.get("columns") or parsed.get("schema") or []
        col_names = [c["name"] if isinstance(c, dict) else str(c) for c in col_defs]
        if len(col_names) == len(raw_rows[0]):
            return [dict(zip(col_names, row)) for row in raw_rows]
    raise ValueError(f"Unexpected JSON query output shape: {type(parsed).__name__}")


def _normalize_row(row: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k, v in row.items():
        if isinstance(v, str) and v.lstrip("-").isdigit() and k != "grp_key" and k != "bucket":
            out[k] = int(v)
        else:
            out[k] = v
    return out


def run_single_node_case(
    *,
    engine: str,
    case: str,
    sql: str,
    data_dir: Path,
    scratch_root: Path,
    mem_mib: int,
    cpus: int,
    timeout_secs: int,
    goose_bin: Path | None = None,
    goose_image: str = "ubuntu:24.04",
    duckdb_image: str = "python:3.12-slim",
    duckdb_bin: Path | None = None,
    duckdb_wheel_dir: Path | None = None,
) -> tuple[RunMetrics, list[dict[str, Any]]]:
    """Execute one SQL case in a strict zero-swap Docker cgroup container."""
    if engine not in ("goose", "duckdb"):
        raise ValueError(f"Unsupported engine: {engine}")
    if engine == "goose" and goose_bin is None:
        raise ValueError("goose_bin is required for engine='goose'")

    run_id = uuid.uuid4().hex[:10]
    container_name = f"goose-tri-{engine}-{case[:12]}-{run_id}"
    case_scratch = scratch_root / f"{engine}_{case}_{run_id}"
    spill_dir = case_scratch / "spill"
    limit_bytes = mem_mib * 1024 * 1024
    duck_mem_mib = max(32, int(mem_mib * 0.8))

    try:
        case_scratch.mkdir(parents=True, exist_ok=True)
        spill_dir.mkdir(parents=True, exist_ok=True)
        wrapper_path = case_scratch / "wrap.sh"
        wrapper_path.write_text(_CGROUP_WRAPPER_SH + "\n", encoding="utf-8")
        wrapper_path.chmod(0o755)
        sql_path = case_scratch / "query.sql"
        sql_path.write_text(sql + "\n", encoding="utf-8")
        metrics_host_path = case_scratch / "metrics.json"

        mounts: list[tuple[str, str, str]] = [
            (str(data_dir.resolve()), "/data", "ro"),
            (str(case_scratch.resolve()), "/scratch", "rw"),
        ]
        if Path("/etc/ssl/certs").is_dir():
            mounts.append(("/etc/ssl/certs", "/etc/ssl/certs", "ro"))
        env: dict[str, str] = {"HOME": "/scratch"}

        if engine == "goose":
            assert goose_bin is not None
            mounts.append((str(goose_bin.resolve()), "/usr/local/bin/goose", "ro"))
            image = goose_image
            args = [
                "/scratch/wrap.sh",
                "/scratch/metrics.json",
                "/scratch/spill",
                "/usr/local/bin/goose",
                "--no-config",
                "--no-workspace",
                "--format",
                "json",
                "--threads",
                str(cpus),
                "--scratch-dir",
                "/scratch/spill",
                "-f",
                "/scratch/query.sql",
            ]
        else:
            if duckdb_bin is not None:
                mounts.append((str(duckdb_bin.resolve()), "/usr/local/bin/duckdb", "ro"))
                image = goose_image
                duck_sql = (
                    f"SET threads={cpus};\n"
                    f"SET temp_directory='/scratch/spill';\n"
                    f"SET memory_limit='{duck_mem_mib}MiB';\n"
                    f"{sql};\n"
                )
                sql_path.write_text(duck_sql, encoding="utf-8")
                duck_sh = case_scratch / "run_duck.sh"
                duck_sh.write_text(
                    "#!/bin/sh\nexec /usr/local/bin/duckdb -bail -json :memory: < /scratch/query.sql\n",
                    encoding="utf-8",
                )
                duck_sh.chmod(0o755)
                args = [
                    "/scratch/wrap.sh",
                    "/scratch/metrics.json",
                    "/scratch/spill",
                    "/scratch/run_duck.sh",
                ]
            else:
                # Run via Python duckdb module mounted from host site-packages or preinstalled image.
                runner_py = case_scratch / "run_duckdb.py"
                runner_py.write_text(
                    "import json, sys, duckdb\n"
                    f"con = duckdb.connect(':memory:', config={{'threads': {cpus}, 'temp_directory': '/scratch/spill', 'memory_limit': '{duck_mem_mib}MiB'}})\n"
                    "sql = open('/scratch/query.sql', encoding='utf-8').read()\n"
                    "cur = con.execute(sql)\n"
                    "cols = [d[0] for d in cur.description]\n"
                    "rows = [dict(zip(cols, r)) for r in cur.fetchall()]\n"
                    "print(json.dumps(rows))\n",
                    encoding="utf-8",
                )
                if duckdb_wheel_dir is not None:
                    mounts.append((str(duckdb_wheel_dir.resolve()), "/pydeps", "ro"))
                    env["PYTHONPATH"] = "/pydeps"
                image = duckdb_image
                args = [
                    "/scratch/wrap.sh",
                    "/scratch/metrics.json",
                    "/scratch/spill",
                    "python3",
                    "/scratch/run_duckdb.py",
                ]

        cmd = build_zero_swap_docker_cmd(
            name=container_name,
            image=image,
            mem_mib=mem_mib,
            cpus=cpus,
            mounts=mounts,
            env=env,
            args=args,
        )

        t0 = time.monotonic()
        timed_out = False
        stdout = ""
        stderr = ""
        rc = -1
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout_secs,
                check=False,
            )
            rc = proc.returncode
            stdout = proc.stdout
            stderr = proc.stderr
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            stdout = (exc.stdout or b"").decode("utf-8", errors="replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
            stderr = (exc.stderr or b"").decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            subprocess.run(["docker", "kill", container_name], capture_output=True, check=False)
        finally:
            wall_secs = time.monotonic() - t0
            oom_killed = _inspect_oom_killed(container_name)
            _rm_container(container_name)

        peak_bytes, peak_anon_bytes, cgroup_oom_events, peak_spill = _read_cgroup_sidecar(metrics_host_path)
        peak_spill = max(peak_spill, _dir_size_bytes(spill_dir))
    finally:
        shutil.rmtree(case_scratch, ignore_errors=True)

    # If the kernel OOM-killed the container before wrap.sh could write metrics.json,
    # peak usage reached the cgroup ceiling.
    if oom_killed or rc == 137 or cgroup_oom_events > 0:
        oom_killed = True
        if peak_bytes == 0:
            peak_bytes = limit_bytes

    rows: list[dict[str, Any]] = []
    if timed_out:
        status = "timeout"
        verification = f"timed out after {timeout_secs}s"
    elif oom_killed:
        status = "oom_killed"
        verification = f"OOMKilled by zero-swap cgroup (rc={rc}, oom_events={cgroup_oom_events})"
    elif rc != 0:
        status = "failed"
        verification = f"non-zero exit code {rc}"
    else:
        try:
            rows = [_normalize_row(r) for r in _parse_json_rows(stdout)]
            status = "passed"
            verification = "parsed output"
        except Exception as exc:
            status = "failed"
            verification = f"failed to parse JSON output: {exc}"

    stderr_lines = stderr.strip().splitlines()
    stderr_tail = "\n".join(stderr_lines[-20:])

    metrics = RunMetrics(
        engine=engine,
        case=case,
        status=status,
        exit_code=rc,
        oom_killed=oom_killed,
        cgroup_oom_events=cgroup_oom_events,
        cgroup_limit_bytes=limit_bytes,
        peak_rss_bytes=peak_bytes,
        peak_rss_ratio=round(peak_bytes / limit_bytes, 4) if limit_bytes else 0.0,
        peak_anon_bytes=peak_anon_bytes,
        spill_bytes=peak_spill,
        wall_secs=round(wall_secs, 3),
        verification=verification,
        sql=sql,
        stderr_tail=stderr_tail,
        rows_preview=rows[:5],
    )
    return metrics, rows


def _http_json(
    host: str,
    port: int,
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 10.0,
) -> tuple[int, Any]:
    conn = http.client.HTTPConnection(host, port, timeout=timeout)
    headers = {"Accept": "application/json"}
    body = None
    if payload is not None:
        body = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    try:
        conn.request(method, path, body=body, headers=headers)
        resp = conn.getresponse()
        raw = resp.read()
        try:
            data = json.loads(raw) if raw else None
        except Exception:
            data = raw.decode("utf-8", errors="replace")
        return resp.status, data
    finally:
        conn.close()


def _container_cgroup_peak(container_name: str) -> tuple[int, int]:
    res = subprocess.run(
        [
            "docker",
            "exec",
            container_name,
            "/bin/sh",
            "-c",
            "echo $(cat /sys/fs/cgroup/memory.peak 2>/dev/null || echo 0) "
            "$(awk '$1==\"oom_kill\"{print $2}' /sys/fs/cgroup/memory.events 2>/dev/null || echo 0)",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    if res.returncode != 0:
        return 0, 0
    parts = res.stdout.strip().split()
    try:
        return int(parts[0]), int(parts[1]) if len(parts) > 1 else 0
    except Exception:
        return 0, 0


def _container_ip(container_name: str, network: str) -> str:
    res = subprocess.run(
        [
            "docker",
            "inspect",
            "--format",
            f"{{{{(index .NetworkSettings.Networks \"{network}\").IPAddress}}}}",
            container_name,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return res.stdout.strip()


def run_distributed_sigkill_case(
    *,
    case: str,
    sql: str,
    data_dir: Path,
    scratch_root: Path,
    mem_mib: int,
    worker_cpus: int,
    num_workers: int,
    timeout_secs: int,
    goose_bin: Path,
    goose_image: str = "ubuntu:24.04",
) -> tuple[RunMetrics, list[dict[str, Any]]]:
    """Run a 4-worker zero-swap Flock, SIGKILL worker-1 mid-query, verify recovery."""
    run_id = uuid.uuid4().hex[:8]
    network = f"goose-tri-net-{run_id}"
    case_scratch = scratch_root / f"dist_{run_id}"
    coord_scratch = case_scratch / "coord"
    cluster_token_path = case_scratch / "cluster.token"
    worker_scratches = [case_scratch / f"w{i}" for i in range(1, num_workers + 1)]

    coord_name = f"goose-tri-coord-{run_id}"
    worker_names = [f"goose-tri-w{i}-{run_id}" for i in range(1, num_workers + 1)]
    all_containers = [coord_name, *worker_names]
    limit_bytes = mem_mib * 1024 * 1024
    victim = worker_names[0]

    t0 = time.monotonic()
    killed_mid_query = False
    kill_elapsed = 0.0
    rows: list[dict[str, Any]] = []
    status = "failed"
    verification = ""
    stderr_tail = ""
    per_node_peak: dict[str, int] = {}
    any_oom = False
    total_oom_events = 0
    rc = 1

    try:
        coord_scratch.mkdir(parents=True, exist_ok=True)
        cluster_token_path.write_text(uuid.uuid4().hex + uuid.uuid4().hex + "\n", encoding="ascii")
        cluster_token_path.chmod(0o600)
        for ws in worker_scratches:
            ws.mkdir(parents=True, exist_ok=True)
        subprocess.run(["docker", "network", "create", network], capture_output=True, check=True)
        ssl_mounts = [("/etc/ssl/certs", "/etc/ssl/certs", "ro")] if Path("/etc/ssl/certs").is_dir() else []
        # 1. Start coordinator container (strict zero-swap).
        coord_cmd = build_zero_swap_docker_cmd(
            name=coord_name,
            image=goose_image,
            mem_mib=mem_mib,
            cpus=max(2, worker_cpus),
            network=network,
            detach=True,
            mounts=[
                (str(data_dir.resolve()), "/data", "ro"),
                (str(coord_scratch.resolve()), "/scratch", "rw"),
                (str(cluster_token_path.resolve()), "/cluster.token", "ro"),
                (str(goose_bin.resolve()), "/usr/local/bin/goose", "ro"),
                *ssl_mounts,
            ],
            env={"HOME": "/scratch"},
            entrypoint="/usr/local/bin/goose",
            args=[
                "serve",
                "--no-config",
                "--http",
                "0.0.0.0:8080",
                "--insecure-no-auth",
                "--cluster-token-file",
                "/cluster.token",
                "--allow-local-paths",
                "--threads",
                str(worker_cpus),
                "--scratch-dir",
                "/scratch",
                "--scale-out-threshold",
                "1MiB",
                "--max-local-scan",
                "1MiB",
                "--shuffle-mode",
                "direct_tcp",
            ],
        )
        subprocess.run(coord_cmd, capture_output=True, text=True, check=True)
        coord_ip = _container_ip(coord_name, network)

        # Wait for coordinator /healthz.
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline:
            try:
                code, _ = _http_json(coord_ip, 8080, "GET", "/healthz", timeout=2.0)
                if code == 200:
                    break
            except OSError:
                time.sleep(0.2)
        else:
            raise RuntimeError("Coordinator failed to become healthy within 20s")

        # 2. Start N zero-swap worker containers.
        for idx, (wname, wscratch) in enumerate(zip(worker_names, worker_scratches), start=1):
            wcmd = build_zero_swap_docker_cmd(
                name=wname,
                image=goose_image,
                mem_mib=mem_mib,
                cpus=worker_cpus,
                network=network,
                detach=True,
                mounts=[
                    (str(data_dir.resolve()), "/data", "ro"),
                    (str(wscratch.resolve()), "/scratch", "rw"),
                    (str(cluster_token_path.resolve()), "/cluster.token", "ro"),
                    (str(goose_bin.resolve()), "/usr/local/bin/goose", "ro"),
                    *ssl_mounts,
                ],
                env={"HOME": "/scratch"},
                entrypoint="/usr/local/bin/goose",
                args=[
                    "worker",
                    "--no-config",
                    "--cluster-token-file",
                    "/cluster.token",
                    "--allow-local-paths",
                    "--join",
                    f"http://{coord_ip}:8080",
                    "--id",
                    f"worker-{idx}",
                    "--threads",
                    str(worker_cpus),
                    "--scratch-dir",
                    "/scratch",
                ],
            )
            subprocess.run(wcmd, capture_output=True, text=True, check=True)

        # Wait until all N workers are registered and healthy.
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            code, snap = _http_json(coord_ip, 8080, "GET", "/api/v1/cluster", timeout=2.0)
            if code == 200 and isinstance(snap, dict):
                healthy = snap.get("metrics", {}).get("healthy_workers", 0)
                if healthy >= num_workers:
                    break
            time.sleep(0.25)
        else:
            wlog = subprocess.run(
                ["docker", "logs", "--tail", "20", victim],
                capture_output=True,
                text=True,
                check=False,
            )
            raise RuntimeError(
                f"Expected {num_workers} healthy workers, timed out. "
                f"worker-1 logs: {(wlog.stderr or wlog.stdout).strip()}"
            )

        # 3. Submit skewed distributed query asynchronously via Jobs API.
        t0 = time.monotonic()
        code, job = _http_json(
            coord_ip,
            8080,
            "POST",
            "/api/v1/jobs",
            payload={"sql": sql, "wait_ms": 0},
            timeout=10.0,
        )
        if code not in (200, 202) or not isinstance(job, dict) or "job_id" not in job:
            raise RuntimeError(f"Job submit failed: HTTP {code} {job!r}")
        job_id = job["job_id"]

        # 4. Poll job until RUNNING, then SIGKILL worker-1 mid-flight!
        poll_deadline = t0 + timeout_secs
        terminal_job: dict[str, Any] = job
        while time.monotonic() < poll_deadline:
            code, cur = _http_json(
                coord_ip, 8080, "GET", f"/api/v1/jobs/{job_id}?wait_ms=250", timeout=5.0
            )
            if code != 200 or not isinstance(cur, dict):
                raise RuntimeError(f"Job poll failed: HTTP {code} {cur!r}")
            terminal_job = cur
            state = cur.get("state")
            if not killed_mid_query and state == "RUNNING":
                # Give worker-1 a brief moment to engage in active scan/shuffle before SIGKILL.
                progress = cur.get("progress") or {}
                elapsed_so_far = time.monotonic() - t0
                if progress.get("bytes_scanned", 0) > 0 or elapsed_so_far >= 0.4:
                    subprocess.run(
                        ["docker", "kill", "--signal=SIGKILL", victim],
                        capture_output=True,
                        check=False,
                    )
                    killed_mid_query = True
                    kill_elapsed = round(time.monotonic() - t0, 3)
            if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
                break
            time.sleep(0.1)

        state = terminal_job.get("state")
        if state == "SUCCEEDED":
            # Read result JSON via coordinator /api/v1/jobs/{id} or preview rows.
            # Notice Jobs API keeps inline preview or Arrow results; fetch via goose CLI JSON
            # or read terminal_job["rows"] if present.
            preview_rows = terminal_job.get("rows")
            if isinstance(preview_rows, list) and preview_rows:
                cols = [c["name"] for c in terminal_job.get("schema", [])]
                if cols and isinstance(preview_rows[0], list):
                    rows = [_normalize_row(dict(zip(cols, r))) for r in preview_rows]
                elif isinstance(preview_rows[0], dict):
                    rows = [_normalize_row(r) for r in preview_rows]
            else:
                # Fallback: query retained result via /api/v1/jobs/{id}/results?format=json or goose job result
                p = subprocess.run(
                    [
                        str(goose_bin),
                        "--no-config",
                        "--connect",
                        f"http://{coord_ip}:8080",
                        "job",
                        "result",
                        job_id,
                        "--limit",
                        "100",
                        "--format",
                        "json",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
                if p.returncode == 0 and p.stdout.strip():
                    rows = [_normalize_row(r) for r in _parse_json_rows(p.stdout)]
            rc = 0
            status = "passed" if killed_mid_query else "failed"
            verification = (
                f"recovered after SIGKILL of {victim} at t={kill_elapsed}s"
                if killed_mid_query
                else "query finished before mid-query SIGKILL could be injected (increase --scale)"
            )
        elif state in ("FAILED", "CANCELLED"):
            rc = 1
            status = "failed"
            verification = f"job ended in {state}: {terminal_job.get('error') or terminal_job}"
        else:
            rc = 124
            status = "timeout"
            verification = f"distributed job timed out after {timeout_secs}s (last state={state})"

        # 5. Collect peak memory and OOM status from coordinator and surviving workers.
        for cname in all_containers:
            if cname == victim and killed_mid_query:
                continue
            peak, oom_ev = _container_cgroup_peak(cname)
            per_node_peak[cname] = peak
            total_oom_events += oom_ev
            if _inspect_oom_killed(cname) or oom_ev > 0:
                any_oom = True

        # Capture coordinator log tail on failure for diagnostics.
        if status != "passed":
            logs = subprocess.run(
                ["docker", "logs", "--tail", "30", coord_name],
                capture_output=True,
                text=True,
                check=False,
            )
            stderr_tail = (logs.stderr or logs.stdout).strip()
    except Exception as exc:
        status = "failed"
        verification = f"harness error: {exc}"
        logs = subprocess.run(
            ["docker", "logs", "--tail", "30", coord_name],
            capture_output=True,
            text=True,
            check=False,
        )
        stderr_tail = (logs.stderr or logs.stdout).strip()
    finally:
        wall_secs = time.monotonic() - t0
        spill_bytes = _dir_size_bytes(case_scratch)
        for cname in all_containers:
            if cname != victim and _inspect_oom_killed(cname):
                any_oom = True
            _rm_container(cname)
        subprocess.run(["docker", "network", "rm", network], capture_output=True, check=False)
        shutil.rmtree(case_scratch, ignore_errors=True)

    if any_oom:
        status = "oom_killed"
        verification = f"OOMKilled on surviving node(s); {verification}"
    max_peak = max(per_node_peak.values(), default=0)

    metrics = RunMetrics(
        engine="goose_flock_4w",
        case=case,
        status=status,
        exit_code=rc,
        oom_killed=any_oom,
        cgroup_oom_events=total_oom_events,
        cgroup_limit_bytes=limit_bytes,
        peak_rss_bytes=max_peak,
        peak_rss_ratio=round(max_peak / limit_bytes, 4) if limit_bytes else 0.0,
        spill_bytes=spill_bytes,
        wall_secs=round(wall_secs, 3),
        verification=verification,
        sql=sql,
        stderr_tail=stderr_tail,
        rows_preview=rows[:5],
        extra={
            "num_workers": num_workers,
            "victim_killed": killed_mid_query,
            "kill_elapsed_secs": kill_elapsed,
            "per_node_peak_bytes": per_node_peak,
        },
    )
    return metrics, rows


def run_concurrent_multi_query_case(
    *,
    engine: str,
    case: str,
    queries: list[tuple[str, str, str]],
    data_dir: Path,
    scratch_root: Path,
    mem_mib: int,
    cpus: int,
    timeout_secs: int,
    goose_bin: Path | None = None,
    goose_image: str = "ubuntu:24.04",
    duckdb_image: str = "python:3.12-slim",
    duckdb_bin: Path | None = None,
    duckdb_wheel_dir: Path | None = None,
) -> tuple[RunMetrics, dict[str, list[dict[str, Any]]]]:
    """Run 4 independent varlen HashAgg/HashJoin queries concurrently in one zero-swap cgroup.

    Verifies that concurrent multi-query memory contention spills cleanly without OOMKill,
    livelock, or wrong results.
    """
    if engine not in ("goose", "duckdb"):
        raise ValueError(f"Unsupported engine: {engine}")
    if engine == "goose" and goose_bin is None:
        raise ValueError("goose_bin is required for engine='goose'")

    run_id = uuid.uuid4().hex[:8]
    limit_bytes = mem_mib * 1024 * 1024
    case_scratch = scratch_root / f"conc_{engine}_{run_id}"
    spill_dir = case_scratch / "spill"
    combined_sql = "\n\n".join(f"-- [{qid}]\n{sql}" for qid, _, sql in queries)

    if engine == "goose":
        assert goose_bin is not None
        network = f"goose-tri-conc-{run_id}"
        cname = f"goose-tri-serve-{run_id}"
        t0 = time.monotonic()
        per_query_rows: dict[str, list[dict[str, Any]]] = {}
        per_query_status: dict[str, dict[str, Any]] = {}
        peak_bytes = 0
        peak_spill = 0
        oom_events = 0
        oom_killed = False
        timed_out = False
        rc = 0
        status = "failed"
        verification = ""
        stderr_tail = ""
        stop_poll = False

        try:
            case_scratch.mkdir(parents=True, exist_ok=True)
            spill_dir.mkdir(parents=True, exist_ok=True)
            subprocess.run(["docker", "network", "create", network], capture_output=True, check=True)
            serve_cmd = build_zero_swap_docker_cmd(
                name=cname,
                image=goose_image,
                mem_mib=mem_mib,
                cpus=cpus,
                network=network,
                detach=True,
                mounts=[
                    (str(data_dir.resolve()), "/data", "ro"),
                    (str(case_scratch.resolve()), "/scratch", "rw"),
                    (str(goose_bin.resolve()), "/usr/local/bin/goose", "ro"),
                ],
                env={"HOME": "/scratch"},
                entrypoint="/usr/local/bin/goose",
                args=[
                    "serve",
                    "--no-config",
                    "--http",
                    "0.0.0.0:8080",
                    "--insecure-no-auth",
                    "--allow-local-paths",
                    "--threads",
                    str(cpus),
                    "--scratch-dir",
                    "/scratch/spill",
                ],
            )
            subprocess.run(serve_cmd, capture_output=True, text=True, check=True)
            ip = _container_ip(cname, network)

            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                try:
                    code, _ = _http_json(ip, 8080, "GET", "/healthz", timeout=2.0)
                    if code == 200:
                        break
                except OSError:
                    time.sleep(0.15)
            else:
                raise RuntimeError("goose serve failed to become healthy within 20s")

            def _poll_spill() -> None:
                nonlocal peak_spill
                while not stop_poll:
                    cur = _dir_size_bytes(spill_dir)
                    if cur > peak_spill:
                        peak_spill = cur
                    time.sleep(0.1)

            def _run_one(item: tuple[str, str, str]) -> tuple[str, str, list[dict[str, Any]], float, str | None]:
                qid, _verify_kind, qsql = item
                qt0 = time.monotonic()
                try:
                    code, job = _http_json(
                        ip,
                        8080,
                        "POST",
                        "/api/v1/jobs",
                        payload={"sql": qsql, "wait_ms": 0},
                        timeout=15.0,
                    )
                    if code not in (200, 202) or not isinstance(job, dict) or "job_id" not in job:
                        return qid, "failed", [], round(time.monotonic() - qt0, 3), f"submit HTTP {code}: {job!r}"
                    job_id = job["job_id"]
                    q_deadline = qt0 + timeout_secs
                    cur = job
                    while time.monotonic() < q_deadline:
                        code, cur = _http_json(
                            ip,
                            8080,
                            "GET",
                            f"/api/v1/jobs/{job_id}?wait_ms=250",
                            timeout=10.0,
                        )
                        if code != 200 or not isinstance(cur, dict):
                            return qid, "failed", [], round(time.monotonic() - qt0, 3), f"poll HTTP {code}: {cur!r}"
                        st = cur.get("state")
                        if st in ("SUCCEEDED", "FAILED", "CANCELLED"):
                            break
                        time.sleep(0.1)
                    st = cur.get("state")
                    if st == "SUCCEEDED":
                        rows_out: list[dict[str, Any]] = []
                        preview = cur.get("rows")
                        if isinstance(preview, list) and preview:
                            cols = [c["name"] for c in cur.get("schema", [])]
                            if cols and isinstance(preview[0], list):
                                rows_out = [_normalize_row(dict(zip(cols, r))) for r in preview]
                            elif isinstance(preview[0], dict):
                                rows_out = [_normalize_row(r) for r in preview]
                        else:
                            p = subprocess.run(
                                [
                                    str(goose_bin),
                                    "--no-config",
                                    "--connect",
                                    f"http://{ip}:8080",
                                    "job",
                                    "result",
                                    job_id,
                                    "--limit",
                                    "100",
                                    "--format",
                                    "json",
                                ],
                                capture_output=True,
                                text=True,
                                timeout=15,
                                check=False,
                            )
                            if p.returncode == 0 and p.stdout.strip():
                                rows_out = [_normalize_row(r) for r in _parse_json_rows(p.stdout)]
                        return qid, "passed", rows_out, round(time.monotonic() - qt0, 3), None
                    if st in ("FAILED", "CANCELLED"):
                        return qid, "failed", [], round(time.monotonic() - qt0, 3), f"{st}: {cur.get('error') or cur}"
                    return qid, "timeout", [], round(time.monotonic() - qt0, 3), f"timed out after {timeout_secs}s (state={st})"
                except Exception as exc:
                    return qid, "failed", [], round(time.monotonic() - qt0, 3), str(exc)

            t0 = time.monotonic()
            with ThreadPoolExecutor(max_workers=len(queries) + 1) as pool:
                poll_fut = pool.submit(_poll_spill)
                futs = [pool.submit(_run_one, item) for item in queries]
                for fut in futs:
                    qid, qst, qrows, qwall, qerr = fut.result()
                    per_query_rows[qid] = qrows
                    per_query_status[qid] = {"status": qst, "wall_secs": qwall, "error": qerr}
                stop_poll = True
                poll_fut.result()

            peak_bytes, oom_events = _container_cgroup_peak(cname)
            oom_killed = _inspect_oom_killed(cname) or oom_events > 0
            timed_out = any(v["status"] == "timeout" for v in per_query_status.values())
            failed_qs = [f"{k}({v['status']}: {v['error']})" for k, v in per_query_status.items() if v["status"] != "passed"]
            if oom_killed:
                status = "oom_killed"
                rc = 137
                if peak_bytes == 0:
                    peak_bytes = limit_bytes
                verification = f"OOMKilled under {len(queries)} concurrent queries: {', '.join(failed_qs)}"
            elif timed_out:
                status = "timeout"
                rc = 124
                verification = f"livelock/timeout under {len(queries)} concurrent queries: {', '.join(failed_qs)}"
            elif failed_qs:
                status = "failed"
                rc = 1
                verification = f"concurrent query failures: {', '.join(failed_qs)}"
            else:
                status = "passed"
                rc = 0
                verification = f"{len(queries)}/{len(queries)} concurrent queries succeeded"

            if status != "passed":
                logs = subprocess.run(["docker", "logs", "--tail", "30", cname], capture_output=True, text=True, check=False)
                stderr_tail = (logs.stderr or logs.stdout).strip()
        except Exception as exc:
            status = "failed"
            rc = 1
            verification = f"harness error: {exc}"
            logs = subprocess.run(["docker", "logs", "--tail", "30", cname], capture_output=True, text=True, check=False)
            stderr_tail = (logs.stderr or logs.stdout).strip()
        finally:
            stop_poll = True
            wall_secs = time.monotonic() - t0
            if _inspect_oom_killed(cname):
                oom_killed = True
            _rm_container(cname)
            subprocess.run(["docker", "network", "rm", network], capture_output=True, check=False)
            shutil.rmtree(case_scratch, ignore_errors=True)

        metrics = RunMetrics(
            engine="goose",
            case=case,
            status=status,
            exit_code=rc,
            oom_killed=oom_killed,
            cgroup_oom_events=oom_events,
            cgroup_limit_bytes=limit_bytes,
            peak_rss_bytes=peak_bytes,
            peak_rss_ratio=round(peak_bytes / limit_bytes, 4) if limit_bytes else 0.0,
            spill_bytes=peak_spill,
            wall_secs=round(wall_secs, 3),
            verification=verification,
            sql=combined_sql,
            stderr_tail=stderr_tail,
            extra={"per_query": per_query_status},
        )
        return metrics, per_query_rows

    # engine == "duckdb"
    cname = f"goose-tri-duck-conc-{run_id}"
    shared_mem_mib = max(32, int(mem_mib * 0.8))
    use_shared_python = duckdb_wheel_dir is not None or duckdb_bin is None
    duck_mode = "shared_pool_python" if use_shared_python else "split_cli_processes"

    per_query_rows = {}
    per_query_status = {}
    stderr_parts: list[str] = []
    peak_bytes = 0
    peak_anon_bytes = 0
    oom_events = 0
    peak_spill = 0
    wall_secs = 0.0
    timed_out = False
    oom_killed = False
    rc = -1
    stderr = ""

    try:
        case_scratch.mkdir(parents=True, exist_ok=True)
        spill_dir.mkdir(parents=True, exist_ok=True)
        wrapper_path = case_scratch / "wrap.sh"
        wrapper_path.write_text(_CGROUP_WRAPPER_SH + "\n", encoding="utf-8")
        wrapper_path.chmod(0o755)
        metrics_host_path = case_scratch / "metrics.json"

        mounts = [
            (str(data_dir.resolve()), "/data", "ro"),
            (str(case_scratch.resolve()), "/scratch", "rw"),
        ]
        env = {"HOME": "/scratch"}

        if use_shared_python:
            # Single-process DuckDB with N concurrent cursor connections sharing one
            # 80%-of-container MiB memory pool (apples-to-apples with single-process goose serve).
            queries_spec = [{"qid": qid, "sql": qsql} for qid, _, qsql in queries]
            (case_scratch / "queries.json").write_text(
                json.dumps(queries_spec), encoding="utf-8"
            )
            runner_py = case_scratch / "run_conc_duckdb.py"
            runner_py.write_text(
                "import concurrent.futures, json, pathlib, time, duckdb\n"
                "specs = json.loads(pathlib.Path('/scratch/queries.json').read_text(encoding='utf-8'))\n"
                f"con = duckdb.connect(':memory:', config={{'threads': {cpus}, 'temp_directory': '/scratch/spill', 'memory_limit': '{shared_mem_mib}MiB'}})\n"
                "def run_one(spec):\n"
                "    qid = spec['qid']\n"
                "    t0 = time.monotonic()\n"
                "    cur = con.cursor()\n"
                "    try:\n"
                "        res = cur.execute(spec['sql'])\n"
                "        cols = [d[0] for d in res.description]\n"
                "        rows = [dict(zip(cols, r)) for r in res.fetchall()]\n"
                "        pathlib.Path(f'/scratch/out_{qid}.json').write_text(json.dumps(rows), encoding='utf-8')\n"
                "        pathlib.Path(f'/scratch/rc_{qid}.txt').write_text('0', encoding='utf-8')\n"
                "        pathlib.Path(f'/scratch/wall_{qid}.txt').write_text(f'{time.monotonic() - t0:.3f}', encoding='utf-8')\n"
                "    except Exception as exc:\n"
                "        pathlib.Path(f'/scratch/err_{qid}.log').write_text(str(exc), encoding='utf-8')\n"
                "        pathlib.Path(f'/scratch/rc_{qid}.txt').write_text('1', encoding='utf-8')\n"
                "        pathlib.Path(f'/scratch/wall_{qid}.txt').write_text(f'{time.monotonic() - t0:.3f}', encoding='utf-8')\n"
                "    finally:\n"
                "        cur.close()\n"
                "with concurrent.futures.ThreadPoolExecutor(max_workers=len(specs)) as pool:\n"
                "    list(pool.map(run_one, specs))\n"
                "con.close()\n",
                encoding="utf-8",
            )
            if duckdb_wheel_dir is not None:
                mounts.append((str(duckdb_wheel_dir.resolve()), "/pydeps", "ro"))
                env["PYTHONPATH"] = "/pydeps"
            image = duckdb_image
            args = [
                "/scratch/wrap.sh",
                "/scratch/metrics.json",
                "/scratch/spill",
                "python3",
                "/scratch/run_conc_duckdb.py",
            ]
        else:
            assert duckdb_bin is not None
            mounts.append((str(duckdb_bin.resolve()), "/usr/local/bin/duckdb", "ro"))
            image = goose_image
            # Fallback when only standalone CLI binary is provided: divide 80% MiB evenly.
            per_q_mem_mib = max(32, int(mem_mib * 0.8 / max(1, len(queries))))
            launch_lines = ["#!/bin/sh", "set -u", "PIDS=''"]
            for idx, (qid, _, qsql) in enumerate(queries):
                q_spill = spill_dir / f"q{idx}"
                q_spill.mkdir(parents=True, exist_ok=True)
                q_file = case_scratch / f"q{idx}.sql"
                q_file.write_text(
                    f"SET threads={max(1, cpus // 2)};\n"
                    f"SET temp_directory='/scratch/spill/q{idx}';\n"
                    f"SET memory_limit='{per_q_mem_mib}MiB';\n"
                    f"{qsql};\n",
                    encoding="utf-8",
                )
                launch_lines.append(
                    f"(/usr/local/bin/duckdb -bail -json :memory: < /scratch/q{idx}.sql "
                    f"> /scratch/out_{qid}.json 2> /scratch/err_{qid}.log; echo $? > /scratch/rc_{qid}.txt) &"
                )
                launch_lines.append("PIDS=\"$PIDS $!\"")
            launch_lines.append("for p in $PIDS; do wait \"$p\"; done")
            launch_lines.append("exit 0")
            runner_sh = case_scratch / "run_conc_duck.sh"
            runner_sh.write_text("\n".join(launch_lines) + "\n", encoding="utf-8")
            runner_sh.chmod(0o755)
            args = [
                "/scratch/wrap.sh",
                "/scratch/metrics.json",
                "/scratch/spill",
                "/scratch/run_conc_duck.sh",
            ]

        cmd = build_zero_swap_docker_cmd(
            name=cname,
            image=image,
            mem_mib=mem_mib,
            cpus=cpus,
            mounts=mounts,
            env=env,
            args=args,
        )
        t0 = time.monotonic()
        try:
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout_secs, check=False)
            rc = proc.returncode
            stderr = proc.stderr
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            stderr = (exc.stderr or b"").decode("utf-8", errors="replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            subprocess.run(["docker", "kill", cname], capture_output=True, check=False)
        finally:
            wall_secs = time.monotonic() - t0
            oom_killed = _inspect_oom_killed(cname)
            _rm_container(cname)

        peak_bytes, peak_anon_bytes, oom_events, peak_spill = _read_cgroup_sidecar(metrics_host_path)
        for qid, _, _ in queries:
            rc_file = case_scratch / f"rc_{qid}.txt"
            err_file = case_scratch / f"err_{qid}.log"
            out_file = case_scratch / f"out_{qid}.json"
            wall_file = case_scratch / f"wall_{qid}.txt"
            qrc = int(rc_file.read_text().strip()) if rc_file.is_file() and rc_file.read_text().strip().isdigit() else -1
            qerr = err_file.read_text(encoding="utf-8", errors="replace").strip() if err_file.is_file() else ""
            qwall = float(wall_file.read_text().strip()) if wall_file.is_file() else None
            if qerr:
                stderr_parts.append(f"[{qid}] {qerr[-300:]}")
            if qrc == 0 and out_file.is_file():
                try:
                    per_query_rows[qid] = [_normalize_row(r) for r in _parse_json_rows(out_file.read_text(encoding="utf-8"))]
                    entry: dict[str, Any] = {"status": "passed", "rc": qrc, "error": None}
                    if qwall is not None:
                        entry["wall_secs"] = qwall
                    per_query_status[qid] = entry
                except Exception as exc:
                    per_query_rows[qid] = []
                    per_query_status[qid] = {"status": "failed", "rc": qrc, "error": str(exc)}
            else:
                per_query_rows[qid] = []
                first_err = next((ln.strip() for ln in qerr.splitlines() if ln.strip()), f"rc={qrc}")
                entry = {"status": "oom_killed" if qrc == 137 else "failed", "rc": qrc, "error": first_err[:200]}
                if qwall is not None:
                    entry["wall_secs"] = qwall
                per_query_status[qid] = entry
    finally:
        shutil.rmtree(case_scratch, ignore_errors=True)

    if oom_killed or rc == 137 or oom_events > 0 or any(v["rc"] == 137 for v in per_query_status.values()):
        oom_killed = True
        if peak_bytes == 0:
            peak_bytes = limit_bytes
    failed_qs = [f"{k}({v['status']}: {v['error']})" for k, v in per_query_status.items() if v["status"] != "passed"]
    if timed_out:
        status = "timeout"
        verification = f"timed out after {timeout_secs}s"
    elif oom_killed:
        status = "oom_killed"
        verification = f"OOMKilled under {len(queries)} concurrent queries (oom_events={oom_events}): {', '.join(failed_qs)}"
    elif failed_qs:
        status = "failed"
        verification = f"concurrent query failures: {', '.join(failed_qs)}"
    else:
        status = "passed"
        verification = f"{len(queries)}/{len(queries)} concurrent queries succeeded"

    metrics = RunMetrics(
        engine="duckdb",
        case=case,
        status=status,
        exit_code=rc if not failed_qs else (137 if oom_killed else 1),
        oom_killed=oom_killed,
        cgroup_oom_events=oom_events,
        cgroup_limit_bytes=limit_bytes,
        peak_rss_bytes=peak_bytes,
        peak_rss_ratio=round(peak_bytes / limit_bytes, 4) if limit_bytes else 0.0,
        peak_anon_bytes=peak_anon_bytes,
        spill_bytes=peak_spill,
        wall_secs=round(wall_secs, 3),
        verification=verification,
        sql=combined_sql,
        stderr_tail="\n".join(stderr_parts[-10:]) or stderr.strip()[-500:],
        extra={"mode": duck_mode, "per_query": per_query_status},
    )
    return metrics, per_query_rows
