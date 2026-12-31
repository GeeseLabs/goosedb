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

"""Run the per-operator / per-function benchmark suite and write a JSON receipt.

Each case runs in a fresh `goose` process: one warmup run, then
`--runs` measured runs. Latency is the engine-reported `wall_ms` of the
query; peak RSS and CPU time come from the operating system's accounting of
the child process. Every run's result must equal the case's pinned answer,
otherwise the case is reported as failed and the runner exits non-zero.

Usage:
  # Build the CLI once, then run the whole suite:
  cargo build --release -p goose-cli
  python3 benchmarks/ops_funcs/run.py

  # One module only, with an explicit binary:
  python3 benchmarks/ops_funcs/run.py --goose ./target/release/goose --filter join

  # Publish the receipt for the docs site:
  python3 benchmarks/ops_funcs/run.py --out docs/.vitepress/data/ops-funcs-latest.json

  # Check an existing receipt against the schema:
  python3 benchmarks/ops_funcs/run.py --validate benchmarks/ops_funcs/results/latest.json
"""

from __future__ import annotations

import argparse
import json
import math
import os
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[1]
sys.path.insert(0, str(HERE))

from cases import ALL_CASES, FLOAT_RELATIVE_TOLERANCE, Case  # noqa: E402
from schema import build_receipt, compute_throughput, validate_receipt  # noqa: E402

DEFAULT_OUT = HERE / "results" / "latest.json"

# Refuse to measure when the 1-minute load average already exceeds this
# fraction of the CPUs: numbers taken on a busy host are not comparable.
MAX_IDLE_LOAD_FRACTION = 0.25


class CaseError(Exception):
    """A run that did not produce the pinned answer."""


def default_goose() -> str:
    env = os.environ.get("GOOSE_BIN")
    if env:
        return env
    exe = "goose.exe" if os.name == "nt" else "goose"
    target = Path(os.environ.get("CARGO_TARGET_DIR", REPO_ROOT / "target"))
    built = target / "release" / exe
    if built.is_file():
        return str(built)
    on_path = shutil.which("goose")
    if on_path:
        return on_path
    return str(built)


def git_sha() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short=8", "HEAD"],
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            check=True,
        )
        return out.stdout.strip()
    except (OSError, subprocess.CalledProcessError):
        return "unknown"


def hardware() -> str:
    return f"{os.cpu_count() or 1} vCPU {platform.machine()} {platform.system()}"


def host_load() -> float | None:
    try:
        return os.getloadavg()[0]
    except (AttributeError, OSError):
        return None


def values_match(actual: Any, expected: Any, approx: float | None) -> bool:
    if isinstance(expected, bool) or isinstance(actual, bool):
        return actual is expected
    if isinstance(expected, (int, float)) and isinstance(actual, (int, float)):
        if approx is not None:
            return abs(actual - expected) <= approx * abs(expected)
        if isinstance(expected, int):
            return actual == expected
        if not (math.isfinite(actual) and math.isfinite(expected)):
            return actual == expected
        return math.isclose(actual, expected, rel_tol=FLOAT_RELATIVE_TOLERANCE, abs_tol=0.0)
    return actual == expected


def check_result(case: Case, rows: Any) -> None:
    if not isinstance(rows, list) or len(rows) != len(case.expected):
        raise CaseError(f"expected {case.expected!r}, got {rows!r}")
    for got_row, want_row in zip(rows, case.expected):
        if not isinstance(got_row, list) or len(got_row) != len(want_row):
            raise CaseError(f"expected {case.expected!r}, got {rows!r}")
        for got, want in zip(got_row, want_row):
            if not values_match(got, want, case.approx):
                raise CaseError(f"expected {case.expected!r}, got {rows!r}")


def _wait(proc: subprocess.Popen, timeout: float) -> tuple[int, float, float, float]:
    """Wait for `proc`; return (returncode, wall_s, cpu_s, peak_rss_mib)."""
    start = time.monotonic()
    if hasattr(os, "wait4"):
        deadline = start + timeout
        while True:
            pid, status, usage = os.wait4(proc.pid, os.WNOHANG)
            if pid:
                break
            if time.monotonic() > deadline:
                proc.kill()
                proc.wait()
                raise CaseError(f"timed out after {timeout:.0f}s")
            time.sleep(0.002)
        wall = time.monotonic() - start
        proc.returncode = os.waitstatus_to_exitcode(status)
        # ru_maxrss is KiB on Linux and bytes on macOS.
        scale = 1.0 if sys.platform == "darwin" else 1024.0
        rss_mib = usage.ru_maxrss * scale / (1024.0 * 1024.0)
        return proc.returncode, wall, usage.ru_utime + usage.ru_stime, rss_mib
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        proc.kill()
        proc.wait()
        raise CaseError(f"timed out after {timeout:.0f}s") from exc
    return proc.returncode, time.monotonic() - start, 0.0, 0.0


def run_once(goose: str, case: Case, threads: int, timeout: float) -> dict[str, float]:
    cmd = [
        goose,
        "--no-config",
        "--no-workspace",
        "--no-timing",
        "--format",
        "json",
        "--threads",
        str(threads),
        "-c",
        case.sql,
    ]
    # Keep wait4's per-child accounting without blocking a noisy child on a full pipe.
    with tempfile.TemporaryFile() as out, tempfile.TemporaryFile() as err:
        proc = subprocess.Popen(
            cmd, stdin=subprocess.DEVNULL, stdout=out, stderr=err, cwd=HERE
        )
        code, wall_s, cpu_s, rss_mib = _wait(proc, timeout)
        out.seek(0)
        err.seek(0)
        stdout = out.read().decode("utf-8", "replace")
        stderr = err.read(1600).decode("utf-8", "replace")
    if code != 0:
        raise CaseError(f"exit code {code}: {stderr.strip()[:400]}")
    try:
        payload = json.loads(stdout)
    except json.JSONDecodeError as exc:
        raise CaseError(f"unparsable output: {stdout[:200]!r}") from exc
    check_result(case, payload.get("rows"))
    wall_ms = float(payload.get("wall_ms", 0.0))
    if not wall_ms > 0.0:
        raise CaseError("missing wall_ms in output")
    cores = cpu_s / wall_s if wall_s > 0.0 else 0.0
    return {"wall_ms": wall_ms, "cpu_cores": cores, "rss_mib": rss_mib}


def run_case(goose: str, case: Case, args: argparse.Namespace) -> dict[str, Any]:
    record: dict[str, Any] = {
        "id": case.id,
        "kind": case.kind,
        "category": case.category,
        "name": case.name,
        "sql": case.sql,
        "rows_processed": case.rows,
        "bytes_scanned": case.bytes,
        "median_ms": 0.0,
        "min_ms": 0.0,
        "max_ms": 0.0,
        "throughput_mrows_per_sec": 0.0,
        "throughput_mb_per_sec": 0.0,
        "peak_rss_mib": 0.0,
        "cpu_avg_cores": 0.0,
        "status": "failed",
        "notes": case.notes,
    }
    try:
        for _ in range(args.warmup):
            run_once(goose, case, args.threads, args.timeout)
        runs = [run_once(goose, case, args.threads, args.timeout) for _ in range(args.runs)]
    except CaseError as exc:
        record["notes"] = f"FAILED: {exc}"
        return record
    lat = [r["wall_ms"] for r in runs]
    median_ms = round(statistics.median(lat), 3)
    mrows, mbps = compute_throughput(case.rows, case.bytes, median_ms)
    record.update(
        median_ms=median_ms,
        min_ms=round(min(lat), 3),
        max_ms=round(max(lat), 3),
        throughput_mrows_per_sec=mrows,
        throughput_mb_per_sec=mbps,
        peak_rss_mib=round(max(r["rss_mib"] for r in runs), 1),
        cpu_avg_cores=round(statistics.median(r["cpu_cores"] for r in runs), 2),
        status="ok",
    )
    return record


def select_cases(args: argparse.Namespace) -> list[Case]:
    picked = []
    for case in ALL_CASES:
        if args.kind and case.kind != args.kind:
            continue
        if args.filter:
            hay = f"{case.id} {case.category} {case.name}".lower()
            if not any(f.lower() in hay for f in args.filter):
                continue
        picked.append(case)
    return picked


def parse_args(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--goose", default=None, help="goose CLI binary (default: $GOOSE_BIN, target/release/goose, then PATH)")
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT, help=f"receipt path (default: {DEFAULT_OUT.relative_to(REPO_ROOT)})")
    parser.add_argument("--filter", action="append", default=[], help="run cases whose id, category or name contains this substring (repeatable)")
    parser.add_argument("--kind", choices=("operator", "function"), help="run only operators or only functions")
    parser.add_argument("--threads", type=int, default=os.cpu_count() or 1, help="execution threads passed to goose (default: all CPUs)")
    parser.add_argument("--warmup", type=int, default=1, help="unmeasured runs per case (default: 1)")
    parser.add_argument("--runs", type=int, default=3, help="measured runs per case (default: 3)")
    parser.add_argument("--timeout", type=float, default=300.0, help="seconds before a single run is abandoned")
    parser.add_argument("--git-sha", default=None, help="revision the binary was built from (default: git HEAD of this checkout)")
    parser.add_argument("--allow-busy", action="store_true", help="measure even when the host is already loaded")
    parser.add_argument("--list", action="store_true", help="list the selected cases and exit")
    parser.add_argument("--validate", type=Path, metavar="RECEIPT", help="validate an existing receipt and exit")
    args = parser.parse_args(argv)
    if args.runs < 1 or args.warmup < 0 or args.threads < 1:
        parser.error("--runs and --threads must be >= 1 and --warmup >= 0")
    return args


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)

    if args.validate:
        errors = validate_receipt(json.loads(args.validate.read_text(encoding="utf-8")))
        for err in errors:
            print(f"error: {err}", file=sys.stderr)
        print(f"{args.validate}: {'valid' if not errors else f'{len(errors)} error(s)'}")
        return 1 if errors else 0

    cases = select_cases(args)
    if not cases:
        print("error: no case matches the selection", file=sys.stderr)
        return 2
    if args.list:
        for case in cases:
            print(f"{case.id:40s} {case.kind:9s} {case.category:14s} {case.name}")
        return 0

    goose = args.goose or default_goose()
    if not (Path(goose).is_file() or shutil.which(goose)):
        print(f"error: goose binary not found at {goose}; build it with `cargo build --release -p goose-cli` or pass --goose", file=sys.stderr)
        return 2

    load = host_load()
    cpus = os.cpu_count() or 1
    if load is not None:
        print(f"host load average {load:.2f} on {cpus} CPUs")
        if load > MAX_IDLE_LOAD_FRACTION * cpus and not args.allow_busy:
            print(
                f"error: load average {load:.2f} exceeds {MAX_IDLE_LOAD_FRACTION:.0%} of {cpus} CPUs; "
                "wait for an idle host or pass --allow-busy",
                file=sys.stderr,
            )
            return 2

    records = []
    for idx, case in enumerate(cases, 1):
        rec = run_case(goose, case, args)
        records.append(rec)
        if rec["status"] == "ok":
            line = (
                f"{rec['median_ms']:9.1f} ms  {rec['throughput_mrows_per_sec']:9.1f} Mrows/s  "
                f"{rec['cpu_avg_cores']:5.1f} cores  {rec['peak_rss_mib']:7.1f} MiB"
            )
        else:
            line = rec["notes"]
        print(f"[{idx:2d}/{len(cases)}] {case.id:40s} {line}", flush=True)

    meta = {
        "git_sha": args.git_sha or git_sha(),
        "date_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "hardware": hardware(),
        "threads": args.threads,
        "build_profile": "release",
        "warmup_runs": args.warmup,
        "measured_runs": args.runs,
    }
    receipt = build_receipt(meta, records)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(receipt, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    summary = receipt["summary"]
    print(
        f"{summary['passed']}/{summary['total_cases']} passed, "
        f"total median {summary['total_median_ms']:.1f} ms -> {args.out}"
    )
    return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
