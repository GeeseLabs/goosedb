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

"""GooseDB Triathlon Leg 2: Skew & Zero-Swap Low-Memory Survival Harness.

Generates 3 pathological skewed datasets (Parquet) and executes 6 survival cases
inside strict zero-swap Docker cgroup v2 containers (``--memory=<M>m --memory-swap=<M>m``),
verifies exact mathematical ground truth, optionally runs DuckDB side-by-side on the
identical Parquet files and cgroup limits, and cleans up temporary artifacts on exit.
"""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import time
from typing import Any

_REPO_ROOT = str(Path(__file__).resolve().parents[2])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from scripts.triathlon.cgroup_runner import (
    RunMetrics,
    run_concurrent_multi_query_case,
    run_distributed_sigkill_case,
    run_single_node_case,
)
from scripts.triathlon.workloads import (
    CASE_ORDER,
    ScaleParams,
    concurrent_queries,
    data_gen_statements,
    dataset_requirements,
    query_sql,
    verify_result,
)


def _is_tmpfs(path: Path) -> bool:
    """Return True if ``path`` resides on a memory-backed tmpfs/ramfs mount (Linux)."""
    res = subprocess.run(
        ["stat", "-f", "-c", "%T", str(path)],
        capture_output=True,
        text=True,
        check=False,
    )
    return res.returncode == 0 and res.stdout.strip().lower() in ("tmpfs", "ramfs")


def _disk_used_pct(path: Path) -> float:
    usage = shutil.disk_usage(path)
    return 100.0 * usage.used / usage.total if usage.total else 0.0


def _resolve_goose_bin(explicit: str | None) -> Path:
    candidates: list[Path] = []
    if explicit:
        candidates.append(Path(explicit))
    env_bin = os.environ.get("GOOSE_BIN")
    if env_bin:
        candidates.append(Path(env_bin))
    repo_root = Path(__file__).resolve().parents[2]
    candidates.extend(
        [
            repo_root / "target" / "release" / "goose",
            repo_root / "target" / "debug" / "goose",
        ]
    )
    which = shutil.which("goose")
    if which:
        candidates.append(Path(which))
    for cand in candidates:
        if cand.is_file() and os.access(cand, os.X_OK):
            return cand.resolve()
    raise FileNotFoundError(
        "Could not locate executable `goose` binary; pass --goose-bin or set GOOSE_BIN"
    )


def _generate_dataset(
    *,
    goose_bin: Path,
    dataset: str,
    params: ScaleParams,
    data_dir: Path,
    scratch_dir: Path,
    threads: int,
) -> dict[str, Any]:
    stmts = data_gen_statements(dataset, params, str(data_dir))
    t0 = time.monotonic()
    total_bytes = 0
    files: list[str] = []
    for out_file, copy_sql in stmts:
        res = subprocess.run(
            [
                str(goose_bin),
                "--no-config",
                "--no-workspace",
                "--threads",
                str(threads),
                "--scratch-dir",
                str(scratch_dir),
                "-c",
                copy_sql,
            ],
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            raise RuntimeError(
                f"Failed to generate dataset '{dataset}' ({out_file}):\n"
                f"SQL:\n{copy_sql}\n"
                f"STDERR:\n{res.stderr}"
            )
        p = Path(out_file)
        size = p.stat().st_size if p.is_file() else 0
        total_bytes += size
        files.append(p.name)
    return {
        "dataset": dataset,
        "files": files,
        "parquet_bytes": total_bytes,
        "gen_secs": round(time.monotonic() - t0, 3),
    }


def _summarize_engine(results: list[RunMetrics], engine_prefix: str) -> dict[str, Any]:
    subset = [r for r in results if r.engine.startswith(engine_prefix)]
    passed = sum(1 for r in subset if r.status == "passed")
    ooms = sum(1 for r in subset if r.oom_killed)
    max_ratio = max((r.peak_rss_ratio for r in subset), default=0.0)
    total_wall = round(sum(r.wall_secs for r in subset), 3)
    return {
        "total_cases": len(subset),
        "passed": passed,
        "completion_rate": round(passed / len(subset), 4) if subset else 0.0,
        "oom_kills": ooms,
        "max_peak_rss_ratio": max_ratio,
        "total_wall_secs": total_wall,
    }


def _print_failure_report(metrics: RunMetrics) -> None:
    mib = 1024 * 1024
    print("\n" + "=" * 78, file=sys.stderr)
    print(f"FAILURE DETECTED [{metrics.engine}] case={metrics.case} status={metrics.status}", file=sys.stderr)
    print(f"  exit_code     : {metrics.exit_code} (oom_killed={metrics.oom_killed}, cgroup_oom_events={metrics.cgroup_oom_events})", file=sys.stderr)
    print(f"  cgroup_limit  : {metrics.cgroup_limit_bytes / mib:.1f} MiB", file=sys.stderr)
    print(f"  peak_rss      : {metrics.peak_rss_bytes / mib:.1f} MiB ({metrics.peak_rss_ratio * 100:.1f}%)", file=sys.stderr)
    print(f"  peak_spill    : {metrics.spill_bytes / mib:.1f} MiB", file=sys.stderr)
    print(f"  wall_secs     : {metrics.wall_secs:.3f}s", file=sys.stderr)
    print(f"  verification  : {metrics.verification}", file=sys.stderr)
    print("  SQL:", file=sys.stderr)
    for line in metrics.sql.splitlines():
        print(f"    {line}", file=sys.stderr)
    if metrics.stderr_tail:
        print("  stderr_tail:", file=sys.stderr)
        for line in metrics.stderr_tail.splitlines():
            print(f"    {line}", file=sys.stderr)
    print("=" * 78 + "\n", file=sys.stderr)


def _print_table(results: list[RunMetrics]) -> None:
    mib = 1024 * 1024
    header = (
        f"{'Engine':<15} {'Case':<26} {'Status':<12} {'Peak/Limit':<20} "
        f"{'Spill(MiB)':>10} {'Wall(s)':>8}  Notes"
    )
    print("\n" + header)
    print("-" * len(header))
    for r in results:
        peak_str = f"{r.peak_rss_bytes / mib:5.1f}/{r.cgroup_limit_bytes / mib:<5.0f} ({r.peak_rss_ratio * 100:5.1f}%)"
        print(
            f"{r.engine:<15} {r.case:<26} {r.status:<12} {peak_str:<20} "
            f"{r.spill_bytes / mib:10.1f} {r.wall_secs:8.2f}  {r.verification}"
        )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="GooseDB Triathlon Leg 2: Skew & Zero-Swap Low-Memory Survival Harness"
    )
    parser.add_argument(
        "--mem-mib",
        type=int,
        default=512,
        help="Strict zero-swap container memory limit in MiB (default: 512; e.g. 4096 for cloud)",
    )
    parser.add_argument(
        "--scale",
        type=float,
        default=1.0,
        help="Workload scale factor (default: 1.0 -> ~6-8 GiB logical state; e.g. 12.0 for cloud)",
    )
    parser.add_argument(
        "--cpus",
        type=int,
        default=4,
        help="CPU limit and engine thread count for single-node cases (default: 4)",
    )
    parser.add_argument(
        "--worker-cpus",
        type=int,
        default=2,
        help="CPU limit and thread count per worker in Case 5 (default: 2)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=4,
        help="Number of Flock worker containers for Case 5 (default: 4)",
    )
    parser.add_argument(
        "--cases",
        default="all",
        help=f"Comma-separated subset of cases or 'all' ({','.join(CASE_ORDER)})",
    )
    parser.add_argument(
        "--engines",
        choices=("goose", "duckdb", "both"),
        default="goose",
        help="Engines to run (default: goose)",
    )
    parser.add_argument("--goose-bin", default=None, help="Path to release `goose` binary")
    parser.add_argument("--goose-image", default="ubuntu:24.04", help="Base Docker image for GooseDB")
    parser.add_argument("--duckdb-bin", default=None, help="Optional host `duckdb` CLI binary path")
    parser.add_argument(
        "--duckdb-image",
        default="python:3.12-slim",
        help="Docker image for DuckDB Python execution (default: python:3.12-slim)",
    )
    parser.add_argument(
        "--duckdb-wheel-dir",
        default=None,
        help="Optional directory with installed duckdb Python package mounted as PYTHONPATH",
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help="Temporary working directory for generated Parquet & spill (auto-cleaned unless --keep-data)",
    )
    parser.add_argument(
        "--keep-data",
        action="store_true",
        help="Retain generated Parquet data directory after run (default: auto-clean)",
    )
    parser.add_argument(
        "--timeout-secs",
        type=int,
        default=300,
        help="Per-case execution timeout in seconds (default: 300)",
    )
    parser.add_argument(
        "--fail-fast",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Stop immediately on first GooseDB OOMKill/failure/wrong result (default: true)",
    )
    parser.add_argument(
        "--output-json",
        default=None,
        help="Write structured JSON report to this path",
    )
    parser.add_argument(
        "--ignore-disk-guard",
        action="store_true",
        help="Bypass the <85%% filesystem utilization guard before data generation",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    params = ScaleParams.from_scale(args.scale)
    cases = list(CASE_ORDER) if args.cases == "all" else [c.strip() for c in args.cases.split(",") if c.strip()]
    for case in cases:
        if case not in CASE_ORDER:
            raise ValueError(f"Unknown case {case!r}; valid cases: {', '.join(CASE_ORDER)}")

    goose_bin = _resolve_goose_bin(args.goose_bin)
    owned_work_dir = args.work_dir is None
    work_dir = Path(args.work_dir).resolve() if args.work_dir else Path(tempfile.mkdtemp(prefix="goose_tri_leg2_"))
    data_dir = work_dir / "data"
    scratch_dir = work_dir / "scratch"
    gen_scratch = work_dir / "gen_scratch"
    data_dir.mkdir(parents=True, exist_ok=True)
    scratch_dir.mkdir(parents=True, exist_ok=True)
    gen_scratch.mkdir(parents=True, exist_ok=True)

    if _is_tmpfs(work_dir):
        print(
            f"WARNING: work_dir {work_dir} is on tmpfs/ramfs! GooseDB charges tmpfs spill "
            "against the cgroup memory budget. Pass --work-dir on a real disk/NVMe mount "
            "to exercise true disk spill.",
            file=sys.stderr,
        )

    disk_pct = _disk_used_pct(work_dir)
    if not args.ignore_disk_guard and disk_pct >= 85.0:
        print(
            f"ERROR: filesystem at {work_dir} is {disk_pct:.1f}% full (>= 85% safety guard); "
            "free disk space or pass --ignore-disk-guard",
            file=sys.stderr,
        )
        if owned_work_dir and not args.keep_data:
            shutil.rmtree(work_dir, ignore_errors=True)
        return 2

    results: list[RunMetrics] = []
    gen_stats: list[dict[str, Any]] = []
    goose_rows_by_case: dict[str, list[dict[str, Any]]] = {}
    aborted_early = False

    try:
        needed_datasets = sorted(dataset_requirements(cases))
        print(
            f"[triathlon-leg2] scale={args.scale} mem_mib={args.mem_mib} (zero-swap) "
            f"cpus={args.cpus} engines={args.engines} cases={cases}"
        )
        print(f"[triathlon-leg2] goose_bin={goose_bin}")
        for ds in needed_datasets:
            stat = _generate_dataset(
                goose_bin=goose_bin,
                dataset=ds,
                params=params,
                data_dir=data_dir,
                scratch_dir=gen_scratch,
                threads=max(2, args.cpus),
            )
            gen_stats.append(stat)
            print(
                f"[triathlon-leg2] generated dataset={ds} "
                f"parquet={stat['parquet_bytes'] / (1024 * 1024):.1f} MiB "
                f"in {stat['gen_secs']:.2f}s"
            )
        shutil.rmtree(gen_scratch, ignore_errors=True)

        engines_to_run = ["goose", "duckdb"] if args.engines == "both" else [args.engines]

        for engine in engines_to_run:
            for case in cases:
                sql = query_sql(case, "/data")
                if case == "concurrent_multi_query_pressure":
                    cqueries = concurrent_queries("/data")
                    print(
                        f"[triathlon-leg2] running [{engine}] {case} "
                        f"({len(cqueries)} concurrent queries in {args.mem_mib} MiB zero-swap)..."
                    )
                    metrics, multi_rows = run_concurrent_multi_query_case(
                        engine=engine,
                        case=case,
                        queries=cqueries,
                        data_dir=data_dir,
                        scratch_root=scratch_dir,
                        mem_mib=args.mem_mib,
                        cpus=args.cpus,
                        timeout_secs=args.timeout_secs,
                        goose_bin=goose_bin,
                        goose_image=args.goose_image,
                        duckdb_image=args.duckdb_image,
                        duckdb_bin=Path(args.duckdb_bin) if args.duckdb_bin else None,
                        duckdb_wheel_dir=Path(args.duckdb_wheel_dir) if args.duckdb_wheel_dir else None,
                    )
                    if metrics.status == "passed":
                        bad_reasons: list[str] = []
                        for qid, verify_kind, _ in cqueries:
                            ok, reason = verify_result(verify_kind, params, multi_rows.get(qid, []))
                            if not ok:
                                bad_reasons.append(f"{qid}: {reason}")
                        if bad_reasons:
                            metrics.status = "wrong_result"
                            metrics.verification = "; ".join(bad_reasons)
                        else:
                            metrics.verification = f"{metrics.verification}; all exact matches"
                elif case == "distributed_skew_sigkill":
                    if engine == "duckdb":
                        continue
                    print(f"[triathlon-leg2] running [{engine}] {case} ({args.workers} workers x {args.mem_mib} MiB zero-swap)...")
                    metrics, rows = run_distributed_sigkill_case(
                        case=case,
                        sql=sql,
                        data_dir=data_dir,
                        scratch_root=scratch_dir,
                        mem_mib=args.mem_mib,
                        worker_cpus=args.worker_cpus,
                        num_workers=args.workers,
                        timeout_secs=args.timeout_secs,
                        goose_bin=goose_bin,
                        goose_image=args.goose_image,
                    )
                else:
                    print(f"[triathlon-leg2] running [{engine}] {case} ({args.mem_mib} MiB zero-swap)...")
                    metrics, rows = run_single_node_case(
                        engine=engine,
                        case=case,
                        sql=sql,
                        data_dir=data_dir,
                        scratch_root=scratch_dir,
                        mem_mib=args.mem_mib,
                        cpus=args.cpus,
                        timeout_secs=args.timeout_secs,
                        goose_bin=goose_bin,
                        goose_image=args.goose_image,
                        duckdb_image=args.duckdb_image,
                        duckdb_bin=Path(args.duckdb_bin) if args.duckdb_bin else None,
                        duckdb_wheel_dir=Path(args.duckdb_wheel_dir) if args.duckdb_wheel_dir else None,
                    )

                if case != "concurrent_multi_query_pressure" and metrics.status == "passed":
                    ok, reason = verify_result(case, params, rows)
                    if not ok:
                        metrics.status = "wrong_result"
                        metrics.verification = reason
                    else:
                        if case != "distributed_skew_sigkill":
                            metrics.verification = reason
                        else:
                            metrics.verification = f"{metrics.verification}; {reason}"
                        if engine == "goose":
                            goose_rows_by_case[case] = rows
                        elif engine == "duckdb" and case in goose_rows_by_case:
                            if rows != goose_rows_by_case[case]:
                                metrics.status = "wrong_result"
                                metrics.verification = "DuckDB rows differ from verified GooseDB rows"

                results.append(metrics)
                if metrics.status != "passed":
                    _print_failure_report(metrics)
                    if engine == "goose" and args.fail_fast:
                        aborted_early = True
                        break
            if aborted_early:
                break

        _print_table(results)

        report = {
            "harness": "triathlon_leg2_skew_starvation",
            "config": {
                "mem_mib": args.mem_mib,
                "swap_mib": 0,
                "scale": args.scale,
                "cpus": args.cpus,
                "worker_cpus": args.worker_cpus,
                "workers": args.workers,
                "cases": cases,
                "engines": args.engines,
                "goose_bin": str(goose_bin),
            },
            "datasets": gen_stats,
            "summary": {
                "goose": _summarize_engine(results, "goose"),
                "duckdb": _summarize_engine(results, "duckdb"),
            },
            "results": [r.to_dict() for r in results],
        }
        if args.output_json:
            out_path = Path(args.output_json)
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
            print(f"[triathlon-leg2] wrote JSON report to {out_path}")

        goose_failed = any(r.engine.startswith("goose") and r.status != "passed" for r in results)
        return 1 if goose_failed else 0
    finally:
        if not args.keep_data:
            shutil.rmtree(work_dir, ignore_errors=True)
            print(f"[triathlon-leg2] cleaned temporary work_dir={work_dir}")


if __name__ == "__main__":
    raise SystemExit(main())
