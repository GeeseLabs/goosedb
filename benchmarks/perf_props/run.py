#!/usr/bin/env python3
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

"""Run property-based performance invariant micro-benchmarks (P1-P5).

Usage:
  # Fast local smoke pass:
  python3 benchmarks/perf_props/run.py --profile smoke --allow-busy

  # Full invariant sweep against DuckDB with baseline regression gate:
  python3 benchmarks/perf_props/run.py --profile full --engine both \
      --baseline benchmarks/perf_props/results/baseline.json \
      --out benchmarks/perf_props/results/latest.json

  # Validate an existing receipt:
  python3 benchmarks/perf_props/run.py --validate benchmarks/perf_props/results/latest.json
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.common import (  # noqa: E402
    BenchError,
    build_suite_receipt,
    check_host_idle,
    default_duckdb_python,
    default_goose,
    drop_os_caches,
    git_sha,
    hardware,
    load_baseline_medians,
    make_empty_case,
    render_markdown_summary,
    run_duckdb_sql,
    run_goose_sql,
    summarize_runs,
    utc_now_iso,
    validate_suite_receipt,
)
from benchmarks.perf_props.generators import (  # noqa: E402
    DEFAULT_MAX_DUCKDB_RATIO,
    DEFAULT_MAX_REGRESSION,
    DEFAULT_MAX_RSS_MIB,
    PropCase,
    evaluate_invariants,
    generate_all_cases,
)

SUITE_NAME = "perf-props"
DEFAULT_OUT = HERE / "results" / "latest.json"


def materialize_p3_parquet(
    parquet_path: Path,
    rows: int,
    *,
    engine: str,
    goose_bin: str,
    duckdb_python: str | None,
    threads: int,
    timeout: float,
) -> None:
    """Create a deterministic single-file Parquet dataset for P3 parallelism tests."""
    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    uri_esc = str(parquet_path).replace("'", "''")
    copy_sql = (
        f"COPY (SELECT v AS id, (v % 64) AS grp, (v * 17) % 10000 AS val "
        f"FROM generate_series(1, {rows}) t(v)) TO '{uri_esc}' (FORMAT PARQUET)"
    )
    if engine in ("goose", "both"):
        run_goose_sql(goose_bin, copy_sql, threads=threads, timeout=timeout, ordered=False)
    else:
        run_duckdb_sql(
            copy_sql,
            threads=threads,
            timeout=timeout,
            ordered=False,
            duckdb_python=duckdb_python,
        )


def execute_case(
    case: PropCase,
    *,
    engine: str,
    goose_bin: str,
    duckdb_python: str | None,
    threads: int,
    warmup: int,
    runs: int,
    timeout: float,
    do_drop_caches: bool,
    baseline_medians: dict[str, float],
) -> dict[str, Any]:
    rec = make_empty_case(case.id, case.group, case.name, case.sql, notes=case.notes)

    def run_engine(eng: str):
        if do_drop_caches:
            drop_os_caches()
        if eng == "goose":
            cold = run_goose_sql(
                goose_bin, case.sql, threads=threads, timeout=timeout, ordered=case.ordered
            )
            for _ in range(max(0, warmup - 1)):
                run_goose_sql(
                    goose_bin, case.sql, threads=threads, timeout=timeout, ordered=case.ordered
                )
            hot = [
                run_goose_sql(
                    goose_bin, case.sql, threads=threads, timeout=timeout, ordered=case.ordered
                )
                for _ in range(runs)
            ]
            return cold, hot
        cold = run_duckdb_sql(
            case.sql,
            threads=threads,
            timeout=timeout,
            ordered=case.ordered,
            duckdb_python=duckdb_python,
        )
        for _ in range(max(0, warmup - 1)):
            run_duckdb_sql(
                case.sql,
                threads=threads,
                timeout=timeout,
                ordered=case.ordered,
                duckdb_python=duckdb_python,
            )
        hot = [
            run_duckdb_sql(
                case.sql,
                threads=threads,
                timeout=timeout,
                ordered=case.ordered,
                duckdb_python=duckdb_python,
            )
            for _ in range(runs)
        ]
        return cold, hot

    try:
        if engine in ("goose", "both"):
            cold, hot = run_engine("goose")
            rec.update(summarize_runs(hot, cold=cold))
        if engine in ("duckdb", "both"):
            d_cold, d_hot = run_engine("duckdb")
            d_stats = summarize_runs(d_hot, cold=d_cold)
            if engine == "duckdb":
                rec.update(d_stats)
            rec["duckdb_cold_ms"] = d_stats["cold_ms"]
            rec["duckdb_median_ms"] = d_stats["median_ms"]
            rec["duckdb_row_count"] = d_stats["row_count"]
            rec["duckdb_hash"] = d_stats["result_hash"]
            if engine == "both":
                rec["hash_match"] = (
                    rec["row_count"] == d_stats["row_count"]
                    and rec["result_hash"] == d_stats["result_hash"]
                )
                if d_stats["median_ms"] > 0.0:
                    rec["ratio_vs_duckdb"] = round(rec["median_ms"] / d_stats["median_ms"], 3)
        if case.id in baseline_medians and baseline_medians[case.id] > 0.0:
            rec["ratio_vs_baseline"] = round(rec["median_ms"] / baseline_medians[case.id], 3)
        rec["status"] = "ok"
    except BenchError as exc:
        rec["notes"] = f"FAILED: {exc}"
        rec["status"] = "failed"
    return rec


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--goose", default=None, help="goose CLI binary path")
    parser.add_argument("--prev-bin", default=None, help="previous goose binary for inline P5 regression comparison")
    parser.add_argument("--duckdb-python", default=None, help="Python executable with duckdb installed")
    parser.add_argument("--engine", choices=("goose", "duckdb", "both"), default="goose")
    parser.add_argument("--profile", choices=("smoke", "full"), default="smoke")
    parser.add_argument("--property", dest="properties", action="append", choices=("P1", "P2", "P3", "P4", "P5"), default=[])
    parser.add_argument("--filter", action="append", default=[], help="substring filter on case id/group/name")
    parser.add_argument("--seed", type=int, default=2026, help="deterministic generator seed")
    parser.add_argument("--max-width", type=int, default=None, help="maximum column width for P4 (up to 32768)")
    parser.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--drop-caches", action="store_true", help="attempt Linux page-cache drop before cold run")
    parser.add_argument("--baseline", type=Path, default=None, help="baseline Schema v1 receipt for P5 regression check")
    parser.add_argument("--max-rss-mib", type=float, default=DEFAULT_MAX_RSS_MIB)
    parser.add_argument("--max-duckdb-ratio", type=float, default=DEFAULT_MAX_DUCKDB_RATIO)
    parser.add_argument("--max-regression", type=float, default=DEFAULT_MAX_REGRESSION)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--markdown", type=Path, default=None, help="optional Markdown summary output path")
    parser.add_argument("--git-sha", default=None)
    parser.add_argument("--allow-busy", action="store_true")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--validate", type=Path, metavar="RECEIPT")
    args = parser.parse_args(argv)
    if args.runs < 1 or args.warmup < 0 or args.threads < 1:
        parser.error("--runs and --threads must be >= 1 and --warmup >= 0")
    return args


def select_cases(cases: list[PropCase], filters: list[str]) -> list[PropCase]:
    if not filters:
        return cases
    out = []
    for c in cases:
        hay = f"{c.id} {c.property_id} {c.group} {c.name}".lower()
        if any(f.lower() in hay for f in filters):
            out.append(c)
    return out


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.validate:
        errors = validate_suite_receipt(
            json.loads(args.validate.read_text(encoding="utf-8")),
            expected_suite=SUITE_NAME,
        )
        for err in errors:
            print(f"error: {err}", file=sys.stderr)
        print(f"{args.validate}: {'valid' if not errors else f'{len(errors)} error(s)'}")
        return 1 if errors else 0

    with tempfile.TemporaryDirectory(prefix="goose-perf-props-") as tmp_dir:
        parquet_path = Path(tmp_dir) / "p3_single.parquet"
        prop_set = set(args.properties) if args.properties else None
        all_cases = generate_all_cases(
            args.profile,
            args.seed,
            properties=prop_set,
            parquet_path=parquet_path,
            max_width=args.max_width,
        )
        cases = select_cases(all_cases, args.filter)
        if not cases:
            print("error: no case matches selection", file=sys.stderr)
            return 2
        if args.list:
            for c in cases:
                print(f"{c.id:28s} {c.property_id:4s} {c.group:22s} {c.name}")
            return 0

        goose_bin = args.goose or default_goose()
        if args.engine in ("goose", "both") and not (Path(goose_bin).is_file() or shutil.which(goose_bin)):
            print(f"error: goose binary not found at {goose_bin}", file=sys.stderr)
            return 2
        if args.prev_bin and not (Path(args.prev_bin).is_file() or shutil.which(args.prev_bin)):
            print(f"error: previous goose binary not found at {args.prev_bin}", file=sys.stderr)
            return 2
        duckdb_py = args.duckdb_python or default_duckdb_python()
        if args.engine in ("duckdb", "both") and not duckdb_py:
            print("error: DuckDB Python package not found (set --duckdb-python or DUCKDB_PYTHON)", file=sys.stderr)
            return 2

        try:
            check_host_idle(args.allow_busy)
        except BenchError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2

        baseline_medians: dict[str, float] = {}
        if args.baseline:
            baseline_medians = load_baseline_medians(args.baseline)

        pq_cases = [c for c in cases if c.requires_parquet]
        if pq_cases:
            materialize_p3_parquet(
                parquet_path,
                max(c.parquet_rows for c in pq_cases),
                engine=args.engine,
                goose_bin=goose_bin,
                duckdb_python=duckdb_py,
                threads=args.threads,
                timeout=args.timeout,
            )

        prev_bin_errors: dict[str, str] = {}
        if args.prev_bin and not args.baseline:
            for c in cases:
                prev_rec = execute_case(
                    c,
                    engine="goose",
                    goose_bin=args.prev_bin,
                    duckdb_python=None,
                    threads=args.threads,
                    warmup=args.warmup,
                    runs=args.runs,
                    timeout=args.timeout,
                    do_drop_caches=False,
                    baseline_medians={},
                )
                if prev_rec["status"] == "ok" and prev_rec["median_ms"] > 0.0:
                    baseline_medians[c.id] = float(prev_rec["median_ms"])
                else:
                    prev_bin_errors[c.id] = prev_rec["notes"] or "previous binary returned no valid latency"

        records: list[dict[str, Any]] = []
        for idx, case in enumerate(cases, 1):
            rec = execute_case(
                case,
                engine=args.engine,
                goose_bin=goose_bin,
                duckdb_python=duckdb_py,
                threads=args.threads,
                warmup=args.warmup,
                runs=args.runs,
                timeout=args.timeout,
                do_drop_caches=args.drop_caches,
                baseline_medians=baseline_medians,
            )
            records.append(rec)
            print(
                f"[{idx:2d}/{len(cases)}] {case.id:26s} "
                f"cold={rec['cold_ms']:7.1f}ms med={rec['median_ms']:7.1f}ms "
                f"cpu={rec['cpu_avg_cores']:4.1f} rss={rec['peak_rss_mib']:5.0f}MiB "
                f"hash={rec['result_hash'] or '-':16s} {rec['status']}",
                flush=True,
            )

        case_index = {c.id: c for c in cases}
        evaluate_invariants(
            records,
            case_index,
            profile=args.profile,
            threads=args.threads,
            max_rss_mib=args.max_rss_mib,
            max_duckdb_ratio=args.max_duckdb_ratio,
            max_regression=args.max_regression,
        )
        for rec in records:
            if rec["id"] in prev_bin_errors:
                detail = prev_bin_errors[rec["id"]]
                rec["assertions"].append(
                    {"name": "p5_prev_bin_execution", "passed": False, "detail": detail}
                )
                rec["status"] = "failed"
                prefix = f"{rec['notes']}; " if rec["notes"] else ""
                rec["notes"] = f"{prefix}p5_prev_bin_execution: {detail}"

        meta = {
            "git_sha": args.git_sha or git_sha(),
            "date_utc": utc_now_iso(),
            "hardware": hardware(),
            "hardware_target": "quiet dedicated host (>= 8 vCPU recommended for full profile)",
            "threads": args.threads,
            "build_profile": "release" if "release" in str(goose_bin) else "debug",
            "warmup_runs": args.warmup,
            "measured_runs": args.runs,
            "engine": args.engine,
            "profile": args.profile,
            "seed": args.seed,
            "dataset": f"synthetic-seed-{args.seed}",
        }
        receipt = build_suite_receipt(
            SUITE_NAME,
            meta,
            records,
            max_regression=args.max_regression,
        )
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(json.dumps(receipt, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        if args.markdown:
            args.markdown.parent.mkdir(parents=True, exist_ok=True)
            args.markdown.write_text(render_markdown_summary(receipt), encoding="utf-8")

        summary = receipt["summary"]
        print(
            f"{summary['passed']}/{summary['total_cases']} passed "
            f"({summary['failed']} failed, {summary['hash_mismatches']} hash mismatches), "
            f"geomean {summary['geomean_ms']:.2f} ms -> {args.out}"
        )
        return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
