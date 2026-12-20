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

"""Run the 113-query Join Order Benchmark (JOB / IMDb) and write a Schema v1 JSON receipt.

Usage:
  # Offline smoke verification (generates synthetic 21-table dataset automatically):
  python3 benchmarks/job/run.py --smoke --allow-busy --engine both

  # Full 113-query IMDb benchmark on prepared Parquet tables:
  python3 benchmarks/job/run.py --data-dir benchmarks/job/data --engine both \
      --out benchmarks/job/results/latest.json \
      --markdown benchmarks/job/results/latest.md
"""

from __future__ import annotations

import argparse
import json
import os
import re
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
    write_goosefile_tables,
)
from benchmarks.job.prepare import DEFAULT_DATA_DIR, verify_data_dir, write_smoke_dataset  # noqa: E402
from benchmarks.job.schema import discover_queries  # noqa: E402

SUITE_NAME = "job"
DEFAULT_QUERIES_DIR = HERE / "queries"
DEFAULT_OUT = HERE / "results" / "latest.json"


def _duckdb_compat_sql(sql: str) -> str:
    """Quote bare `at` alias in JOB 15a-15d for DuckDB 2.x (reserves `AT` for time travel)."""
    sql = re.sub(r"\bAS\s+at\b", 'AS "at"', sql)
    return re.sub(r"\bat\.", '"at".', sql)


def run_job_query(
    qid: str,
    sql: str,
    *,
    goosefile: Path,
    tables: dict[str, str],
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
    case_id = f"job-{qid}"
    group = f"family-{''.join(ch for ch in qid if ch.isdigit())}"
    rec = make_empty_case(case_id, group, f"JOB {qid}", sql)

    def run_one_engine(eng: str):
        if do_drop_caches:
            drop_os_caches()
        if eng == "goose":
            cold = run_goose_sql(
                goose_bin, sql, threads=threads, timeout=timeout, workspace=goosefile, ordered=False
            )
            for _ in range(max(0, warmup - 1)):
                run_goose_sql(
                    goose_bin, sql, threads=threads, timeout=timeout, workspace=goosefile, ordered=False
                )
            hot = [
                run_goose_sql(
                    goose_bin, sql, threads=threads, timeout=timeout, workspace=goosefile, ordered=False
                )
                for _ in range(runs)
            ]
            return cold, hot
        duck_sql = _duckdb_compat_sql(sql)
        cold = run_duckdb_sql(
            duck_sql, threads=threads, timeout=timeout, tables=tables, ordered=False, duckdb_python=duckdb_python
        )
        for _ in range(max(0, warmup - 1)):
            run_duckdb_sql(
                duck_sql, threads=threads, timeout=timeout, tables=tables, ordered=False, duckdb_python=duckdb_python
            )
        hot = [
            run_duckdb_sql(
                duck_sql, threads=threads, timeout=timeout, tables=tables, ordered=False, duckdb_python=duckdb_python
            )
            for _ in range(runs)
        ]
        return cold, hot

    try:
        if engine in ("goose", "both"):
            cold, hot = run_one_engine("goose")
            rec.update(summarize_runs(hot, cold=cold))
        if engine in ("duckdb", "both"):
            d_cold, d_hot = run_one_engine("duckdb")
            d_stats = summarize_runs(d_hot, cold=d_cold)
            if engine == "duckdb":
                rec.update(d_stats)
            rec["duckdb_cold_ms"] = d_stats["cold_ms"]
            rec["duckdb_median_ms"] = d_stats["median_ms"]
            rec["duckdb_row_count"] = d_stats["row_count"]
            rec["duckdb_hash"] = d_stats["result_hash"]
            if engine == "both":
                match = (
                    rec["row_count"] == d_stats["row_count"]
                    and rec["result_hash"] == d_stats["result_hash"]
                )
                rec["hash_match"] = match
                if d_stats["median_ms"] > 0.0:
                    rec["ratio_vs_duckdb"] = round(rec["median_ms"] / d_stats["median_ms"], 3)
                if not match:
                    rec["assertions"].append(
                        {
                            "name": "duckdb_hash_match",
                            "passed": False,
                            "detail": f"goose={rec['result_hash']}({rec['row_count']}) vs duckdb={d_stats['result_hash']}({d_stats['row_count']})",
                        }
                    )
                    rec["notes"] = f"HASH MISMATCH: goose={rec['result_hash']} duckdb={d_stats['result_hash']}"
                    rec["status"] = "failed"
                    return rec
                rec["assertions"].append(
                    {"name": "duckdb_hash_match", "passed": True, "detail": f"hash={rec['result_hash']}"}
                )
        if case_id in baseline_medians and baseline_medians[case_id] > 0.0:
            rec["ratio_vs_baseline"] = round(rec["median_ms"] / baseline_medians[case_id], 3)
        rec["status"] = "ok"
    except BenchError as exc:
        rec["notes"] = f"FAILED: {exc}"
        rec["status"] = "failed"
    return rec


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--queries-dir", type=Path, default=DEFAULT_QUERIES_DIR)
    parser.add_argument("--smoke", action="store_true", help="generate temporary synthetic 21-table dataset and run offline")
    parser.add_argument("--goose", default=None)
    parser.add_argument("--duckdb-python", default=None)
    parser.add_argument("--engine", choices=("goose", "duckdb", "both"), default="goose")
    parser.add_argument("--filter", action="append", default=[], help="substring filter on query id (e.g. 1a, 17)")
    parser.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--warmup", type=int, default=1)
    parser.add_argument("--runs", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--drop-caches", action="store_true")
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--markdown", type=Path, default=None)
    parser.add_argument("--git-sha", default=None)
    parser.add_argument("--allow-busy", action="store_true")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--validate", type=Path, metavar="RECEIPT")
    args = parser.parse_args(argv)
    if args.runs < 1 or args.warmup < 0 or args.threads < 1:
        parser.error("--runs and --threads must be >= 1 and --warmup >= 0")
    return args


def select_queries(queries: list[tuple[str, Path]], filters: list[str]) -> list[tuple[str, Path]]:
    if not filters:
        return queries
    selected: list[tuple[str, Path]] = []
    for qid, path in queries:
        family = "".join(ch for ch in qid if ch.isdigit())
        for raw in filters:
            token = raw.strip().lower().removeprefix("job-")
            if token.isdigit() and family == token:
                selected.append((qid, path))
                break
            if qid.lower() == token:
                selected.append((qid, path))
                break
    return selected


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

    all_queries = discover_queries(args.queries_dir)
    queries = select_queries(all_queries, args.filter)
    if not queries:
        print("error: no JOB query matches selection", file=sys.stderr)
        return 2
    if args.list:
        for qid, path in queries:
            print(f"{qid:6s} {path.relative_to(HERE.parent.parent)}")
        return 0

    goose_bin = args.goose or default_goose()
    if args.engine in ("goose", "both") and not (Path(goose_bin).is_file() or shutil.which(goose_bin)):
        print(f"error: goose binary not found at {goose_bin}", file=sys.stderr)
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

    baseline_medians = load_baseline_medians(args.baseline) if args.baseline else {}

    with tempfile.TemporaryDirectory(prefix="goose-job-smoke-") as tmp_dir:
        data_dir = Path(tmp_dir) if args.smoke else args.data_dir
        try:
            if args.smoke:
                goosefile = write_smoke_dataset(
                    data_dir,
                    goose_bin=goose_bin if args.engine in ("goose", "both") else None,
                    duckdb_python=duckdb_py,
                    threads=args.threads,
                )
                tables = verify_data_dir(data_dir)
            else:
                tables = verify_data_dir(data_dir)
                goosefile = write_goosefile_tables(data_dir / "Goosefile.toml", tables)
        except BenchError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2

        records: list[dict[str, Any]] = []
        for idx, (qid, path) in enumerate(queries, 1):
            sql = path.read_text(encoding="utf-8").strip()
            rec = run_job_query(
                qid,
                sql,
                goosefile=goosefile,
                tables=tables,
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
                f"[{idx:3d}/{len(queries)}] job-{qid:4s} "
                f"cold={rec['cold_ms']:7.1f}ms med={rec['median_ms']:7.1f}ms "
                f"hash={rec['result_hash'] or '-':16s} {rec['status']}",
                flush=True,
            )

        meta = {
            "git_sha": args.git_sha or git_sha(),
            "date_utc": utc_now_iso(),
            "hardware": hardware(),
            "hardware_target": "c6a.4xlarge (16 vCPU AMD EPYC / 32 GiB RAM / gp3 EBS)",
            "threads": args.threads,
            "build_profile": "release" if "release" in str(goose_bin) else "debug",
            "warmup_runs": args.warmup,
            "measured_runs": args.runs,
            "engine": args.engine,
            "profile": "smoke" if args.smoke else "full",
            "seed": 0,
            "dataset": "imdb-smoke-21tables" if args.smoke else "imdb-parquet-21tables",
        }
        receipt = build_suite_receipt(SUITE_NAME, meta, records)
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
