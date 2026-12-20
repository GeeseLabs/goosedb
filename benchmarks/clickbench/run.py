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

"""Run the 43-query ClickBench benchmark using the official 3-run methodology (cold, hot1, hot2).

Default reference target: c6a.4xlarge (16 vCPU AMD EPYC / 32 GiB RAM / gp3 EBS).
Outputs a Schema v1 JSON receipt with DuckDB hash reconciliation and optional Markdown report.

Usage:
  # Offline smoke verification (all 43 queries on synthetic 105-column Parquet):
  python3 benchmarks/clickbench/run.py --smoke --engine both --allow-busy

  # Full ClickBench run (single-file or 100-part partitioned layout):
  python3 benchmarks/clickbench/run.py --layout partitioned --data-dir /data/clickbench \
      --engine both --drop-caches \
      --out benchmarks/clickbench/results/latest.json \
      --markdown benchmarks/clickbench/results/latest.md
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

from benchmarks.clickbench.prepare import (  # noqa: E402
    DEFAULT_DATA_DIR,
    dataset_uri_for_layout,
    write_smoke_dataset,
)
from benchmarks.clickbench.queries import (  # noqa: E402
    DEFAULT_QUERIES_FILE,
    HARDWARE_TARGET,
    ClickBenchQuery,
    load_queries,
)
from benchmarks.common import (  # noqa: E402
    BenchError,
    build_suite_receipt,
    canonicalize_value,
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

SUITE_NAME = "clickbench"
DEFAULT_OUT = HERE / "results" / "latest.json"


def _canon_row(row: list[Any]) -> tuple[str, ...]:
    return tuple(canonicalize_value(cell) for cell in row)


def compare_clickbench_results(
    query: ClickBenchQuery,
    goose_rows: list[list[Any]],
    goose_hash: str,
    duck_rows: list[list[Any]],
    duck_hash: str,
) -> tuple[bool, str]:
    """Compare GooseDB and DuckDB ClickBench rows without swallowing non-tie errors.

    - Exact hash match always passes.
    - Non-deterministic LIMIT queries without a projected sort key (`q17`, `q24`) require full
      multiset equality when untruncated (`len < limit`), and row-count equality when truncated.
    - Queries with `tie_key_col`:
      * Verify identical row counts and identical ordered sort-key sequences.
      * When no LIMIT truncation occurred (`limit is None` or `len < limit` without `OFFSET`),
        require exact full-row multiset equality across ALL columns.
      * When LIMIT/OFFSET truncated the output, require exact full-row multiset equality for
        every strictly interior sort-key group and relax only the cutoff boundary tie group(s).
    """
    if len(goose_rows) != len(duck_rows):
        return False, f"row count mismatch: goose={len(goose_rows)} vs duckdb={len(duck_rows)}"
    if goose_hash == duck_hash:
        return True, f"hash={goose_hash}"

    g_canon = [_canon_row(r) for r in goose_rows]
    d_canon = [_canon_row(r) for r in duck_rows]

    if not query.deterministic_result:
        truncated = query.limit is not None and len(goose_rows) >= query.limit
        if not truncated and not query.has_offset:
            if sorted(g_canon) == sorted(d_canon):
                return True, f"full multiset match (rows={len(goose_rows)})"
            return False, f"untruncated multiset mismatch: goose={goose_hash} vs duckdb={duck_hash}"
        return True, f"row_count={len(goose_rows)} (non-deterministic LIMIT)"

    if query.tie_key_col is None:
        return False, f"goose={goose_hash}({len(goose_rows)}) vs duckdb={duck_hash}({len(duck_rows)})"

    col = query.tie_key_col
    if any(len(r) <= col for r in g_canon) or any(len(r) <= col for r in d_canon):
        return False, f"sort key col={col} out of range"

    g_keys = [r[col] for r in g_canon]
    d_keys = [r[col] for r in d_canon]
    if g_keys != d_keys:
        return False, f"sort-key sequence mismatch on col={col}: goose={goose_hash} vs duckdb={duck_hash}"

    # No LIMIT truncation (e.g. Q07 or len < LIMIT without OFFSET): every row must match across all columns.
    truncated = (query.limit is not None and len(goose_rows) >= query.limit) or query.has_offset
    if not truncated:
        if sorted(g_canon) == sorted(d_canon):
            return True, f"tie-group full-row match (col={col}, rows={len(goose_rows)})"
        return False, f"non-tie column mismatch: goose={goose_hash} vs duckdb={duck_hash}"

    # Truncated LIMIT/OFFSET: strictly interior sort-key groups must match full rows identically.
    boundary_keys = {g_keys[-1]}
    if query.has_offset:
        boundary_keys.add(g_keys[0])

    g_interior = sorted(r for r in g_canon if r[col] not in boundary_keys)
    d_interior = sorted(r for r in d_canon if r[col] not in boundary_keys)
    if g_interior != d_interior:
        return (
            False,
            f"interior non-tie column mismatch (col={col}): goose={goose_hash} vs duckdb={duck_hash}",
        )
    return (
        True,
        f"boundary tie match (col={col}, interior_rows={len(g_interior)}, total={len(goose_rows)})",
    )


def run_clickbench_query(
    query: ClickBenchQuery,
    *,
    goosefile: Path,
    hits_uri: str,
    engine: str,
    goose_bin: str,
    duckdb_python: str | None,
    threads: int,
    hot_runs: int,
    timeout: float,
    do_drop_caches: bool,
    baseline_medians: dict[str, float],
) -> dict[str, Any]:
    case_id = f"cb-{query.id}"
    rec = make_empty_case(
        case_id,
        "clickbench-43",
        f"ClickBench {query.id.upper()}",
        query.sql,
        notes="" if query.deterministic_result else "non-deterministic LIMIT without ORDER BY (row-count check only)",
    )
    tables = {"hits": hits_uri}

    def run_three(eng: str):
        if do_drop_caches:
            drop_os_caches()
        if eng == "goose":
            cold = run_goose_sql(
                goose_bin, query.sql, threads=threads, timeout=timeout, workspace=goosefile, ordered=query.ordered
            )
            hot = [
                run_goose_sql(
                    goose_bin, query.sql, threads=threads, timeout=timeout, workspace=goosefile, ordered=query.ordered
                )
                for _ in range(hot_runs)
            ]
            return cold, hot
        cold = run_duckdb_sql(
            query.sql,
            threads=threads,
            timeout=timeout,
            tables=tables,
            ordered=query.ordered,
            duckdb_python=duckdb_python,
        )
        hot = [
            run_duckdb_sql(
                query.sql,
                threads=threads,
                timeout=timeout,
                tables=tables,
                ordered=query.ordered,
                duckdb_python=duckdb_python,
            )
            for _ in range(hot_runs)
        ]
        return cold, hot

    try:
        goose_rows: list[list[Any]] = []
        if engine in ("goose", "both"):
            cold, hot = run_three("goose")
            rec.update(summarize_runs(hot, cold=cold))
            goose_rows = hot[-1].rows
        if engine in ("duckdb", "both"):
            d_cold, d_hot = run_three("duckdb")
            d_stats = summarize_runs(d_hot, cold=d_cold)
            duck_rows = d_hot[-1].rows
            if engine == "duckdb":
                rec.update(d_stats)
            rec["duckdb_cold_ms"] = d_stats["cold_ms"]
            rec["duckdb_median_ms"] = d_stats["median_ms"]
            rec["duckdb_row_count"] = d_stats["row_count"]
            rec["duckdb_hash"] = d_stats["result_hash"]
            if engine == "both":
                match, detail = compare_clickbench_results(
                    query,
                    goose_rows,
                    rec["result_hash"],
                    duck_rows,
                    d_stats["result_hash"],
                )
                rec["hash_match"] = match
                if d_stats["median_ms"] > 0.0:
                    rec["ratio_vs_duckdb"] = round(rec["median_ms"] / d_stats["median_ms"], 3)
                if not match:
                    rec["assertions"].append(
                        {
                            "name": "duckdb_hash_match",
                            "passed": False,
                            "detail": detail,
                        }
                    )
                    rec["notes"] = f"HASH MISMATCH: {detail}"
                    rec["status"] = "failed"
                    return rec
                rec["assertions"].append(
                    {
                        "name": "duckdb_hash_match",
                        "passed": True,
                        "detail": detail,
                    }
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
    parser.add_argument("--queries-file", type=Path, default=DEFAULT_QUERIES_FILE)
    parser.add_argument("--layout", choices=("single", "partitioned"), default="single")
    parser.add_argument("--smoke", action="store_true", help="generate temporary synthetic 105-col dataset and run offline")
    parser.add_argument("--smoke-rows", type=int, default=200)
    parser.add_argument("--goose", default=None)
    parser.add_argument("--duckdb-python", default=None)
    parser.add_argument("--engine", choices=("goose", "duckdb", "both"), default="goose")
    parser.add_argument("--filter", action="append", default=[], help="substring filter on query id (e.g. q00, q28)")
    parser.add_argument("--threads", type=int, default=os.cpu_count() or 1)
    parser.add_argument("--hot-runs", type=int, default=2, help="hot runs after the cold run (official ClickBench uses 2: hot1, hot2)")
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument("--drop-caches", action="store_true", help="attempt Linux page-cache drop before each cold run")
    parser.add_argument("--baseline", type=Path, default=None)
    parser.add_argument("--out", type=Path, default=DEFAULT_OUT)
    parser.add_argument("--markdown", type=Path, default=None)
    parser.add_argument("--git-sha", default=None)
    parser.add_argument("--allow-busy", action="store_true")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("--validate", type=Path, metavar="RECEIPT")
    args = parser.parse_args(argv)
    if args.hot_runs < 1 or args.threads < 1:
        parser.error("--hot-runs and --threads must be >= 1")
    return args


def select_queries(queries: list[ClickBenchQuery], filters: list[str]) -> list[ClickBenchQuery]:
    if not filters:
        return queries
    return [q for q in queries if any(f.lower() in q.id.lower() for f in filters)]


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

    all_queries = load_queries(args.queries_file)
    queries = select_queries(all_queries, args.filter)
    if not queries:
        print("error: no ClickBench query matches selection", file=sys.stderr)
        return 2
    if args.list:
        for q in queries:
            print(f"{q.id:6s} {q.sql[:90]}")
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

    with tempfile.TemporaryDirectory(prefix="goose-clickbench-smoke-") as tmp_dir:
        data_dir = Path(tmp_dir) if args.smoke else args.data_dir
        try:
            if args.smoke:
                goosefile = write_smoke_dataset(
                    data_dir,
                    layout=args.layout,
                    rows=args.smoke_rows,
                    goose_bin=goose_bin if args.engine in ("goose", "both") else None,
                    duckdb_python=duckdb_py,
                    threads=args.threads,
                )
                hits_uri = dataset_uri_for_layout(data_dir, args.layout)
            else:
                hits_uri = dataset_uri_for_layout(data_dir, args.layout)
                goosefile = write_goosefile_tables(
                    data_dir / f"Goosefile.{args.layout}.toml", {"hits": hits_uri}
                )
        except BenchError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 2

        records: list[dict[str, Any]] = []
        for idx, query in enumerate(queries, 1):
            rec = run_clickbench_query(
                query,
                goosefile=goosefile,
                hits_uri=hits_uri,
                engine=args.engine,
                goose_bin=goose_bin,
                duckdb_python=duckdb_py,
                threads=args.threads,
                hot_runs=args.hot_runs,
                timeout=args.timeout,
                do_drop_caches=args.drop_caches,
                baseline_medians=baseline_medians,
            )
            records.append(rec)
            hot_str = ",".join(f"{v:.1f}" for v in rec["hot_ms"]) if rec["hot_ms"] else "-"
            print(
                f"[{idx:2d}/{len(queries)}] cb-{query.id} "
                f"cold={rec['cold_ms']:7.1f}ms hot=[{hot_str}]ms "
                f"hash={rec['result_hash'] or '-':16s} {rec['status']}",
                flush=True,
            )

        dataset_tag = (
            f"clickbench-smoke-{args.layout}"
            if args.smoke
            else (f"hits-single" if args.layout == "single" else "hits-100part")
        )
        meta = {
            "git_sha": args.git_sha or git_sha(),
            "date_utc": utc_now_iso(),
            "hardware": hardware(),
            "hardware_target": HARDWARE_TARGET,
            "threads": args.threads,
            "build_profile": "release" if "release" in str(goose_bin) else "debug",
            "warmup_runs": 1,  # cold run serves as run 0, followed by hot1, hot2
            "measured_runs": args.hot_runs,
            "engine": args.engine,
            "profile": "smoke" if args.smoke else "full",
            "seed": 0,
            "dataset": dataset_tag,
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
            f"cold sum {summary['total_cold_ms']:.1f} ms, hot geomean {summary['geomean_ms']:.2f} ms -> {args.out}"
        )
        return 0 if summary["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
