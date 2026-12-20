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

"""Paired cold-cache SF100 benchmark runner: GooseDB (pygoose) vs DuckDB 2.0.1.

Each query runs in fresh isolated worker subprocesses across N alternating cold pairs
(goose -> duck, duck -> goose, goose -> duck). Before every run on Linux, all input
Parquet files are evicted from the page cache via posix_fadvise(POSIX_FADV_DONTNEED)
and verified to have 0 resident bytes via mincore(). Both engines run with identical
thread and memory budgets and zero spill, and their returned rows are verified for
exact parity.

Example:
  python3 scripts/bench/paired_cold.py \
    --parquet-dir ./data/tpch-sf100 \
    --queries ./queries-tpch.json \
    --threads 16 \
    --memory-gib 96 \
    --pairs 3 \
    --out ./sf100-paired.json
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import pickle
import resource
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from statistics import geometric_mean, median

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from cache_state import evict_sources  # noqa: E402
from check import compare  # noqa: E402


def save_json(path: Path, obj: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(obj, indent=1) + "\n")
    tmp.replace(path)


def read_vmrss_bytes() -> int:
    status = Path("/proc/self/status")
    if not status.exists():
        return 0
    for line in status.read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    return 0


def collect_parquet_sources(parquet_dir: Path) -> tuple[list[tuple[str, Path]], list[Path]]:
    """Returns (table_views, all_parquet_files).

    Supports both flat `<dir>/<table>.parquet` files and `<dir>/<table>/*.parquet`
    table directories produced by `cargo x tpchgen`.
    """
    views: list[tuple[str, Path]] = []
    all_files: list[Path] = []
    for entry in sorted(parquet_dir.iterdir()):
        if entry.is_file() and entry.suffix == ".parquet":
            views.append((entry.stem, entry))
            all_files.append(entry)
        elif entry.is_dir():
            parts = sorted(entry.glob("*.parquet"))
            if parts:
                views.append((entry.name, entry))
                all_files.extend(parts)
    if not views:
        raise FileNotFoundError(f"No Parquet tables found under {parquet_dir}")
    return views, all_files


def run_worker(args: argparse.Namespace) -> None:
    parquet_dir = Path(args.parquet_dir).resolve()
    queries = json.loads(Path(args.queries).read_text())
    sql = queries[args.query]
    views, files = collect_parquet_sources(parquet_dir)
    budget_bytes = args.memory_gib << 30
    out_dir = Path(args.work_dir) / "samples" / f"{args.query}-{args.engine}-{args.rep}"
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.engine == "duck":
        import duckdb

        if args.duckdb_version and duckdb.__version__ != args.duckdb_version:
            raise RuntimeError(
                f"Expected DuckDB {args.duckdb_version}, found {duckdb.__version__}"
            )
        db = duckdb.connect(
            config={
                "threads": args.threads,
                "memory_limit": f"{args.memory_gib}GiB",
                "temp_directory": "",
                "max_temp_directory_size": "0B",
            }
        )
        for name, target in views:
            pattern = str(target / "*.parquet") if target.is_dir() else str(target)
            db.read_parquet(pattern).create_view(name)
        spill_file = out_dir / "duck-spill.json"
        db.execute(
            "CALL enable_profiling(metrics := ['system.total_bytes_spilled'], "
            "format := 'json', coverage := 'ALL', save_location := ?)",
            [str(spill_file)],
        ).fetchall()
    elif args.engine == "goose":
        import pygoose

        db = pygoose.connect(
            workspace="[catalogs.data]\ntype='directory'\nuri=" + json.dumps(str(parquet_dir)) + "\n[defaults]\ncatalog='data'",
            num_threads=args.threads,
            memory_limit_bytes=budget_bytes,
        )
    else:
        raise ValueError(f"Unknown engine: {args.engine}")

    cold = evict_sources(files)
    resident_after = sum(v["after_resident_bytes"] for v in cold.values())
    if sys.platform == "linux" and not args.allow_warm_cache and resident_after != 0:
        raise RuntimeError(
            f"Cold page-cache verification failed: {resident_after} bytes still resident"
        )

    pre_rss_bytes = read_vmrss_bytes()
    before = resource.getrusage(resource.RUSAGE_SELF)
    t0 = time.monotonic()
    rows = db.sql(sql).fetchall()
    wall_s = time.monotonic() - t0
    after = resource.getrusage(resource.RUSAGE_SELF)
    end_rss_bytes = read_vmrss_bytes()

    if args.engine == "duck":
        spill_bytes = int(
            json.loads(spill_file.read_text())
            .get("system", {})
            .get("total_bytes_spilled", 0)
        )
    else:
        progress = db.progress()
        if progress.get("phase") != "succeeded":
            raise RuntimeError(f"GooseDB query did not succeed: {progress}")
        spill_bytes = int(progress.get("spilled_bytes", 0))

    if not args.allow_spill and spill_bytes != 0:
        raise RuntimeError(f"{args.engine} {args.query} spilled {spill_bytes} bytes")

    rows_path = out_dir / "rows.pkl"
    rows_path.write_bytes(pickle.dumps([list(r) for r in rows]))

    cpu_core_s = (after.ru_utime - before.ru_utime) + (after.ru_stime - before.ru_stime)
    # Linux ru_maxrss is KiB; macOS ru_maxrss is bytes.
    peak_rss_bytes = (
        int(after.ru_maxrss) if sys.platform == "darwin" else int(after.ru_maxrss * 1024)
    )
    rec = {
        "engine": args.engine,
        "query": args.query,
        "rep": args.rep,
        "wall_s": wall_s,
        "cpu_core_s": cpu_core_s,
        "peak_rss_bytes": peak_rss_bytes,
        "pre_rss_bytes": pre_rss_bytes,
        "end_rss_bytes": end_rss_bytes,
        "spill_bytes": spill_bytes,
        "rows": len(rows),
        "verified": False,
        "cold_files": len(files),
        "resident_input_bytes": resident_after,
    }
    save_json(out_dir / "result.json", rec)


def detect_git_revision() -> str:
    try:
        return (
            subprocess.check_output(["git", "rev-parse", "HEAD"], stderr=subprocess.DEVNULL)
            .decode()
            .strip()
        )
    except Exception:
        return "unknown"


def run_driver(args: argparse.Namespace) -> None:
    import duckdb

    queries_path = Path(args.queries).resolve()
    parquet_dir = Path(args.parquet_dir).resolve()
    queries: dict[str, str] = json.loads(queries_path.read_text())
    query_ids = [q for q in queries if not args.filter or args.filter in q]
    if not query_ids:
        raise RuntimeError("No queries matched filter")

    out_path = Path(args.out).resolve()
    work_dir = (
        Path(args.work_dir).resolve()
        if args.work_dir
        else Path(tempfile.mkdtemp(prefix="goose-paired-bench-"))
    )
    work_dir.mkdir(parents=True, exist_ok=True)

    rev = args.goose_revision or detect_git_revision()
    report = {
        "goose_revision": rev,
        "duckdb_version": duckdb.__version__,
        "threads": args.threads,
        "memory_gib": args.memory_gib,
        "pairs_per_query": args.pairs,
        "complete": False,
        "queries": {},
    }
    save_json(out_path, report)

    for idx, q in enumerate(query_ids, start=1):
        entry = {
            "sql_sha256": hashlib.sha256(queries[q].encode()).hexdigest(),
            "pairs": [],
        }
        report["queries"][q] = entry

        for rep in range(1, args.pairs + 1):
            order = ("goose", "duck") if (idx + rep) % 2 == 0 else ("duck", "goose")
            arms: dict[str, dict] = {}
            rows_by_eng: dict[str, list] = {}
            for eng in order:
                cmd = [
                    sys.executable,
                    str(Path(__file__).resolve()),
                    "--worker",
                    "--engine",
                    eng,
                    "--query",
                    q,
                    "--rep",
                    str(rep),
                    "--parquet-dir",
                    str(parquet_dir),
                    "--queries",
                    str(queries_path),
                    "--work-dir",
                    str(work_dir),
                    "--threads",
                    str(args.threads),
                    "--memory-gib",
                    str(args.memory_gib),
                ]
                if args.duckdb_version:
                    cmd.extend(["--duckdb-version", args.duckdb_version])
                if args.allow_warm_cache:
                    cmd.append("--allow-warm-cache")
                if args.allow_spill:
                    cmd.append("--allow-spill")
                subprocess.run(cmd, check=True)
                sample_dir = work_dir / "samples" / f"{q}-{eng}-{rep}"
                arms[eng] = json.loads((sample_dir / "result.json").read_text())
                rows_by_eng[eng] = pickle.loads((sample_dir / "rows.pkl").read_bytes())

            compare(rows_by_eng["duck"], rows_by_eng["goose"])
            arms["goose"]["verified"] = True
            arms["duck"]["verified"] = True
            g, d = arms["goose"], arms["duck"]
            entry["pairs"].append(
                {
                    "pair_index": rep,
                    "order": list(order),
                    "goose": g,
                    "duck": d,
                    "goose_over_duck": g["wall_s"] / d["wall_s"],
                    "delta_ms": (g["wall_s"] - d["wall_s"]) * 1000.0,
                }
            )

        pairs = entry["pairs"]
        ratio_med = median(p["goose_over_duck"] for p in pairs)
        entry["summary"] = {
            "goose_median_s": median(p["goose"]["wall_s"] for p in pairs),
            "duck_median_s": median(p["duck"]["wall_s"] for p in pairs),
            "paired_ratio_median": ratio_med,
            "paired_delta_ms_median": median(p["delta_ms"] for p in pairs),
            "goose_faster": ratio_med < 1.0,
            "goose_peak_rss_median": median(p["goose"]["peak_rss_bytes"] for p in pairs),
            "duck_peak_rss_median": median(p["duck"]["peak_rss_bytes"] for p in pairs),
            "goose_max_spill_bytes": max(p["goose"]["spill_bytes"] for p in pairs),
            "duck_max_spill_bytes": max(p["duck"]["spill_bytes"] for p in pairs),
        }
        print(
            f"[{idx}/{len(query_ids)}] {q}: goose={entry['summary']['goose_median_s']:.3f}s "
            f"duck={entry['summary']['duck_median_s']:.3f}s ratio={ratio_med:.2f}x",
            flush=True,
        )
        save_json(out_path, report)

    all_qs = list(report["queries"])

    def suite_stats(qs: list[str]) -> dict[str, object]:
        g_tot = sum(report["queries"][q]["summary"]["goose_median_s"] for q in qs)
        d_tot = sum(report["queries"][q]["summary"]["duck_median_s"] for q in qs)
        ratios = [report["queries"][q]["summary"]["paired_ratio_median"] for q in qs]
        return {
            "count": len(qs),
            "goose_total_s": g_tot,
            "duck_total_s": d_tot,
            "delta_s": g_tot - d_tot,
            "total_ratio": g_tot / d_tot if d_tot else 0.0,
            "geomean_goose_over_duck": geometric_mean(ratios),
            "goose_wins": sum(1 for r in ratios if r < 1.0),
            "duck_wins": sum(1 for r in ratios if r >= 1.0),
        }

    report["summary"] = {"all": suite_stats(all_qs)}
    tpch_qs = [q for q in all_qs if q.startswith("Q")]
    tpcds_qs = [q for q in all_qs if q.startswith("DS")]
    if tpch_qs:
        report["summary"]["tpch"] = suite_stats(tpch_qs)
    if tpcds_qs:
        report["summary"]["tpcds"] = suite_stats(tpcds_qs)
    report["complete"] = True
    save_json(out_path, report)
    print(f"DONE: {out_path}")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Run alternating cold-cache paired benchmarks: GooseDB vs DuckDB."
    )
    p.add_argument("--parquet-dir", required=True, help="Directory of Parquet tables")
    p.add_argument("--queries", required=True, help="JSON file mapping query ID -> SQL")
    p.add_argument("--out", help="Output raw report JSON path (driver mode)")
    p.add_argument("--work-dir", help="Optional working directory for sample artifacts")
    p.add_argument("--threads", type=int, default=16, help="Threads per engine (default: 16)")
    p.add_argument(
        "--memory-gib", type=int, default=96, help="Memory limit in GiB (default: 96)"
    )
    p.add_argument("--pairs", type=int, default=3, help="Cold pairs per query (default: 3)")
    p.add_argument(
        "--duckdb-version",
        default="",
        help="Optional exact DuckDB version assertion (e.g. 2.0.1)",
    )
    p.add_argument("--goose-revision", default="", help="Override recorded GooseDB revision")
    p.add_argument("--filter", default="", help="Run only query IDs containing this substring")
    p.add_argument(
        "--allow-warm-cache",
        action="store_true",
        help="Do not fail if page-cache eviction leaves resident pages",
    )
    p.add_argument(
        "--allow-spill",
        action="store_true",
        help="Do not fail if either engine spills to disk",
    )
    # Internal isolated worker flags
    p.add_argument("--worker", action="store_true", help=argparse.SUPPRESS)
    p.add_argument("--engine", help=argparse.SUPPRESS)
    p.add_argument("--query", help=argparse.SUPPRESS)
    p.add_argument("--rep", type=int, help=argparse.SUPPRESS)
    return p.parse_args()


def main() -> None:
    args = parse_args()
    if args.worker:
        run_worker(args)
    else:
        if not args.out:
            raise SystemExit("--out is required in driver mode")
        run_driver(args)


if __name__ == "__main__":
    main()
