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

"""Prepare ClickBench Parquet datasets (single-file `hits.parquet` and 100-part `hits_0..99.parquet`)
with S3 persistence for repeatable AWS Spot `c6a.4xlarge` runs.

Usage:
  # Offline synthetic smoke dataset (single or partitioned):
  python3 benchmarks/clickbench/prepare.py --smoke --layout single --data-dir benchmarks/clickbench/data-smoke
  python3 benchmarks/clickbench/prepare.py --smoke --layout partitioned --data-dir benchmarks/clickbench/data-smoke

  # Download official single-file hits.parquet, normalize Date/Timestamp/UTF8 types, and push to S3:
  python3 benchmarks/clickbench/prepare.py --layout single --data-dir /data/clickbench \
      --s3-uri s3://bucket/clickbench/single/ --push

  # Download or split 100-part hits_0..99.parquet and push to S3:
  python3 benchmarks/clickbench/prepare.py --layout partitioned --data-dir /data/clickbench \
      --s3-uri s3://bucket/clickbench/partitioned/ --push

  # Pull full-scale dataset from S3 on a fresh c6a.4xlarge Spot instance:
  python3 benchmarks/clickbench/prepare.py --layout partitioned --data-dir /data/clickbench \
      --s3-uri s3://bucket/clickbench/partitioned/ --pull
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.clickbench.queries import smoke_hits_select_sql  # noqa: E402
from benchmarks.common import (  # noqa: E402
    BenchError,
    default_duckdb_python,
    default_goose,
    run_duckdb_sql,
    run_goose_sql,
    run_s3_sync,
    write_goosefile_tables,
)

DEFAULT_DATA_DIR = HERE / "data"
SINGLE_HITS_URL = "https://datasets.clickhouse.com/hits_compatible/hits.parquet"
PART_HITS_URL_TEMPLATE = (
    "https://datasets.clickhouse.com/hits_compatible/athena_partitioned/hits_{idx}.parquet"
)
PARTITION_COUNT = 100


def dataset_uri_for_layout(data_dir: Path, layout: str) -> str:
    """Return the Parquet path or glob pattern for `single` or `partitioned` layout."""
    if layout == "single":
        path = data_dir / "hits.parquet"
        if not path.is_file():
            raise BenchError(f"missing single-file ClickBench dataset: {path}")
        return str(path.resolve())
    if layout == "partitioned":
        parts = sorted(data_dir.glob("hits_*.parquet"))
        if not parts:
            raise BenchError(f"missing partitioned ClickBench files (hits_*.parquet) in {data_dir}")
        return str((data_dir / "hits_*.parquet").resolve())
    raise BenchError(f"unsupported ClickBench layout: {layout!r}")


def write_smoke_dataset(
    data_dir: Path,
    *,
    layout: str = "single",
    rows: int = 200,
    partitions: int = 4,
    goose_bin: str | None = None,
    duckdb_python: str | None = None,
    threads: int = 4,
) -> Path:
    """Generate a deterministic synthetic ClickBench Parquet dataset offline."""
    data_dir.mkdir(parents=True, exist_ok=True)
    goose = goose_bin or default_goose()
    use_goose = Path(goose).is_file() or bool(shutil.which(goose))
    duck_py = duckdb_python or default_duckdb_python()
    if not use_goose and not duck_py:
        raise BenchError("Neither goose binary nor DuckDB Python package found to write Parquet files")

    def write_one(out_path: Path, row_count: int, offset: int) -> None:
        esc = str(out_path).replace("'", "''")
        sql = f"COPY ({smoke_hits_select_sql(row_count, shard_offset=offset)}) TO '{esc}' (FORMAT PARQUET)"
        if use_goose:
            run_goose_sql(goose, sql, threads=threads, timeout=60.0, ordered=False)
        else:
            run_duckdb_sql(sql, threads=threads, timeout=60.0, ordered=False, duckdb_python=duck_py)

    if layout == "single":
        write_one(data_dir / "hits.parquet", rows, 0)
    elif layout == "partitioned":
        per_part = max(1, rows // max(1, partitions))
        for idx in range(partitions):
            write_one(data_dir / f"hits_{idx}.parquet", per_part, idx * per_part)
    else:
        raise BenchError(f"unsupported layout: {layout!r}")

    uri = dataset_uri_for_layout(data_dir, layout)
    return write_goosefile_tables(data_dir / f"Goosefile.{layout}.toml", {"hits": uri})


def download_file(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    if shutil.which("curl"):
        subprocess.run(["curl", "-fSL", "-o", str(dest), url], check=True)
    else:
        urllib.request.urlretrieve(url, dest)


def describe_parquet_columns(
    raw_path: Path,
    *,
    duckdb_python: str | None,
    threads: int,
) -> dict[str, str]:
    """Return `{column_name: UPPER_DUCKDB_TYPE}` by inspecting `DESCRIBE` via DuckDB."""
    raw_esc = str(raw_path).replace("'", "''")
    res = run_duckdb_sql(
        f"DESCRIBE SELECT * FROM read_parquet('{raw_esc}', binary_as_string=True)",
        threads=threads,
        timeout=120.0,
        ordered=False,
        duckdb_python=duckdb_python,
    )
    return {str(row[0]): str(row[1]).upper() for row in res.rows if len(row) >= 2}


def build_normalize_sql(
    raw_path: Path,
    out_path: Path,
    column_types: dict[str, str],
) -> str:
    """Build a DuckDB COPY SQL query that normalizes only columns not already DATE/TIMESTAMP."""
    raw_esc = str(raw_path).replace("'", "''")
    out_esc = str(out_path).replace("'", "''")
    replacements: list[str] = []

    event_date_ty = column_types.get("EventDate", "")
    if event_date_ty and event_date_ty != "DATE":
        replacements.append("DATE '1970-01-01' + CAST(EventDate AS INTEGER) AS EventDate")

    for ts_col in ("EventTime", "ClientEventTime", "LocalEventTime"):
        ts_ty = column_types.get(ts_col, "")
        if ts_ty and "TIMESTAMP" not in ts_ty:
            replacements.append(f"epoch_ms(CAST({ts_col} AS BIGINT) * 1000) AS {ts_col}")

    select_clause = (
        f"SELECT * REPLACE ({', '.join(replacements)})" if replacements else "SELECT *"
    )
    return (
        f"COPY ({select_clause} FROM read_parquet('{raw_esc}', binary_as_string=True)) "
        f"TO '{out_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def normalize_parquet_file(
    raw_path: Path,
    out_path: Path,
    *,
    duckdb_python: str | None,
    threads: int,
) -> None:
    """Normalize upstream ClickHouse hits Parquet into typed DATE/TIMESTAMP/UTF8 Parquet."""
    py = duckdb_python or default_duckdb_python()
    if not py:
        raise BenchError(
            "Normalizing ClickBench Parquet requires DuckDB Python (`pip install duckdb` or set DUCKDB_PYTHON)"
        )
    col_types = describe_parquet_columns(raw_path, duckdb_python=py, threads=threads)
    sql = build_normalize_sql(raw_path, out_path, col_types)
    run_duckdb_sql(sql, threads=threads, timeout=1800.0, ordered=False, duckdb_python=py)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--layout", choices=("single", "partitioned"), default="single")
    parser.add_argument("--smoke", action="store_true", help="generate small synthetic ClickBench dataset offline")
    parser.add_argument("--smoke-rows", type=int, default=200)
    parser.add_argument("--smoke-partitions", type=int, default=4)
    parser.add_argument("--skip-normalize", action="store_true", help="keep raw upstream Parquet without Date/Timestamp normalization")
    parser.add_argument("--s3-uri", default=None, help="S3 URI (e.g. s3://bucket/clickbench/partitioned/) for --pull or --push")
    parser.add_argument("--pull", action="store_true", help="sync prepared dataset from --s3-uri to --data-dir")
    parser.add_argument("--push", action="store_true", help="sync prepared dataset from --data-dir to --s3-uri")
    parser.add_argument("--dry-run", action="store_true", help="print S3 sync commands without executing")
    parser.add_argument("--goose", default=None)
    parser.add_argument("--duckdb-python", default=None)
    parser.add_argument("--threads", type=int, default=16)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        if args.pull:
            if not args.s3_uri:
                raise BenchError("--pull requires --s3-uri s3://...")
            single = args.layout == "single" and args.s3_uri.endswith(".parquet")
            target = (args.data_dir / "hits.parquet") if single else args.data_dir
            cmd = run_s3_sync(target, args.s3_uri, direction="pull", single_file=single, dry_run=args.dry_run)
            if args.dry_run:
                print("DRY-RUN:", " ".join(cmd))
                return 0
            uri = dataset_uri_for_layout(args.data_dir, args.layout)
            gf = write_goosefile_tables(args.data_dir / f"Goosefile.{args.layout}.toml", {"hits": uri})
            print(f"pulled ClickBench ({args.layout}) -> {gf}")
            return 0

        if args.smoke:
            gf = write_smoke_dataset(
                args.data_dir,
                layout=args.layout,
                rows=args.smoke_rows,
                partitions=args.smoke_partitions,
                goose_bin=args.goose,
                duckdb_python=args.duckdb_python,
                threads=args.threads,
            )
            print(f"wrote ClickBench smoke dataset ({args.layout}) -> {gf}")
        else:
            args.data_dir.mkdir(parents=True, exist_ok=True)
            with tempfile.TemporaryDirectory(prefix="goose-clickbench-raw-") as tmp:
                raw_dir = Path(tmp)
                if args.layout == "single":
                    dest = args.data_dir / "hits.parquet"
                    if args.skip_normalize:
                        download_file(SINGLE_HITS_URL, dest)
                    else:
                        raw = raw_dir / "hits.raw.parquet"
                        download_file(SINGLE_HITS_URL, raw)
                        normalize_parquet_file(raw, dest, duckdb_python=args.duckdb_python, threads=args.threads)
                else:
                    for idx in range(PARTITION_COUNT):
                        url = PART_HITS_URL_TEMPLATE.format(idx=idx)
                        dest = args.data_dir / f"hits_{idx}.parquet"
                        if args.skip_normalize:
                            download_file(url, dest)
                        else:
                            raw = raw_dir / f"hits_{idx}.raw.parquet"
                            download_file(url, raw)
                            normalize_parquet_file(raw, dest, duckdb_python=args.duckdb_python, threads=args.threads)
                            raw.unlink(missing_ok=True)
                        print(f"[{idx + 1:3d}/{PARTITION_COUNT}] prepared {dest.name}", flush=True)
            uri = dataset_uri_for_layout(args.data_dir, args.layout)
            gf = write_goosefile_tables(args.data_dir / f"Goosefile.{args.layout}.toml", {"hits": uri})
            print(f"prepared ClickBench ({args.layout}) -> {gf}")

        if args.push:
            if not args.s3_uri:
                raise BenchError("--push requires --s3-uri s3://...")
            single = args.layout == "single" and args.s3_uri.endswith(".parquet")
            src = (args.data_dir / "hits.parquet") if single else args.data_dir
            cmd = run_s3_sync(src, args.s3_uri, direction="push", single_file=single, dry_run=args.dry_run)
            if args.dry_run:
                print("DRY-RUN:", " ".join(cmd))
        return 0
    except BenchError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
