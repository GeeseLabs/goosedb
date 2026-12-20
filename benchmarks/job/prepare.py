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

"""Prepare the 21 IMDb Parquet tables for the Join Order Benchmark (JOB 113Q).

Usage:
  # Offline synthetic smoke dataset (no download required):
  python3 benchmarks/job/prepare.py --smoke --data-dir benchmarks/job/data-smoke

  # Pull prebuilt Parquet tables from an S3 cache:
  python3 benchmarks/job/prepare.py --data-dir benchmarks/job/data --s3-cache s3://bucket/job/parquet/ --pull

  # Download official IMDb CSV archive (imdb.tgz), convert to Parquet, and optionally push to S3:
  python3 benchmarks/job/prepare.py --data-dir benchmarks/job/data --s3-cache s3://bucket/job/parquet/ --push
"""

from __future__ import annotations

import argparse
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO_ROOT = HERE.parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.common import (  # noqa: E402
    BenchError,
    default_duckdb_python,
    default_goose,
    run_duckdb_sql,
    run_goose_sql,
    run_s3_sync,
    write_goosefile_tables,
)
from benchmarks.job.schema import JOB_TABLES, smoke_select_sql  # noqa: E402

DEFAULT_DATA_DIR = HERE / "data"
IMDB_ARCHIVE_URL = "https://event.cwi.nl/da/job/imdb.tgz"


def write_smoke_dataset(
    data_dir: Path,
    *,
    goose_bin: str | None = None,
    duckdb_python: str | None = None,
    threads: int = 4,
) -> Path:
    """Materialize deterministic synthetic Parquet files for all 21 IMDb tables."""
    data_dir.mkdir(parents=True, exist_ok=True)
    goose = goose_bin or default_goose()
    use_goose = Path(goose).is_file() or bool(shutil.which(goose))
    duck_py = duckdb_python or default_duckdb_python()
    if not use_goose and not duck_py:
        raise BenchError("Neither goose binary nor DuckDB Python package found to write Parquet files")

    table_uris: dict[str, str] = {}
    for table in sorted(JOB_TABLES):
        out_pq = data_dir / f"{table}.parquet"
        uri_esc = str(out_pq).replace("'", "''")
        sql = f"COPY ({smoke_select_sql(table)}) TO '{uri_esc}' (FORMAT PARQUET)"
        if use_goose:
            run_goose_sql(goose, sql, threads=threads, timeout=60.0, ordered=False)
        else:
            run_duckdb_sql(sql, threads=threads, timeout=60.0, ordered=False, duckdb_python=duck_py)
        table_uris[table] = str(out_pq.resolve())

    return write_goosefile_tables(data_dir / "Goosefile.toml", table_uris)


def build_csv_to_parquet_sql(
    csv_path: Path,
    out_pq: Path,
    cols: list[tuple[str, str]],
) -> str:
    """Build the DuckDB COPY SQL for converting one headerless IMDb CSV into ZSTD Parquet."""
    col_spec = ", ".join(f"'{name}': '{ctype}'" for name, ctype in cols)
    csv_esc = str(csv_path).replace("'", "''")
    pq_esc = str(out_pq).replace("'", "''")
    # DuckDB SQL string literals do not backslash-escape; pass a single backslash character.
    return (
        f"COPY (SELECT * FROM read_csv('{csv_esc}', header=false, delim=',', quote='\"', "
        f"escape='\\', nullstr='', columns={{{col_spec}}})) "
        f"TO '{pq_esc}' (FORMAT PARQUET, COMPRESSION ZSTD)"
    )


def convert_imdb_csvs_to_parquet(
    csv_dir: Path,
    data_dir: Path,
    *,
    duckdb_python: str | None = None,
    threads: int = 8,
) -> Path:
    """Convert extracted IMDb CSV files (`<table>.csv`) into typed Parquet files via DuckDB."""
    py = duckdb_python or default_duckdb_python()
    if not py:
        raise BenchError(
            "Converting IMDb CSV archive requires DuckDB Python (`pip install duckdb` or set DUCKDB_PYTHON)"
        )
    data_dir.mkdir(parents=True, exist_ok=True)
    table_uris: dict[str, str] = {}
    for table, cols in sorted(JOB_TABLES.items()):
        csv_path = csv_dir / f"{table}.csv"
        if not csv_path.is_file():
            raise BenchError(f"missing expected IMDb CSV file: {csv_path}")
        out_pq = data_dir / f"{table}.parquet"
        sql = build_csv_to_parquet_sql(csv_path, out_pq, cols)
        run_duckdb_sql(sql, threads=threads, timeout=600.0, ordered=False, duckdb_python=py)
        table_uris[table] = str(out_pq.resolve())
        print(f"converted {table}.csv -> {out_pq}", flush=True)
    return write_goosefile_tables(data_dir / "Goosefile.toml", table_uris)


def verify_data_dir(data_dir: Path) -> dict[str, str]:
    """Verify all 21 IMDb Parquet tables exist and return `{table: path}` mapping."""
    missing = [t for t in sorted(JOB_TABLES) if not (data_dir / f"{t}.parquet").is_file()]
    if missing:
        raise BenchError(f"missing JOB Parquet table(s) in {data_dir}: {', '.join(missing)}")
    return {t: str((data_dir / f"{t}.parquet").resolve()) for t in sorted(JOB_TABLES)}


def download_archive(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    print(f"downloading {url} -> {dest}", flush=True)
    if shutil.which("curl"):
        subprocess.run(["curl", "-fSL", "-o", str(dest), url], check=True)
    else:
        urllib.request.urlretrieve(url, dest)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR)
    parser.add_argument("--smoke", action="store_true", help="generate small synthetic 21-table Parquet dataset offline")
    parser.add_argument("--archive", type=Path, default=None, help="local path to imdb.tgz (skips HTTP download)")
    parser.add_argument("--url", default=IMDB_ARCHIVE_URL, help="URL for imdb.tgz")
    parser.add_argument("--s3-cache", default=None, help="optional S3 prefix (e.g. s3://bucket/job/parquet/)")
    parser.add_argument("--pull", action="store_true", help="pull prebuilt Parquet tables from --s3-cache")
    parser.add_argument("--push", action="store_true", help="push prepared Parquet tables to --s3-cache")
    parser.add_argument("--dry-run", action="store_true", help="print S3 commands without executing")
    parser.add_argument("--goose", default=None, help="goose binary for --smoke Parquet generation")
    parser.add_argument("--duckdb-python", default=None, help="Python executable with duckdb installed")
    parser.add_argument("--threads", type=int, default=8)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        if args.pull:
            if not args.s3_cache:
                raise BenchError("--pull requires --s3-cache s3://...")
            cmd = run_s3_sync(args.data_dir, args.s3_cache, direction="pull", dry_run=args.dry_run)
            if args.dry_run:
                print("DRY-RUN:", " ".join(cmd))
                return 0
            tables = verify_data_dir(args.data_dir)
            write_goosefile_tables(args.data_dir / "Goosefile.toml", tables)
            print(f"pulled 21 JOB tables into {args.data_dir}")
            return 0

        if args.smoke:
            gf = write_smoke_dataset(
                args.data_dir,
                goose_bin=args.goose,
                duckdb_python=args.duckdb_python,
                threads=args.threads,
            )
            print(f"wrote 21 synthetic JOB smoke tables -> {gf}")
        else:
            with tempfile.TemporaryDirectory(prefix="goose-job-prep-") as tmp:
                tmp_path = Path(tmp)
                archive = args.archive
                if archive is None:
                    archive = tmp_path / "imdb.tgz"
                    download_archive(args.url, archive)
                csv_dir = tmp_path / "csv"
                csv_dir.mkdir()
                with tarfile.open(archive, "r:*") as tf:
                    tf.extractall(csv_dir)
                gf = convert_imdb_csvs_to_parquet(
                    csv_dir,
                    args.data_dir,
                    duckdb_python=args.duckdb_python,
                    threads=args.threads,
                )
                print(f"prepared 21 JOB Parquet tables -> {gf}")

        if args.push:
            if not args.s3_cache:
                raise BenchError("--push requires --s3-cache s3://...")
            cmd = run_s3_sync(args.data_dir, args.s3_cache, direction="push", dry_run=args.dry_run)
            if args.dry_run:
                print("DRY-RUN:", " ".join(cmd))
        return 0
    except BenchError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
