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

"""Generate (if needed) a small-scale TPC-DS Parquet dataset + 99-query manifest for `cargo x bench --query-suite`."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
from pathlib import Path

TABLES = (
    "call_center",
    "catalog_page",
    "catalog_returns",
    "catalog_sales",
    "customer",
    "customer_address",
    "customer_demographics",
    "date_dim",
    "household_demographics",
    "income_band",
    "inventory",
    "item",
    "promotion",
    "reason",
    "ship_mode",
    "store",
    "store_returns",
    "store_sales",
    "time_dim",
    "warehouse",
    "web_page",
    "web_returns",
    "web_sales",
    "web_site",
)

MANIFEST_VERSION = 1

# Every TPC-DS query compares bit-for-bit across warmup and timed iterations, except DS39's
# coefficient-of-variation columns (`cov1`, `cov` = STDDEV_SAMP / AVG): parallel Chan variance
# merges across drivers can differ by 1 ULP depending on morsel reduction order.
FLOAT_TOLERANCES = {
    "DS39": {
        "columns": [4, 9],
        "ulp": 4,
        "justification": "parallel drivers merge Chan STDDEV_SAMP states in arbitrary order for cov1 and cov",
    },
}


def generate_dataset(data_dir: Path, sf: float, duckdb_bin: str | None) -> dict[str, object]:
    data_dir.mkdir(parents=True, exist_ok=True)
    export_sql_parts = [
        "INSTALL tpcds;",
        "LOAD tpcds;",
        f"CALL dsdgen(sf={sf});",
    ]
    for tbl in TABLES:
        out_pq = (data_dir / f"{tbl}.parquet").as_posix()
        export_sql_parts.append(
            f"COPY {tbl} TO '{out_pq}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 122880);"
        )
    export_sql = "\n".join(export_sql_parts)

    queries_sql = "LOAD tpcds; SELECT query_nr, query FROM tpcds_queries() ORDER BY query_nr;"
    rows_sql = "SELECT " + ", ".join(f"(SELECT COUNT(*) FROM {t}) AS {t}" for t in TABLES) + ";"

    try:
        import duckdb  # type: ignore[import-not-found]
    except ImportError:
        duckdb = None

    if duckdb is not None and not duckdb_bin:
        con = duckdb.connect(":memory:")
        con.execute(export_sql)
        q_rows = con.execute(queries_sql).fetchall()
        cnt_row = con.execute(rows_sql).fetchone()
        con.close()
        queries = {
            f"DS{int(qnr):02d}": sql.strip().rstrip(";")
            for qnr, sql in q_rows
        }
        table_rows = {tbl: int(cnt_row[i]) for i, tbl in enumerate(TABLES)}
    else:
        exe = duckdb_bin or shutil.which("duckdb")
        if not exe:
            raise RuntimeError(
                "Generating TPC-DS requires either the Python `duckdb` package or `duckdb` CLI in PATH "
                "(or pass --duckdb-bin). Once cached in data_dir, DuckDB is no longer needed."
            )
        full_sql = export_sql + "\n" + rows_sql
        p_gen = subprocess.run([exe, "-json", "-c", full_sql], capture_output=True, text=True, check=True)
        # Last JSON array in stdout is the row-count query result.
        cnt_data = json.loads(p_gen.stdout.strip().splitlines()[-1])
        table_rows = {tbl: int(cnt_data[0][tbl]) for tbl in TABLES}
        p_q = subprocess.run([exe, "-json", "-c", queries_sql], capture_output=True, text=True, check=True)
        q_data = json.loads(p_q.stdout)
        queries = {
            f"DS{int(r['query_nr']):02d}": r["query"].strip().rstrip(";")
            for r in q_data
        }

    (data_dir / "queries.json").write_text(json.dumps(queries, indent=2) + "\n")
    meta = {
        "version": MANIFEST_VERSION,
        "sf": sf,
        "rows": table_rows,
    }
    (data_dir / "manifest.json").write_text(json.dumps(meta, indent=2) + "\n")
    return meta


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("data_dir", type=Path, help="Cache directory for TPC-DS Parquet + queries.json")
    parser.add_argument("--sf", type=float, default=1.0, help="TPC-DS scale factor (default: 1.0)")
    parser.add_argument("--duckdb-bin", default=None, help="Optional path to duckdb CLI binary")
    parser.add_argument(
        "--memory-limit-bytes",
        type=int,
        default=4 << 30,
        help="Query memory limit in bytes (default: 4 GiB)",
    )
    parser.add_argument("--out", type=Path, default=None, help="Optional output path (defaults to stdout)")
    args = parser.parse_args()

    data_dir = args.data_dir.resolve()
    manifest_path = data_dir / "manifest.json"
    queries_path = data_dir / "queries.json"

    need_gen = True
    meta: dict[str, object] = {}
    if manifest_path.is_file() and queries_path.is_file():
        meta = json.loads(manifest_path.read_text())
        if (
            meta.get("version") == MANIFEST_VERSION
            and float(meta.get("sf", -1.0)) == float(args.sf)
            and all((data_dir / f"{t}.parquet").is_file() for t in TABLES)
        ):
            need_gen = False

    if need_gen:
        meta = generate_dataset(data_dir, args.sf, args.duckdb_bin)

    queries = json.loads(queries_path.read_text())
    tables: dict[str, dict[str, object]] = {}
    total_bytes = 0
    for tbl in TABLES:
        pq = data_dir / f"{tbl}.parquet"
        sz = pq.stat().st_size
        total_bytes += sz
        tables[tbl] = {
            "format": "parquet",
            "files": [str(pq)],
            "file_sizes": {str(pq): sz},
        }

    rows_map = meta.get("rows") or {}
    input_rows = int(rows_map.get("store_sales", sum(int(v) for v in rows_map.values()) or 1))
    sf_label = str(int(args.sf)) if float(args.sf).is_integer() else str(args.sf)
    suite = {
        "dataset": f"tpcds-sf{sf_label}",
        "memory_limit_bytes": args.memory_limit_bytes,
        "input_rows": input_rows,
        "input_bytes": total_bytes,
        "tables": tables,
        "queries": queries,
        "float_tolerances": FLOAT_TOLERANCES,
    }
    text = json.dumps(suite, indent=2) + "\n"
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(text)
    else:
        print(text, end="")


if __name__ == "__main__":
    main()
