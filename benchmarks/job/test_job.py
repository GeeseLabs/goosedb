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

"""Unit tests for the 113-query Join Order Benchmark (JOB) suite.

Run with: python3 -m unittest benchmarks/job/test_job.py
"""

from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.common import build_s3_sync_cmd, validate_suite_receipt  # noqa: E402
from benchmarks.job.prepare import (  # noqa: E402
    build_csv_to_parquet_sql,
    main as prepare_main,
)
from benchmarks.job.run import DEFAULT_QUERIES_DIR, main as run_main, select_queries  # noqa: E402
from benchmarks.job.schema import (  # noqa: E402
    JOB_TABLES,
    discover_queries,
    smoke_rows_for_table,
    smoke_select_sql,
)


class JobCatalogTest(unittest.TestCase):
    def test_113_official_queries_present_and_sorted(self):
        queries = discover_queries(DEFAULT_QUERIES_DIR)
        self.assertEqual(len(queries), 113)
        self.assertEqual(queries[0][0], "1a")
        self.assertEqual(queries[-1][0], "33c")
        for qid, path in queries:
            sql = path.read_text(encoding="utf-8").strip()
            self.assertTrue(sql.upper().startswith("SELECT"), f"{qid}: {sql[:40]!r}")

    def test_21_imdb_tables_and_smoke_sql_match_column_counts(self):
        self.assertEqual(len(JOB_TABLES), 21)
        for table, cols in JOB_TABLES.items():
            rows = smoke_rows_for_table(table)
            self.assertTrue(rows, table)
            for row in rows:
                self.assertEqual(len(row), len(cols), f"{table} row width mismatch")
            sql = smoke_select_sql(table)
            for col_name, _ in cols:
                self.assertIn(f"AS {col_name}", sql)

    def test_query_filter_selection(self):
        queries = discover_queries(DEFAULT_QUERIES_DIR)
        picked = select_queries(queries, ["1a", "33c"])
        self.assertEqual([qid for qid, _ in picked], ["1a", "33c"])

    def test_csv_to_parquet_sql_uses_single_backslash_escape(self):
        sql = build_csv_to_parquet_sql(
            Path("/tmp/title.csv"), Path("/tmp/title.parquet"), JOB_TABLES["title"]
        )
        self.assertIn("escape='\\'", sql)
        self.assertNotIn("escape='\\\\'", sql)


class JobPrepareAndRunnerTest(unittest.TestCase):
    def test_s3_cache_dry_run_commands(self):
        cmd = build_s3_sync_cmd(Path("/tmp/job"), "s3://example-bucket/job/", direction="pull")
        self.assertEqual(cmd, ["aws", "s3", "sync", "s3://example-bucket/job/", "/tmp/job"])
        rc = prepare_main(
            [
                "--data-dir",
                "/tmp/job-dry",
                "--s3-cache",
                "s3://example-bucket/job/",
                "--pull",
                "--dry-run",
            ]
        )
        self.assertEqual(rc, 0)

    @unittest.skipIf(sys.platform == "win32", "requires POSIX mock executable")
    def test_runner_smoke_with_mock_goose_validates_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            mock_goose = tmp_path / "goose"
            mock_goose.write_text(
                "#!/bin/sh\n"
                "sql=''\n"
                "while [ $# -gt 0 ]; do\n"
                "  if [ \"$1\" = '-f' ]; then shift; sql=$(cat \"$1\"); fi\n"
                "  shift\n"
                "done\n"
                "case \"$sql\" in\n"
                "  *COPY*)\n"
                "    out=$(printf '%s' \"$sql\" | sed -n \"s/.*TO '\\([^']*\\)'.*/\\1/p\")\n"
                "    touch \"$out\"\n"
                "    echo '{\"rows\":[[1]],\"wall_ms\":1.0}'\n"
                "    ;;\n"
                "  *)\n"
                "    echo '{\"rows\":[[\"(co-production)\",\"Shrek 2\",2004]],\"wall_ms\":4.2}'\n"
                "    ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            mock_goose.chmod(0o755)
            out_json = tmp_path / "job.json"
            out_md = tmp_path / "job.md"
            rc = run_main(
                [
                    "--smoke",
                    "--goose",
                    str(mock_goose),
                    "--filter",
                    "1a",
                    "--filter",
                    "2a",
                    "--warmup",
                    "0",
                    "--runs",
                    "1",
                    "--allow-busy",
                    "--out",
                    str(out_json),
                    "--markdown",
                    str(out_md),
                ]
            )
            self.assertEqual(rc, 0)
            receipt = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(validate_suite_receipt(receipt, expected_suite="job"), [])
            self.assertEqual(receipt["summary"]["total_cases"], 2)
            self.assertEqual(receipt["summary"]["passed"], 2)
            self.assertEqual(run_main(["--validate", str(out_json)]), 0)
            self.assertTrue(out_md.is_file())


if __name__ == "__main__":
    unittest.main()
