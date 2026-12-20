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

"""Unit tests for the 43-query ClickBench suite, schema, S3 persistence, and Schema v1 receipt.

Run with: python3 -m unittest benchmarks/clickbench/test_clickbench.py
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

from benchmarks.clickbench.prepare import main as prepare_main  # noqa: E402
from benchmarks.clickbench.queries import (  # noqa: E402
    DEFAULT_QUERIES_FILE,
    HARDWARE_TARGET,
    HITS_COLUMNS,
    NONDETERMINISTIC_QIDS,
    load_queries,
    smoke_hits_select_sql,
)
from benchmarks.clickbench.run import main as run_main, select_queries  # noqa: E402
from benchmarks.common import build_s3_sync_cmd, validate_suite_receipt  # noqa: E402


class ClickBenchCatalogTest(unittest.TestCase):
    def test_43_official_queries_present_and_numbered(self):
        queries = load_queries(DEFAULT_QUERIES_FILE)
        self.assertEqual(len(queries), 43)
        self.assertEqual(queries[0].id, "q00")
        self.assertEqual(queries[-1].id, "q42")
        for q in queries:
            self.assertTrue(q.sql.upper().startswith("SELECT"), q.id)
            self.assertIn("FROM hits", q.sql, q.id)
        q17 = next(q for q in queries if q.id == "q17")
        self.assertIn("q17", NONDETERMINISTIC_QIDS)
        self.assertFalse(q17.deterministic_result)

    def test_105_column_schema_and_smoke_sql(self):
        self.assertEqual(len(HITS_COLUMNS), 105)
        col_names = [name for name, _ in HITS_COLUMNS]
        self.assertEqual(len(col_names), len(set(col_names)))
        sql = smoke_hits_select_sql(rows=20)
        for name in col_names:
            self.assertIn(f"AS {name}", sql)
        self.assertIn("c6a.4xlarge", HARDWARE_TARGET)

    def test_filter_selection(self):
        queries = load_queries(DEFAULT_QUERIES_FILE)
        picked = select_queries(queries, ["q00", "q28", "q42"])
        self.assertEqual([q.id for q in picked], ["q00", "q28", "q42"])


class ClickBenchPrepareAndRunnerTest(unittest.TestCase):
    def test_s3_persistence_dry_run_single_and_partitioned(self):
        cmd_part = build_s3_sync_cmd(
            Path("/data/cb"), "s3://example-bucket/clickbench/partitioned/", direction="pull"
        )
        self.assertEqual(
            cmd_part,
            ["aws", "s3", "sync", "s3://example-bucket/clickbench/partitioned/", "/data/cb"],
        )
        cmd_single = build_s3_sync_cmd(
            Path("/data/cb/hits.parquet"),
            "s3://example-bucket/clickbench/hits.parquet",
            direction="push",
            single_file=True,
        )
        self.assertEqual(
            cmd_single,
            [
                "aws",
                "s3",
                "cp",
                "/data/cb/hits.parquet",
                "s3://example-bucket/clickbench/hits.parquet",
            ],
        )
        rc = prepare_main(
            [
                "--layout",
                "partitioned",
                "--data-dir",
                "/tmp/cb-dry",
                "--s3-uri",
                "s3://example-bucket/clickbench/partitioned/",
                "--pull",
                "--dry-run",
            ]
        )
        self.assertEqual(rc, 0)

    @unittest.skipIf(sys.platform == "win32", "requires POSIX mock executable")
    def test_runner_smoke_cold_hot1_hot2_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            mock_goose = tmp_path / "goose"
            mock_goose.write_text(
                "#!/bin/sh\n"
                "case \"$*\" in\n"
                "  *COPY*)\n"
                "    out=$(printf '%s' \"$*\" | sed -n \"s/.*TO '\\([^']*\\)'.*/\\1/p\")\n"
                "    touch \"$out\"\n"
                "    echo '{\"rows\":[[1]],\"wall_ms\":1.0}'\n"
                "    ;;\n"
                "  *)\n"
                "    echo '{\"rows\":[[200]],\"wall_ms\":3.5}'\n"
                "    ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            mock_goose.chmod(0o755)
            out_json = tmp_path / "cb.json"
            out_md = tmp_path / "cb.md"
            rc = run_main(
                [
                    "--smoke",
                    "--layout",
                    "partitioned",
                    "--goose",
                    str(mock_goose),
                    "--filter",
                    "q00",
                    "--filter",
                    "q01",
                    "--hot-runs",
                    "2",
                    "--allow-busy",
                    "--out",
                    str(out_json),
                    "--markdown",
                    str(out_md),
                ]
            )
            self.assertEqual(rc, 0)
            receipt = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertEqual(validate_suite_receipt(receipt, expected_suite="clickbench"), [])
            self.assertEqual(receipt["meta"]["hardware_target"], HARDWARE_TARGET)
            self.assertEqual(receipt["summary"]["total_cases"], 2)
            self.assertEqual(len(receipt["cases"][0]["hot_ms"]), 2)
            self.assertEqual(run_main(["--validate", str(out_json)]), 0)
            self.assertTrue(out_md.is_file())


if __name__ == "__main__":
    unittest.main()
