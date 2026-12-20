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

"""Unit tests for the property-based performance benchmark suite (P1-P5).

Run with: python3 -m unittest benchmarks/perf_props/test_perf_props.py
"""

from __future__ import annotations

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from benchmarks.common import (  # noqa: E402
    build_suite_receipt,
    canonicalize_value,
    hash_rows,
    make_empty_case,
    render_markdown_summary,
    run_goose_sql,
    validate_suite_receipt,
)
from benchmarks.perf_props.generators import (  # noqa: E402
    build_wide_schema_sql,
    evaluate_invariants,
    generate_all_cases,
    subquadratic_step_limit,
)
from benchmarks.perf_props.run import main, parse_args  # noqa: E402


def _mock_rec(case, *, median_ms=10.0, cpu=8.0, rss=128.0, res_hash="abcd1234abcd1234"):
    rec = make_empty_case(case.id, case.group, case.name, case.sql)
    rec.update(
        cold_ms=median_ms * 1.1,
        hot_ms=[median_ms, median_ms],
        median_ms=median_ms,
        min_ms=median_ms,
        max_ms=median_ms,
        peak_rss_mib=rss,
        cpu_avg_cores=cpu,
        row_count=1,
        result_hash=res_hash,
        status="ok",
    )
    return rec


class GeneratorTest(unittest.TestCase):
    def test_seeded_generation_is_deterministic(self):
        a = generate_all_cases("smoke", seed=42)
        b = generate_all_cases("smoke", seed=42)
        self.assertEqual([c.id for c in a], [c.id for c in b])
        self.assertEqual([c.sql for c in a], [c.sql for c in b])

    def test_all_properties_are_covered(self):
        cases = generate_all_cases("full", seed=2026, max_width=32768)
        props = {c.property_id for c in cases}
        self.assertEqual(props, {"P1", "P2", "P3", "P4"})
        ids = [c.id for c in cases]
        self.assertEqual(len(ids), len(set(ids)))
        self.assertIn("p4-width-16384", ids)
        self.assertIn("p4-width-32768", ids)

    def test_wide_schema_generator_exact_column_count(self):
        sql = build_wide_schema_sql(256)
        self.assertIn("c1 INT", sql)
        self.assertIn("c256 INT", sql)
        self.assertIn("SELECT c1, c128, c256 FROM wide_256", sql)


class InvariantEvaluatorTest(unittest.TestCase):
    def test_p1_detects_hash_mismatch_and_asymmetry(self):
        cases = generate_all_cases("full", seed=1, properties={"P1"})
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=10.0) for c in cases]
        recs[1]["median_ms"] = 25.0  # 2.5x > 1.5x limit
        recs[1]["result_hash"] = "different0000000"
        evaluate_invariants(recs, idx, profile="full", threads=16)
        self.assertEqual(recs[0]["status"], "failed")
        names = {a["name"]: a["passed"] for a in recs[0]["assertions"]}
        self.assertFalse(names["p1_hash_equivalence"])
        self.assertFalse(names["p1_symmetry_ratio"])

    def test_p2_detects_sibling_parity_violation(self):
        cases = generate_all_cases("full", seed=1, properties={"P2"})
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=10.0) for c in cases]
        recs[0]["median_ms"] = 30.0  # 3.0x > 2.0x limit
        evaluate_invariants(recs, idx, profile="full", threads=16)
        self.assertEqual(recs[0]["status"], "failed")
        names = {a["name"]: a["passed"] for a in recs[0]["assertions"]}
        self.assertFalse(names["p2_sibling_parity"])

    def test_p3_detects_parallelism_collapse(self):
        cases = generate_all_cases("full", seed=1, properties={"P3"})
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=100.0, cpu=1.2) for c in cases]
        evaluate_invariants(recs, idx, profile="full", threads=16)
        self.assertTrue(all(r["status"] == "failed" for r in recs))
        self.assertFalse(recs[0]["assertions"][0]["passed"])

    def test_p4_detects_quadratic_scaling_and_rss_cap(self):
        cases = generate_all_cases("full", seed=1, properties={"P4"}, max_width=1024)
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=10.0, rss=100.0) for c in cases]
        for r in recs:
            if r["id"] == "p4-rows-4x":
                r["median_ms"] = 120.0  # 12x > 8x limit
            if r["id"] == "p4-width-1024":
                r["peak_rss_mib"] = 5000.0
        evaluate_invariants(recs, idx, profile="full", threads=16, max_rss_mib=4096.0)
        by_id = {r["id"]: r for r in recs}
        self.assertEqual(by_id["p4-rows-4x"]["status"], "failed")
        self.assertEqual(by_id["p4-width-1024"]["status"], "failed")

    def test_p5_detects_baseline_regression(self):
        cases = generate_all_cases("full", seed=1, properties={"P1"})[:2]
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=10.0) for c in cases]
        recs[0]["ratio_vs_baseline"] = 1.4
        evaluate_invariants(recs, idx, profile="full", threads=16, max_regression=1.25)
        self.assertEqual(recs[0]["status"], "failed")
        self.assertEqual(recs[1]["status"], "ok")

    def test_p5_still_runs_when_p1_fails_and_p4_2x_step_catches_quadratic(self):
        # P1 fails on symmetry + P5 fails on DuckDB hash & baseline regression: all must be reported.
        p1_cases = generate_all_cases("full", seed=1, properties={"P1"})[:2]
        p4_cases = generate_all_cases("full", seed=1, properties={"P4"}, max_width=32768)
        cases = p1_cases + p4_cases
        idx = {c.id: c for c in cases}
        recs = [_mock_rec(c, median_ms=10.0, rss=100.0) for c in cases]
        by_id = {r["id"]: r for r in recs}
        by_id[p1_cases[1].id]["median_ms"] = 30.0
        by_id[p1_cases[0].id]["hash_match"] = False
        by_id[p1_cases[0].id]["duckdb_hash"] = "0000000000000000"
        by_id[p1_cases[0].id]["ratio_vs_baseline"] = 1.5
        # RSS failure on intermediate width 1024 must NOT drop it from scaling chain;
        # 16384 -> 32768 is a 2x step so 4.0x slowdown is quadratic and must fail.
        by_id["p4-width-256"]["median_ms"] = 10.0
        by_id["p4-width-1024"]["median_ms"] = 40.0
        by_id["p4-width-1024"]["peak_rss_mib"] = 5000.0
        by_id["p4-width-4096"]["median_ms"] = 160.0
        by_id["p4-width-16384"]["median_ms"] = 640.0
        by_id["p4-width-32768"]["median_ms"] = 2560.0  # 4.0x on a 2x step = quadratic!

        evaluate_invariants(recs, idx, profile="full", threads=16, max_rss_mib=4096.0)
        p1_assertions = {a["name"]: a["passed"] for a in by_id[p1_cases[0].id]["assertions"]}
        self.assertFalse(p1_assertions["p1_symmetry_ratio"])
        self.assertFalse(p1_assertions["p5_duckdb_hash_match"])
        self.assertFalse(p1_assertions["p5_baseline_regression"])
        # 1024 -> 4096 still compared against 1024 (4.0x <= 10.0x), NOT 256 (16.0x)!
        w4096_scale = next(
            a for a in by_id["p4-width-4096"]["assertions"] if a["name"] == "p4_subquadratic_scaling"
        )
        self.assertTrue(w4096_scale["passed"], w4096_scale)
        self.assertIn("p4-width-1024 -> p4-width-4096", w4096_scale["detail"])
        # 16384 -> 32768 (2x step) with 4.0x slowdown exceeds subquadratic limit (< 4.0).
        self.assertLess(subquadratic_step_limit(2.0, 10.0), 4.0)
        w32k_scale = next(
            a for a in by_id["p4-width-32768"]["assertions"] if a["name"] == "p4_subquadratic_scaling"
        )
        self.assertFalse(w32k_scale["passed"], w32k_scale)


class ReceiptAndRunnerTest(unittest.TestCase):
    def test_receipt_schema_validation_and_markdown(self):
        cases = generate_all_cases("smoke", seed=7, properties={"P1"})[:2]
        recs = [_mock_rec(c, median_ms=12.5) for c in cases]
        meta = {
            "git_sha": "abcdef12",
            "date_utc": "2026-12-20T00:00:00Z",
            "hardware": "16 vCPU x86_64 Linux",
            "hardware_target": "quiet dedicated host",
            "threads": 16,
            "build_profile": "release",
            "warmup_runs": 1,
            "measured_runs": 3,
            "engine": "goose",
            "profile": "smoke",
            "seed": 7,
            "dataset": "synthetic-seed-7",
        }
        receipt = build_suite_receipt("perf-props", meta, recs)
        self.assertEqual(validate_suite_receipt(receipt, expected_suite="perf-props"), [])
        md = render_markdown_summary(receipt)
        self.assertIn("`perf-props`", md)
        self.assertIn(cases[0].id, md)

        bad = copy.deepcopy(receipt)
        bad["schema_version"] = 99
        self.assertTrue(validate_suite_receipt(bad))

    def test_unordered_vs_ordered_hash(self):
        _, h1 = hash_rows([[1, "a"], [2, "b"]], ordered=True)
        _, h2 = hash_rows([[2, "b"], [1, "a"]], ordered=True)
        self.assertNotEqual(h1, h2)
        _, u1 = hash_rows([[1, "a"], [2, "b"]], ordered=False)
        _, u2 = hash_rows([[2, "b"], [1, "a"]], ordered=False)
        self.assertEqual(u1, u2)

    @unittest.skipIf(sys.platform == "win32", "requires POSIX mock executable")
    def test_runner_smoke_with_mock_goose_and_baseline(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            mock_goose = tmp_path / "goose"
            mock_goose.write_text(
                "#!/bin/sh\n"
                "echo '{\"rows\":[[42,100]],\"wall_ms\":5.0}'\n",
                encoding="utf-8",
            )
            mock_goose.chmod(0o755)
            out_json = tmp_path / "r1.json"
            out_md = tmp_path / "r1.md"
            rc = main(
                [
                    "--goose",
                    str(mock_goose),
                    "--profile",
                    "smoke",
                    "--property",
                    "P1",
                    "--filter",
                    "p1-commute",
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
            self.assertTrue(out_json.is_file())
            self.assertTrue(out_md.is_file())
            self.assertEqual(main(["--validate", str(out_json)]), 0)
            # Re-run using r1.json as baseline -> 1.0x ratio passes.
            out_json2 = tmp_path / "r2.json"
            rc2 = main(
                [
                    "--goose",
                    str(mock_goose),
                    "--profile",
                    "smoke",
                    "--property",
                    "P1",
                    "--filter",
                    "p1-commute",
                    "--warmup",
                    "0",
                    "--runs",
                    "1",
                    "--allow-busy",
                    "--baseline",
                    str(out_json),
                    "--out",
                    str(out_json2),
                ]
            )
            self.assertEqual(rc2, 0)
            r2 = json.loads(out_json2.read_text(encoding="utf-8"))
            self.assertEqual(r2["summary"]["baseline_regressions"], 0)
            self.assertEqual(r2["cases"][0]["ratio_vs_baseline"], 1.0)

    def test_canonicalize_inf_nan_and_decimals(self):
        self.assertEqual(canonicalize_value("Infinity"), canonicalize_value(float("inf")))
        self.assertEqual(canonicalize_value("-Infinity"), canonicalize_value(float("-inf")))
        self.assertEqual(canonicalize_value("NaN"), canonicalize_value(float("nan")))
        self.assertEqual(canonicalize_value("1.50"), "1.5")
        self.assertEqual(canonicalize_value("1.50"), canonicalize_value(1.5))
        self.assertEqual(canonicalize_value("-0.00"), "0")
        self.assertEqual(canonicalize_value("0.00"), "0")
        self.assertEqual(canonicalize_value("100.00"), "100")
        self.assertEqual(canonicalize_value("007"), "007")

    @unittest.skipIf(sys.platform == "win32", "requires POSIX mock executable")
    def test_wide_16k_sql_passes_via_file_without_e2big(self):
        wide_sql = build_wide_schema_sql(16384)
        self.assertGreater(len(wide_sql), 131072)  # exceeds Linux MAX_ARG_STRLEN (128 KiB)
        with tempfile.TemporaryDirectory() as tmp:
            mock_goose = Path(tmp) / "goose"
            mock_goose.write_text(
                "#!/bin/sh\n"
                "sql_file=''\n"
                "while [ $# -gt 0 ]; do\n"
                "  if [ \"$1\" = '-f' ]; then shift; sql_file=\"$1\"; fi\n"
                "  shift\n"
                "done\n"
                "[ -f \"$sql_file\" ] || exit 9\n"
                "echo '{\"rows\":[[1,8192,16384]],\"wall_ms\":12.0}'\n",
                encoding="utf-8",
            )
            mock_goose.chmod(0o755)
            res = run_goose_sql(str(mock_goose), wide_sql, threads=1, timeout=10.0)
            self.assertEqual(res.row_count, 1)

    @unittest.skipIf(sys.platform == "win32", "requires POSIX mock executable")
    def test_prev_bin_missing_or_failing_fails_explicitly(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            good_goose = tmp_path / "goose-good"
            good_goose.write_text("#!/bin/sh\necho '{\"rows\":[[1]],\"wall_ms\":5.0}'\n", encoding="utf-8")
            good_goose.chmod(0o755)
            bad_goose = tmp_path / "goose-bad"
            bad_goose.write_text("#!/bin/sh\necho boom >&2\nexit 1\n", encoding="utf-8")
            bad_goose.chmod(0o755)
            rc_missing = main(
                [
                    "--goose",
                    str(good_goose),
                    "--prev-bin",
                    str(tmp_path / "nonexistent"),
                    "--profile",
                    "smoke",
                    "--property",
                    "P1",
                    "--filter",
                    "p1-commute",
                    "--allow-busy",
                ]
            )
            self.assertEqual(rc_missing, 2)
            out_json = tmp_path / "prev-fail.json"
            rc_fail = main(
                [
                    "--goose",
                    str(good_goose),
                    "--prev-bin",
                    str(bad_goose),
                    "--profile",
                    "smoke",
                    "--property",
                    "P1",
                    "--filter",
                    "p1-commute",
                    "--warmup",
                    "0",
                    "--runs",
                    "1",
                    "--allow-busy",
                    "--out",
                    str(out_json),
                ]
            )
            self.assertEqual(rc_fail, 1)
            receipt = json.loads(out_json.read_text(encoding="utf-8"))
            self.assertTrue(
                any(
                    a["name"] == "p5_prev_bin_execution" and not a["passed"]
                    for a in receipt["cases"][0]["assertions"]
                )
            )

    def test_parse_args_defaults(self):
        args = parse_args(["--profile", "full", "--engine", "both", "--seed", "99"])
        self.assertEqual(args.profile, "full")
        self.assertEqual(args.engine, "both")
        self.assertEqual(args.seed, 99)


if __name__ == "__main__":
    unittest.main()
