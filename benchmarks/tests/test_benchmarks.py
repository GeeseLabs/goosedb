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

"""Offline deterministic unit tests for the public reproducible benchmark suite."""

from __future__ import annotations

import base64
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from benchmarks.datasets.manifest import (
    PLACEHOLDER_BUCKET,
    build_directory_manifest,
    dataset_s3_uri,
    load_suite_queries,
    verify_directory_manifest,
)
from benchmarks.datasets.tpcds_ds39_split import (
    normalize_tpcds_queries,
    rollup_ds39_results,
    split_sql_statements,
)
from benchmarks.profiles.cache import evict_and_verify_cold_by_path
from benchmarks.profiles.metrics import (
    compute_suite_scorecard,
    load_hardware_config,
    load_profiles_config,
    render_scorecard_markdown,
)
from benchmarks.profiles.telemetry import extract_profile_io_and_spill
from benchmarks.runners.cloud_provisioner import build_nvme_raid0_userdata, build_tier_launch_plan
from benchmarks.runners.distributed_flock import build_distributed_goosefile, build_job_payload
from benchmarks.runners.single_node import aggregate_cold_samples, build_local_goosefile
from benchmarks.verify.oracle import (
    has_top_level_order_by,
    normalized_rows_digest,
    values_equal,
    verify_query_results,
)


class TestPublicBenchmarks(unittest.TestCase):
    def test_hardware_matrix_pricing_and_transparent_control_plane(self) -> None:
        hw = load_hardware_config()
        ctrl_rate = hw["control_plane"]["on_demand_usd_per_hr"]
        self.assertEqual(hw["bandwidth_weighting"], "network-1")
        self.assertEqual(set(hw["tiers"].keys()), {"S-32", "S-64", "D-64", "D-128", "D-256"})

        s64 = hw["tiers"]["S-64"]
        d64 = hw["tiers"]["D-64"]
        self.assertEqual(
            s64["worker_count"] * s64["vcpus_per_worker"],
            d64["worker_count"] * d64["vcpus_per_worker"],
        )
        self.assertEqual(
            s64["worker_count"] * s64["memory_gib_per_worker"],
            d64["worker_count"] * d64["memory_gib_per_worker"],
        )
        for name in ("D-64", "D-128", "D-256"):
            t = hw["tiers"][name]
            expected = round(t["worker_count"] * t["worker_on_demand_usd_per_hr"] + ctrl_rate, 4)
            self.assertAlmostEqual(t["total_on_demand_usd_per_hr"], expected, places=4)

    def test_profiles_contract_completeness(self) -> None:
        cfg = load_profiles_config()
        self.assertEqual(cfg["query_timeout_s"], 1800)
        self.assertEqual(set(cfg["profiles"].keys()), {"P1", "P2", "P3", "P4", "P5"})
        self.assertTrue(cfg["profiles"]["P1"]["drop_caches_before_query"])
        self.assertTrue(cfg["profiles"]["P2"]["split_compile_time"])
        self.assertEqual(cfg["profiles"]["P3"]["storage"], "s3_standard")
        self.assertEqual(cfg["profiles"]["P4"]["format"], "goose")
        self.assertEqual(cfg["profiles"]["P5"]["concurrency_levels"], [1, 8, 16, 32])

    def test_tpcds_ds39_split_strips_trailing_comments_and_rolls_up_to_99(self) -> None:
        ds39 = (
            "WITH inv AS (SELECT 1 AS a) SELECT * FROM inv WHERE a = ';';\n"
            "-- second query\n"
            "WITH inv AS (SELECT 2 AS a) SELECT * FROM inv;\n"
            "-- trailing comment only\n"
            "/* trailing block comment */"
        )
        stmts = split_sql_statements(ds39)
        self.assertEqual(len(stmts), 2)
        normalized = normalize_tpcds_queries({"DS38": "SELECT 1", "DS39": ds39, "DS40": "SELECT 3"})
        self.assertEqual(list(normalized.keys()), ["DS38", "DS39a", "DS39b", "DS40"])
        self.assertIn("WHERE a = ';'", normalized["DS39a"])

        rolled = rollup_ds39_results({
            "DS38": {"status": "ok", "verified": True, "wall_s": 2.0, "peak_rss_bytes": 1 << 30, "spill_bytes": 0, "io_read_bytes": 1 << 20},
            "DS39a": {"status": "ok", "verified": True, "wall_s": 0.4, "peak_rss_bytes": 2 << 30, "spill_bytes": 100, "io_read_bytes": 500},
            "DS39b": {"status": "ok", "verified": True, "wall_s": 0.6, "peak_rss_bytes": 3 << 30, "spill_bytes": 200, "io_read_bytes": 700},
        })
        self.assertEqual(set(rolled.keys()), {"DS38", "DS39"})
        self.assertAlmostEqual(rolled["DS39"]["wall_s"], 1.0, places=6)
        self.assertEqual(rolled["DS39"]["peak_rss_bytes"], 3 << 30)
        self.assertEqual(rolled["DS39"]["spill_bytes"], 300)
        self.assertEqual(rolled["DS39"]["io_read_bytes"], 1200)

    def test_clickbench_43_uses_standard_length_and_tpch_22_loads(self) -> None:
        cb = load_suite_queries("clickbench")
        self.assertEqual(len(cb), 43)
        self.assertIn("Q00", cb)
        self.assertIn("Q42", cb)
        for qid, sql in cb.items():
            self.assertNotIn("STRLEN(", sql.upper(), f"{qid} must use standard LENGTH()")
        self.assertIn("LENGTH(URL)", cb["Q27"])
        self.assertIn("LENGTH(Referer)", cb["Q28"])
        tpch = load_suite_queries("tpch")
        self.assertEqual(len(tpch), 22)

    def test_no_hardcoded_private_s3_bucket_and_env_override(self) -> None:
        with mock.patch.dict("os.environ", {}, clear=False):
            import os

            os.environ.pop("GOOSE_BENCH_S3_BUCKET", None)
            uri = dataset_s3_uri("tpcds-sf1000")
            self.assertEqual(uri, f"s3://{PLACEHOLDER_BUCKET}/datasets/sf1000/tpcds")
        with mock.patch.dict("os.environ", {"GOOSE_BENCH_S3_BUCKET": "custom-bench-bucket"}):
            self.assertEqual(
                dataset_s3_uri("clickbench-hits", fmt="goose"),
                "s3://custom-bench-bucket/datasets/clickbench/goose",
            )

    def test_directory_manifest_sha256_roundtrip(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "a.parquet").write_bytes(b"parquet-bytes-1")
            (root / "sub").mkdir()
            (root / "sub/b.parquet").write_bytes(b"parquet-bytes-2")
            m = build_directory_manifest(root, ext="parquet")
            self.assertEqual(m["file_count"], 2)
            ok, errs = verify_directory_manifest(root, m)
            self.assertTrue(ok, errs)
            (root / "a.parquet").write_bytes(b"corrupted-bytes")
            ok2, errs2 = verify_directory_manifest(root, m)
            self.assertFalse(ok2)
            self.assertEqual(len(errs2), 1)

    def test_full_path_mincore_has_no_basename_collision_and_fails_if_drop_caches_denied(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "t1").mkdir()
            (root / "t2").mkdir()
            f1 = root / "t1/part-00000.parquet"
            f2 = root / "t2/part-00000.parquet"
            f1.write_bytes(b"x" * 4096)
            f2.write_bytes(b"y" * 4096)
            with mock.patch("benchmarks.profiles.cache.drop_os_caches", return_value=False):
                with self.assertRaises(RuntimeError):
                    evict_and_verify_cold_by_path([f1, f2], require_drop_caches=True)
            with mock.patch("benchmarks.profiles.cache.drop_os_caches", return_value=True):
                res = evict_and_verify_cold_by_path([f1, f2], require_drop_caches=True)
                self.assertEqual(len(res), 2)
                self.assertIn(str(f1.resolve()), res)
                self.assertIn(str(f2.resolve()), res)

    def test_telemetry_reads_bytes_scanned(self) -> None:
        prof = {
            "operator": "MorselScanExec",
            "metrics": {"bytes_scanned": 123456, "spilled_bytes": 789},
            "children": [{"operator": "HashAggExec", "metrics": {"bytes_scanned": 44}}],
        }
        io = extract_profile_io_and_spill(prof)
        self.assertEqual(io["bytes_read"], 123500)
        self.assertEqual(io["spill_bytes"], 789)

    def test_cold_round_aggregation_rejects_partial_failures(self) -> None:
        agg = aggregate_cold_samples([
            {"status": "ok", "wall_s": 5.0, "peak_rss_bytes": 100, "spill_bytes": 0, "io_read_bytes": 10, "rows": 1, "digest": "abc"},
            {"status": "timeout", "error": "exceeded 1800s", "wall_s": None},
        ])
        self.assertEqual(agg["status"], "timeout")
        self.assertFalse(agg["verified"])
        self.assertIsNone(agg["wall_s"])

    def test_seven_metric_scorecard_excludes_failed_queries_and_computes_cost(self) -> None:
        records = {
            "Q01": {"status": "ok", "verified": True, "wall_s": 10.0, "peak_rss_bytes": 4 << 30, "spill_bytes": 0, "io_read_bytes": 2 << 30},
            "Q02": {"status": "ok", "verified": True, "wall_s": 40.0, "peak_rss_bytes": 8 << 30, "spill_bytes": 1 << 30, "io_read_bytes": 6 << 30},
            "Q03": {"status": "timeout", "verified": False, "wall_s": None},
        }
        sc = compute_suite_scorecard(records, tier_name="S-32", total_expected_queries=3)
        self.assertEqual(sc["completed_label"], "2/3")
        self.assertEqual(sc["verified_queries"], 2)
        self.assertEqual(sc["unverified_queries"], 0)
        self.assertEqual(sc["failed_queries"], ["Q03"])
        self.assertAlmostEqual(sc["total_wall_s"], 50.0, places=2)
        self.assertAlmostEqual(sc["geomean_s"], 20.0, places=3)
        self.assertAlmostEqual(sc["peak_rss_gib"], 8.0, places=2)
        self.assertAlmostEqual(sc["total_spill_gib"], 1.0, places=2)
        self.assertAlmostEqual(sc["total_read_gib"], 8.0, places=2)
        self.assertAlmostEqual(sc["on_demand_cost_usd_per_suite"], round((50.0 / 3600.0) * 1.8451, 4), places=4)
        md = render_scorecard_markdown("Demo", [("GooseDB (S-32)", sc)])
        self.assertIn("`2/3`", md)

        # Passing unverified queries (e.g., P4 without --oracle-json or peer engine OOM on DS78)
        # remain completed unless require_verified=True; actual mismatches (status="mismatch") fail.
        mixed = {
            "DS01": {"status": "ok", "verified": True, "wall_s": 4.0},
            "DS78": {"status": "ok", "verified": False, "verify_mode": "unverified", "wall_s": 16.0},
            "DS79": {"status": "mismatch", "verified": False, "wall_s": 2.0},
        }
        sc_mixed = compute_suite_scorecard(mixed, tier_name="S-32", total_expected_queries=3)
        self.assertEqual(sc_mixed["completed_label"], "2/3")
        self.assertEqual(sc_mixed["verified_queries"], 1)
        self.assertEqual(sc_mixed["unverified_queries"], 1)
        self.assertEqual(sc_mixed["failed_queries"], ["DS79"])
        self.assertAlmostEqual(sc_mixed["total_wall_s"], 20.0, places=2)
        sc_strict = compute_suite_scorecard(mixed, tier_name="S-32", total_expected_queries=3, require_verified=True)
        self.assertEqual(sc_strict["completed_label"], "1/3")
        self.assertEqual(sc_strict["failed_queries"], ["DS78", "DS79"])

    def test_oracle_exact_int64_str_suite_scoped_ties_and_top_level_order_by(self) -> None:
        # 64-bit hashes differing in low bits must NOT collapse via float rounding.
        self.assertFalse(values_equal(3594120000172545465, 3594120000172545466))
        self.assertTrue(values_equal(3594120000172545465, 3594120000172545465))
        # Numeric-looking strings remain exact strings (leading zeros preserved).
        self.assertFalse(values_equal("00123", "123"))
        self.assertTrue(values_equal(1.00001, 1.00002))

        # Q11 tie relaxation applies ONLY to suite="tpch", never ClickBench Q11.
        self.assertEqual(
            verify_query_results("Q11", "SELECT k, v ORDER BY v DESC", [[2, 10.0], [1, 10.0]], [[1, 10.0], [2, 10.0]], suite="tpch"),
            "exact_q11_tie",
        )
        with self.assertRaises(ValueError):
            verify_query_results("Q11", "SELECT k, v ORDER BY v DESC", [[2, 10], [1, 10]], [[1, 10], [2, 10]], suite="clickbench")

        # Window OVER (ORDER BY ...) is NOT a top-level ORDER BY.
        self.assertFalse(has_top_level_order_by("SELECT RANK() OVER (PARTITION BY a ORDER BY b DESC) FROM t"))
        self.assertTrue(has_top_level_order_by("SELECT a FROM t ORDER BY a DESC"))
        self.assertEqual(
            verify_query_results(
                "Q99",
                "SELECT a, RANK() OVER (ORDER BY a) FROM t",
                [[2, 2], [1, 1]],
                [[1, 1], [2, 2]],
                suite="tpcds",
            ),
            "exact_unordered",
        )
        self.assertEqual(
            normalized_rows_digest([[1, 2.5]], ordered=True),
            normalized_rows_digest([[1, 2.50001]], ordered=True),
        )

    def test_zero_tuning_goosefile_and_safe_nitro_provisioner_plan(self) -> None:
        local_gf = build_local_goosefile(Path("/mnt/nvme/data/tpch-sf1000"))
        self.assertIn('catalog = "data"', local_gf)
        self.assertIn('type = "directory"', local_gf)

        s3_gf = build_distributed_goosefile("s3://your-benchmark-bucket/datasets/sf1000/tpcds")
        self.assertIn('type = "aws_chain"', s3_gf)
        self.assertIn('auth = "bench_s3"', s3_gf)

        payload = build_job_payload("SELECT 1")
        self.assertNotIn("memory_limit", payload["limits"])
        self.assertEqual(payload["limits"]["timeout_ms"], 1_800_000)

        plan = build_tier_launch_plan("D-128", run_id="test-d128", ttl_min=90)
        self.assertEqual(len(plan["groups"]), 2)
        self.assertEqual(plan["groups"][0]["instance_type"], "c8g.xlarge")
        self.assertEqual(plan["groups"][1]["instance_type"], "m8gd.4xlarge")
        self.assertEqual(plan["groups"][1]["count"], 8)
        self.assertEqual(plan["groups"][1]["bandwidth_weighting"], "network-1")
        ud = base64.b64decode(plan["groups"][1]["userdata_b64"]).decode()
        self.assertIn("systemd-run --on-active=90m /sbin/poweroff", ud)
        self.assertIn("lsblk -no PKNAME", ud)
        self.assertIn("Amazon EC2 NVMe Instance Storage", ud)
        self.assertIn("mdadm --create --verbose /dev/md0 --level=0 --run --force", ud)
        self.assertIn("mkfs.xfs", ud)
        with self.assertRaises(ValueError):
            build_nvme_raid0_userdata(999)


if __name__ == "__main__":
    unittest.main()
