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
from decimal import Decimal
import pickle
import subprocess
import sys
import tempfile
import tomllib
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
from benchmarks.datasets.workspaces import (
    materialize_and_check_workspace,
    render_workspace_toml,
    workspace_template_path,
)
from benchmarks.profiles.cache import evict_and_verify_cold_by_path
from benchmarks.profiles.metrics import (
    compute_suite_scorecard,
    load_hardware_config,
    load_profiles_config,
    render_scorecard_markdown,
)
from benchmarks.profiles.telemetry import (
    CORE_OBSERVABILITY_METRICS,
    evaluate_dogfooding_health_gate,
    extract_profile_io_and_spill,
    load_observability_metric_names,
    parse_prometheus_metrics,
    summarize_metrics_delta,
    verify_observability_metrics,
)
from benchmarks.runners.cloud_provisioner import build_nvme_raid0_userdata, build_tier_launch_plan
from benchmarks.runners.distributed_flock import (
    build_distributed_goosefile,
    build_job_payload,
    inspect_worker_memory_budgets,
    run_cli_connect_smoke,
    run_flock_concurrency,
    run_flock_rounds,
    run_remote_upload_smoke,
    submit_flock_query,
)
from benchmarks.runners.flock_cluster import (
    FlockClusterManager,
    build_serve_command,
    build_worker_command,
    read_host_memory_bytes,
    scan_orphan_spill_files,
    shutdown_and_verify_clean,
    validate_worker_memory_budgets,
)
from benchmarks.runners.single_node import (
    _apply_verification,
    aggregate_cold_samples,
    build_local_goosefile,
    compute_flock_overhead_pct,
    convert_directory_to_goose,
)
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

        # Exploratory timing may include unverified rows. Published results must not.
        mixed = {
            "DS01": {"status": "ok", "verified": True, "wall_s": 4.0},
            "DS78": {"status": "ok", "verified": False, "verify_mode": "unverified", "wall_s": 16.0},
            "DS79": {"status": "mismatch", "verified": False, "wall_s": 2.0},
        }
        sc_mixed = compute_suite_scorecard(mixed, tier_name="S-32", require_verified=False)
        self.assertEqual(sc_mixed["completed_label"], "2/3")
        self.assertEqual(sc_mixed["verified_queries"], 1)
        self.assertEqual(sc_mixed["unverified_queries"], 1)
        self.assertEqual(sc_mixed["failed_queries"], ["DS79"])
        self.assertAlmostEqual(sc_mixed["total_wall_s"], 20.0, places=2)
        mixed["DS80"] = {"status": "ok", "verified": True, "verify_mode": "oracle_row_count", "wall_s": 7.0}
        sc_strict = compute_suite_scorecard(mixed, tier_name="S-32")
        self.assertEqual(sc_strict["completed_label"], "1/4")
        self.assertEqual(sc_strict["unverified_queries"], 2)
        self.assertEqual(sc_strict["row_count_only_queries"], 1)
        self.assertIn("2 unverified queries, including 1 checked by row count alone",
                      render_scorecard_markdown("Demo", [("GooseDB", sc_strict)]))
        self.assertEqual(sc_strict["geomean_s"], 4.0)
        self.assertEqual(sc_strict["failed_queries"], ["DS78", "DS79", "DS80"])

    def test_oracle_exact_int64_str_suite_scoped_ties_and_top_level_order_by(self) -> None:
        # 64-bit hashes differing in low bits must NOT collapse via float rounding.
        self.assertFalse(values_equal(3594120000172545465, 3594120000172545466))
        self.assertTrue(values_equal(3594120000172545465, 3594120000172545465))
        # Numeric-looking strings remain exact strings (leading zeros preserved).
        self.assertFalse(values_equal("00123", "123"))
        self.assertTrue(values_equal(1.00001, 1.00002))
        for left, right in [
            (Decimal("10000.00"), Decimal("10000.99")),
            (Decimal("9007199254740992.01"), Decimal("9007199254740992.02")),
            (2**53 + 1, float(2**53)), ("abc", "abc "), ("", " "), (False, 0),
        ]:
            with self.subTest(left=left, right=right), self.assertRaises(ValueError):
                verify_query_results("audit", "SELECT v FROM t", [[left]], [[right]])
        for left, right in [(Decimal("1.0"), Decimal("1.00")), (-0.0, 0.0),
                            (float("nan"), float("nan")), (None, None)]:
            self.assertTrue(values_equal(left, right))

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

    def test_declarative_workspaces_render_local_and_s3_and_check(self) -> None:
        for suite, fmt, expected_tables in [
            ("tpcds", "parquet", 24),
            ("tpcds", "goose", 24),
            ("tpch", "parquet", 8),
            ("tpch", "goose", 8),
            ("clickbench", "parquet", 1),
            ("clickbench", "goose", 1),
        ]:
            tpl = workspace_template_path(suite, fmt=fmt)
            self.assertTrue(tpl.is_file(), f"missing workspace template {tpl}")

            local_toml = render_workspace_toml(suite, "/mnt/nvme/data/test", fmt=fmt)
            local_doc = tomllib.loads(local_toml)
            self.assertEqual(local_doc["version"], 1)
            self.assertEqual(len(local_doc["tables"]), expected_tables)
            self.assertNotIn("auth", local_doc)
            for tbl in local_doc["tables"].values():
                self.assertEqual(tbl["format"], fmt)
                if fmt == "goose":
                    self.assertTrue(tbl["uri"].endswith(".goose"), tbl["uri"])

            s3_toml = render_workspace_toml(
                suite, f"s3://{PLACEHOLDER_BUCKET}/datasets/{suite}", fmt=fmt
            )
            s3_doc = tomllib.loads(s3_toml)
            self.assertEqual(s3_doc["auth"]["bench_s3"]["type"], "aws_chain")
            self.assertEqual(len(s3_doc["tables"]), expected_tables)
            for tbl in s3_doc["tables"].values():
                self.assertEqual(tbl["auth"], "bench_s3")
                self.assertTrue(tbl["uri"].startswith(f"s3://{PLACEHOLDER_BUCKET}/"))

        with tempfile.TemporaryDirectory() as tmp:
            out_ws = Path(tmp) / "tpch.Goosefile.toml"
            fake_proc = subprocess.CompletedProcess(["goose", "workspace", "check"], 0, "OK\n", "")
            with mock.patch("benchmarks.datasets.workspaces.subprocess.run", return_value=fake_proc) as m_run:
                ws_path, chk = materialize_and_check_workspace(
                    "tpch",
                    "/mnt/nvme/data/tpch-sf1000",
                    out_ws,
                    goose_bin="/usr/bin/goose",
                    require_check=True,
                )
            self.assertEqual(ws_path, out_ws)
            self.assertIsNotNone(chk)
            m_run.assert_called_once()
            called_cmd = m_run.call_args.args[0]
            self.assertEqual(called_cmd[:4], ["/usr/bin/goose", "workspace", "check", "-w"])

    def test_flock_cluster_zero_tuning_commands_budget_validation_and_clean_sigterm(self) -> None:
        serve_cmd = build_serve_command(
            "/usr/local/bin/goose",
            workspace=Path("/mnt/nvme/tpch.Goosefile.toml"),
            http_addr="0.0.0.0:8080",
            scratch_dir=Path("/mnt/nvme/scratch"),
            token="bench-token",
        )
        self.assertNotIn("--memory-limit", serve_cmd)
        self.assertNotIn("--threads", serve_cmd)
        self.assertIn("--token", serve_cmd)
        self.assertIn("--workspace", serve_cmd)

        worker_cmd = build_worker_command(
            "/usr/local/bin/goose",
            join_url="http://10.0.0.10:8080",
            scratch_dir=Path("/mnt/nvme/scratch"),
        )
        self.assertNotIn("--memory-limit", worker_cmd)
        self.assertNotIn("--threads", worker_cmd)
        self.assertIn("--join", worker_cmd)

        host_64g = 64 << 30
        ok_snap = {
            "workers": [
                {"worker_id": "w0", "state": "healthy", "memory_budget_bytes": int(host_64g * 0.80)},
                {"worker_id": "w1", "state": "healthy", "memory_budget_bytes": int(host_64g * 0.79)},
            ]
        }
        res_ok = validate_worker_memory_budgets(ok_snap, host_64g)
        self.assertTrue(res_ok["passed"])

        bad_snap = {
            "workers": [
                {"worker_id": "w0", "state": "healthy", "memory_budget_bytes": int(host_64g * 0.50)},
            ]
        }
        res_bad = validate_worker_memory_budgets(bad_snap, host_64g)
        self.assertFalse(res_bad["passed"])
        self.assertEqual(len(res_bad["violations"]), 1)

        with tempfile.TemporaryDirectory() as tmp:
            scratch = Path(tmp) / "scratch"
            spill = scratch / "spill"
            spill.mkdir(parents=True)
            proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
            teardown = shutdown_and_verify_clean([proc], [scratch], sigterm_timeout_s=5.0)
            self.assertTrue(teardown["all_clean_exit"])
            self.assertEqual(teardown["orphan_spill_count"], 0)

            orphan = spill / "leftover_01.spill"
            orphan.write_bytes(b"stale")
            self.assertEqual(scan_orphan_spill_files([scratch]), [str(orphan)])

            # FlockClusterManager defaults host_memory_bytes when worker_count > 0 and logs stderr to files.
            ws = Path(tmp) / "Goosefile.toml"
            ws.write_text('version = 1\n')
            mgr = FlockClusterManager(
                goose_bin=sys.executable,
                workspace=ws,
                scratch_dir=Path(tmp) / "mgr-scratch",
                worker_count=1,
            )
            self.assertEqual(mgr.host_memory_bytes, read_host_memory_bytes())
            seen_stderr: list[object] = []

            class _DummyProc:
                pid = 12345
                stderr = None

                def poll(self) -> int | None:
                    return 0

                def send_signal(self, sig: int) -> None:
                    pass

                def wait(self, timeout: float | None = None) -> int:
                    return 0

            def _fake_popen(*args: object, **kwargs: object) -> _DummyProc:
                seen_stderr.append(kwargs.get("stderr"))
                return _DummyProc()

            with (
                mock.patch("benchmarks.runners.flock_cluster.subprocess.Popen", side_effect=_fake_popen),
                mock.patch(
                    "benchmarks.runners.flock_cluster.wait_for_flock_ready",
                    return_value={"healthy_workers": 1, "total_slots": 4},
                ),
            ):
                with mgr:
                    self.assertEqual(len(seen_stderr), 2)
                    for stream in seen_stderr:
                        self.assertNotEqual(stream, subprocess.PIPE)
                        self.assertTrue(hasattr(stream, "name"))
                self.assertEqual(len(mgr.log_files), 0)
                self.assertEqual(len(mgr.stderr_log_paths), 2)
                for lp in mgr.stderr_log_paths:
                    self.assertTrue(lp.exists())

        # inspect_worker_memory_budgets validates /api/v1/cluster budgets without fabricating passes.
        remote_snap = {
            "workers": [
                {
                    "worker_id": "w0",
                    "state": "healthy",
                    "rpc_addr": "10.0.1.10:4000",
                    "memory_budget_bytes": int(host_64g * 0.80),
                }
            ]
        }
        with mock.patch("benchmarks.runners.distributed_flock.fetch_cluster_snapshot", return_value=remote_snap):
            r_explicit = inspect_worker_memory_budgets(
                "http://127.0.0.1:8080", worker_host_memory_bytes=host_64g, tier="D-64"
            )
            self.assertTrue(r_explicit["passed"])
            r_remote_no_hint = inspect_worker_memory_budgets("http://127.0.0.1:8080", tier="D-64")
            self.assertIsNone(r_remote_no_hint["passed"])
            self.assertTrue(r_remote_no_hint["skipped"])

        local_mem = read_host_memory_bytes() or (32 << 30)
        local_snap = {
            "workers": [
                {
                    "worker_id": "local-w0",
                    "state": "healthy",
                    "rpc_addr": "127.0.0.1:4000",
                    "memory_budget_bytes": int(local_mem * 0.80),
                }
            ]
        }
        with mock.patch("benchmarks.runners.distributed_flock.fetch_cluster_snapshot", return_value=local_snap):
            r_local = inspect_worker_memory_budgets("http://127.0.0.1:8080", tier="S-64")
            self.assertTrue(r_local["passed"])

    def test_cancelled_jobs_never_count_toward_qps(self) -> None:
        from pygoose._remote import RemoteJob

        session = mock.MagicMock()
        session.__enter__.return_value = session
        session.submit.return_value = RemoteJob(session, {"job_id": "j", "state": "CANCELLED"})
        for fetch in (True, False):
            rec, rows = submit_flock_query(session, "SELECT 1", fetch_rows=fetch)
            self.assertEqual(rec["status"], "error")
            self.assertIn("CANCELLED", rec["error"])
            self.assertIsNone(rows)
        with (
            mock.patch("benchmarks.runners.distributed_flock.open_remote_session", return_value=session),
            mock.patch("benchmarks.runners.distributed_flock.time") as clock,
        ):
            clock.monotonic.side_effect = [0, 0, 0, 0, 2, 2]
            rec = run_flock_concurrency("host", {"Q": "SELECT 1"}, levels=[1], duration_s=1)["1"]
        self.assertEqual((rec["completed_queries"], rec["qps"], rec["errors"]), (0, 0, 1))

    def test_flock_timing_and_verification_cover_every_round(self) -> None:
        session = mock.Mock(spec=["submit"])
        job = session.submit.return_value
        job.state, job._record, job.wall_ms, job.bytes_scanned = "SUCCEEDED", {"profile": {"metrics": {}}}, 100, 0
        fetch = job.result.return_value.fetchall
        fetch.side_effect = [[[1]], [[1]], [[1]], [[2]], [[1]], [[1]], [[1]], []]

        def run(expected):
            with mock.patch("benchmarks.runners.distributed_flock.time.monotonic",
                            side_effect=[0, 1, 11, 20, 23, 43]):
                return run_flock_rounds(session, "Q", "SELECT 1", suite="tpch", rounds=2,
                                        token=None, timeout_ms=1000, expected=expected)

        good = run([[1]])
        self.assertTrue(good["verified"])
        self.assertEqual((good["wall_s"], good["fetch_s"], good["server_wall_ms"]), (2, 15, 100))
        bad = run([[1]])
        self.assertEqual(bad["status"], "mismatch")
        self.assertFalse(bad["verified"])
        self.assertEqual([r["verified"] for r in bad["rounds"]], [True, False])
        counts = run({"rows": 1})
        self.assertFalse(counts["verified"])
        self.assertEqual(counts["verify_mode"], "oracle_row_count")
        self.assertEqual(run({"rows": 1})["status"], "mismatch")
        self.assertEqual(fetch.call_count, 8)

    def test_embedded_verification_rejects_drift_in_either_engine(self) -> None:
        for bad in ("goose", "duckdb"):
            with tempfile.TemporaryDirectory() as tmp:
                results = {eng: {"Q": {"status": "ok"}} for eng in ("goose", "duckdb")}
                paths = {}
                for eng in results:
                    paths[eng] = [Path(tmp) / f"{eng}-{i}" for i in range(2)]
                    paths[eng][0].write_bytes(pickle.dumps([[1]]))
                    paths[eng][1].write_bytes(pickle.dumps([[2 if eng == bad else 1]]))
                _apply_verification("tpch", {"Q": "SELECT 1"}, results, {"Q": paths}, {}, Path(tmp), Path(tmp))
                self.assertEqual(results[bad]["Q"]["status"], "mismatch")
                self.assertFalse(any(r["Q"]["verified"] for r in results.values()))

    def test_remote_session_client_upload_smoke_and_per_tenant_concurrency(self) -> None:
        created_tenants: list[str] = []
        uploaded_names: list[str] = []
        unregistered_names: list[str] = []

        class _FakeResult:
            def __init__(self, rows: list[list[object]]) -> None:
                self._rows = rows

            def fetchall(self) -> list[list[object]]:
                return self._rows

        class _FakeJob:
            def __init__(self, job_id: str, rows: list[list[object]]) -> None:
                self.job_id = job_id
                self.state = "SUCCEEDED"
                self._rows = rows
                self.wall_ms = 12
                self.queue_ms = 1
                self.routing_mode = "distributed_cluster"
                self.needed_workers = 4
                self.bytes_scanned = 4096
                self.profile = {"metrics": {"bytes_scanned": 4096, "spilled_bytes": 0}}
                self._record = {"total_rows": len(rows), "profile": self.profile}

            def wait(self, timeout: float | None = None) -> "_FakeJob":
                return self

            def result(self) -> _FakeResult:
                return _FakeResult(self._rows)

        class _FakeSession:
            def __init__(self, tenant_id: str | None = None) -> None:
                self.tenant_id = tenant_id
                self.submitted_limits: list[dict[str, object]] = []

            def __enter__(self) -> "_FakeSession":
                return self

            def __exit__(self, *args: object) -> None:
                self.close()

            def close(self) -> None:
                pass

            def register(self, name: str, source: Path) -> None:
                self.assert_source = Path(source).read_text()
                uploaded_names.append(name)

            def unregister(self, name: str) -> None:
                unregistered_names.append(name)

            def sql(self, sql: str) -> _FakeResult:
                return _FakeResult([[3]])

            def submit(
                self,
                sql: str,
                *,
                stage_execution_mode: str | None = None,
                limits: dict[str, object] | None = None,
            ) -> _FakeJob:
                self.submitted_limits.append(limits or {})
                return _FakeJob("job_01", [[42]])

        sess = _FakeSession(tenant_id="bench_primary")
        res, rows = submit_flock_query(sess, "SELECT 42", fetch_rows=True)
        self.assertEqual(res["status"], "ok")
        self.assertEqual(res["io_read_bytes"], 4096)
        self.assertEqual(rows, [[42]])
        self.assertNotIn("memory_limit", sess.submitted_limits[0])

        smoke = run_remote_upload_smoke(sess)
        self.assertTrue(smoke["passed"])
        self.assertEqual(uploaded_names, ["bench_upload_smoke"])
        self.assertEqual(unregistered_names, ["bench_upload_smoke"])

        fake_cli = subprocess.CompletedProcess(["goose"], 0, '[{"smoke_ok":1}]\n', "")
        with mock.patch("benchmarks.runners.distributed_flock.subprocess.run", return_value=fake_cli) as run_mock:
            cli_res = run_cli_connect_smoke("/usr/bin/goose", "http://127.0.0.1:8080", token="tok")
        self.assertTrue(cli_res["passed"])
        self.assertNotIn("sql", run_mock.call_args[0][0])

        def _fake_open(origin: str, **kwargs: object) -> _FakeSession:
            tid = str(kwargs.get("tenant_id"))
            created_tenants.append(tid)
            return _FakeSession(tenant_id=tid)

        with mock.patch("benchmarks.runners.distributed_flock.open_remote_session", side_effect=_fake_open):
            conc = run_flock_concurrency(
                "http://127.0.0.1:8080",
                {"Q01": "SELECT 1", "Q02": "SELECT 2"},
                levels=[4],
                duration_s=1,
            )
        self.assertEqual(conc["4"]["distinct_tenants"], 4)
        self.assertEqual(len(set(created_tenants)), 4)
        self.assertGreater(conc["4"]["completed_queries"], 0)

    def test_observability_metrics_and_dogfooding_health_gate(self) -> None:
        refs = load_observability_metric_names()
        self.assertIn("goose_healthy_workers", refs["grafana"])
        self.assertIn("goose_queries_total", refs["grafana"])
        self.assertIn("goose_draining", refs["alerts"])

        before_lines = [f"{name} 0" for name in sorted(CORE_OBSERVABILITY_METRICS)]
        before_lines.append("goose_healthy_workers 4")
        before_text = "\n".join(before_lines) + "\n"

        after_lines = [f"{name} 0" for name in sorted(CORE_OBSERVABILITY_METRICS)]
        after_lines.extend([
            "goose_healthy_workers 4",
            "goose_queries_total 22",
            "goose_spill_bytes_total 1048576",
            'goose_tenant_queries_total{tenant="bench_tenant_00"} 11',
            'goose_tenant_queries_total{tenant="bench_tenant_01"} 11',
        ])
        after_text = "\n".join(after_lines) + "\n"

        parsed = parse_prometheus_metrics(after_text)
        self.assertIn("goose_queries_total", parsed)
        cov = verify_observability_metrics(after_text)
        self.assertTrue(cov["passed"], cov)

        cov_missing = verify_observability_metrics("goose_healthy_workers 4\n")
        self.assertFalse(cov_missing["passed"])
        self.assertIn("goose_queries_total", cov_missing["missing_core"])

        delta = summarize_metrics_delta(before_text, after_text)
        self.assertEqual(delta["queries_delta"], 22)
        self.assertEqual(delta["spill_bytes_delta"], 1048576)
        self.assertEqual(delta["tenants_observed"], ["bench_tenant_00", "bench_tenant_01"])

        overhead_ok = compute_flock_overhead_pct(100.0, 102.5)
        self.assertAlmostEqual(overhead_ok, 2.5, places=4)
        gate_pass = evaluate_dogfooding_health_gate(
            unexpected_http_5xx=0,
            worker_disconnects=0,
            orphan_spill_count=0,
            worker_memory_budget_ok=True,
            s64_flock_overhead_pct=overhead_ok,
            metrics_coverage_ok=True,
            upload_smoke_ok=True,
            cli_connect_smoke_ok=True,
        )
        self.assertTrue(gate_pass["passed"])

        gate_no_spill_scan = evaluate_dogfooding_health_gate(
            unexpected_http_5xx=0,
            worker_disconnects=0,
            orphan_spill_count=None,
            worker_memory_budget_ok=True,
        )
        self.assertTrue(gate_no_spill_scan["passed"])
        self.assertNotIn("zero_orphan_spill_files", gate_no_spill_scan["checks"])

        gate_fail = evaluate_dogfooding_health_gate(
            unexpected_http_5xx=1,
            worker_disconnects=1,
            orphan_spill_count=2,
            worker_memory_budget_ok=False,
            s64_flock_overhead_pct=compute_flock_overhead_pct(100.0, 105.0),
            metrics_coverage_ok=False,
        )
        self.assertFalse(gate_fail["passed"])
        self.assertEqual(
            set(gate_fail["failed_checks"]),
            {
                "zero_http_5xx",
                "zero_worker_disconnects",
                "zero_orphan_spill_files",
                "worker_memory_budget_78_82_pct",
                "s64_flock_overhead_lte_3pct",
                "observability_metrics_present",
            },
        )

    def test_clickbench_oracle_temporal_and_limit_ties_and_p4_copy(self) -> None:
        import datetime as dt

        # ISO timestamp/date string matches Python datetime/date objects.
        self.assertTrue(values_equal("2013-07-01T20:01:09", dt.datetime(2013, 7, 1, 20, 1, 9)))
        self.assertTrue(values_equal("2013-07-01 20:01:09", dt.datetime(2013, 7, 1, 20, 1, 9)))
        self.assertTrue(values_equal("2013-07-01", dt.date(2013, 7, 1)))
        self.assertFalse(values_equal("2013-07-01T20:01:10", dt.datetime(2013, 7, 1, 20, 1, 9)))

        # ClickBench Q21 boundary tie on count passes; interior mismatch or sort-key mismatch fails.
        q21_sql = "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits GROUP BY SearchPhrase ORDER BY c DESC LIMIT 3"
        exp_q21 = [["alpha", "u1", 50], ["beta", "u2", 20], ["gamma", "u3", 10]]
        act_q21_tie = [["alpha", "u1", 50], ["beta", "u2", 20], ["delta", "u4", 10]]
        self.assertEqual(
            verify_query_results("Q21", q21_sql, exp_q21, act_q21_tie, suite="clickbench"),
            "exact_clickbench_limit_tie",
        )
        act_q21_bad_interior = [["alpha", "u1", 50], ["WRONG", "u2", 20], ["delta", "u4", 10]]
        with self.assertRaises(ValueError):
            verify_query_results("Q21", q21_sql, exp_q21, act_q21_bad_interior, suite="clickbench")
        act_q21_bad_key = [["alpha", "u1", 50], ["beta", "u2", 20], ["delta", "u4", 9]]
        with self.assertRaises(ValueError):
            verify_query_results("Q21", q21_sql, exp_q21, act_q21_bad_key, suite="clickbench")

        # ClickBench Q38 OFFSET boundary tie passes on matching PageViews, rejects wrong counts.
        q38_sql = "SELECT URL, COUNT(*) AS PageViews FROM hits GROUP BY URL ORDER BY PageViews DESC LIMIT 2 OFFSET 1000"
        self.assertEqual(
            verify_query_results("Q38", q38_sql, [["u1", 1], ["u2", 1]], [["u9", 1], ["u8", 1]], suite="clickbench"),
            "exact_clickbench_limit_tie",
        )
        with self.assertRaises(ValueError):
            verify_query_results("Q38", q38_sql, [["u1", 1], ["u2", 1]], [["u9", 2], ["u8", 1]], suite="clickbench")

        # ClickBench Q17 unordered LIMIT and Q24 non-projected ORDER BY LIMIT.
        q17_sql = "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 2"
        groups = [[1, "a", 3], [2, "b", 1], [3, "c", 2]]
        self.assertEqual(
            verify_query_results("Q17", q17_sql, groups, [groups[2], groups[1]], suite="clickbench"),
            "exact_clickbench_unordered_limit",
        )
        for row in ([9, "z", 5], [2, "b", 7], [2, "x", 1], groups[0], [2, "b", True]):
            with self.assertRaises(ValueError):
                verify_query_results("Q17", q17_sql, groups, [groups[0], row], suite="clickbench")

        q24_sql = "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 2"
        phrases = [["a", 1], ["b", 2], ["c", 2], ["d", 3]]
        self.assertEqual(
            verify_query_results("Q24", q24_sql, phrases, [["a"], ["c"]], suite="clickbench"),
            "exact_clickbench_limit_tie",
        )
        for rows in ([["a"], ["x"]], [["a"], ["d"]], [["b"], ["a"]], [["a"], ["a"]], [["a"]]):
            with self.assertRaises(ValueError):
                verify_query_results("Q24", q24_sql, phrases, rows, suite="clickbench")
        with self.assertRaises(ValueError):
            verify_query_results("Q24", q24_sql, [["a"]], [["fake"]], suite="clickbench")

        # P4 COPY TO .goose must omit unsupported TABLE option.
        executed_sql: list[str] = []

        class _FakeCur:
            def fetchall(self) -> list[list[object]]:
                return []

        class _FakeDB:
            def sql(self, q: str) -> _FakeCur:
                executed_sql.append(q)
                import re as _re

                m = _re.search(r"TO '([^']+)'", q)
                assert m is not None
                Path(m.group(1)).write_bytes(b"GOOSEv3")
                return _FakeCur()

        with tempfile.TemporaryDirectory() as tmp:
            pq_dir = Path(tmp) / "pq"
            gs_dir = Path(tmp) / "gs"
            sc_dir = Path(tmp) / "scratch"
            pq_dir.mkdir()
            (pq_dir / "hits.parquet").write_bytes(b"PAR1")
            with mock.patch("benchmarks.runners.single_node.open_engine_session", return_value=_FakeDB()):
                conv = convert_directory_to_goose(pq_dir, gs_dir, sc_dir, suite="clickbench")
            self.assertEqual(len(executed_sql), 1)
            self.assertIn("FORMAT GOOSE, OVERWRITE true", executed_sql[0])
            self.assertNotIn("TABLE ", executed_sql[0])
            self.assertIn("hits", conv["tables"])


if __name__ == "__main__":
    unittest.main()
