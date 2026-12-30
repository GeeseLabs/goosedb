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

"""Unit tests for the shuffle_mode P1-P6 chaos harness and fault-injecting S3 server."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

from scripts.triathlon.shuffle_mode_chaos import (
    S3_ACCESS_KEY,
    S3_BUCKET,
    FaultInjectingS3Server,
    ResourceMonitor,
    S3FaultConfig,
    _docker_spill_usage,
    analyze_stage_replays,
    build_docker_worker_cmd,
    build_workload_catalog,
    canonicalize_rows_sha256,
    evaluate_zero_leak_state,
    parse_prometheus_metrics,
    percentile,
    render_markdown_report,
    render_workload_sql,
    snapshot_shuffle_reservoir_metrics,
)


def _s3_req(
    method: str,
    url: str,
    *,
    body: bytes | None = None,
    auth: bool = True,
    headers: dict[str, str] | None = None,
) -> tuple[int, bytes, dict[str, str]]:
    hdrs = dict(headers or {})
    if auth:
        hdrs["Authorization"] = f"AWS4-HMAC-SHA256 Credential={S3_ACCESS_KEY}/20261224/us-east-1/s3/aws4_request"
    req = urllib.request.Request(url, data=body, headers=hdrs, method=method)
    try:
        with urllib.request.urlopen(req, timeout=10.0) as resp:
            return resp.status, resp.read(), dict(resp.headers.items())
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read(), dict(exc.headers.items())


class FaultInjectingS3ServerTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory(prefix="s3-test-")
        self.s3 = FaultInjectingS3Server(
            pathlib.Path(self.tmp.name),
            bucket=S3_BUCKET,
            config=S3FaultConfig(expected_access_key=S3_ACCESS_KEY),
        )

    def tearDown(self) -> None:
        self.s3.close()
        self.tmp.cleanup()

    def test_auth_enforcement_catches_missing_credentials(self) -> None:
        status, body, _ = _s3_req("PUT", f"{self.s3.endpoint}/{S3_BUCKET}/k1", body=b"abc", auth=False)
        self.assertEqual(status, 403)
        self.assertIn(b"AccessDenied", body)
        self.assertEqual(self.s3.snapshot()["auth_failure_count"], 1)

    def test_put_head_get_range_list_and_batch_delete(self) -> None:
        payload = b"0123456789abcdef"
        st, _, hdrs = _s3_req("PUT", f"{self.s3.endpoint}/{S3_BUCKET}/_goose_shuffle/job_1/a.seg", body=payload)
        self.assertEqual(st, 200)
        self.assertIn("ETag", hdrs)

        st, _, h_hdrs = _s3_req("HEAD", f"{self.s3.endpoint}/{S3_BUCKET}/_goose_shuffle/job_1/a.seg")
        self.assertEqual(st, 200)
        self.assertEqual(int(h_hdrs["Content-Length"]), len(payload))

        st, data, r_hdrs = _s3_req(
            "GET",
            f"{self.s3.endpoint}/{S3_BUCKET}/_goose_shuffle/job_1/a.seg",
            headers={"Range": "bytes=4-9"},
        )
        self.assertEqual(st, 206)
        self.assertEqual(data, b"456789")
        self.assertEqual(r_hdrs["Content-Range"], f"bytes 4-9/{len(payload)}")

        st, list_xml, _ = _s3_req(
            "GET", f"{self.s3.endpoint}/{S3_BUCKET}?list-type=2&prefix=_goose_shuffle/job_1/"
        )
        self.assertEqual(st, 200)
        self.assertIn(b"_goose_shuffle/job_1/a.seg", list_xml)

        # Deterministic 503 on first batch delete, then succeed on retry.
        self.s3.configure(fail_next_deletes=1)
        del_xml = b"<Delete><Object><Key>_goose_shuffle/job_1/a.seg</Key></Object></Delete>"
        st, err_xml, _ = _s3_req("POST", f"{self.s3.endpoint}/{S3_BUCKET}?delete", body=del_xml)
        self.assertEqual(st, 503)
        self.assertIn(b"SlowDown", err_xml)
        self.assertEqual(self.s3.snapshot("_goose_shuffle")["active_object_count"], 1)

        st, ok_xml, _ = _s3_req("POST", f"{self.s3.endpoint}/{S3_BUCKET}?delete", body=del_xml)
        self.assertEqual(st, 200)
        self.assertIn(b"<Deleted><Key>_goose_shuffle/job_1/a.seg</Key></Deleted>", ok_xml)
        self.assertEqual(self.s3.snapshot("_goose_shuffle")["active_object_count"], 0)
        self.assertEqual(self.s3.snapshot()["injected_delete_503_count"], 1)

    def test_multipart_upload_complete_and_abort(self) -> None:
        key_url = f"{self.s3.endpoint}/{S3_BUCKET}/_goose_shuffle/job_2/mp.seg"
        st, init_xml, _ = _s3_req("POST", f"{key_url}?uploads")
        self.assertEqual(st, 200)
        root = ET.fromstring(init_xml)
        upload_id = next(el.text for el in root.iter() if el.tag.endswith("UploadId"))
        self.assertIsNotNone(upload_id)
        self.assertEqual(self.s3.snapshot()["active_multipart_uploads"], 1)

        st1, _, h1 = _s3_req("PUT", f"{key_url}?partNumber=1&uploadId={upload_id}", body=b"hello-")
        st2, _, h2 = _s3_req("PUT", f"{key_url}?partNumber=2&uploadId={upload_id}", body=b"world")
        self.assertEqual((st1, st2), (200, 200))

        complete_body = (
            "<CompleteMultipartUpload>"
            f"<Part><PartNumber>1</PartNumber><ETag>{h1['ETag']}</ETag></Part>"
            f"<Part><PartNumber>2</PartNumber><ETag>{h2['ETag']}</ETag></Part>"
            "</CompleteMultipartUpload>"
        ).encode("utf-8")
        st, _, _ = _s3_req("POST", f"{key_url}?uploadId={upload_id}", body=complete_body)
        self.assertEqual(st, 200)
        self.assertEqual(self.s3.snapshot()["active_multipart_uploads"], 0)

        st, full, _ = _s3_req("GET", key_url)
        self.assertEqual(st, 200)
        self.assertEqual(full, b"hello-world")

        # Test ListMultipartUploads prefix filtering + AbortMultipartUpload.
        st, init2, _ = _s3_req("POST", f"{key_url}.aborted?uploads")
        self.assertEqual(st, 200)
        uid2 = next(el.text for el in ET.fromstring(init2).iter() if el.tag.endswith("UploadId"))
        other_url = f"{self.s3.endpoint}/{S3_BUCKET}/_goose_shuffle/job_99/other.seg"
        st, init3, _ = _s3_req("POST", f"{other_url}?uploads")
        self.assertEqual(st, 200)
        uid3 = next(el.text for el in ET.fromstring(init3).iter() if el.tag.endswith("UploadId"))
        self.assertEqual(self.s3.snapshot()["active_multipart_uploads"], 2)

        st, list_mp_xml, _ = _s3_req(
            "GET", f"{self.s3.endpoint}/{S3_BUCKET}?uploads&prefix=_goose_shuffle/job_2/"
        )
        self.assertEqual(st, 200)
        self.assertIn(uid2.encode("utf-8"), list_mp_xml)
        self.assertNotIn(uid3.encode("utf-8"), list_mp_xml)

        st, _, _ = _s3_req("DELETE", f"{key_url}.aborted?uploadId={uid2}")
        self.assertEqual(st, 204)
        st, _, _ = _s3_req("DELETE", f"{other_url}?uploadId={uid3}")
        self.assertEqual(st, 204)
        self.assertEqual(self.s3.snapshot()["active_multipart_uploads"], 0)
        self.assertEqual(self.s3.snapshot()["multipart_abort_requests"], 2)


class ChaosHelpersTest(unittest.TestCase):
    def test_canonicalize_rows_sha256_ordered_and_unordered(self) -> None:
        r1 = [{"a": 1, "b": 2.0}, {"a": 2, "b": 3.0}]
        r2 = [{"b": 3, "a": 2}, {"b": 2, "a": 1}]
        u1 = canonicalize_rows_sha256(r1, ordered=False)
        u2 = canonicalize_rows_sha256(r2, ordered=False)
        self.assertEqual(u1["sha256"], u2["sha256"])

        o1 = canonicalize_rows_sha256(r1, ordered=True)
        o2 = canonicalize_rows_sha256(r2, ordered=True)
        self.assertNotEqual(o1["sha256"], o2["sha256"])

    @unittest.skipUnless(sys.platform == "linux", "worker image uses GNU find")
    def test_docker_spill_counts_only_regular_files(self) -> None:
        run = subprocess.run
        with tempfile.TemporaryDirectory() as tmp:
            def local_exec(cmd, **kwargs):
                # Run the worker's shell pipeline against a local scratch directory.
                script = cmd[-1].replace("/worker-scratch/spill", "spill")
                return run(["sh", "-c", script], cwd=tmp, **kwargs)

            nested = pathlib.Path(tmp) / "spill" / "nested"
            nested.mkdir(parents=True)
            with patch("subprocess.run", side_effect=local_exec):
                self.assertEqual(_docker_spill_usage("worker"), (0, 0))
                (nested / "empty").touch()
                (nested / "part").write_bytes(b"abc")
                (nested / "link").symlink_to("part")
                self.assertEqual(_docker_spill_usage("worker"), (2, 3))

    def test_prometheus_parser_and_zero_leak_assertions(self) -> None:
        prom_clean = """
# HELP goose_jobs_active active
# TYPE goose_jobs_active gauge
goose_jobs_active 0
goose_jobs_running 0
goose_jobs_queued 0
goose_spill_governor_live_bytes{device="1"} 0
goose_spill_governor_reserved_bytes{device="1"} 0
goose_spill_governor_cleanup_pending_bytes{device="1"} 0
goose_spill_workspace_used_bytes 0
goose_spill_workspace_waiters 0
goose_shuffle_reservoir_mem_bytes 0
goose_shuffle_reservoir_inflight_local_slots 0
goose_shuffle_reservoir_inflight_s3_slots 0
goose_shuffle_pending_cleanup_jobs 0
goose_shuffle_reservoir_gate_opens_total 4
goose_shuffle_reservoir_s3_overflow_blocks_total 2
goose_shuffle_reconciled_cleanups_total 1
goose_shuffle_pending_gc_objects 0
"""
        parsed_clean = parse_prometheus_metrics(prom_clean)
        ev_clean = evaluate_zero_leak_state(
            spill_snapshot={"total_files": 0, "total_bytes": 0},
            s3_snapshot={"active_object_count": 0, "active_object_bytes": 0, "active_multipart_uploads": 0},
            metrics=parsed_clean,
        )
        self.assertTrue(ev_clean["zero_leak_passed"])
        reservoir = snapshot_shuffle_reservoir_metrics(parsed_clean)
        self.assertEqual(reservoir["goose_shuffle_reservoir_gate_opens_total"], 4.0)
        self.assertEqual(reservoir["goose_shuffle_reservoir_s3_overflow_blocks_total"], 2.0)
        self.assertEqual(reservoir["goose_shuffle_reconciled_cleanups_total"], 1.0)

        prom_dirty = prom_clean.replace(
            "goose_shuffle_reservoir_mem_bytes 0", "goose_shuffle_reservoir_mem_bytes 2"
        ).replace("inflight_s3_slots 0", "inflight_s3_slots 1")
        ev_dirty = evaluate_zero_leak_state(
            spill_snapshot={"total_files": 0, "total_bytes": 0},
            s3_snapshot={"active_object_count": 1, "active_object_bytes": 4096, "active_multipart_uploads": 0},
            metrics=parse_prometheus_metrics(prom_dirty),
        )
        self.assertFalse(ev_dirty["zero_leak_passed"])
        self.assertFalse(ev_dirty["s3_clean"])
        self.assertFalse(ev_dirty["metrics_clean"])
        self.assertEqual(ev_dirty["nonzero_gauges"], {
            "goose_shuffle_reservoir_mem_bytes": 2,
            "goose_shuffle_reservoir_inflight_s3_slots": 1,
        })

    def test_replay_analyzer_and_workloads(self) -> None:
        events = [
            {"event": "fragment_dispatch", "job_id": "j1", "stage_id": 0, "replay": False},
            {"event": "fragment_dispatch", "job_id": "j1", "stage_id": 0, "replay": False},
            {"event": "fragment_dispatch", "job_id": "j1", "stage_id": 1, "replay": False},
            {"event": "fragment_dispatch", "job_id": "j1", "stage_id": 1, "replay": True},
        ]
        summary = analyze_stage_replays(events, {"j1"})
        self.assertEqual(summary["total_dispatches"], 4)
        self.assertEqual(summary["replay_dispatches"], 1)
        self.assertEqual(summary["replayed_stages"], 1)
        self.assertEqual(summary["zero_replay_stages"], 1)

        catalog = build_workload_catalog(pathlib.Path("/tmp/ds"))
        self.assertEqual(len(catalog), 7)
        for spec in catalog.values():
            sql = render_workload_sql(spec, salt=7)
            self.assertIn("salt=7", sql)

        self.assertEqual(percentile([10.0, 20.0, 30.0, 40.0, 50.0], 50), 30.0)
        self.assertEqual(percentile([10.0, 20.0, 30.0, 40.0, 50.0], 99), 50.0)

        md = render_markdown_report(
            {
                "goose_version": "0.1.0",
                "all_passed": True,
                "topology": {"workers": 4, "worker_memory_mib": 512},
                "dataset": {"scale": 0.1, "dataset_mib": 12.0, "parquet_files": 48},
                "experiments": {},
            }
        )
        self.assertIn("GooseDB `shuffle_mode` Chaos", md)

    def test_docker_worker_cmd_enforces_zero_swap_and_tmpfs_quota(self) -> None:
        cmd = build_docker_worker_cmd(
            container_name="goose-s2-w1",
            image="ubuntu:24.04",
            goose_bin=pathlib.Path("/tmp/goose"),
            dataset_dir=pathlib.Path("/tmp/ds"),
            cluster_token_file=pathlib.Path("/tmp/cluster.token"),
            scratch_dir=pathlib.Path("/tmp/scratch"),
            mem_mib=512,
            spill_quota_mib=64,
            threads=2,
            worker_args=["worker", "--id", "worker-1", "--scratch-dir", "/worker-scratch"],
            env={"GOOSE_TEST": "1"},
        )
        self.assertIn("--memory=512m", cmd)
        self.assertIn("--memory-swap=512m", cmd)
        self.assertIn("--network", cmd)
        self.assertIn("host", cmd)
        self.assertIn("/worker-scratch:rw,size=64m", cmd)
        self.assertIn("GOOSE_TEST=1", cmd)
        self.assertEqual(cmd[-1], "/worker-scratch")

        disk_cmd = build_docker_worker_cmd(
            container_name="goose-s2-w2",
            image="ubuntu:24.04",
            goose_bin=pathlib.Path("/tmp/goose"),
            dataset_dir=pathlib.Path("/tmp/ds"),
            cluster_token_file=pathlib.Path("/tmp/cluster.token"),
            scratch_dir=pathlib.Path("/tmp/scratch"),
            mem_mib=512,
            spill_quota_mib=0,
            threads=2,
            worker_args=["worker", "--id", "worker-2", "--scratch-dir", "/worker-scratch"],
        )
        self.assertNotIn("--tmpfs", disk_cmd)
        self.assertTrue(any(arg.endswith(":/worker-scratch:rw") for arg in disk_cmd))

    def test_resource_monitor_stop_before_start_does_not_raise(self) -> None:
        class _DummyCluster:
            coordinator = None
            workers: dict[str, object] = {}

        monitor = ResourceMonitor(_DummyCluster())  # type: ignore[arg-type]
        stats = monitor.stop()
        self.assertEqual(stats["samples"], 0)
        self.assertEqual(stats["peak_worker_rss_mib"], 0.0)
        # Idempotent second stop also succeeds cleanly.
        stats2 = monitor.stop()
        self.assertEqual(stats2["samples"], 0)


if __name__ == "__main__":
    unittest.main()
