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

"""Remote client behaviour against a scripted loopback HTTP coordinator."""

import io
import json
import math
import os
import sys
import threading
import time
import unittest
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import pygoose as goose
from pygoose._cursor import Cursor
from pygoose.compute import OnDemandCompute

try:
    import pyarrow as pa
except ImportError:
    pa = None


class Coordinator:
    """Serve each request with `reply(handler, body)`, recording every request."""

    def __init__(self, reply):
        self.reply = reply
        self.requests = []
        self.release = threading.Event()
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, *args):
                pass

            def _serve(self):
                length = int(self.headers.get("Content-Length") or 0)
                body = json.loads(self.rfile.read(length)) if length else None
                outer.requests.append((self.command, self.path, dict(self.headers), body))
                outer.reply(self, body)

            do_GET = do_POST = do_DELETE = _serve

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.server.daemon_threads = True
        # A client that timed out closes its socket; the late reply's broken pipe is expected.
        self.server.handle_error = lambda *args: None
        self.thread = threading.Thread(target=self.server.serve_forever, args=(0.05,), daemon=True)
        self.thread.start()
        self.url = f"http://127.0.0.1:{self.server.server_port}"

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


def send(handler, status, body=b"", content_type="application/json", headers=()):
    if not isinstance(body, bytes):
        body = json.dumps(body).encode()
    handler.send_response(status)
    handler.send_header("Content-Type", content_type)
    handler.send_header("Content-Length", str(len(body)))
    for name, value in headers:
        handler.send_header(name, value)
    handler.end_headers()
    handler.wfile.write(body)


class RemoteHttpTest(unittest.TestCase):
    def serve(self, reply):
        coordinator = Coordinator(reply)
        self.addCleanup(coordinator.close)
        return coordinator

    def test_compute_provider_separates_new_work_from_reattachment(self):
        record = {"job_id": "job_7", "state": "SUCCEEDED", "coordinator_id": "old"}
        old = self.serve(lambda h, _: send(h, 200, record))
        new = self.serve(lambda h, _: send(h, 200, dict(record, coordinator_id="new")))
        calls = []

        class Provider:
            def acquire(self):
                calls.append("acquire")
                return goose.connect(new.url, token="new-reader")

            def attach(self, coordinator_id):
                calls.append(("attach", coordinator_id))
                return goose.connect(old.url, token="original-reader")

        pool_url = "https://pool.example.com"
        with goose.connect(workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"', compute={pool_url: Provider()}) as db:
            for bad_id, owner in [(False, "old"), (7, "old"), ("job_7", None), ("job_7", "invalid\n")]:
                with self.assertRaises(ValueError):
                    db.resume(pool_url, bad_id, coordinator_id=owner)
            self.assertEqual(calls, [])
            original = db.resume(pool_url, "job_7", coordinator_id="old")
            self.assertEqual(original.reference, {"job_id": "job_7", "coordinator_id": "old"})
            self.assertEqual(db.submit("SELECT * FROM prod.x").reference["coordinator_id"], "new")
            with self.assertRaisesRegex(goose.GooseError, "coordinator"):
                db.resume(pool_url, "job_7", coordinator_id="gone")
        self.assertEqual(calls, [("attach", "old"), "acquire", ("attach", "gone")])
        self.assertEqual([r[0] for r in old.requests], ["GET", "GET"])
        self.assertEqual(old.requests[0][2]["Authorization"], "Bearer original-reader")
        self.assertEqual(old.requests[1][2]["X-Goose-Coordinator-Id"], "gone")
        self.assertEqual([r[0] for r in new.requests], ["POST"])
        self.assertEqual(new.requests[0][2]["Authorization"], "Bearer new-reader")

    def test_concurrent_first_queries_share_startup_but_not_session_state(self):
        api = self.serve(lambda h, _: send(h, 200, {"job_id": "job_7", "state": "SUCCEEDED"}))
        events = []

        @contextmanager
        def start():
            events.append("start")
            try:
                with goose.connect(api.url) as remote:
                    yield remote
            finally:
                events.append("stop")

        ready = threading.Barrier(2, timeout=10)
        pool_url = "https://pool.example.com"
        with OnDemandCompute(start) as pool:
            with goose.connect(workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"', compute={pool_url: pool}) as db:
                def read(default):
                    with db.session() as child:
                        if default:
                            child.apply_workspace(f'[defaults]\ncatalog="prod"\n[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"')
                        ready.wait()
                        child.submit("SELECT * FROM prod.x")

                with ThreadPoolExecutor(2) as executor:
                    list(executor.map(read, [True, False]))
            self.assertEqual(events, ["start"])
        pool.close()
        self.assertEqual(events, ["start", "stop"])
        self.assertCountEqual([r[3]["workspace"] for r in api.requests], [{"version": 1, "defaults": {"catalog": "prod"}, "limits": {}}, {"version": 1, "defaults": {}, "limits": {}}])
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            pool.acquire()

    def test_failed_compute_start_can_be_retried_by_caller(self):
        events = []

        @contextmanager
        def start():
            events.append("start")
            try:
                if len(events) == 1:
                    raise TimeoutError("cold start")
                yield object()
            finally:
                events.append("cleanup")

        pool_url = "https://pool.example.com"
        with OnDemandCompute(start) as pool:
            with goose.connect(workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"', compute={pool_url: pool}) as db:
                with self.assertRaisesRegex(TimeoutError, "cold start"):
                    db.submit("SELECT * FROM prod.x")
                with self.assertRaisesRegex(TypeError, "RemoteSession"):
                    db.submit("SELECT * FROM prod.x")
                self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
        self.assertEqual(events, ["start", "cleanup", "start", "cleanup"])

    def test_interrupted_token_lookup_never_submits_sql(self):
        api = self.serve(lambda h, _: send(h, 200, {"job_id": "job_7", "state": "RUNNING"}))
        token = Mock(side_effect=[KeyboardInterrupt, "ready"])
        with goose.connect(api.url, token=token) as db, self.assertRaises(KeyboardInterrupt):
            db.submit("DELETE FROM events")
        token.assert_called_once()
        self.assertFalse(api.requests)

    def test_large_sql_in_submission_and_status(self):
        sql = "SELECT 1 /*" + "x" * (15 << 20) + "*/"
        record = {"job_id": "job_7", "sql": sql}
        api = self.serve(lambda h, body: send(h, 200, dict(record, state="RUNNING" if body else "SUCCEEDED")))
        with goose.connect(api.url) as db:
            self.assertEqual(db.submit(sql).wait().state, "SUCCEEDED")

    def test_token_source_is_per_request_and_auth_failure_never_replays_a_job(self):
        def reply(handler, _):
            if handler.headers.get("Authorization") == "Bearer expired":
                send(handler, 401, {"error": "expired"})
            else:
                send(handler, 200, {"job_id": "job_7", "state": "RUNNING", "coordinator_id": "east"})

        api = self.serve(reply)
        credentials = iter(["first", "second", "expired"])
        remote = goose.connect(api.url, token=lambda: next(credentials))
        with remote, goose.connect(workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{api.url}"', compute={api.url: remote}) as db:
            self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
            job = db.submit("SELECT * FROM prod.x")
            job.cancel()
            with self.assertRaisesRegex(goose.GooseError, "401"):
                db.submit("SELECT * FROM prod.x")
            self.assertEqual(job.reference, {"job_id": "job_7", "coordinator_id": "east"})
        self.assertEqual([(r[0], r[2].get("Authorization")) for r in api.requests], [
            ("POST", "Bearer first"), ("DELETE", "Bearer second"), ("POST", "Bearer expired")])

    def test_invalid_token_sources_fail_before_http_without_echoing_secrets(self):
        api = self.serve(lambda h, _: send(h, 401))

        def failed():
            raise RuntimeError("secret-from-credential-service")

        for source in (failed, lambda: "", lambda: None, lambda: 123, lambda: "secret\nheader", lambda: "a b"):
            with goose.connect(api.url, token=source) as db:
                with self.assertRaisesRegex(goose.GooseError, "coordinator token") as error:
                    db.submit("SELECT 1")
                self.assertNotIn("secret", str(error.exception))
        self.assertEqual(api.requests, [])

    def test_provisioning_plan_binds_the_controller_to_one_coordinator(self):
        body = {"coordinator_id": "sg-1", "desired_workers": 0, "min_workers": 0, "max_workers": 4,
                "workers": [{"worker_id": "a", "generation": "18446744073709551615",
                             "state": "Draining", "releasable": True}]}
        api = self.serve(lambda h, _: send(h, 200, body, headers=[("X-Goose-Coordinator-Id", "sg-1")]))
        with goose.connect(api.url + "/prefix", token="test") as db:
            plan = db.provisioning_plan(coordinator_id="sg-1")
            self.assertEqual(plan.workers[0].generation, "18446744073709551615")
            verb, path, headers, payload = api.requests[0]
            self.assertEqual((verb, path, payload), ("GET", "/prefix/api/v1/cluster/autoscaler", None))
            self.assertEqual(headers["Authorization"], "Bearer test")
            self.assertEqual(headers["X-Goose-Coordinator-Id"], "sg-1")
            body["coordinator_id"] = "sg-2"
            with self.assertRaisesRegex(goose.GooseError, "another coordinator"):
                db.provisioning_plan(coordinator_id="sg-1")
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            db.provisioning_plan()

    def test_routed_submission_projects_the_workspace_and_parameters(self):
        coordinator = self.serve(lambda h, _: send(h, 200, {
            "job_id": "job_7", "state": "SUCCEEDED", "coordinator_id": "sg-1"}))
        workspace = f"""
            [catalogs.prod]
            type="remote"
            endpoint="{coordinator.url}"
            [catalogs.raw]
            type = "directory"
            uri = "./local-files"
            [auth.local]
            type = "bearer"
            token.literal = "private-token"
            [defaults]
            stage_execution_mode = "batch"
            catalog = "prod"
        """
        with goose.connect(workspace=workspace, compute={coordinator.url: coordinator.url}) as db:
            self.assertEqual(db.sql("SELECT 3").fetchone(), (3,))
            with self.assertRaisesRegex(goose.GooseError, "mixes local"):
                db.submit("SELECT * FROM prod.x JOIN raw.picks ON true")
            with self.assertRaisesRegex(goose.GooseError, "read-only"):
                db.sql("DROP TABLE prod.x")
            self.assertEqual(coordinator.requests, [])
            job = db.submit("SELECT $n FROM prod.x", {"n": 7, "unused": "do-not-forward"})
            self.assertEqual(job.reference, {"job_id": "job_7", "coordinator_id": "sg-1"})
        self.assertEqual(len(coordinator.requests), 1)
        method, path, headers, body = coordinator.requests[0]
        self.assertEqual((method, path), ("POST", "/api/v1/jobs"))
        self.assertNotIn("Authorization", headers)
        self.assertEqual(body["workspace"], {"version": 1, "defaults": {"catalog": "prod", "stage_execution_mode": "batch"}, "limits": {}})
        self.assertEqual(body["params"], {"n": 7})

    def test_resume_checks_both_ids_before_fetching_rows(self):
        coordinator = self.serve(lambda h, _: send(h, 200, {
            "job_id": "job_5", "state": "SUCCEEDED", "coordinator_id": "original"}))
        with goose.connect(coordinator.url) as db:
            for job_id, affinity in [("job_5", "stale"), ("job_7", "original")]:
                with self.assertRaisesRegex(goose.GooseError, "coordinator"):
                    db.resume(job_id, coordinator_id=affinity)
            with self.assertRaises(ValueError):
                db.resume("job_1", coordinator_id="bad\nheader")
        self.assertEqual([r[0] for r in coordinator.requests], ["GET", "GET"])
        self.assertEqual(coordinator.requests[0][2]["X-Goose-Coordinator-Id"], "stale")

    def test_http_errors_keep_status_and_code(self):
        cases = [
            (400, {"error": {"code": "invalid_sql", "message": "bad <sql>", "retryable": False}}, "invalid_sql",
             "Goose returned HTTP 400 [invalid_sql]: bad <sql>", False),
            (429, {"error": {"code": "quota_exceeded", "message": "busy", "retryable": True}}, "quota_exceeded",
             "Goose returned HTTP 429 [quota_exceeded]: busy", True),
            (401, {"error": "missing token"}, None, "Goose returned HTTP 401: missing token", False),
            (502, b"<html>bad gateway</html>", None, "Goose returned HTTP 502", True),
            (503, b'{"error":', None, "Goose returned HTTP 503", True),
            (500, {"error": "x" * (70 * 1024)}, None, "Goose returned HTTP 500", False),
            (500, [1, 2], None, "Goose returned HTTP 500", False),
        ]
        for status, body, code, message, retryable in cases:
            with self.subTest(status=status, body=str(body)[:20]):
                coordinator = self.serve(lambda h, _, s=status, b=body: send(h, s, b))
                with goose.connect(coordinator.url) as db:
                    with self.assertRaises(goose.GooseError) as caught:
                        db.submit("SELECT 1")
                error = caught.exception
                self.assertEqual(str(error), message)
                self.assertEqual(error.status, status)
                self.assertEqual(error.code, code)
                self.assertEqual(error.retryable, retryable)

    def test_flock_read_only_propagates_to_job_payload(self):
        coordinator = self.serve(lambda h, _: send(h, 200, {
            "job_id": "job_9", "state": "SUCCEEDED", "coordinator_id": "sg-1"}))
        with goose.connect("flock://analytics", compute={"analytics": coordinator.url}, read_only=True) as db:
            self.assertTrue(db.read_only)
            db.submit("SELECT 1")
            resumed = db.resume("job_9", coordinator_id="sg-1")
            self.assertTrue(resumed._session.read_only)
            with self.assertRaises(goose.GooseError):
                resumed.sql("CREATE TABLE blocked AS SELECT 1 AS x")
        posts = [req for req in coordinator.requests if req[0] == "POST"]
        self.assertEqual(len(posts), 2)
        self.assertTrue(posts[0][3].get("read_only"))
        self.assertTrue(posts[1][3].get("read_only"))

    def test_malformed_job_records_raise_goose_error(self):
        for body in (b"", b"not json", b"[]", b"null", b'{"job_id": "job_1"}', b'{"state": "RUNNING"}',
                     b'{"job_id": true, "state": "RUNNING"}', b'{"job_id": 7, "state": "RUNNING"}',
                     b'{"job_id": "../bad", "state": "RUNNING"}', b'{"job_id": "job_7", "state": null}', b"\xff\xfe"):
            with self.subTest(body=body):
                coordinator = self.serve(lambda h, _, b=body: send(h, 200, b))
                with goose.connect(coordinator.url) as db:
                    with self.assertRaisesRegex(goose.GooseError, "Invalid job record"):
                        db.submit("SELECT 1")

    def test_socket_timeout_is_prompt(self):
        coordinator = self.serve(lambda h, _: (coordinator.release.wait(10), send(h, 200, {})))
        with goose.connect(coordinator.url, timeout=0.2) as db:
            start = time.monotonic()
            with self.assertRaises(TimeoutError):
                db.submit("SELECT 1")
            self.assertLess(time.monotonic() - start, 5)

    def test_wait_timeout_bounds_long_polls(self):
        def reply(handler, _):
            send(handler, 200, {"job_id": "job_4", "state": "RUNNING", "progress": {}})
        coordinator = self.serve(reply)
        with goose.connect(coordinator.url) as db:
            job = db.submit("SELECT 1")
            start = time.monotonic()
            with self.assertRaises(TimeoutError):
                job.wait(timeout=0.3)
            self.assertLess(time.monotonic() - start, 5)
        polls = [urlsplit(path) for method, path, _, _ in coordinator.requests if method == "GET"]
        self.assertTrue(polls)
        for poll in polls:
            self.assertEqual(poll.path, "/api/v1/jobs/job_4")
            self.assertLessEqual(int(parse_qs(poll.query)["wait_ms"][0]), 150)

    def test_cancel_failure_and_coordinator_affinity(self):
        state = {"coordinator": "c1"}

        def reply(handler, _):
            headers = [("X-Goose-Coordinator-Id", state["coordinator"])]
            if handler.command == "DELETE":
                send(handler, 200, {"job_id": "job_9", "state": "CANCELLED"}, headers=headers)
            elif state["coordinator"] == "c2":
                send(handler, 409, {"error": "Job belongs to another coordinator"}, headers=headers)
            elif handler.command == "GET" and "fail" in state:
                send(handler, 200, {"job_id": "job_9", "state": "FAILED", "error": "division by zero"}, headers=headers)
            else:
                send(handler, 200, {"job_id": "job_9", "state": "RUNNING", "progress": {"rows": 1}}, headers=headers)

        coordinator = self.serve(reply)
        with goose.connect(coordinator.url, token="secret", tenant_id="team-a") as db:
            job = db.submit("SELECT 1")
            self.assertEqual(job.progress(), {"rows": 1})
            job.cancel()
            self.assertEqual(job.state, "CANCELLED")
            with self.assertRaisesRegex(goose.GooseError, "CANCELLED"):
                job.result()
            state["fail"] = True
            failed = db.submit("SELECT 1 / 0")
            with self.assertRaisesRegex(goose.GooseError, "division by zero"):
                failed.result()
            state["coordinator"] = "c2"
            with self.assertRaisesRegex(goose.GooseError, "Coordinator changed"):
                failed.progress()
        for method, _, headers, _ in coordinator.requests:
            self.assertEqual(headers["Authorization"], "Bearer secret")
            self.assertEqual(headers["X-Goose-Tenant"], "team-a")
            if method != "POST":
                self.assertEqual(headers["X-Goose-Coordinator-Id"], "c1")

    def test_replacement_keeps_mutations_and_provisioning_pinned(self):
        record = {"job_id": "job_7", "state": "SUCCEEDED", "coordinator_id": "coord-A"}
        headers = [("X-Goose-Coordinator-Id", "coord-B")]
        api = self.serve(lambda h, _: send(h, 200, record, headers=headers))
        with goose.connect(api.url) as db:
            job = db.resume("job_7", coordinator_id="coord-A")
            self.assertEqual(job.reference["coordinator_id"], "coord-A")
            with self.assertRaisesRegex(goose.GooseError, "Coordinator changed"):
                job.cancel()
            with self.assertRaisesRegex(goose.GooseError, "Coordinator changed"):
                job.sql("SELECT * FROM prior")
            with self.assertRaisesRegex(goose.GooseError, "Coordinator changed"):
                db.provisioning_plan(coordinator_id="coord-A")
            record["job_id"] = "job_8"
            with self.assertRaisesRegex(goose.GooseError, "Unexpected job ID"):
                job.progress()
        self.assertEqual(api.requests[2][3]["inputs"], {"prior": "job_7"})
        for _, _, request_headers, _ in api.requests:
            self.assertEqual(request_headers["X-Goose-Coordinator-Id"], "coord-A")

    def test_parameters_are_typed_and_validated_before_sending(self):
        coordinator = self.serve(lambda h, _: send(h, 200, {"job_id": "job_1", "state": "RUNNING"}))
        stamp = datetime(2024, 2, 29, 23, 30, tzinfo=timezone(timedelta(hours=-2)))
        with goose.connect(coordinator.url) as db:
            for bad in (math.nan, math.inf, -math.inf, Decimal("NaN"), Decimal("Infinity")):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    db.submit("SELECT $v", {"v": bad})
            self.assertEqual(coordinator.requests, [])
            db.submit("SELECT $d, $t, $day, $b, $u, $s, $n, $j",
                      {"d": Decimal("-0.0500"), "t": stamp, "day": date(2000, 2, 29), "b": b"\x00\xff",
                       "u": uuid.UUID(int=1), "s": "é'\"中", "n": None, "j": {"k": [1, None]}})
        _, _, headers, body = coordinator.requests[0]
        self.assertEqual(str(uuid.UUID(body["idempotency_key"])), body["idempotency_key"])
        self.assertEqual(body["params"], {"d": "-0.0500", "t": "2024-03-01 01:30:00", "day": "2000-02-29",
                                          "b": "00ff", "u": "00000000-0000-0000-0000-000000000001",
                                          "s": "é'\"中", "n": None, "j": '{"k":[1,null]}'})
        self.assertIn("CAST($d AS DECIMAL(4,4))", body["sql"])
        self.assertIn("CAST($t AS TIMESTAMP)", body["sql"])
        self.assertIn("unhex($b)", body["sql"])
        self.assertEqual(headers["Content-Type"], "application/json")

    def test_session_close_is_idempotent(self):
        db = goose.connect("http://127.0.0.1:9")
        with db:
            pass
        db.close()
        db.close()
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            db.submit("SELECT 1")
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            with db:
                pass
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            db.session()

    def test_unexpected_result_media_type(self):
        def reply(handler, _):
            if handler.path.startswith("/api/v1/jobs/job_2/results"):
                send(handler, 200, b"{}", content_type="application/json")
            else:
                send(handler, 200, {"job_id": "job_2", "state": "SUCCEEDED"})
        coordinator = self.serve(reply)
        with goose.connect(coordinator.url) as db:
            with self.assertRaisesRegex(goose.GooseError, "Expected an Arrow IPC result"):
                db.sql("SELECT 1")


@unittest.skipUnless(pa is not None, "PyArrow is optional")
class RemoteArrowTest(unittest.TestCase):
    def serve_table(self, table):
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table, max_chunksize=2)
        payload = sink.getvalue()

        def reply(handler, _):
            if "/results" in handler.path:
                send(handler, 200, payload, content_type="application/vnd.apache.arrow.stream")
            else:
                send(handler, 200, {"job_id": "job_3", "state": "SUCCEEDED"})
        coordinator = Coordinator(reply)
        self.addCleanup(coordinator.close)
        return goose.connect(coordinator.url)

    def test_resume_and_read_retained_rows_after_restart(self):
        table = pa.table({"n": [42]})
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)

        def reply(handler, _):
            headers = [("X-Goose-Coordinator-Id", "coord-B")]
            if handler.path.endswith("/results"):
                if len(api.requests) == 2:
                    send(handler, 409, {"error": "Job belongs to another coordinator"}, headers=headers)
                else:
                    send(handler, 200, sink.getvalue(), "application/vnd.apache.arrow.stream", headers)
            else:
                send(handler, 200, {"job_id": "job_7", "state": "SUCCEEDED",
                                    "coordinator_id": "coord-A"}, headers=headers)

        api = Coordinator(reply)
        self.addCleanup(api.close)
        with goose.connect(api.url) as db:
            job = db.resume("job_7", coordinator_id="coord-A")
            with self.assertRaisesRegex(goose.GooseError, "Coordinator changed"):
                job.result()
            self.assertEqual(job.result().fetchall(), [(42,)])
        self.assertEqual([r[2]["X-Goose-Coordinator-Id"] for r in api.requests], ["coord-A"] * 3)

    def test_values_round_trip_through_the_arrow_stream(self):
        stamp = datetime(2024, 2, 29, 23, 59, 59, 999999)
        table = pa.table({
            "i": pa.array([None, -(1 << 63), (1 << 63) - 1], pa.int64()),
            "u": pa.array([(1 << 64) - 1, None, 0], pa.uint64()),
            "f": pa.array([math.nan, math.inf, None], pa.float64()),
            "s": pa.array(["é中🪿", None, "<b>&amp;</b>"], pa.string()),
            "b": pa.array([b"\x00\xff", b"", None], pa.binary()),
            "d": pa.array([Decimal("-0.0000000001"), None, Decimal("12345678901234567890.1234567890")],
                          pa.decimal128(38, 10)),
            "day": pa.array([date(1, 1, 1), date(9999, 12, 31), None], pa.date32()),
            "ts": pa.array([stamp, None, datetime(1969, 12, 31, 23, 59, 59)], pa.timestamp("us")),
        })
        with self.serve_table(table) as db:
            rows = db.sql("SELECT 1").fetchall()
        self.assertTrue(math.isnan(rows[0][2]))
        self.assertEqual(rows[0][:2] + rows[0][3:], (None, (1 << 64) - 1, "é中🪿", b"\x00\xff",
                                                     Decimal("-0.0000000001"), date(1, 1, 1), stamp))
        self.assertEqual(rows[1], (-(1 << 63), None, math.inf, None, b"", None, date(9999, 12, 31), None))
        self.assertEqual(rows[2], ((1 << 63) - 1, 0, None, "<b>&amp;</b>", None,
                                   Decimal("12345678901234567890.1234567890"), None,
                                   datetime(1969, 12, 31, 23, 59, 59)))

    def test_failed_preview_discards_partial_batches(self):
        from pygoose._ipc import Reader

        table = pa.table({"n": [1, 2]})
        sink = io.BytesIO()
        with pa.ipc.new_stream(sink, table.schema) as writer:
            writer.write_table(table)
        # Drop the end marker after a complete batch.
        result = Reader(io.BytesIO(sink.getvalue()[:-8]), lambda: None).result()
        for read in (result.format_table, result.fetchall, result.__arrow_c_stream__, result.format_table):
            with self.subTest(read=read.__name__), self.assertRaisesRegex(goose.GooseError, "Arrow IPC"):
                read()

    def test_fetch_methods_after_exhaustion(self):
        table = pa.table({"n": pa.array(range(5), pa.int64())})
        with self.serve_table(table) as db:
            result = db.sql("SELECT 1")
            self.assertEqual(result.fetchall(), [(n,) for n in range(5)])
            self.assertEqual(result.fetchall(), [])
            self.assertIsNone(result.fetchone())
            self.assertEqual(result.fetchmany(3), [])
            empty = db.sql("SELECT 1")
            self.assertEqual(empty.fetchmany(0), [])
            self.assertEqual(len(empty.fetchmany(10)), 5)
            self.assertIsNone(empty.fetchone())
            self.assertEqual(empty.fetchall(), [])

    def test_cursor_lifecycle(self):
        table = pa.table({"n": pa.array(range(5), pa.int64()), "s": pa.array(list("abcde"))})
        with self.serve_table(table) as db, db.cursor() as cur:
            self.assertIsInstance(cur, Cursor)
            with self.assertRaisesRegex(goose.GooseError, "no current result"):
                cur.fetchone()
            cur.execute("SELECT 1")
            self.assertEqual([d[0] for d in cur.description], ["n", "s"])
            self.assertEqual(cur.fetchone(), (0, "a"))
            self.assertEqual(cur.fetchmany(), [(1, "b")])
            cur.arraysize = 2
            self.assertEqual(cur.fetchmany(), [(2, "c"), (3, "d")])
            self.assertEqual(cur.fetchall(), [(4, "e")])
            self.assertIsNone(cur.fetchone())
            self.assertEqual(cur.fetchmany(5), [])
            self.assertEqual(cur.fetchall(), [])
            cur.execute("SELECT 1")
            self.assertEqual(list(cur), [(n, s) for n, s in zip(range(5), "abcde")])
            cur.executemany("SELECT 1", [(), ()])
            self.assertEqual(cur.fetchall(), [])
        self.assertIsNone(cur.connection)
        for fetch in (cur.fetchone, cur.fetchall, cur.fetchmany):
            with self.assertRaisesRegex(goose.GooseError, "Cursor is closed"):
                fetch()
        with self.assertRaisesRegex(goose.GooseError, "Cursor is closed"):
            cur.execute("SELECT 1")
        cur.close()


class CursorReleaseTest(unittest.TestCase):
    """A cursor releases the stream it holds when it is closed or re-executed."""

    class Result:
        def __init__(self, log, rows):
            self.log, self.rows = log, rows
            self.schema = ()

        def __iter__(self):
            try:
                yield from self.rows
            finally:
                self.log.append("released")

    class Connection:
        def __init__(self):
            self.log = []

        def sql(self, operation, parameters=None):
            return CursorReleaseTest.Result(self.log, [(1,), (2,)])

    def test_close_and_reexecute_release_the_previous_result(self):
        connection = self.Connection()
        cursor = Cursor(connection)
        cursor.execute("SELECT 1")
        self.assertIsNone(cursor.description)
        self.assertEqual(cursor.fetchone(), (1,))
        cursor.execute("SELECT 2")
        self.assertEqual(connection.log, ["released"])
        self.assertEqual(cursor.fetchone(), (1,))
        cursor.close()
        self.assertEqual(connection.log, ["released", "released"])
        cursor.close()
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            cursor.fetchall()
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            with cursor:
                pass


if __name__ == "__main__":
    unittest.main()
