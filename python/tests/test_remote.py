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

import io
import json
import math
import os
import queue
import re
import subprocess
import sys
import tempfile
import threading
import unittest
from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock, patch

ROOT = Path(__file__).resolve().parents[2]
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(ROOT / "python" / "src"))
import pygoose as goose
from pygoose._ipc import Reader
from pygoose._remote import _HttpError, _ResultBody, _job_record, _validate_job_reference
from pygoose.compute import OnDemandCompute


class RemoteStreamTest(unittest.TestCase):
    def test_remote_integer_range(self):
        with goose.connect("http://localhost") as db, patch.object(db, "_request") as request:
            for value in (-(1 << 63) - 1, 1 << 64):
                with self.assertRaises(OverflowError):
                    db.submit("SELECT $1", [value])
            request.assert_not_called()
            request.return_value = {"job_id": "one", "state": "SUCCEEDED"}
            for value in (-(1 << 63), (1 << 64) - 1):
                db.submit("SELECT $1", [value])
                self.assertEqual(request.call_args.args[2]["params"]["1"], value)

    def test_file_content_length(self):
        with tempfile.TemporaryDirectory() as root, goose.connect("http://localhost") as db:
            path = Path(root) / "data.csv"
            path.write_bytes(b"x\n1\n")
            with patch("http.client.HTTPConnection") as conn:
                send = conn.return_value.request
                send.side_effect = OSError("network down")
                with self.assertRaises(goose.GooseError) as ctx:
                    db.register("data", path)
                self.assertEqual(ctx.exception.code, "transport")
                self.assertEqual(ctx.exception.category, "transport")
                self.assertTrue(ctx.exception.retryable)
                self.assertIn("http://localhost", str(ctx.exception))
                self.assertEqual(send.call_args.args[3]["Content-Length"], "4")

    def test_transport_errors_wrap_as_retryable_goose_error(self):
        import socket
        import ssl

        # Real ConnectionRefusedError against a closed local port.
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        endpoint = f"http://127.0.0.1:{port}"
        with goose.connect(endpoint, timeout=1) as db:
            with self.assertRaises(goose.GooseError) as ctx:
                db.sql("SELECT 1")
            err = ctx.exception
            self.assertEqual(err.code, "transport")
            self.assertEqual(err.category, "transport")
            self.assertTrue(err.retryable)
            self.assertIn(endpoint, str(err))

        # TLS verification errors wrap as GooseError with retryable=False.
        with goose.connect("https://localhost:8443") as db:
            with patch("http.client.HTTPSConnection") as conn:
                conn.return_value.request.side_effect = ssl.SSLCertVerificationError("bad cert")
                with self.assertRaises(goose.GooseError) as ctx:
                    db.submit("SELECT 1")
                self.assertEqual(ctx.exception.code, "transport")
                self.assertFalse(ctx.exception.retryable)
                self.assertIn("https://localhost:8443", str(ctx.exception))

    def test_failed_upload_closes_owned_reader(self):
        class Reader:
            schema = None
            close = MagicMock()

            def __iter__(self):
                yield MagicMock(num_rows=1, slice=lambda *_: MagicMock(nbytes=1, num_rows=1))

        table = MagicMock()
        table.to_reader.return_value = Reader()
        arrow = MagicMock(Table=type(table), RecordBatchReader=Reader)
        with patch.dict(sys.modules, pyarrow=arrow), goose.connect("http://localhost") as db:
            def fail(*args, upload, **kwargs):
                next(upload)
                raise OSError
            with patch.object(db, "_api_request", side_effect=fail) as send:
                for source in (Reader(), table):
                    with self.assertRaises(OSError):
                        db.register("data", source)
                    self.assertIsNone(send.call_args.kwargs["upload"].gi_frame)
                    if source is not table:
                        Reader.close.assert_not_called()
                Reader.close.assert_called_once()
                self.assertEqual(arrow.ipc.new_stream.return_value.__exit__.call_count, 2)

    def test_opaque_job_ids(self):
        for job_id in (1, True, "", "a/b", "x y", "x" * 65):
            with self.assertRaisesRegex(ValueError, "Expected a valid job ID"):
                _validate_job_reference(job_id, "one")
            with self.assertRaisesRegex(goose.GooseError, "Invalid job record"):
                _job_record(json.dumps({"job_id": job_id, "state": "RUNNING"}))
        _validate_job_reference("job_abc-123", "one")

    def test_attach_while_running(self):
        record = {"job_id": "job_17", "state": "RUNNING"}
        with goose.connect("http://localhost") as db, patch.object(db, "_request") as request:
            body = io.BytesIO()
            request.side_effect = [record, record, body]
            with patch("pygoose._remote.Reader") as reader:
                result = db.sql("SELECT 17")
            self.assertIs(result, reader.return_value.result.return_value)
            self.assertIs(reader.call_args.args[0], body)
            submit, pending, ready = request.call_args_list
            self.assertEqual(submit.args[2]["result_mode"], "stream_arrow")
            self.assertEqual(pending.args, ("GET", "/job_17/results?wait_ms=5000"))
            self.assertEqual(ready, pending)

    def test_truncated_live_stream_reports_terminal_job_failure_without_resubmitting(self):
        with goose.connect("http://localhost") as db, patch.object(db, "_request") as request:
            job = {"job_id": "job_17", "state": "RUNNING"}
            failed = {**job, "state": "FAILED", "error_code": "type_mismatch", "error": "Invalid decimal"}
            request.side_effect = [job, _ResultBody(io.BytesIO(b"abc"), io.BytesIO()), failed]
            with self.assertRaisesRegex(goose.GooseError, r"\[type_mismatch\] Invalid decimal"):
                db.sql("SELECT 17")
            self.assertEqual([call.args[0] for call in request.call_args_list], ["POST", "GET", "GET"])
            self.assertEqual(request.call_args.args[1], "/job_17")

    def test_only_retry_preflight_mode_rejection(self):
        record = {"job_id": "job_17", "state": "SUCCEEDED"}
        reason = "wording is not part of the contract"
        for detail in (
            {"error": {"code": "stream_unsupported", "message": reason, "retryable": False}},
            {"error": reason, "error_code": "stream_unsupported"},
            {
                "error": {
                    "code": "invalid_sql",
                    "message": "stream_arrow requires a single read-only statement",
                    "retryable": False,
                }
            },
        ):
            with self.subTest(detail=detail), goose.connect("http://localhost") as db:
                attempts = []
                def request(method, path, payload=None, **kwargs):
                    if method == "GET":
                        self.assertEqual(path, "/job_17/results")
                        return io.BytesIO()
                    attempts.append(payload.copy())
                    if len(attempts) == 1:
                        raise _HttpError(400, detail)
                    return record
                with patch.object(db, "_request", request), patch("pygoose._remote.Reader"):
                    db.sql("SELECT 17")
                self.assertEqual(attempts[0].pop("result_mode"), "stream_arrow")
                self.assertEqual(attempts[0], attempts[1])
        with goose.connect("http://localhost") as db, patch.object(db, "_request") as request:
            message = "syntax error near SELECT"
            request.side_effect = _HttpError(400, {"error": {"code": "invalid_sql", "message": message, "retryable": False}})
            with self.assertRaisesRegex(goose.GooseError, message):
                db.sql("SELECT 17")
            request.assert_called_once()

    def test_mount_remote_uses_endpoint_field(self):
        with goose.connect("http://localhost") as db:
            db.mount("prod", "remote", "https://coord.example", auth="bearer_prod", read_only=True)
            db.mount("demo", "sample", "sample://tpch")
            db.mount("lake", "iceberg_rest", "https://catalog.example")
            self.assertEqual(
                db._workspace["catalogs"]["prod"],
                {
                    "type": "remote",
                    "endpoint": "https://coord.example",
                    "auth": "bearer_prod",
                    "read_only": True,
                },
            )
            self.assertNotIn("uri", db._workspace["catalogs"]["prod"])
            self.assertEqual(db._workspace["catalogs"]["demo"], {"type": "sample", "dataset": "tpch"})
            self.assertEqual(
                db._workspace["catalogs"]["lake"],
                {"type": "iceberg_rest", "uri": "https://catalog.example"},
            )

    def test_submit_forwards_limits_and_write_origin(self):
        record = {"job_id": "job_19", "state": "SUCCEEDED"}
        with goose.connect("http://localhost") as db, patch.object(db, "_request", return_value=record) as request:
            db.submit(
                "INSERT INTO t VALUES (1)",
                limits={"timeout_ms": 5000, "max_scan_bytes": 1048576},
                write_origin={"managed": "etl"},
            )
            payload = request.call_args.args[2]
            self.assertEqual(payload["limits"], {"timeout_ms": 5000, "max_scan_bytes": 1048576})
            self.assertEqual(payload["write_origin"], {"managed": "etl"})

            db.submit("SELECT 1", write_origin="override")
            payload = request.call_args.args[2]
            self.assertNotIn("limits", payload)
            self.assertEqual(payload["write_origin"], "override")

            db.submit("SELECT 1")
            payload = request.call_args.args[2]
            self.assertNotIn("limits", payload)
            self.assertNotIn("write_origin", payload)

            with self.assertRaises(TypeError):
                db.submit("SELECT 1", limits="bad")
            with self.assertRaises(TypeError):
                db.submit("SELECT 1", write_origin=123)

    def test_caller_inputs_override_registered_upload_case_insensitively(self):
        record = {"job_id": "job_21", "state": "SUCCEEDED"}
        with goose.connect("http://localhost") as db, patch.object(db, "_request", return_value=record) as request:
            db._uploads["df"] = "upload:upl_1"
            db._uploads["other"] = "upload:upl_2"
            db.submit("SELECT * FROM DF JOIN other ON true", inputs={"DF": "job_9"})
            payload = request.call_args.args[2]
            self.assertEqual(payload["inputs"], {"other": "upload:upl_2", "DF": "job_9"})
            db._uploads.clear()


def _goose_binary():
    """Return the goose CLI for the live coordinator tests, or None to skip them.

    `GOOSE_BIN` names the CLI explicitly. Once it is set, a missing or
    non-executable binary is an error, so CI cannot silently skip these tests.
    Without it, a source checkout uses `target/debug/goose` when it was built.
    """
    explicit = os.environ.get("GOOSE_BIN")
    if explicit is not None:
        path = Path(explicit)
        if not explicit or not path.is_file() or not os.access(path, os.X_OK):
            raise RuntimeError(f"GOOSE_BIN does not name an executable goose CLI: {explicit!r}")
        return path.resolve()
    default = ROOT / "target" / "debug" / ("goose.exe" if os.name == "nt" else "goose")
    return default if default.is_file() else None


def _start_coordinator(binary, token=None, timeout=15, *, workspace=None, config=None):
    """Serve an authenticated loopback coordinator; return its endpoint and a stop function."""
    scratch = tempfile.TemporaryDirectory()
    if config is None:
        token_file = Path(scratch.name, "token")
        token_file.write_text(token, encoding="utf-8")
        flags = ["--token-file", str(token_file)]
    else:
        config_file = Path(scratch.name, "server.toml")
        config_file.write_text(config, encoding="utf-8")
        flags = ["--config", str(config_file)]
    env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}
    if workspace:
        path = Path(scratch.name, "Goosefile")
        path.write_text(workspace, encoding="utf-8")
        flags.extend(["-w", str(path)])
    proc = subprocess.Popen([str(binary), "serve", *flags, "--http", "127.0.0.1:0",
                             "--threads", "2"], cwd=scratch.name, env=env, stdin=subprocess.DEVNULL,
                            stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    ready = queue.Queue()

    def read_stderr():
        # Keep draining after startup so a chatty coordinator never blocks on a full pipe.
        for line in proc.stderr:
            match = re.search(r"Console & HTTP API\s*:\s*(http://127\.0\.0\.1:\d+)", line)
            if match:
                ready.put(match[1])
        ready.put(None)

    def stop():
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
        reader.join(timeout=5)
        proc.stderr.close()
        scratch.cleanup()

    reader = threading.Thread(target=read_stderr, daemon=True)
    reader.start()
    try:
        endpoint = ready.get(timeout=timeout)
    except queue.Empty:
        endpoint = None
    if endpoint is None:
        stop()
        raise RuntimeError(f"Could not start an authenticated coordinator with {binary}")
    return endpoint, stop


class GooseBinaryTest(unittest.TestCase):
    def test_explicit_binary_must_exist_and_be_executable(self):
        with tempfile.TemporaryDirectory() as tmp:
            missing = Path(tmp, "missing")
            plain = Path(tmp, "plain")
            plain.write_text("", encoding="utf-8")
            plain.chmod(0o644)
            # Windows has no execute bit, so a plain file only fails the check elsewhere.
            values = ("", str(missing), tmp) + (() if os.name == "nt" else (str(plain),))
            for value in values:
                with self.subTest(value=value), patch.dict(os.environ, GOOSE_BIN=value):
                    with self.assertRaisesRegex(RuntimeError, "GOOSE_BIN"):
                        _goose_binary()

    def test_explicit_binary_wins_over_the_checkout(self):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp, "goose")
            binary.write_text("", encoding="utf-8")
            binary.chmod(0o755)
            with patch.dict(os.environ, GOOSE_BIN=str(binary)), patch.dict(globals(), ROOT=Path(tmp, "repo")):
                self.assertEqual(_goose_binary(), binary.resolve())

    def test_unset_binary_skips_only_without_a_checkout_build(self):
        environ = {k: v for k, v in os.environ.items() if k != "GOOSE_BIN"}
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, environ, clear=True), \
                patch.dict(globals(), ROOT=Path(tmp)):
            self.assertIsNone(_goose_binary())
            built = Path(tmp, "target", "debug", "goose.exe" if os.name == "nt" else "goose")
            built.parent.mkdir(parents=True)
            built.write_text("", encoding="utf-8")
            self.assertEqual(_goose_binary(), built)


class RemoteTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        binary = _goose_binary()
        if binary is None:
            raise unittest.SkipTest("build the goose CLI or set GOOSE_BIN for remote integration tests")
        cls.endpoint, stop = _start_coordinator(binary, "sdk-test-fixture")
        cls.addClassCleanup(stop)

    def connect(self, **kwargs):
        return goose.connect(self.endpoint, token="sdk-test-fixture", timeout=5, **kwargs)

    def test_remote_parameters_workspace_progress_and_types(self):
        with patch("pygoose._ffi.library", side_effect=AssertionError("unexpected native load")):
            with self.connect(workspace="[defaults]\ncatalog='sample.tpch'") as db:
                self.assertEqual(db.sql("SELECT COUNT(*) FROM region").fetchall(), [(5,)])
                job = db.submit("SELECT $n AS n, CAST('123456789012345.67' AS DECIMAL(20,2)) AS d, "
                                "CAST(NULL AS VARCHAR) AS s, TIMESTAMP '2020-01-02 03:04:05' AS t",
                                params={"n": 9007199254740993}, stage_execution_mode="batch")
                self.assertEqual(job.wait(5).state, "SUCCEEDED")
                self.assertIsInstance(job.progress(), dict)
                self.assertEqual(job.stage_execution_mode, "batch")
                self.assertEqual(job.routing_mode, "LocalScaleUp")
                self.assertEqual(job.routing_reason, "below_threshold")
                self.assertEqual((job.needed_workers, job.pool_wait_ms), (0, 0))
                self.assertIn("LocalScaleUp", job._repr_html_())
                self.assertGreaterEqual(job.wall_ms, 0)
                self.assertGreaterEqual(job.queue_ms, 0)
                self.assertGreaterEqual(job.elapsed_ms, job.queue_ms)
                self.assertGreaterEqual(job.bytes_scanned, 0)
                self.assertIsInstance(job.profile, dict)
                self.assertIn("SUCCEEDED", job._repr_html_())
                self.assertEqual(job.result().fetchall(), [(9007199254740993, Decimal("123456789012345.67"),
                                                            None, datetime(2020, 1, 2, 3, 4, 5, tzinfo=timezone.utc))])
            with goose.connect(self.endpoint, token="different-test-fixture") as db:
                with self.assertRaisesRegex(goose.GooseError, "401.*Bearer authorization required"):
                    db.submit("SELECT 1")

    def test_uploads(self):
        try:
            import pyarrow as pa
        except ImportError:
            self.skipTest("requires pyarrow")

        table = pa.table({"id": [1, 2, 3]})
        workspace = "[catalogs.lake]\ntype='iceberg'\nuri='./lake'\nread_only=false"
        endpoint, stop = _start_coordinator(_goose_binary(), "sdk-test-fixture", workspace=workspace)
        self.addCleanup(stop)
        with goose.connect(endpoint, token="sdk-test-fixture") as db, tempfile.TemporaryDirectory() as tmp:
            db.register("df", table)
            db.sql("CREATE TABLE lake.ns.saved AS SELECT * FROM df").fetchall()
            path = Path(tmp, "lookup.csv")
            path.write_text("id\n2\n3\n")
            db.register("lookup", path)
            self.assertEqual(db.sql("SELECT count(*) FROM lake.ns.saved JOIN lookup USING (id)").fetchall(), [(2,)])
            db.register("df", table.to_reader(max_chunksize=1))
            self.assertEqual(db.submit("SELECT sum(id) FROM df").result().fetchall(), [(6,)])
            db.register("df", table.to_batches()[0])
            self.assertEqual(db.sql("SELECT id FROM df ORDER BY id").fetchall(), [(1,), (2,), (3,)])
            db.unregister("df")
            with self.assertRaises(goose.GooseError):
                db.sql("SELECT * FROM df").fetchall()

    def test_upload_frames(self):
        try:
            import pandas as pd
            import polars as pl
            import pyarrow  # noqa: F401 -- availability probe
        except ImportError:
            self.skipTest("requires pandas, polars and pyarrow")
        with self.connect() as db:
            for frame in (pd.DataFrame, pl.DataFrame):
                db.register("df", frame({"id": [1, 2], "label": ["one", "two"]}))
                self.assertEqual(db.sql("SELECT label FROM df WHERE id = 2").fetchall(), [("two",)])

    def test_remote_nullable_pandas_integers(self):
        try:
            import pandas as pd
            import pyarrow  # noqa: F401 -- availability probe
        except ImportError:
            self.skipTest("pandas and PyArrow are optional")
        with self.connect() as db:
            ids = db.sql("SELECT 9007199254740993::BIGINT AS id UNION ALL SELECT NULL").to_pandas()["id"]
            self.assertEqual(ids.dtype, pd.Int64Dtype())
            self.assertEqual(int(ids[0]), 9007199254740993)
            self.assertIs(ids[1], pd.NA)

    def test_failed_job_diagnostics(self):
        with self.connect() as db:
            job = db.submit("SELECT 1/0")
            for call in (job.wait, job.result):
                with self.assertRaises(goose.GooseError) as error:
                    call()
                self.assertEqual(error.exception.error_code, "division_by_zero")
                self.assertEqual(error.exception.job_id, job.job_id)

    def test_float_bindings_match_embedded(self):
        with self.connect() as remote, goose.connect() as local:
            for db in (local, remote):
                for value in (1.5, -0.0, 1.2345678901234567, 1e-100):
                    result = db.sql("SELECT $v", {"v": value})
                    self.assertEqual(result.schema[0].format, "g")
                    actual, = result.fetchone()
                    self.assertEqual(actual, value)
                    self.assertEqual(math.copysign(1, actual), math.copysign(1, value))

    def test_remote_typed_bindings_and_workspace_edits(self):
        with self.connect(workspace='[catalogs.data]\ntype="sample"\ndataset="market"\n[defaults]\ncatalog="data"') as db:
            db.apply_workspace("[defaults]\ncatalog='sample.tpch'")
            self.assertEqual(db.sql("SELECT COUNT(*) FROM region").fetchone(), (5,))
            for value in [float("nan"), float("inf"), float("-inf")]:
                with self.assertRaisesRegex(ValueError, "Non-finite numeric parameter"):
                    db.sql("SELECT $1", [value])
            self.assertEqual(db.sql("SELECT $1, $2, $3", (b"\x00\xff", Decimal("2.30"), ["a", None])).fetchone(),
                             (b"\x00\xff", Decimal("2.30"), ["a", None]))
            self.assertFalse(hasattr(db, "execute"))
            with self.connect(read_only=True) as ro:
                self.assertTrue(ro.read_only)
                self.assertEqual(ro.sql("SELECT 1").fetchone(), (1,))
                with self.assertRaisesRegex(goose.GooseError, "403.*read-only"):
                    ro.submit("CREATE TABLE blocked AS SELECT 1 AS x")

    def test_remote_result_preview_and_display(self):
        query = "SELECT i AS n FROM generate_series(1, 3) s(i) ORDER BY i"
        with self.connect() as db:
            result = db.sql(query)
            self.assertEqual(repr(result), "<QueryResult columns=[n: int64] unconsumed>")
            self.assertEqual(result.columns, ("n",))
            self.assertEqual(list(result), [(1,), (2,), (3,)])
            self.assertTrue(repr(result).endswith(" consumed>"))
            result = db.sql(query)
            repr(result)
            self.assertEqual(result.fetchall(), [(1,), (2,), (3,)])
            out = io.StringIO()
            db.sql(query).show(max_rows=1, file=out)
            self.assertIn("| 1 |", out.getvalue())
            self.assertIn("showing first 1 rows", out.getvalue())
            self.assertIn("| 3 |", db.sql(query).format_table())

    def test_empty_and_consumer_ownership(self):
        try:
            import pyarrow as pa
            import polars as pl
        except ImportError:
            self.skipTest("optional Arrow consumers unavailable")
        with self.connect() as db:
            result = db.sql("SELECT 'hello' AS s WHERE false")
            self.assertIn("s: utf8", repr(result))
            self.assertEqual(pa.RecordBatchReader.from_stream(result).read_all().to_pydict(), {"s": []})
            result = db.sql("SELECT i AS n FROM generate_series(1, 3) s(i) ORDER BY i")
            self.assertIn("unconsumed", repr(result))
            self.assertEqual(pa.RecordBatchReader.from_stream(result).read_all().to_pydict(), {"n": [1, 2, 3]})
            self.assertTrue(repr(result).endswith(" consumed>"))
            result = db.sql("SELECT CAST(NULL AS BIGINT) AS n, '你好' AS s")
            self.assertIn("s: utf8", repr(result))
            frame = pl.from_arrow(result)
            if isinstance(frame, pl.Series):
                frame = frame.struct.unnest()
            self.assertEqual(frame.to_dict(as_series=False), {"n": [None], "s": ["你好"]})

    def test_cancel_and_interrupt_issue_delete(self):
        with self.connect() as db:
            sql = "SELECT SUM(a.l_orderkey + b.l_orderkey) FROM sample.tpch.lineitem a CROSS JOIN sample.tpch.lineitem b"
            job = db.submit(sql)
            job.cancel()
            self.assertEqual(job.wait(5).state, "CANCELLED")
            job = db.submit(sql)
            request = job._request
            def interrupted(method, *args, **kwargs):
                if method == "GET":
                    raise KeyboardInterrupt
                return request(method, *args, **kwargs)
            with patch.object(job, "_request", interrupted), self.assertRaises(KeyboardInterrupt):
                job.wait()
            self.assertEqual(job.wait(5).state, "CANCELLED")

    def test_local_job_cancellation_is_scoped_to_its_submission(self):
        with goose.connect() as db:
            import threading
            entered, resume = threading.Event(), threading.Event()
            execute = db._query
            def delayed(*args, **kwargs):
                entered.set()
                if not resume.wait(3):
                    raise RuntimeError("Timed out waiting for test submission")
                return execute(*args, **kwargs)
            with patch.object(db, "_query", delayed):
                job = db.submit("SELECT 1")
                try:
                    self.assertTrue(entered.wait(3))
                    with self.assertRaisesRegex(goose.GooseError, "active"):
                        db.submit("SELECT 2")
                    job.cancel()
                finally:
                    resume.set()
                self.assertEqual(job.wait(3).state, "CANCELLED")
            next_job = db.submit("SELECT 3")
            job.cancel()
            self.assertEqual(next_job.result().fetchall(), [(3,)])

    def test_local_job_arrow_and_truncated_ipc(self):
        with goose.connect() as db:
            self.assertEqual(db.submit("SELECT 17").wait(5).result().fetchall(), [(17,)])
        for empty_or_truncated in (
            b"\xff" * 4,
            b"\x00" * 4,
            b"\xff\xff\xff\xff\x00\x00\x00\x00",
        ):
            with self.assertRaises(goose.GooseError):
                Reader(io.BytesIO(empty_or_truncated), lambda: None)


class PlacementTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.binary = _goose_binary()
        if cls.binary is None:
            raise unittest.SkipTest("build the goose CLI or set GOOSE_BIN for placement integration tests")
        cls.token = "placement-test-fixture"
        cls.endpoint, stop = _start_coordinator(cls.binary, cls.token, workspace='[catalogs.prod]\ntype="sample"\ndataset="tpch"')
        cls.addClassCleanup(stop)

    def connect(self):
        remote = goose.connect(self.endpoint, token=self.token)
        self.addCleanup(remote.close)
        return goose.connect(
            workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{self.endpoint}"',
            compute={self.endpoint: remote},
        )

    def test_on_demand_coordinator_lifecycle_with_read_only_identity(self):
        config = """
            [[auth.tokens]]
            subject = "reader"
            tenant = "team"
            token = "reader-first"
            scopes = ["query:read"]
            [[auth.tokens]]
            subject = "reader"
            tenant = "team"
            token = "reader-rotated"
            scopes = ["query:read"]
            [[auth.tokens]]
            subject = "colleague"
            tenant = "team"
            token = "other-reader"
            scopes = ["query:read"]
        """
        token = "reader-first"
        events = []

        @contextmanager
        def start():
            endpoint, stop = _start_coordinator(self.binary, config=config, workspace='[catalogs.prod]\ntype="sample"\ndataset="tpch"')
            events.append("start")
            try:
                with goose.connect(endpoint, token=lambda: token) as remote:
                    yield remote
            finally:
                stop()
                events.append("stop")

        query = "SELECT count(*) FROM prod.region"
        pool_url = "https://lake.example.com"
        workspace = f'[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"'
        with OnDemandCompute(start) as pool:
            with goose.connect(workspace=workspace, compute={pool_url: pool}) as db:
                self.assertEqual(db.sql("SELECT 1").fetchone(), (1,))
                self.assertEqual(json.loads(db.sql("EXPLAIN PLACEMENT " + query).fetchone()[0])["endpoint"], pool_url)
                with self.assertRaisesRegex(goose.GooseError, "No running coordinator"):
                    db.resume(pool_url, "job_1", coordinator_id="expired")
                with self.assertRaisesRegex(goose.GooseError, "read-only"):
                    db.submit("DROP TABLE prod.region")
                with self.assertRaisesRegex(ValueError, "positional parameter count"):
                    db.sql("SELECT $1 FROM prod.region", [])
                with self.assertRaisesRegex(ValueError, "Non-finite"):
                    db.submit("SELECT $v FROM prod.region", {"v": float("nan")})
                self.assertEqual(events, [])
                self.assertEqual(db.sql(query).fetchone(), (5,))
                job = db.submit(query)
                reference = job.reference
            self.assertEqual(events, ["start"])
            token = "reader-rotated"
            self.assertEqual(job.wait(5).result().fetchall(), [(5,)])
            with goose.connect(workspace=workspace, compute={pool_url: pool}) as db:
                self.assertEqual(db.resume(pool_url, **reference).preview().fetchall(), [(5,)])
                with self.assertRaisesRegex(goose.GooseError, "403"):
                    pool.acquire()._cluster_snapshot()
                token = "other-reader"
                with self.assertRaisesRegex(goose.GooseError, "404"):
                    db.resume(pool_url, **reference)
                token = "expired-token"
                with self.assertRaisesRegex(goose.GooseError, "401"):
                    db.submit(query)
                self.assertEqual(db.sql("SELECT 2").fetchone(), (2,))
        self.assertEqual(events, ["start", "stop"])

    def test_alternating_queries_and_resuming_without_resubmission(self):
        with self.connect() as db:
            db.sql("CREATE TEMP TABLE picks AS SELECT 42 AS k")
            self.assertEqual(db.sql("SELECT count(*) FROM prod.region").fetchall(), [(5,)])
            self.assertEqual(db.sql("SELECT * FROM picks").fetchall(), [(42,)])
            self.assertEqual(db.sql("SELECT $1 AS amount FROM prod.region LIMIT 1",
                                    [Decimal("2.30")]).fetchone(), (Decimal("2.30"),))
            with self.assertRaisesRegex(goose.GooseError, "mixes local"):
                db.sql("SELECT * FROM prod.region, picks")
            with db.session() as child:
                child.apply_workspace(
                    f'[defaults]\ncatalog="prod"\n[catalogs.prod]\ntype="remote"\nendpoint="{self.endpoint}"'
                )
                job = child.submit("SELECT r_regionkey AS k FROM region WHERE r_regionkey < $1 ORDER BY k", [4])
                reference = json.loads(json.dumps(job.reference))
            self.assertEqual(set(reference), {"job_id", "coordinator_id"})
        with self.connect() as db:
            job = db.resume(self.endpoint, **reference)
            self.assertEqual(job.preview(2, offset=1).fetchall(), [(1,), (2,)])
            db.register("page", job.preview(2, offset=1))
            self.assertEqual(db.sql("SELECT sum(k) FROM page").fetchall(), [(3,)])
            self.assertEqual(job.sql("SELECT count(*) FROM picked", alias="picked").fetchone(), (4,))
            self.assertEqual(job.result().fetchall(), [(0,), (1,), (2,), (3,)])
            with self.assertRaisesRegex(goose.GooseError, "coordinator|Coordinator"):
                db.resume(self.endpoint, reference["job_id"], coordinator_id="another-coordinator")
            self.assertEqual(db.submit("SELECT 123").result().fetchall(), [(123,)])

    def test_cli_script_detach_and_trust_boundary(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            (root / "token").write_text(self.token)
            (root / "Goosefile").write_text(
                f'[auth.sg]\ntype="bearer"\ntoken.file="token"\n'
                f'[catalogs.prod]\ntype="remote"\nendpoint="{self.endpoint}"\nauth="sg"\n'
            )
            env = {k: v for k, v in os.environ.items() if not k.startswith("GOOSE_")}

            def cli(*args):
                return subprocess.run([self.binary, "--no-config", *args],
                                      env=env, cwd=root, text=True, capture_output=True, timeout=20)

            query = "SELECT COUNT(*) AS n FROM prod.region"
            result = cli("sql", "-w", "Goosefile", "--format", "csv", "-c", f"SELECT 21 AS a; {query}; SELECT 22 AS b")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.split(), ["a", "21", "n", "5", "b", "22"])
            refused = cli("sql", "-c", query)
            self.assertNotEqual(refused.returncode, 0)
            self.assertIn("-w", refused.stderr)
            detached = cli("sql", "-w", "Goosefile", "--detach", "-c", query)
            self.assertEqual(detached.returncode, 0, detached.stderr)
            result = cli("job", "--connect", self.endpoint, "--token", self.token, "result", detached.stdout.strip(), "--format", "csv")
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.split(), ["n", "5"])
