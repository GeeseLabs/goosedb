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

"""Unified Session, Job, DB-API, workspace, GooseError, timeout, and progress contracts."""

import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(ROOT / "python" / "src"))

import pygoose as goose
from pygoose import Job, dbapi
from pygoose._local_job import LocalJob
from pygoose._remote import RemoteJob, RemoteSession, _HttpError
from pygoose.compute import FlockSession


class UnifiedContractsTest(unittest.TestCase):
    def test_dbapi_surface_isolated_from_top_level(self):
        pep249_exceptions = (
            "Warning",
            "Error",
            "InterfaceError",
            "DatabaseError",
            "DataError",
            "OperationalError",
            "IntegrityError",
            "InternalError",
            "ProgrammingError",
            "NotSupportedError",
        )
        pep249_constants = ("apilevel", "threadsafety", "paramstyle")
        for name in (*pep249_exceptions, *pep249_constants):
            self.assertFalse(hasattr(goose, name), f"top-level pygoose should not expose {name}")
            self.assertTrue(hasattr(dbapi, name), f"pygoose.dbapi must expose {name}")

        self.assertEqual(dbapi.apilevel, "2.0")
        self.assertEqual(dbapi.threadsafety, 1)
        self.assertEqual(dbapi.paramstyle, "numeric_dollar")
        self.assertTrue(issubclass(goose.GooseError, dbapi.DatabaseError))
        self.assertTrue(issubclass(dbapi.DatabaseError, dbapi.Error))
        self.assertTrue(issubclass(dbapi.InterfaceError, dbapi.Error))
        self.assertTrue(issubclass(dbapi.ProgrammingError, dbapi.DatabaseError))
        self.assertTrue(issubclass(dbapi.NotSupportedError, dbapi.DatabaseError))
        self.assertIs(dbapi.GooseError, goose.GooseError)
        self.assertEqual(dir(dbapi), sorted(dbapi.__all__))

        # Catching dbapi.DatabaseError must catch GooseError.
        try:
            raise goose.GooseError("boom", code="invalid_sql")
        except dbapi.DatabaseError as caught:
            self.assertIsInstance(caught, goose.GooseError)
            self.assertEqual(caught.code, "invalid_sql")

    def test_session_and_job_hierarchy(self):
        self.assertTrue(issubclass(RemoteSession, goose.Session))
        self.assertTrue(issubclass(FlockSession, goose.Session))
        self.assertTrue(issubclass(LocalJob, Job))
        self.assertTrue(issubclass(RemoteJob, Job))

        remote = goose.connect("http://127.0.0.1:8080", token="secret-token")
        self.addCleanup(remote.close)
        self.assertIsInstance(remote, goose.Session)
        self.assertIsInstance(remote, RemoteSession)
        self.assertNotIn("secret-token", repr(remote))
        self.assertFalse(hasattr(remote, "import_arrow_stream"))
        forked_remote = remote.fork(read_only=True)
        self.assertIsInstance(forked_remote, goose.Session)
        self.assertTrue(forked_remote.read_only)
        forked_remote.close()

        flock_session = goose.connect("flock://demo", compute={"demo": remote})
        self.addCleanup(flock_session.close)
        self.assertIsInstance(flock_session, goose.Session)
        self.assertIsInstance(flock_session, FlockSession)
        self.assertIn("FlockSession", repr(flock_session))
        self.assertIsNone(flock_session.tenant_id)
        self.assertFalse(hasattr(flock_session, "import_arrow_stream"))
        forked_flock = flock_session.fork(read_only=True)
        self.assertIsInstance(forked_flock, goose.Session)
        self.assertTrue(forked_flock.read_only)
        forked_flock.close()
        with self.assertRaises(dbapi.NotSupportedError):
            flock_session.apply_workspace({})
        with self.assertRaises(dbapi.NotSupportedError):
            flock_session.register("t", object())

    def test_workspace_dict_validation_and_remote_handling(self):
        remote = goose.connect(
            "http://127.0.0.1:8080",
            workspace={"defaults": {"catalog": "sample.tpch"}},
        )
        self.addCleanup(remote.close)
        self.assertEqual(remote._workspace, {"defaults": {"catalog": "sample.tpch"}})

        for bad in (
            {"defaults": {"catalog": "a\x00b"}},
            {"a\x00b": {}},
            {"defaults": {"x": float("nan")}},
            {"defaults": {"x": float("inf")}},
            {"dsl": "[defaults]", "base_dir": "/tmp"},
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                goose.connect("http://127.0.0.1:8080", workspace=bad)
        cyclic = {}
        cyclic["self"] = cyclic
        with self.assertRaisesRegex(ValueError, "Circular"):
            goose.connect("http://127.0.0.1:8080", workspace=cyclic)
        for bad_type in (123, ["defaults"], {"defaults": object()}, {1: "a"}, {None: {}}, {True: {}}, {"defaults": {1: "x"}}):
            with self.subTest(bad_type=bad_type), self.assertRaises(TypeError):
                goose.connect("http://127.0.0.1:8080", workspace=bad_type)

    def test_remote_error_envelope_fields_preserved(self):
        http_err = _HttpError(
            400,
            {
                "error": {
                    "code": "invalid_sql",
                    "category": "user",
                    "message": "Column 'foo' not found",
                    "hint": "Did you mean 'bar'?",
                    "suggestions": ["bar", "baz"],
                    "retryable": False,
                    "next_action": "check_schema",
                }
            },
        )
        self.assertIsInstance(http_err, goose.GooseError)
        self.assertIsInstance(http_err, dbapi.DatabaseError)
        self.assertEqual(http_err.code, "invalid_sql")
        self.assertEqual(http_err.category, "user")
        self.assertEqual(http_err.hint, "Did you mean 'bar'?")
        self.assertEqual(http_err.suggestions, ("bar", "baz"))
        self.assertFalse(http_err.retryable)
        self.assertEqual(http_err.next_action, "check_schema")

        remote = goose.connect("http://127.0.0.1:8080")
        self.addCleanup(remote.close)
        job = RemoteJob(
            remote,
            {
                "job_id": "job_9",
                "state": "FAILED",
                "error_code": "invalid_sql",
                "error": "Column 'foo' not found",
                "error_envelope": {
                    "code": "invalid_sql",
                    "category": "user",
                    "message": "Column 'foo' not found",
                    "hint": "Did you mean 'bar'?",
                    "suggestions": ["bar"],
                    "retryable": False,
                    "next_action": "check_schema",
                },
            },
        )
        with self.assertRaises(goose.GooseError) as ctx:
            job.wait()
        self.assertEqual(ctx.exception.job_id, "job_9")
        self.assertEqual(ctx.exception.code, "invalid_sql")
        self.assertEqual(ctx.exception.category, "user")
        self.assertEqual(ctx.exception.hint, "Did you mean 'bar'?")
        self.assertEqual(ctx.exception.suggestions, ("bar",))
        self.assertFalse(ctx.exception.retryable)
        self.assertEqual(ctx.exception.next_action, "check_schema")

    def test_remote_sql_forwards_timeout_and_validates_bounds(self):
        remote = goose.connect("http://127.0.0.1:8080")
        self.addCleanup(remote.close)
        for bad in (0, -1, float("nan"), float("inf"), float(1 << 64) / 1000.0, (1 << 64) // 1000 + 1, 1e308):
            with self.assertRaises(ValueError):
                remote.sql("SELECT 1", timeout=bad)
        for bad_type in (True, "5"):
            with self.assertRaises(TypeError):
                remote.sql("SELECT 1", timeout=bad_type)

        with patch.object(remote, "_submit") as submit:
            submit.return_value.result.return_value = "ok"
            self.assertEqual(remote.sql("SELECT 1", timeout=1.25), "ok")
            self.assertEqual(submit.call_args.kwargs["limits"], {"timeout_ms": 1250})

    def test_progress_maps_u64_max_remaining_table_bytes_to_none(self):
        if goose._ffi.find_library_path() is None:
            self.skipTest("Native library not built")
        with goose.connect() as sess:
            orig = sess._lib.goose_session_progress

            def fake_progress(handle, out_ptr):
                status = orig(handle, out_ptr)
                out_ptr._obj.remaining_table_bytes = (1 << 64) - 1
                return status

            with patch.object(sess._lib, "goose_session_progress", side_effect=fake_progress):
                self.assertIsNone(sess.progress()["remaining_table_bytes"])

    def test_embedded_session_fork_workspace_dict_timeout_and_register(self):
        if goose._ffi.find_library_path() is None:
            self.skipTest("Native library not built")
        # Direct dict workspace on connect() and apply_workspace().
        with goose.connect(workspace={"defaults": {"catalog": "sample.tpch"}}) as sess:
            self.assertIsInstance(sess, goose.Session)
            self.assertFalse(hasattr(sess, "import_arrow_stream"))
            self.assertEqual(sess.sql("SELECT COUNT(*) FROM region").fetchone(), (5,))

            progress = sess.progress()
            self.assertNotEqual(progress["remaining_table_bytes"], (1 << 64) - 1)

            # Valid positive timeout succeeds on fast query.
            self.assertEqual(sess.sql("SELECT 42 AS n", timeout=5.0).fetchone(), (42,))
            for bad in (0, -0.5, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    sess.sql("SELECT 1", timeout=bad)
            with self.assertRaises(TypeError):
                sess.sql("SELECT 1", timeout=True)

            # LocalJob.wait() raises GooseError on failure (parity with RemoteJob.wait()).
            failed_job = sess.submit("SELECT * FROM definitely_missing_table")
            self.assertIsInstance(failed_job, Job)
            with self.assertRaises(dbapi.DatabaseError) as err_ctx:
                failed_job.wait(5)
            self.assertIsInstance(err_ctx.exception, goose.GooseError)
            self.assertEqual(failed_job.state, "FAILED")
            self.assertEqual(err_ctx.exception.job_id, failed_job.job_id)
            self.assertIsNotNone(err_ctx.exception.code)

            # register() replaces removed import_arrow_stream().
            sess.register("reg_tbl", goose.sql("SELECT 7 AS v"))
            self.assertEqual(sess.sql("SELECT v FROM reg_tbl").fetchone(), (7,))

            # fork() and session() create isolated child sessions sharing the database.
            with sess.fork(read_only=True) as child:
                self.assertIsInstance(child, goose.Session)
                self.assertTrue(child.read_only)
                child.apply_workspace({"defaults": {"catalog": "sample.tpch"}})
                self.assertEqual(child.sql("SELECT COUNT(*) FROM nation").fetchone(), (25,))
                with self.assertRaises(goose.GooseError):
                    child.sql("CREATE TEMP TABLE blocked AS SELECT 1")

        # dbapi.connect() opens the same Session interface with PEP 249 cursor.
        with dbapi.connect() as conn, conn.cursor() as cur:
            self.assertIsInstance(conn, goose.Session)
            cur.execute("SELECT $1 + 1", [41])
            self.assertEqual(cur.fetchone(), (42,))

    def test_dbapi_cursor_parameter_exceptions_and_session_sql_contracts(self):
        from decimal import Decimal

        programming_cases = (
            ("qmark_positional", "SELECT ?", [1], ValueError),
            ("qmark_empty_seq", "SELECT ?", [], ValueError),
            ("qmark_mapping", "SELECT ?", {"x": 1}, ValueError),
            ("qmark_mixed_with_dollar", "SELECT ? + $1", [1], ValueError),
            ("named_colon", "SELECT :x", {"x": 1}, ValueError),
            ("numeric_colon", "SELECT :1", [1], ValueError),
            ("count_too_few", "SELECT $1 + $2", [1], ValueError),
            ("count_too_many", "SELECT $1", [1, 2], ValueError),
            ("count_zero_given", "SELECT $1", [], ValueError),
            ("positional_for_named", "SELECT $x", [1], ValueError),
            ("missing_named_param", "SELECT $wanted", {"other": 1}, ValueError),
            ("missing_named_param_second", "SELECT $a + $wanted", {"a": 1}, ValueError),
            ("str_container", "SELECT $1", "not_a_seq", TypeError),
            ("bytes_container", "SELECT $1", b"1", TypeError),
            ("int_container", "SELECT $1", 123, TypeError),
            ("set_container", "SELECT $1", {1}, TypeError),
            ("empty_param_name", "SELECT 1", {"": 1}, ValueError),
            ("invalid_param_name", "SELECT 1", {"bad-name": 1}, ValueError),
            ("non_str_param_name", "SELECT 1", {1: 1}, ValueError),
            ("unsupported_value_type", "SELECT $1", [object()], TypeError),
            ("unsupported_nested_json_type", "SELECT $1", [[object()]], TypeError),
        )
        data_cases = (
            ("int_above_u64_max", "SELECT $1", [1 << 64], OverflowError),
            ("int_100_bit", "SELECT $1", [1 << 100], OverflowError),
            ("int_below_i64_min", "SELECT $1", [-(1 << 63) - 1], OverflowError),
            ("float_nan", "SELECT $1", [float("nan")], ValueError),
            ("float_pos_inf", "SELECT $1", [float("inf")], ValueError),
            ("float_neg_inf", "SELECT $1", [float("-inf")], ValueError),
            ("decimal_nan", "SELECT $1", [Decimal("NaN")], ValueError),
            ("decimal_snan", "SELECT $1", [Decimal("sNaN")], ValueError),
            ("decimal_inf", "SELECT $1", [Decimal("Infinity")], ValueError),
            ("decimal_neg_inf", "SELECT $1", [Decimal("-Infinity")], ValueError),
            ("decimal_39_int_digits", "SELECT $1", [Decimal("9" * 39)], OverflowError),
            ("decimal_39_frac_digits", "SELECT $1", [Decimal("0." + "0" * 38 + "1")], OverflowError),
            ("nested_json_nan", "SELECT $1", [[float("nan")]], ValueError),
            ("lone_surrogate_str", "SELECT $1", ["\ud800"], ValueError),
        )

        sessions = []
        token_calls = 0

        def fail_if_called():
            nonlocal token_calls
            token_calls += 1
            raise RuntimeError("secret-provider-failure")

        remote = dbapi.connect("http://127.0.0.1:9", token=fail_if_called)
        self.addCleanup(remote.close)
        sessions.append(("remote", remote))
        flock_sess = dbapi.connect("flock://analytics", compute={"analytics": remote})
        self.addCleanup(flock_sess.close)
        sessions.append(("flock", flock_sess))
        if goose._ffi.find_library_path() is not None:
            local = dbapi.connect()
            self.addCleanup(local.close)
            sessions.append(("embedded", local))

        for mode, conn in sessions:
            cur = conn.cursor()
            self.addCleanup(cur.close)
            for label, sql, params, raw_exc in programming_cases:
                with self.subTest(mode=mode, api="sql", case=label):
                    with self.assertRaises(raw_exc) as raw_ctx:
                        conn.sql(sql, params)
                    self.assertNotIsInstance(raw_ctx.exception, dbapi.Error)
                with self.subTest(mode=mode, api="execute", case=label):
                    with self.assertRaises(dbapi.ProgrammingError) as exec_ctx:
                        cur.execute(sql, params)
                    self.assertIsInstance(exec_ctx.exception, dbapi.DatabaseError)
                    self.assertIsInstance(exec_ctx.exception, dbapi.Error)
                    self.assertIsInstance(exec_ctx.exception.__cause__, raw_exc)
                with self.subTest(mode=mode, api="executemany", case=label):
                    with self.assertRaises(dbapi.ProgrammingError) as many_ctx:
                        cur.executemany(sql, [params])
                    self.assertIsInstance(many_ctx.exception, dbapi.DatabaseError)
                    self.assertIsInstance(many_ctx.exception.__cause__, raw_exc)

            for label, sql, params, raw_exc in data_cases:
                if mode != "embedded" and label == "lone_surrogate_str":
                    pass
                else:
                    with self.subTest(mode=mode, api="sql", case=label):
                        with self.assertRaises(raw_exc) as raw_ctx:
                            conn.sql(sql, params)
                        self.assertNotIsInstance(raw_ctx.exception, dbapi.Error)
                with self.subTest(mode=mode, api="execute", case=label):
                    with self.assertRaises(dbapi.DataError) as exec_ctx:
                        cur.execute(sql, params)
                    self.assertIsInstance(exec_ctx.exception, dbapi.DatabaseError)
                    self.assertIsInstance(exec_ctx.exception, dbapi.Error)
                    self.assertIsInstance(exec_ctx.exception.__cause__, raw_exc)
                with self.subTest(mode=mode, api="executemany", case=label):
                    with self.assertRaises(dbapi.DataError) as many_ctx:
                        cur.executemany(sql, [params])
                    self.assertIsInstance(many_ctx.exception, dbapi.DatabaseError)
                    self.assertIsInstance(many_ctx.exception.__cause__, raw_exc)

            # Invalid operation types, NUL bytes, and bad executemany outer containers.
            for bad_op in (None, 123, "SELECT 1\x00"):
                with self.subTest(mode=mode, bad_op=bad_op):
                    with self.assertRaises(dbapi.ProgrammingError):
                        cur.execute(bad_op)
                    with self.assertRaises(dbapi.ProgrammingError):
                        cur.executemany(bad_op, [])
            for bad_seq in ("not_seq_of_seq", b"bytes", {"x": 1}, 123, None, [None]):
                with self.subTest(mode=mode, bad_seq=bad_seq):
                    with self.assertRaises(dbapi.ProgrammingError):
                        cur.executemany("SELECT $1", bad_seq)
            with self.subTest(mode=mode, case="missing_named_no_params"):
                with self.assertRaises(dbapi.ProgrammingError):
                    cur.execute("SELECT $wanted")
            if mode == "flock":
                with self.assertRaises(dbapi.ProgrammingError):
                    cur.execute("   ")

        # Closed remote sessions reject workspace mutations consistently with register()/fork().
        with goose.connect("http://127.0.0.1:9") as closed_remote:
            closed_remote.mount("demo", "sample", "tpch")
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            closed_remote.apply_workspace({})
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            closed_remote.mount("other", "sample", "tpch")
        with self.assertRaisesRegex(goose.GooseError, "closed"):
            closed_remote.unmount("demo")

        # Client-side parameter errors on remote/Flock cursors fail before invoking token=callable.
        self.assertEqual(token_calls, 0)
        # Valid parameters proceed to transport/auth; token=callable failure stays GooseError (not ProgrammingError/DataError).
        with remote.cursor() as remote_cur:
            with self.assertRaises(goose.GooseError) as tok_ctx:
                remote_cur.execute("SELECT $1", [1])
            self.assertIsInstance(tok_ctx.exception, dbapi.DatabaseError)
            self.assertNotIsInstance(tok_ctx.exception, (dbapi.ProgrammingError, dbapi.DataError))
            self.assertNotIn("secret-provider-failure", str(tok_ctx.exception))
        self.assertEqual(token_calls, 1)

        if goose._ffi.find_library_path() is not None:
            # Quoted/commented/dollar-quoted '?' and ':x', casts, slices, and boundary 64-bit/38-digit values succeed.
            with dbapi.connect() as conn, conn.cursor() as cur:
                cur.execute(
                    "SELECT '?' AS q, ':x' AS c, $$? :y$$ AS dq, /* ? :z */ $1::BIGINT, $2, $3, $4",
                    [-(1 << 63), (1 << 64) - 1, Decimal("9" * 38), -0.0],
                )
                self.assertEqual(
                    cur.fetchone(),
                    ("?", ":x", "? :y", -(1 << 63), (1 << 64) - 1, Decimal("9" * 38), -0.0),
                )
                cur.executemany("SELECT $1 AS n", ([1], [2]))
                self.assertEqual(cur.fetchall(), [])

            # Unrelated ComputeProvider callback exceptions are not misclassified as parameter errors.
            from contextlib import contextmanager
            from pygoose.compute import OnDemandCompute

            @contextmanager
            def broken_factory():
                raise ValueError("custom compute factory failure")
                yield  # pragma: no cover

            pool_url = "https://pool.example.com"
            with OnDemandCompute(broken_factory) as pool, dbapi.connect(
                workspace=f'[catalogs.prod]\ntype="remote"\nendpoint="{pool_url}"',
                compute={pool_url: pool},
            ) as routed, routed.cursor() as routed_cur:
                with self.assertRaises(dbapi.ProgrammingError):
                    routed_cur.execute("SELECT 1; SELECT $1 FROM prod.t", [1])
                with self.assertRaisesRegex(ValueError, "custom compute factory failure") as cb_ctx:
                    routed_cur.execute("SELECT $1 FROM prod.t", [1])
                self.assertNotIsInstance(cb_ctx.exception, dbapi.Error)

    def test_concurrent_close_waits_for_borrow_before_releasing_database(self):
        if goose._ffi.find_library_path() is None:
            self.skipTest("Native library not built")
        import threading

        sess = goose.connect()
        db = sess._db
        close_order = []
        orig_session_close = sess._close_native
        orig_db_close = db._close_native
        borrow_entered = threading.Event()
        release_borrow = threading.Event()
        first_close_waiting = threading.Event()

        def tracked_session_close(handle):
            close_order.append("session_close")
            return orig_session_close(handle)

        def tracked_db_close(handle):
            close_order.append("db_close")
            return orig_db_close(handle)

        sess._close_native = tracked_session_close
        db._close_native = tracked_db_close
        orig_cancel = sess._cancel_native

        def notify_waiting(handle):
            first_close_waiting.set()
            return orig_cancel(handle)

        sess._cancel_native = notify_waiting

        def hold_borrow():
            with sess._borrow():
                borrow_entered.set()
                self.assertTrue(release_borrow.wait(5))

        borrower = threading.Thread(target=hold_borrow)
        borrower.start()
        try:
            self.assertTrue(borrow_entered.wait(5))
            closer_a = threading.Thread(target=sess.close)
            closer_a.start()
            self.assertTrue(first_close_waiting.wait(5))
            # Concurrent close() must return without prematurely closing the backing _Database.
            sess.close()
            self.assertEqual(close_order, [])
            self.assertIsNotNone(db._handle)
            release_borrow.set()
            closer_a.join(5)
            borrower.join(5)
        finally:
            release_borrow.set()
            borrower.join(5)
        self.assertEqual(close_order, ["session_close", "db_close"])
        self.assertIsNone(db._handle)


if __name__ == "__main__":
    unittest.main()
