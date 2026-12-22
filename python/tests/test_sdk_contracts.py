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

"""Unified Session, Job, GooseError, timeout, progress, and deprecation contracts."""

import os
import sys
import unittest
import warnings
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[2]
if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(ROOT / "python" / "src"))

import pygoose as goose
from pygoose._job import Job
from pygoose._local_job import LocalJob
from pygoose._remote import RemoteJob, RemoteSession, _HttpError
from pygoose.compute import FlockSession


class UnifiedContractsTest(unittest.TestCase):
    def test_session_and_job_hierarchy(self):
        self.assertTrue(issubclass(RemoteSession, goose.Session))
        self.assertTrue(issubclass(FlockSession, goose.Session))
        self.assertTrue(issubclass(LocalJob, Job))
        self.assertTrue(issubclass(RemoteJob, Job))

        remote = goose.connect("http://127.0.0.1:8080")
        self.addCleanup(remote.close)
        self.assertIsInstance(remote, goose.Session)
        self.assertIsInstance(remote, RemoteSession)

        flock_session = goose.connect("flock://demo", compute={"demo": remote})
        self.addCleanup(flock_session.close)
        self.assertIsInstance(flock_session, goose.Session)
        self.assertIsInstance(flock_session, FlockSession)
        self.assertIsNone(flock_session.tenant_id)
        with self.assertRaises(goose.NotSupportedError):
            flock_session.apply_workspace({})
        with self.assertRaises(goose.NotSupportedError):
            flock_session.register("t", object())
        with self.assertRaises(goose.NotSupportedError):
            flock_session.import_arrow_stream("t", object())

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
        with goose.connect() as db:
            sess = db._default
            orig = sess._lib.goose_session_progress

            def fake_progress(handle, out_ptr):
                status = orig(handle, out_ptr)
                out_ptr._obj.remaining_table_bytes = (1 << 64) - 1
                return status

            with patch.object(sess._lib, "goose_session_progress", side_effect=fake_progress):
                self.assertIsNone(db.progress()["remaining_table_bytes"])

    def test_embedded_progress_timeout_wait_and_deprecation(self):
        if goose._ffi.find_library_path() is None:
            self.skipTest("Native library not built")
        with goose.connect() as db:
            self.assertIsInstance(db._default, goose.Session)
            progress = db.progress()
            self.assertNotEqual(progress["remaining_table_bytes"], (1 << 64) - 1)

            # Valid positive timeout succeeds on fast query.
            self.assertEqual(db.sql("SELECT 42 AS n", timeout=5.0).fetchone(), (42,))
            for bad in (0, -0.5, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    db.sql("SELECT 1", timeout=bad)
            with self.assertRaises(TypeError):
                db.sql("SELECT 1", timeout=True)

            # LocalJob.wait() raises GooseError on failure (parity with RemoteJob.wait()).
            failed_job = db.submit("SELECT * FROM definitely_missing_table")
            with self.assertRaises(goose.GooseError) as err_ctx:
                failed_job.wait(5)
            self.assertEqual(failed_job.state, "FAILED")
            self.assertEqual(err_ctx.exception.job_id, failed_job.job_id)
            self.assertIsNotNone(err_ctx.exception.code)

            # import_arrow_stream emits DeprecationWarning and delegates to register().
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always", DeprecationWarning)
                db.import_arrow_stream("dep_tbl", goose.sql("SELECT 7 AS v"))
            self.assertTrue(any(issubclass(w.category, DeprecationWarning) for w in caught))
            self.assertEqual(db.sql("SELECT v FROM dep_tbl").fetchone(), (7,))


if __name__ == "__main__":
    unittest.main()
