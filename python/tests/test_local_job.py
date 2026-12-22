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

"""Embedded job lifecycle tests that drive a synthetic Arrow stream, without the native library."""
import ctypes as C
import gc
import os
import sys
import threading
import unittest
from pathlib import Path

if os.environ.get("GOOSE_TEST_INSTALLED") != "1":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from pygoose import GooseError
from pygoose._ffi import ArrayPointer, ArrowArray, ArrowArrayStream, StreamPointer
from pygoose._local_job import BufferedReader, LocalJob


_ARRAY = dict(ArrowArray._fields_)
_STREAM = dict(ArrowArrayStream._fields_)


class _Stream:
    """An Arrow C stream that yields `batches` arrays and then fails or ends."""

    def __init__(self, batches, fail):
        self.remaining, self.fail = batches, fail
        self.live_batches = 0
        self.released = False
        self._release_batch = _ARRAY["release"](self._on_release_batch)
        self._get_next = _STREAM["get_next"](self._on_get_next)
        self._release = _STREAM["release"](self._on_release)
        # No get_last_error: a Python callback returning char* would leak its result.
        self.struct = ArrowArrayStream(get_next=self._get_next, release=self._release)

    def _on_get_next(self, _stream: StreamPointer, out: ArrayPointer) -> int:
        if self.remaining:
            self.remaining -= 1
            self.live_batches += 1
            out.contents.length = 1
            out.contents.release = self._release_batch
            return 0
        if self.fail:
            return 5
        out.contents.release = _ARRAY["release"]()
        return 0

    def _on_release_batch(self, array: ArrayPointer) -> None:
        self.live_batches -= 1
        array.contents.release = _ARRAY["release"]()

    def _on_release(self, stream: StreamPointer) -> None:
        self.released = True
        stream.contents.release = _STREAM["release"]()


class _Result:
    def __init__(self, stream):
        self.schema = ()
        self._stream = stream


class _Session:
    def __init__(self, stream):
        self.stream = stream
        self.calls = []
        self._job_gate = threading.Lock()
        self._active_job = None

    def _query(self, sql, params=None, **kwargs):
        self.calls.append(kwargs)
        return _Result(self.stream.struct)

    def progress(self):
        return {"phase": "idle"}

    def _cancel_query(self):
        pass


def _run(stream, *, wait=True):
    session = _Session(stream)
    job = LocalJob(session)
    session._active_job = job
    job._start("SELECT 1", None, {})
    if wait:
        job.wait(5)
    else:
        job._done.wait(5)
    return session, job


class LocalJobTest(unittest.TestCase):
    def test_empty_scope_is_forwarded_instead_of_rediscovered(self):
        bound = {"t": object()}
        for scope, expected in (({}, {"scope": {}}), (None, {}), (bound, {"scope": bound})):
            with self.subTest(scope=scope):
                session = _Session(_Stream(batches=0, fail=False))
                job = LocalJob(session)
                job._run("SELECT 1", None, scope)
                self.assertEqual(job.state, "SUCCEEDED")
                self.assertEqual(session.calls, [expected])

    def test_mid_stream_failure_releases_native_batches(self):
        stream = _Stream(batches=3, fail=True)
        session, job = _run(stream, wait=False)
        self.assertEqual(job.state, "FAILED")
        self.assertIsNone(session._active_job)
        self.assertTrue(stream.released)
        # The stored error must not keep the received batches alive until the job is dropped.
        self.assertEqual(stream.live_batches, 0)
        tb = job._error.__traceback__
        self.assertIsNotNone(tb)
        while tb is not None:
            for name, value in tb.tb_frame.f_locals.items():
                self.assertNotIsInstance(value, (BufferedReader, ArrowArray, ArrowArrayStream, _Result), name)
            tb = tb.tb_next
        with self.assertRaisesRegex(GooseError, "Embedded job failed"):
            job.wait(5)
        with self.assertRaisesRegex(GooseError, "Embedded job failed"):
            job.result()

    def test_successful_stream_hands_batches_to_the_result(self):
        stream = _Stream(batches=2, fail=False)
        _, job = _run(stream)
        self.assertEqual(job.state, "SUCCEEDED")
        self.assertTrue(stream.released)
        self.assertEqual(stream.live_batches, 2)
        reader, job._reader = job._reader, None
        self.assertEqual(len(reader.batches), 2)
        reader.close()
        del reader
        gc.collect()
        self.assertEqual(stream.live_batches, 0)


if __name__ == "__main__":
    unittest.main()
