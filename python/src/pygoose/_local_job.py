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

"""Execute an embedded job on a thread, retaining native batches for Arrow consumers."""
import ctypes as C
import struct
import threading
import traceback
import uuid
from collections import deque

from ._ffi import ArrowArray, GooseError, JobProgress
from ._ipc import Reader, _copy_out
from ._job import Job
from ._stream import _stream_error


class BufferedReader(Reader):
    def __init__(self, schema):
        self.fields = []
        for field in schema:
            pairs = [(k.encode(), v.encode()) for k, v in field.metadata.items()]
            meta = struct.pack("<i", len(pairs)) + b"".join(
                struct.pack("<i", len(v)) + v for pair in pairs for v in pair)
            self.fields.append((field.name.encode(), field.format, 2 if field.nullable else 0, meta))
        self.batches = deque()
        self.interrupt = lambda: None
        self.message = C.create_string_buffer(b"Embedded job result failed")

    def next_batch(self, out):
        if self.batches:
            _copy_out(out, self.batches.popleft())

    def close(self):
        while self.batches:
            batch = self.batches.popleft()
            batch.release(C.byref(batch))

    def __del__(self):
        self.close()


class LocalJob(Job):
    def __init__(self, session):
        self.job_id = str(uuid.uuid4())
        self._session = session
        self._done, self._cancelled = threading.Event(), threading.Event()
        self._lock = threading.Lock()
        self._state, self._reader, self._error = "QUEUED", None, None
        self._snapshot = {}

    def _start(self, sql, params, scope):
        threading.Thread(target=self._run, args=(sql, params, scope), daemon=True).start()

    def _cancel_epoch(self):
        from . import Session

        if not isinstance(self._session, Session):
            return None
        data = JobProgress()
        data.progress.struct_size = C.sizeof(JobProgress)
        with self._session._borrow() as handle:
            self._session._check(
                self._session._lib.goose_session_job_progress(handle, C.byref(data)), handle)
        if data.abi_version != 1 or data.progress.struct_size != C.sizeof(data):
            raise GooseError("Native library does not support cancellable job submission")
        return data.cancel_epoch

    def _run(self, sql, params, scope):
        stream = reader = None
        try:
            with self._lock:
                if self._cancelled.is_set():
                    self._state = "CANCELLED"
                    return
                self._epoch = self._cancel_epoch()
                self._state = "RUNNING"
            if self._cancelled.is_set():
                raise GooseError("Query cancelled")
            # An empty scope is still the submitter's resolved scope; falling back
            # would search this worker thread's stack for tables instead.
            result = (self._session._query(sql, params, scope=scope) if scope is not None
                      else self._session._query(sql, params))
            reader = BufferedReader(result.schema)
            stream, result._stream = result._stream, None
            while not self._cancelled.is_set():
                batch = ArrowArray()
                if stream.get_next(C.byref(stream), C.byref(batch)):
                    raise _stream_error(stream, "Embedded job failed")
                if not batch.release:
                    break
                reader.batches.append(batch)
            self._snapshot = self._session.progress()
            with self._lock:
                if self._cancelled.is_set():
                    self._state = "CANCELLED"
                else:
                    self._reader, self._state = reader, "SUCCEEDED"
                    reader = None
        except BaseException as exc:
            # The stored error outlives this thread. Its traceback keeps every
            # frame's locals alive, so drop what the callee frames hold here and
            # this frame's native batches in `finally` below.
            traceback.clear_frames(exc.__traceback__)
            with self._lock:
                self._state = "CANCELLED" if self._cancelled.is_set() else "FAILED"
                if isinstance(exc, GooseError):
                    exc.job_id = self.job_id
                self._error = exc
        finally:
            if reader is not None:
                reader.close()
            if stream is not None and stream.release:
                stream.release(C.byref(stream))
            # This frame stays reachable from a stored traceback.
            stream = reader = result = batch = None
            with self._session._job_gate:
                self._session._active_job = None
            self._done.set()

    @property
    def state(self):
        return self._state

    def cancel(self):
        with self._lock:
            if self._state in ("QUEUED", "RUNNING"):
                self._cancelled.set()
                self._session._cancel_query()

    def progress(self):
        return dict(self._snapshot) if self._done.is_set() else self._session.progress()

    def wait(self, timeout=None):
        try:
            if not self._done.wait(timeout):
                raise TimeoutError("Timed out waiting for the job")
        except KeyboardInterrupt:
            self.cancel()
            raise
        with self._lock:
            if self._state == "FAILED":
                raise self._error or GooseError("Embedded job failed", job_id=self.job_id)
        return self

    def result(self):
        self.wait()
        with self._lock:
            if self._error:
                raise self._error
            if self._state != "SUCCEEDED":
                raise GooseError(self._state, job_id=self.job_id)
            if self._reader is None:
                raise GooseError("Embedded job result was already consumed", job_id=self.job_id)
            reader, self._reader = self._reader, None
            return reader.result()
