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

"""Embedded Goose SQL with Arrow C Stream interoperability."""

from __future__ import annotations

import ctypes as _C
import json as _json
import math as _math
import operator as _operator
import os as _os
import re as _re
import sys as _sys
import warnings as _warnings
from contextlib import contextmanager as _contextmanager
from threading import Condition as _Condition, RLock as _RLock

from . import _ffi
from typing import TYPE_CHECKING, Callable as _Callable

from ._cursor import Cursor
from ._ffi import (
    DataError,
    DatabaseError,
    Error,
    GooseError,
    IntegrityError,
    InterfaceError,
    InternalError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    Warning,
    error_fields as _error_fields,
)
from ._params import referenced_params as _referenced_params
from ._params import Parameters as _Parameters, prepare as _prepare, statements as _statements, read_sources as _read_sources
from ._frames import TableBinding as _TableBinding, ArrayReader as _ArrayReader
from ._relation import Relation, _DEFAULT_SESSION as _DEFAULT_RELATION_SESSION
from ._stream import QueryResult, SchemaField, capsule_pointer as _capsule_pointer
from ._workspace import embedded_workspace as _workspace

if TYPE_CHECKING:  # resolved lazily at runtime, but visible to type checkers
    from .compute import FlockSession
    from .flock import Flock
    from ._remote import RemoteSession

apilevel = "2.0"
threadsafety = 1
# Parameter placeholders use $1, $2, ... for positional sequences and $name for mappings.
paramstyle = "numeric_dollar"

__all__ = [
    "DataError",
    "Database",
    "DatabaseError",
    "Error",
    "Flock",
    "GooseError",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "QueryResult",
    "Relation",
    "RemoteSession",
    "SchemaField",
    "Session",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "read_csv",
    "read_goose",
    "read_json",
    "read_parquet",
    "read_tsv",
    "relation",
    "sql",
    "table",
    "threadsafety",
    "version",
]


def __dir__() -> list[str]:
    return sorted(__all__)


def __getattr__(name: str):
    # The remote client pulls in http.client, ssl and email; embedded sessions
    # never need it, so it is imported on first use.
    if name == "Flock":
        from . import flock
        return getattr(flock, name)
    if name == "RemoteSession":
        from . import _remote

        return getattr(_remote, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_MISSING_TABLE_RE = _re.compile(
    r"^Table '([^']+)' not found(?: at line \d+, column \d+)?(?:$|[.\n])"
)


def _limit(name: str, value: int | None, bits: int) -> int:
    if value is None:
        return 0
    if isinstance(value, bool):
        raise ValueError(f"{name} must be an integer")
    value = _operator.index(value)
    if not 0 <= value < 1 << bits:
        raise ValueError(f"{name} must fit in an unsigned {bits}-bit integer")
    return value


def _encode(text: str, name: str) -> bytes:
    if "\x00" in text:
        raise ValueError(f"{name} cannot contain NUL")
    return text.encode("utf-8")


def _frame_producer(obj):
    family = type(obj).__module__.split(".")[0]
    if family == "polars" and hasattr(obj, "to_frame"):
        return obj.to_frame()
    if family == "pyarrow":
        import pyarrow as pa
        if isinstance(obj, pa.RecordBatch):
            return pa.Table.from_batches([obj])
        if isinstance(obj, (pa.ChunkedArray, pa.Array)):
            return pa.table({"value": obj})
    if family == "pandas" and type(obj).__name__ == "Series":
        obj = obj.to_frame()
    if hasattr(obj, "__arrow_c_stream__"):
        return obj
    if family == "polars" and hasattr(obj, "collect"):
        return _frame_producer(obj.collect())
    if hasattr(obj, "__arrow_c_array__"):
        return _ArrayReader(obj)
    if hasattr(obj, "__dataframe__"):
        from pyarrow.interchange import from_dataframe
        return from_dataframe(obj)
    return obj


def _caller_frame():
    frame = _sys._getframe(1)
    while frame is not None:
        package = frame.f_globals.get("__name__", "").split(".")[0]
        if package != __name__:
            return frame
        frame = frame.f_back


def _discover(frame, name):
    if frame is None or not name.isidentifier():
        return None
    value = frame.get(name) if isinstance(frame, dict) else frame.f_locals.get(name, frame.f_globals.get(name))
    if value is not None and (any(hasattr(value, p) for p in
                                  ("__arrow_c_stream__", "__arrow_c_array__", "__dataframe__"))
                              or type(value).__module__.split(".")[0] in ("polars", "pandas")
                              and (hasattr(value, "collect") or hasattr(value, "to_frame"))):
        return value
    return None


def version() -> str:
    """Return the linked Goose library version."""
    return _ffi.library().goose_version().decode("utf-8")


class _Handle:
    def _init_handle(self, lib, handle, close, cancel=None):
        self._lib = lib
        self._handle = handle
        self._close_native = close
        self._cancel_native = cancel
        self._condition = _Condition()
        self._calls = 0

    @_contextmanager
    def _borrow(self):
        with self._condition:
            if not self._handle:
                raise GooseError(f"Goose {type(self).__name__.lower()} is closed")
            handle = self._handle
            self._calls += 1
        try:
            yield handle
        finally:
            with self._condition:
                self._calls -= 1
                self._condition.notify_all()

    def __enter__(self):
        with self._borrow():
            return self

    def __exit__(self, exc_type, exc, traceback):
        self.close()

    def __del__(self):
        if getattr(self, "_handle", None):
            # A result may be the only remaining owner of a temporary session's query.
            self._close(cancel=False)

    def close(self):
        self._close(cancel=True)

    def _close(self, *, cancel):
        with self._condition:
            handle, self._handle = self._handle, None
            if not handle:
                return
            while self._calls:
                if self._cancel_native is not None:
                    self._cancel_native(handle)
                self._condition.wait(timeout=0.02 if self._cancel_native else None)
        # Returning an Arrow stream ends the handle borrow. The query can still
        # be running, including one that started during the last borrow.
        if cancel and self._cancel_native is not None:
            self._cancel_native(handle)
        self._close_native(handle)


def _timeout_ms(timeout: float | int | None) -> int | None:
    if timeout is None:
        return None
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError("timeout must be a number of seconds or None")
    if not _math.isfinite(timeout) or timeout <= 0:
        raise ValueError("timeout must be a positive finite number of seconds")
    scaled = timeout * 1000
    if not _math.isfinite(scaled):
        raise ValueError("timeout exceeds the 64-bit millisecond range")
    ms = max(1, int(_math.ceil(scaled)))
    if ms >= (1 << 64):
        raise ValueError("timeout exceeds the 64-bit millisecond range")
    return ms


def _open_error(lib, error, fallback: str) -> GooseError:
    msg = error.value.decode("utf-8", errors="replace") if error.value else fallback
    raw = lib.goose_last_error_json()
    report = _json.loads(raw) if raw else {}
    return GooseError(msg, **_error_fields(report))


class Session(_Handle):
    """An isolated SQL session. Cancellation and progress can be used from another thread."""

    def __init__(self, database, *, memory_limit_bytes=None, num_threads=None,
                 read_only=False, tenant_id=None):
        if not isinstance(database, Database):
            raise TypeError("Session requires a Database")
        self._read_only = read_only or database._read_only
        self._compute = database._compute
        self._last_remote = None
        self._job_gate = _RLock()
        self._active_job = None
        self._tenant_id = "default" if tenant_id is None else tenant_id
        if not (isinstance(self._tenant_id, str) and 1 <= len(self._tenant_id) <= 128
                and self._tenant_id.isascii() and all(c.isalnum() or c in "-_.:@/" for c in self._tenant_id)):
            raise ValueError("invalid tenant_id")
        options = _ffi.SessionOptions(_C.sizeof(_ffi.SessionOptions), _limit("memory_limit_bytes", memory_limit_bytes, 64),
                                 _limit("num_threads", num_threads, _C.sizeof(_C.c_size_t) * 8),
                                 int(self._read_only), self._tenant_id.encode("ascii"), 0)
        error = _C.c_char_p()
        with database._borrow() as db:
            lib = database._lib
            handle = lib.goose_session_open(db, _C.byref(options), _C.byref(error))
        if not handle:
            raise _open_error(lib, error, "Session open failed")
        self._init_handle(lib, handle, lib.goose_session_close, lib.goose_session_cancel)

    @property
    def read_only(self) -> bool:
        return self._read_only

    @property
    def tenant_id(self):
        return self._tenant_id

    def _check(self, status, handle):
        if status:
            msg = self._lib.goose_session_last_error(handle)
            diagnostic = getattr(self._lib, "goose_session_last_error_json", None)
            report = _json.loads(diagnostic(handle) or "{}") if diagnostic else {}
            raise GooseError(
                msg.decode("utf-8", errors="replace") if msg else "Goose session operation failed",
                **_error_fields(report),
            )

    def sql(self, sql, params=None, *, timeout=None) -> QueryResult:
        timeout_ms = _timeout_ms(timeout)
        with self._job_gate:
            if self._active_job is not None:
                raise GooseError("Another job is active in this session")
            return self._query(sql, params, timeout_ms=timeout_ms)

    def table(self, name: str) -> Relation:
        """Create a lazy Relation scanning a named table or view."""
        return Relation._from_table(self, name)

    def read_parquet(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a Parquet file, glob, or directory."""
        return Relation._from_file(self, "read_parquet", path, options)

    def read_csv(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a CSV file with optional reader settings."""
        return Relation._from_file(self, "read_csv", path, options)

    def read_tsv(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a TSV file with optional reader settings."""
        return Relation._from_file(self, "read_tsv", path, options)

    def read_json(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a JSON / JSONL file."""
        return Relation._from_file(self, "read_json", path, options)

    def read_goose(
        self,
        path: str | _os.PathLike[str],
        table: str | None = None,
        **options,
    ) -> Relation:
        """Create a lazy Relation scanning a native .goose file."""
        if table is not None:
            if "table" in options:
                raise TypeError("read_goose() got multiple values for argument 'table'")
            options = {"table": table, **options}
        return Relation._from_file(self, "read_goose", path, options)

    def relation(self, sql: str, params=None) -> Relation:
        """Create a lazy Relation from a SQL query string and optional parameters."""
        return Relation._from_sql(self, sql, params)

    def _connection(self, name, *, coordinator_id=None):
        from .compute import _connection
        key = name.rstrip("/") if isinstance(name, str) else name
        return _connection(self._compute.get(key), name, coordinator_id=coordinator_id, read_only=self._read_only)

    def _submit_remote(self, statement, params, *, stream, timeout_ms=None):
        self._last_remote = None
        if not self._compute:
            return None
        # The engine resolves CTEs, namespaces and session tables. This
        # introspection query does not open data or disturb an active stream.
        query = _encode("EXPLAIN PLACEMENT " + statement, "SQL")
        placement = _json.loads(self._execute_query(query, None).fetchone()[0])
        if placement["endpoint"] is None:
            return None
        # Reject invalid bindings before a cold start can allocate resources.
        sql, values = _prepare(statement, _referenced_params(statement, params), remote=True)
        remote = self._connection(placement["endpoint"])
        remote.apply_workspace(placement["workspace"])
        self._last_remote = remote
        limits = {"timeout_ms": timeout_ms} if timeout_ms is not None else None
        return remote._submit_prepared(sql, values, stream=stream, limits=limits)

    def resume(self, compute, job_id, *, coordinator_id):
        """Reopen a materialized job on its original connection and coordinator."""
        from ._remote import _validate_job_reference
        with self._borrow():
            # An invalid reference must never reach the provider's cold-start path.
            _validate_job_reference(job_id, coordinator_id)
            remote = self._connection(compute, coordinator_id=coordinator_id)
            return remote.resume(job_id, coordinator_id=coordinator_id)

    def _query(self, sql, params=None, *, scope=None, timeout_ms=None) -> QueryResult:
        if self._compute and self._active_job is None:
            statements = _statements(sql)
            if len(statements) > 1:
                if params is not None:
                    raise ValueError("Pass parameters to one statement at a time with remote catalogs")
                for statement in statements[:-1]:
                    for _ in self._query(statement, scope=scope, timeout_ms=timeout_ms):
                        pass
            sql = statements[-1]
            job = self._submit_remote(sql, params, stream=True, timeout_ms=timeout_ms)
            if job is not None:
                return job.result()
        sql, params = _prepare(sql, params)
        args = _Parameters(params) if params is not None else None
        if ";" not in sql:
            return self._query_statement(sql, args, scope, timeout_ms=timeout_ms)
        *prior, last = _statements(sql)
        for statement in prior:
            for _ in self._query_statement(statement, args, scope, timeout_ms=timeout_ms):
                pass
        return self._query_statement(last, args, scope, timeout_ms=timeout_ms)

    def _query_statement(self, statement, args, scope, *, timeout_ms=None):
        job = self._active_job
        cancel_epoch = job._epoch if job is not None else None
        query = _encode(statement, "SQL")
        bindings = {}
        sources = None
        try:
            while True:
                if job is not None and job._cancelled.is_set():
                    raise GooseError("Query cancelled")
                try:
                    return self._execute_query(
                        query,
                        args,
                        bindings=bindings or None,
                        cancel_epoch=cancel_epoch,
                        timeout_ms=timeout_ms,
                    )
                except GooseError as exc:
                    missing = _MISSING_TABLE_RE.match(str(exc))
                    if not missing:
                        raise
                    name = missing.group(1)
                    if sources is None:
                        sources = _read_sources(statement)
                    if name not in sources or name in bindings:
                        raise
                    if scope is None:
                        scope = _caller_frame()
                    obj = _discover(scope, name)
                    if obj is None:
                        raise
                    if not bindings:
                        with self._borrow() as handle:
                            data = _ffi.Progress(struct_size=_C.sizeof(_ffi.Progress))
                            self._check(self._lib.goose_session_progress(handle, _C.byref(data)), handle)
                        remaining = data.remaining_table_bytes
                        if remaining == (1 << 64) - 1:
                            remaining = None
                    binding = _TableBinding(_frame_producer(obj), remaining)
                    bindings[name] = binding
                    remaining = binding.remaining
        finally:
            for binding in bindings.values():
                binding.close()

    def _execute_query(self, query, args, *, bindings=None, cancel_epoch=None, timeout_ms=None):
        with self._borrow() as handle:
            stream = _ffi.ArrowArrayStream()
            keepalive = []
            binding_array = None
            if bindings:
                binding_array = (_ffi.TableBinding * len(bindings))()
                for index, (name, table) in enumerate(bindings.items()):
                    encoded_name = name.encode("utf-8")
                    keepalive.append(encoded_name)
                    if table.batches:
                        batch_array = (_ffi.ArrowArray * len(table.batches))(*table.batches)
                        keepalive.append(batch_array)
                        batches_ptr = batch_array
                    else:
                        batches_ptr = None
                    binding_array[index] = _ffi.TableBinding(
                        name=encoded_name,
                        schema=_C.pointer(table.schema),
                        batches=batches_ptr,
                        num_batches=len(table.batches),
                    )
            options = None
            if binding_array is not None or cancel_epoch is not None or timeout_ms is not None:
                options = _ffi.QueryOptions(
                    struct_size=_C.sizeof(_ffi.QueryOptions),
                    timeout_ms=timeout_ms or 0,
                    has_cancel_epoch=int(cancel_epoch is not None),
                    cancel_epoch=cancel_epoch or 0,
                    table_bindings=binding_array,
                    num_table_bindings=len(bindings) if bindings else 0,
                )
            try:
                self._check(self._lib.goose_session_query_arrow_stream_with_options(
                    handle, query, _C.byref(args.schema) if args else None,
                    _C.byref(args.row) if args else None,
                    _C.byref(options) if options is not None else None,
                    _C.byref(stream)), handle)
            except KeyboardInterrupt:
                self._lib.goose_session_cancel(handle)
                if stream.release:
                    stream.release(_C.byref(stream))
                raise
            return QueryResult(stream)

    def cursor(self):
        return Cursor(self)

    def submit(self, sql, params=None):
        from ._local_job import LocalJob
        with self._job_gate:
            if self._active_job is not None or self._local_progress()["phase"] in ("planning", "running"):
                raise GooseError("Another job is active in this session")
            if self._compute:
                statements = _statements(sql)
                if len(statements) != 1:
                    raise ValueError("submit expects one statement with remote catalogs")
                remote_job = self._submit_remote(statements[0], params, stream=False)
                if remote_job is not None:
                    return remote_job
            job = LocalJob(self)
            self._active_job = job
            try:
                names = {name for stmt in _statements(sql) for name in _read_sources(stmt)}
                frame = _caller_frame() if names else None
                scope = {name: obj for name in names if (obj := _discover(frame, name)) is not None}
                job._start(sql, params, scope)
            except BaseException:
                self._active_job = None
                raise
            return job

    def apply_workspace(self, workspace):
        text = _encode(_workspace(workspace), "workspace")
        with self._job_gate, self._borrow() as handle:
            if self._active_job is not None:
                raise GooseError("Another job is active in this session")
            self._check(self._lib.goose_session_apply_workspace(handle, text), handle)

    def register(self, name, obj):
        name = _encode(name, "Table name")
        obj = _frame_producer(obj)
        exporter = getattr(obj, "__arrow_c_stream__", None)
        capsule = exporter() if exporter is not None else obj
        pointer = _capsule_pointer(capsule)
        with self._borrow() as handle:
            self._check(self._lib.goose_session_import_arrow_stream(handle, name, pointer), handle)

    def import_arrow_stream(self, name, obj):
        """Deprecated alias for register()."""
        _warnings.warn(
            "import_arrow_stream() is deprecated; use register() instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.register(name, obj)

    def cancel(self):
        # Cancellation can run while the native query call is still planning.
        job = self._active_job
        if job is not None:
            job._cancelled.set()
        self._cancel_query()

    def _cancel_query(self):
        remote = self._last_remote
        if remote is not None:
            return remote.cancel()
        with self._borrow() as handle:
            self._check(self._lib.goose_session_cancel(handle), handle)

    def progress(self):
        remote = self._last_remote
        if remote is not None:
            return remote.progress()
        return self._local_progress()

    def _local_progress(self):
        with self._borrow() as handle:
            data = _ffi.Progress(struct_size=_C.sizeof(_ffi.Progress))
            self._check(self._lib.goose_session_progress(handle, _C.byref(data)), handle)
        result = {k: getattr(data, k) for k, _ in _ffi.Progress._fields_ if k != "struct_size"}
        result["phase"] = ("idle", "planning", "running", "succeeded", "failed", "cancelled")[data.phase]
        if result.get("remaining_table_bytes") == (1 << 64) - 1:
            result["remaining_table_bytes"] = None
        return result


class Database(_Handle):
    """An embedded database with a default session and independently openable sessions."""

    def __init__(self, uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None,
                 scratch_dir=None, allow_local_paths=True, read_only=False, tenant_id=None,
                 compute=None):
        self._default = None
        self._compute = {
            (k.rstrip("/") if isinstance(k, str) else k): v
            for k, v in (compute or {}).items()
        }
        self._read_only = read_only
        self._memory_limit_bytes = memory_limit_bytes
        self._num_threads = num_threads
        self._scratch_dir = _os.fspath(scratch_dir) if scratch_dir is not None else None
        options = _ffi.DbOptions(_C.sizeof(_ffi.DbOptions), _limit("memory_limit_bytes", memory_limit_bytes, 64),
                            _limit("num_threads", num_threads, _C.sizeof(_C.c_size_t) * 8),
                            _encode(self._scratch_dir, "scratch_dir") if self._scratch_dir is not None else None,
                            _encode(_workspace(workspace), "workspace") if workspace is not None else None,
                            int(not allow_local_paths))
        lib, error = _ffi.library(), _C.c_char_p()
        handle = lib.goose_db_open(_encode(_os.fspath(uri), "uri"), _C.byref(options), _C.byref(error))
        if not handle:
            raise _open_error(lib, error, "Database open failed")
        self._init_handle(lib, handle, lib.goose_db_close)
        try:
            self._default = self.session(read_only=read_only, tenant_id=tenant_id)
        except BaseException:
            self.close()
            raise

    def session(self, *, memory_limit_bytes=None, num_threads=None, read_only=False,
                tenant_id=None):
        return Session(self, memory_limit_bytes=memory_limit_bytes, num_threads=num_threads,
                       read_only=read_only, tenant_id=tenant_id)

    def __repr__(self):
        return (f"Database(read_only={self._read_only!r}, memory_limit_bytes={self._memory_limit_bytes!r}, "
                f"num_threads={self._num_threads!r}, scratch_dir={self._scratch_dir!r}, "
                f"tenant_id={self.tenant_id!r})")

    @property
    def read_only(self) -> bool:
        return self._default.read_only

    @property
    def tenant_id(self):
        return self._default.tenant_id

    def _close(self, *, cancel):
        if self._default is not None:
            self._default._close(cancel=cancel)
        super()._close(cancel=cancel)

    def apply_workspace(self, workspace):
        self._default.apply_workspace(workspace)

    def sql(self, sql, params=None, *, timeout=None):
        return self._default.sql(sql, params, timeout=timeout)

    def table(self, name: str) -> Relation:
        """Create a lazy Relation scanning a named table or view."""
        return Relation._from_table(self, name)

    def read_parquet(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a Parquet file, glob, or directory."""
        return Relation._from_file(self, "read_parquet", path, options)

    def read_csv(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a CSV file with optional reader settings."""
        return Relation._from_file(self, "read_csv", path, options)

    def read_tsv(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a TSV file with optional reader settings."""
        return Relation._from_file(self, "read_tsv", path, options)

    def read_json(self, path: str | _os.PathLike[str], **options) -> Relation:
        """Create a lazy Relation scanning a JSON / JSONL file."""
        return Relation._from_file(self, "read_json", path, options)

    def read_goose(
        self,
        path: str | _os.PathLike[str],
        table: str | None = None,
        **options,
    ) -> Relation:
        """Create a lazy Relation scanning a native .goose file."""
        if table is not None:
            if "table" in options:
                raise TypeError("read_goose() got multiple values for argument 'table'")
            options = {"table": table, **options}
        return Relation._from_file(self, "read_goose", path, options)

    def relation(self, sql: str, params=None) -> Relation:
        """Create a lazy Relation from a SQL query string and optional parameters."""
        return Relation._from_sql(self, sql, params)

    def cursor(self):
        return Cursor(self)

    def submit(self, sql, params=None):
        return self._default.submit(sql, params)

    def resume(self, compute, job_id, *, coordinator_id):
        return self._default.resume(compute, job_id, coordinator_id=coordinator_id)

    def register(self, name, obj):
        self._default.register(name, obj)

    def import_arrow_stream(self, name, obj):
        """Deprecated alias for register()."""
        _warnings.warn(
            "import_arrow_stream() is deprecated; use register() instead",
            DeprecationWarning,
            stacklevel=2,
        )
        self._default.register(name, obj)

    def cancel(self):
        self._default.cancel()

    def progress(self):
        return self._default.progress()


def connect(uri=":memory:", *, workspace=None, memory_limit_bytes=None, num_threads=None, scratch_dir=None,
            allow_local_paths=True, read_only=False, tenant_id=None,
            token: str | _Callable[[], str] | None = None,
            timeout=30, tls_ca_file=None, ssl_context=None, compute=None,
            flock: str | Flock | None = None) -> Database | RemoteSession | FlockSession:
    if isinstance(uri, str) and uri.startswith("flock://"):
        if flock is not None:
            raise ValueError("Specify either a flock:// URI or flock=..., not both")
        flock = uri.removeprefix("flock://")
        uri = ":memory:"
    if flock is not None:
        if (uri != ":memory:" or not allow_local_paths or timeout != 30 or
                any(v is not None for v in (workspace, memory_limit_bytes, num_threads, scratch_dir,
                                            tenant_id, token, tls_ca_file, ssl_context))):
            raise ValueError("A Flock uses the workspace and credentials of its compute binding")
        from .compute import FlockSession

        return FlockSession(flock, compute, read_only=read_only)
    if isinstance(uri, str) and uri.startswith(("http://", "https://")):
        if any(v is not None for v in (memory_limit_bytes, num_threads, scratch_dir, compute)) or not allow_local_paths:
            raise ValueError("Embedded session options cannot be applied to a remote coordinator")
        from ._remote import RemoteSession

        return RemoteSession(uri, workspace=workspace, token=token, tenant_id=tenant_id,
                             timeout=timeout, tls_ca_file=tls_ca_file, ssl_context=ssl_context,
                             read_only=read_only)
    if any(v is not None for v in (token, tls_ca_file, ssl_context)):
        raise ValueError("HTTP credentials and TLS configuration require a remote endpoint")
    return Database(uri, workspace=workspace, memory_limit_bytes=memory_limit_bytes, num_threads=num_threads,
                    scratch_dir=scratch_dir, allow_local_paths=allow_local_paths, read_only=read_only,
                    tenant_id=tenant_id, compute=compute)


def sql(sql, params=None, *, timeout=None) -> QueryResult:
    """Run SQL in a fresh in-memory database and return the last result."""
    db = connect()
    try:
        return db.sql(sql, params, timeout=timeout)
    finally:
        db._close(cancel=False)


def table(name: str) -> Relation:
    """Create a lazy Relation over the default embedded connection for a named table."""
    return Relation._from_table(_DEFAULT_RELATION_SESSION, name)


def read_parquet(path: str | _os.PathLike[str], **options) -> Relation:
    """Create a lazy Relation scanning a Parquet file using the default embedded connection."""
    return Relation._from_file(_DEFAULT_RELATION_SESSION, "read_parquet", path, options)


def read_csv(path: str | _os.PathLike[str], **options) -> Relation:
    """Create a lazy Relation scanning a CSV file using the default embedded connection."""
    return Relation._from_file(_DEFAULT_RELATION_SESSION, "read_csv", path, options)


def read_tsv(path: str | _os.PathLike[str], **options) -> Relation:
    """Create a lazy Relation scanning a TSV file using the default embedded connection."""
    return Relation._from_file(_DEFAULT_RELATION_SESSION, "read_tsv", path, options)


def read_json(path: str | _os.PathLike[str], **options) -> Relation:
    """Create a lazy Relation scanning a JSON / JSONL file using the default embedded connection."""
    return Relation._from_file(_DEFAULT_RELATION_SESSION, "read_json", path, options)


def read_goose(
    path: str | _os.PathLike[str],
    table: str | None = None,
    **options,
) -> Relation:
    """Create a lazy Relation scanning a native .goose file using the default embedded connection."""
    if table is not None:
        if "table" in options:
            raise TypeError("read_goose() got multiple values for argument 'table'")
        options = {"table": table, **options}
    return Relation._from_file(_DEFAULT_RELATION_SESSION, "read_goose", path, options)


def relation(sql: str, params=None) -> Relation:
    """Create a lazy Relation from SQL using the default embedded connection."""
    return Relation._from_sql(_DEFAULT_RELATION_SESSION, sql, params)


# Load the bundled library at import time when there is one, so a wrong glibc or
# a missing dependency fails here instead of at the first query. An install with
# no native library (remote-only) still imports: it never loads one.
if _ffi.find_library_path() is not None:
    _ffi.library()
