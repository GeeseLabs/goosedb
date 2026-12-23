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

"""C layouts and signatures from goose.h."""

from __future__ import annotations

import ctypes as C
import os
import sys
from functools import lru_cache
from pathlib import Path


class Warning(Exception):
    """DB-API 2.0 warning base class."""


class Error(Exception):
    """DB-API 2.0 error base class."""


class InterfaceError(Error):
    """DB-API 2.0 interface error."""


class DatabaseError(Error):
    """DB-API 2.0 database error."""


class DataError(DatabaseError):
    """DB-API 2.0 data error."""


class OperationalError(DatabaseError):
    """DB-API 2.0 operational error."""


class IntegrityError(DatabaseError):
    """DB-API 2.0 integrity error."""


class InternalError(DatabaseError):
    """DB-API 2.0 internal error."""


class ProgrammingError(DatabaseError):
    """DB-API 2.0 programming error."""


class NotSupportedError(DatabaseError):
    """DB-API 2.0 not-supported error."""


class GooseError(DatabaseError, RuntimeError):
    """A Goose operation failed. Diagnostics are present when supplied by the engine."""

    def __init__(
        self,
        *args,
        code=None,
        category=None,
        job_id=None,
        hint=None,
        suggestions=None,
        retryable=None,
        next_action=None,
    ):
        super().__init__(*args)
        self.code = code
        self.category = category
        self.job_id = job_id
        self.hint = hint
        self.suggestions = tuple(suggestions) if suggestions else ()
        self.retryable = retryable
        self.next_action = next_action

    @property
    def error_code(self):
        return self.code


def error_fields(report) -> dict:
    """Extract normalized diagnostic fields from an engine or coordinator error report."""
    if not isinstance(report, dict):
        return {}
    code = report.get("error_code")
    if not isinstance(code, str):
        code = report.get("code")
    category = report.get("category")
    hint = report.get("hint")
    raw_suggestions = report.get("suggestions")
    suggestions = (
        tuple(s for s in raw_suggestions if isinstance(s, str))
        if isinstance(raw_suggestions, (list, tuple))
        else ()
    )
    retryable = report.get("retryable")
    next_action = report.get("next_action")
    return {
        "code": code if isinstance(code, str) else None,
        "category": category if isinstance(category, str) else None,
        "hint": hint if isinstance(hint, str) else None,
        "suggestions": suggestions,
        "retryable": retryable if isinstance(retryable, bool) else None,
        "next_action": next_action if isinstance(next_action, str) else None,
    }


class ArrowSchema(C.Structure):
    pass


class ArrowArray(C.Structure):
    pass


class ArrowArrayStream(C.Structure):
    pass


SchemaPointer = C.POINTER(ArrowSchema)
ArrayPointer = C.POINTER(ArrowArray)
StreamPointer = C.POINTER(ArrowArrayStream)

ArrowSchema._fields_ = [
    ("format", C.c_char_p),
    ("name", C.c_char_p),
    ("metadata", C.c_void_p),
    ("flags", C.c_int64),
    ("n_children", C.c_int64),
    ("children", C.POINTER(SchemaPointer)),
    ("dictionary", SchemaPointer),
    ("release", C.CFUNCTYPE(None, SchemaPointer)),
    ("private_data", C.c_void_p),
]

ArrowArray._fields_ = [
    ("length", C.c_int64),
    ("null_count", C.c_int64),
    ("offset", C.c_int64),
    ("n_buffers", C.c_int64),
    ("n_children", C.c_int64),
    ("buffers", C.POINTER(C.c_void_p)),
    ("children", C.POINTER(ArrayPointer)),
    ("dictionary", ArrayPointer),
    ("release", C.CFUNCTYPE(None, ArrayPointer)),
    ("private_data", C.c_void_p),
]

ArrowArrayStream._fields_ = [
    ("get_schema", C.CFUNCTYPE(C.c_int, StreamPointer, SchemaPointer)),
    ("get_next", C.CFUNCTYPE(C.c_int, StreamPointer, ArrayPointer)),
    ("get_last_error", C.CFUNCTYPE(C.c_char_p, StreamPointer)),
    ("release", C.CFUNCTYPE(None, StreamPointer)),
    ("private_data", C.c_void_p),
]


class DbOptions(C.Structure):
    _fields_ = [
        ("struct_size", C.c_size_t), ("memory_limit_bytes", C.c_uint64),
        ("num_threads", C.c_size_t), ("scratch_dir", C.c_char_p),
        ("workspace_dsl", C.c_char_p), ("disallow_local_paths", C.c_int),
    ]


class SessionOptions(C.Structure):
    _fields_ = [
        ("struct_size", C.c_size_t), ("memory_limit_bytes", C.c_uint64),
        ("num_threads", C.c_size_t), ("read_only", C.c_int),
        ("tenant_id", C.c_char_p), ("timeout_ms", C.c_uint64),
    ]


class TableBinding(C.Structure):
    _fields_ = [
        ("name", C.c_char_p),
        ("schema", SchemaPointer),
        ("batches", ArrayPointer),
        ("num_batches", C.c_size_t),
    ]


class QueryOptions(C.Structure):
    _fields_ = [
        ("struct_size", C.c_size_t),
        ("timeout_ms", C.c_uint64),
        ("has_cancel_epoch", C.c_int),
        ("cancel_epoch", C.c_uint64),
        ("table_bindings", C.POINTER(TableBinding)),
        ("num_table_bindings", C.c_size_t),
    ]


class Progress(C.Structure):
    _fields_ = [("struct_size", C.c_size_t), ("phase", C.c_uint32)] + [
        (key, C.c_uint64) for key in (
            "current_stage", "total_stages", "splits_done", "splits_total",
            "rows_scanned", "bytes_scanned", "spilled_bytes", "remaining_table_bytes",
        )
    ]


class JobProgress(C.Structure):
    _fields_ = [
        ("progress", Progress),
        ("abi_version", C.c_uint64),
        ("cancel_epoch", C.c_uint64),
    ]


def find_library_path() -> Path | None:
    """Return the shared library to load, or None when this install has none.

    A remote-only install (`GOOSE_NO_BUNDLE_LIB=1`) has no native library and
    never needs one, so "not present" is not an error here; callers that do need
    the library raise.
    """
    override = os.environ.get("GOOSE_LIB_PATH")
    if override is not None:
        if not override:
            raise GooseError("GOOSE_LIB_PATH is empty")
        path = Path(override).expanduser()
        if not path.is_file():
            raise GooseError(f"GOOSE_LIB_PATH does not name a shared library file: {path}")
        return path.resolve()

    name = {
        "darwin": "libgoose_dataframe.dylib",
        "win32": "libgoose_dataframe.dll",
    }.get(sys.platform, "libgoose_dataframe.so")
    package = Path(__file__).resolve().parent
    candidates = [package / "_lib" / name]
    # An installed wheel can live at any depth. Only walk up for a source checkout.
    cargo_names = (name, "goose_dataframe.dll") if sys.platform == "win32" else (name,)
    for parent in package.parents:
        if (parent / "crates" / "goose-dataframe" / "Cargo.toml").is_file():
            candidates.extend(
                parent / "target" / profile / cargo_name
                for profile in ("release", "debug")
                for cargo_name in cargo_names
            )
            break
    for path in candidates:
        if path.is_file():
            return path
    return None


def _library_path() -> Path:
    path = find_library_path()
    if path is None:
        name = {
            "darwin": "libgoose_dataframe.dylib",
            "win32": "libgoose_dataframe.dll",
        }.get(sys.platform, "libgoose_dataframe.so")
        raise GooseError(
            f"Could not find {name}. Set GOOSE_LIB_PATH or run "
            "cargo build --release --locked -p goose-dataframe in the Goose checkout."
        )
    return path


@lru_cache(maxsize=1)
def library() -> C.CDLL:
    path = _library_path()
    try:
        lib = C.CDLL(str(path))
    except OSError as exc:
        raise GooseError(
            f"Could not load Goose shared library {path}: {exc}. "
            "The wheel requires glibc 2.28 or newer on Linux; check the platform "
            "against the wheel tag (manylinux_2_28) and that its dependencies are present."
        ) from exc

    signatures = (
        ("goose_version", (), C.c_char_p),
        ("goose_abi_version", (), C.c_uint32),
        ("goose_db_open", (C.c_char_p, C.POINTER(DbOptions), C.POINTER(C.c_char_p)), C.c_void_p),
        ("goose_db_close", (C.c_void_p,), None),
        ("goose_session_open", (C.c_void_p, C.POINTER(SessionOptions), C.POINTER(C.c_char_p)), C.c_void_p),
        ("goose_session_close", (C.c_void_p,), None),
        ("goose_session_apply_workspace", (C.c_void_p, C.c_char_p), C.c_int),
        ("goose_session_import_arrow_stream", (C.c_void_p, C.c_char_p, StreamPointer), C.c_int),
        ("goose_session_query_arrow_stream", (C.c_void_p, C.c_char_p, SchemaPointer, ArrayPointer, StreamPointer), C.c_int),
        ("goose_session_query_arrow_stream_with_options", (C.c_void_p, C.c_char_p, SchemaPointer, ArrayPointer, C.POINTER(QueryOptions), StreamPointer), C.c_int),
        ("goose_session_cancel", (C.c_void_p,), C.c_int),
        ("goose_session_progress", (C.c_void_p, C.POINTER(Progress)), C.c_int),
        ("goose_session_job_progress", (C.c_void_p, C.POINTER(JobProgress)), C.c_int),
        ("goose_session_last_error", (C.c_void_p,), C.c_char_p),
        ("goose_session_last_error_json", (C.c_void_p,), C.c_char_p),
        ("goose_last_error_json", (), C.c_char_p),
    )
    for name, args, result in signatures:
        try:
            function = getattr(lib, name)
        except AttributeError as exc:
            raise GooseError(f"Goose library {path} is missing C symbol {name}") from exc
        function.argtypes = args
        function.restype = result
    return lib
