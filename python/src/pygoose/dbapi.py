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

"""PEP 249 (DB-API 2.0) compatibility surface for pygoose."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from ._cursor import Cursor
    from ._ffi import GooseError

apilevel = "2.0"
threadsafety = 1
# Parameter placeholders use $1, $2, ... for positional sequences and $name for mappings.
paramstyle = "numeric_dollar"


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


def Binary(value: bytes | bytearray | memoryview | str) -> bytes:
    """Construct a PEP 249 binary value for DB-API parameter binding."""
    if isinstance(value, bytes):
        return value
    if isinstance(value, (bytearray, memoryview)):
        return bytes(value)
    if isinstance(value, str):
        return value.encode("utf-8")
    try:
        return bytes(memoryview(value))
    except TypeError:
        raise TypeError(
            f"Expected bytes-like object or str, got {type(value).__name__}"
        ) from None


def connect(*args, **kwargs):
    """Open a GooseDB session compatible with PEP 249 cursors."""
    from . import connect as _connect

    return _connect(*args, **kwargs)


__all__ = [
    "Binary",
    "Cursor",
    "DataError",
    "DatabaseError",
    "Error",
    "GooseError",
    "IntegrityError",
    "InterfaceError",
    "InternalError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "Warning",
    "apilevel",
    "connect",
    "paramstyle",
    "threadsafety",
]


def __dir__() -> list[str]:
    return sorted(__all__)


def __getattr__(name: str):
    if name == "Cursor":
        from ._cursor import Cursor

        return Cursor
    if name == "GooseError":
        from ._ffi import GooseError

        return GooseError
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
