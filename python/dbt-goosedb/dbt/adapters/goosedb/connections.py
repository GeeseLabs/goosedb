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

"""Profile fields and connection handling on top of pygoose."""

import os
from contextlib import contextmanager
from dataclasses import dataclass, field
from threading import Lock
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlsplit

import pygoose
from dbt.adapters.contracts.connection import (
    AdapterResponse,
    Connection,
    ConnectionState,
    Credentials,
)
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.exceptions import FailedToConnectError
from dbt.adapters.sql import SQLConnectionManager
from dbt_common.exceptions import DbtDatabaseError, DbtRuntimeError
from pygoose._params import _source_tokens, statements

from dbt.adapters.goosedb.column import arrow_type_name

logger = AdapterLogger("GooseDB")

MEMORY = ":memory:"
# Result columns of a statement that writes data.
_WRITE_SUMMARY = ("rows_written", "files_written", "bytes_written", "target")
_WRITE_COMMANDS = {"INSERT", "UPDATE", "DELETE", "MERGE", "COPY", "CREATE", "ALTER", "DROP", "TRUNCATE"}


@dataclass
class GooseDBCredentials(Credentials):
    database: Optional[str] = None  # type: ignore[assignment]
    schema: Optional[str] = None  # type: ignore[assignment]
    # Embedded: a Goosefile path, or ":memory:".
    path: Optional[str] = None
    # A Goosefile path or inline Goosefile text. Also accepted with a URL.
    workspace: Optional[str] = field(default=None, repr=False)
    # Remote: a coordinator URL and its bearer token.
    url: Optional[str] = None
    token: Optional[str] = field(default=None, repr=False)
    # Delete the files of dropped tables. Some REST catalogs refuse such requests.
    purge_on_drop: bool = True

    _ALIASES = {"catalog": "database"}

    def __post_init__(self):
        if self.url is not None:
            self.url = _http_url(self.url)
            if self.path is not None:
                raise DbtRuntimeError("Specify either path or url in a goosedb profile, not both")
            if self.in_memory:
                raise DbtRuntimeError("The memory catalog requires an embedded goosedb profile")
        else:
            if self.token is not None:
                raise DbtRuntimeError("A goosedb token requires a url")
            if self.path not in (None, MEMORY) and self.workspace is not None:
                raise DbtRuntimeError("Specify either path or workspace in a goosedb profile, not both")
            if self.path is None:
                self.path = MEMORY
            if self.path == MEMORY and self.workspace is None:
                self.database = self.database or "memory"
        if self.token is not None and not self.token.strip():
            raise DbtRuntimeError("The goosedb token is empty")
        if not self.database:
            raise DbtRuntimeError("A goosedb profile needs the catalog that dbt writes to")
        if self.in_memory:
            self.schema = self.schema or "default"
            if self.schema != "default":
                raise DbtRuntimeError("The memory catalog has a single schema named default")
        elif self.path == MEMORY and self.workspace is None:
            raise DbtRuntimeError(
                f"Catalog '{self.database}' needs a path or workspace that declares it"
            )
        if not self.schema:
            raise DbtRuntimeError("A goosedb profile needs a schema")

    @property
    def type(self) -> str:
        return "goosedb"

    @property
    def in_memory(self) -> bool:
        return (self.database or "").lower() == "memory"

    @property
    def unique_field(self) -> str:
        return self.url or self.path or MEMORY

    def _connection_keys(self) -> Tuple[str, ...]:
        # Shown by `dbt debug` and exposed to Jinja as `target`. The token must never be
        # listed. Inline workspace text can hold credentials, so it is left out as well.
        return ("path", "url", "database", "schema", "purge_on_drop")


def _http_url(url: str) -> str:
    """Normalize a coordinator URL without echoing a rejected value, which can hold secrets."""
    scheme, separator, rest = url.strip().partition("://")
    scheme = scheme.lower()
    scheme = {"goosedb": "http", "goosedb+http": "http", "goosedb+https": "https"}.get(scheme, scheme)
    try:
        parts = urlsplit(scheme + separator + rest)
        valid = scheme in ("http", "https") and bool(parts.hostname) and (parts.port is None or parts.port > 0)
    except ValueError:
        valid = False
    if not valid:
        raise DbtRuntimeError("Expected an http(s):// or goosedb+http(s):// coordinator url")
    if parts.username is not None or parts.password is not None or parts.query or parts.fragment:
        raise DbtRuntimeError("Pass goosedb credentials in the token field, not in the url")
    return parts.geturl()


class GooseDBCursor:
    """A DB-API cursor that completes writes during execute()."""

    def __init__(self, cursor):
        self._cursor = cursor
        self._buffer: Optional[list] = None
        self.rows_written: Optional[int] = None

    @property
    def description(self):
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        return -1 if self.rows_written is None else self.rows_written

    def execute(self, sql: str, bindings: Any = None) -> "GooseDBCursor":
        self._buffer = self.rows_written = None
        self._cursor.execute(sql, bindings)
        if (tuple(column[0] for column in self.description or ()) == _WRITE_SUMMARY
                and next(_source_tokens(statements(sql)[-1]), "").upper() in _WRITE_COMMANDS):
            self._buffer = self._cursor.fetchall()
            if all(type(row[0]) is int and row[0] >= 0 for row in self._buffer):
                self.rows_written = sum(row[0] for row in self._buffer)
        return self

    def fetchone(self):
        if self._buffer is None:
            return self._cursor.fetchone()
        return self._buffer.pop(0) if self._buffer else None

    def fetchmany(self, size: int = 1) -> list:
        if self._buffer is None:
            return self._cursor.fetchmany(size)
        rows, self._buffer = self._buffer[:size], self._buffer[size:]
        return rows

    def fetchall(self) -> list:
        if self._buffer is None:
            return self._cursor.fetchall()
        rows, self._buffer = self._buffer, []
        return rows

    def drain(self) -> None:
        """Read the remaining rows so that errors raised while streaming are reported."""
        while self.fetchone() is not None:
            pass

    def close(self) -> None:
        self._buffer = None
        self._cursor.close()


class GooseDBHandle:
    """A pygoose session with the transaction methods dbt expects."""

    def __init__(self, session, owned: bool = True):
        self._session = session
        self._owned = owned
        self.closed = False

    def cursor(self) -> GooseDBCursor:
        if self.closed:
            raise pygoose.dbapi.InterfaceError("The GooseDB connection is closed")
        return GooseDBCursor(self._session.cursor())

    def cancel(self) -> None:
        self._session.cancel()

    # Each statement commits on its own.
    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        if not self.closed:
            self.closed = True
            if self._owned:
                self._session.close()


class _Embedded:
    """Embedded databases shared by the connections of this process.

    dbt opens a connection per node. Sharing one database keeps its caches warm, and it is
    what makes tables in the memory catalog visible to the next node.
    """

    def __init__(self):
        self._lock = Lock()
        self._databases: Dict[tuple, Any] = {}

    def connect(self, credentials: GooseDBCredentials) -> GooseDBHandle:
        path, workspace = credentials.path, credentials.workspace
        if path != MEMORY:
            path = workspace = os.path.abspath(os.path.expanduser(path or ""))
        key = (path, workspace, credentials.in_memory)
        with self._lock:
            database = self._databases.get(key)
            if database is None:
                database = self._databases[key] = pygoose.connect(workspace=workspace)
        # Temporary relations belong to a session, so the memory catalog needs a single one.
        if credentials.in_memory:
            return GooseDBHandle(database, owned=False)
        return GooseDBHandle(database.session())

    def close(self) -> None:
        """Close file-backed databases. Memory databases live as long as the process."""
        with self._lock:
            idle = [key for key in self._databases if not key[2]]
            databases = [self._databases.pop(key) for key in idle]
        for database in databases:
            database.close()


_EMBEDDED = _Embedded()


class GooseDBConnectionManager(SQLConnectionManager):
    TYPE = "goosedb"

    @classmethod
    def open(cls, connection: Connection) -> Connection:
        if connection.state == ConnectionState.OPEN:
            logger.debug("Connection is already open, skipping open.")
            return connection
        credentials = connection.credentials
        try:
            if credentials.url is not None:
                token = credentials.token
                handle = GooseDBHandle(pygoose.connect(
                    credentials.url,
                    workspace=credentials.workspace,
                    # A provider keeps the token out of repr() and tracebacks.
                    token=None if token is None else lambda: token,
                ))
            else:
                handle = _EMBEDDED.connect(credentials)
        except Exception as error:
            connection.handle = None
            connection.state = ConnectionState.FAIL  # type: ignore[assignment]
            raise FailedToConnectError(_message(error, credentials.token)) from error
        connection.handle = handle
        connection.state = ConnectionState.OPEN  # type: ignore[assignment]
        return connection

    def cancel(self, connection: Connection) -> None:
        try:
            connection.handle.cancel()
        except Exception as error:
            logger.debug(f"Could not cancel '{connection.name}': "
                         f"{_message(error, connection.credentials.token)}")

    def cleanup_all(self) -> None:
        super().cleanup_all()
        _EMBEDDED.close()

    # GooseDB has no multi-statement transactions. dbt still tracks their state.
    def begin(self) -> Connection:
        connection = self.get_thread_connection()
        connection.transaction_open = True
        return connection

    def commit(self) -> Connection:
        connection = self.get_thread_connection()
        connection.transaction_open = False
        return connection

    @contextmanager
    def exception_handler(self, sql: str):
        try:
            yield
        except DbtRuntimeError:
            raise
        except Exception as error:
            message = _message(error, self.profile.credentials.token)
            logger.debug(f"GooseDB error: {message}")
            kind = DbtDatabaseError if isinstance(error, pygoose.dbapi.Error) else DbtRuntimeError
            raise kind(message) from error

    @classmethod
    def get_response(cls, cursor: GooseDBCursor) -> AdapterResponse:
        rows = cursor.rows_written
        if rows is None:
            return AdapterResponse(_message="OK", code="OK")
        return AdapterResponse(_message=f"OK {rows}", code="OK", rows_affected=rows)

    def execute(
        self,
        sql: str,
        auto_begin: bool = False,
        fetch: bool = False,
        limit: Optional[int] = None,
    ):
        from dbt_common.clients.agate_helper import empty_table

        sql = self._add_query_comment(sql)
        _, cursor = self.add_query(sql, auto_begin)
        # Rows stream from the engine, so reading them can still fail.
        with self.exception_handler(sql):
            try:
                if fetch:
                    table = self.get_result_from_cursor(cursor, limit)
                else:
                    cursor.drain()
                    table = empty_table()
                return self.get_response(cursor), table
            finally:
                cursor.close()

    @classmethod
    def data_type_code_to_name(cls, type_code: str) -> str:
        return arrow_type_name(type_code)


def _message(error: BaseException, token: Optional[str]) -> str:
    message = str(error).strip() or type(error).__name__
    code = getattr(error, "code", None)
    if code and f"[{code}]" not in message:
        message = f"[{code}] {message}"
    if hint := getattr(error, "hint", None):
        message += f"\nHint: {hint}"
    return message.replace(token, "***") if token else message
