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

"""Row-oriented cursor for DB-API consumers."""

from collections.abc import Mapping
from itertools import islice

from ._ffi import GooseError
from ._params import _ParameterDataValueError, prepare, statements, validate_no_placeholders
from .dbapi import DataError, InterfaceError, ProgrammingError


def _type_code(field):
    if getattr(field, "metadata", {}).get("ARROW:extension:name") == "goose.variant_json":
        return "VARIANT"
    return field.format


def _validate_operation(connection, operation):
    if not isinstance(operation, str):
        raise ProgrammingError("operation must be a SQL string")
    if "\x00" in operation:
        raise ProgrammingError("SQL cannot contain NUL")
    try:
        operation.encode("utf-8")
    except UnicodeError as exc:
        raise DataError(str(exc)) from exc
    if (
        type(connection).__module__ == "pygoose.compute"
        and type(connection).__name__ == "FlockSession"
        and not operation.strip()
    ):
        raise ProgrammingError("Expected a SQL statement")


def _validate_parameters(connection, operation, parameters):
    if parameters is None:
        try:
            validate_no_placeholders(operation)
        except ValueError as exc:
            raise ProgrammingError(str(exc)) from exc
        return
    try:
        if getattr(connection, "_compute", None) and len(statements(operation)) > 1:
            raise ValueError("Pass parameters to one statement at a time with remote catalogs")
        _, prepared = prepare(operation, parameters)
        if prepared is not None:
            for value in prepared.values():
                if isinstance(value, str):
                    value.encode("utf-8")
    except (OverflowError, UnicodeError, _ParameterDataValueError) as exc:
        raise DataError(str(exc)) from exc
    except (TypeError, ValueError) as exc:
        raise ProgrammingError(str(exc)) from exc


class Cursor:
    def __init__(self, connection):
        self.connection = connection
        self.arraysize = 1
        self.description = None
        self.rowcount = -1
        self._rows = None

    def _check_open(self):
        if self.connection is None:
            raise GooseError("Cursor is closed")
        if (getattr(self.connection, "_handle", True) is None
                or getattr(self.connection, "_closed", False) is True
                or getattr(self.connection, "closed", False) is True):
            raise InterfaceError("Connection is closed")

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *args):
        self.close()

    def execute(self, operation, parameters=None):
        self._check_open()
        self._release()
        self.description = None
        _validate_operation(self.connection, operation)
        _validate_parameters(self.connection, operation, parameters)
        result = self.connection.sql(operation, parameters)
        self.description = [(f.name, _type_code(f), None, None, None, None, f.nullable)
                            for f in result.schema] or None
        self._rows = iter(result)
        return self

    def executemany(self, operation, seq_of_parameters):
        self._check_open()
        self._release()
        self.description = None
        _validate_operation(self.connection, operation)
        if isinstance(seq_of_parameters, (str, bytes, bytearray, memoryview, Mapping)):
            raise ProgrammingError("seq_of_parameters must be a sequence or iterable of parameter sets")
        try:
            parameter_sets = iter(seq_of_parameters)
        except TypeError as exc:
            raise ProgrammingError(str(exc)) from exc
        for parameters in parameter_sets:
            if parameters is None:
                raise ProgrammingError("params must be a mapping or positional sequence")
            self.execute(operation, parameters)
            for _ in self._rows:
                pass
        return self

    def _query(self):
        self._check_open()
        if self._rows is None:
            raise GooseError("Cursor has no current result")
        return self._rows

    def fetchone(self):
        return next(self._query(), None)

    def fetchmany(self, size=None):
        return list(islice(self._query(), self.arraysize if size is None else size))

    def fetchall(self):
        return list(self._query())

    def __iter__(self):
        return iter(self.fetchone, None)

    def _release(self):
        # Closing a started row generator releases its Arrow stream (and any HTTP response)
        # now rather than whenever the garbage collector reaches it.
        rows, self._rows = self._rows, None
        if rows is not None:
            rows.close()

    def close(self):
        self._release()
        self.connection = None
