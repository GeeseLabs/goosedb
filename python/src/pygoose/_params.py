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

"""Borrowed one-row Arrow struct for named SQL parameters."""

import ctypes as C
import json
import math
import re
from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from decimal import Decimal
from uuid import UUID

from ._ffi import ArrowArray, ArrowSchema, ArrayPointer, SchemaPointer


_SQL_TOKEN = re.compile(
    r"""--[^\r\n]*|/\*|(?<!\w)[eE]'(?:\\.|''|[^'\\])*'|(?:'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`)|"""
    r"""(?<![\w$])(?:\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$)|::|"""
    r"""(?<![\w$])\$[a-zA-Z_0-9]+|:[a-zA-Z_][a-zA-Z_0-9]*|:[0-9]+|\?|;|\[|\]"""
)


class _ParameterDataValueError(ValueError):
    """Numeric, decimal, or text parameter domain error (PEP 249 DataError)."""


def _validate_param_name(name):
    if not isinstance(name, str) or not name or not name.isascii() or not all(
        c.isalnum() or c == "_" for c in name
    ):
        raise ValueError("parameter names must contain ASCII letters, digits, or underscores")


_BLOCK = re.compile(r"/\*|\*/")


def _comment_end(sql, pos):
    depth = 1
    for match in _BLOCK.finditer(sql, pos):
        depth += 1 if match.group() == "/*" else -1
        if not depth:
            return match.end()
    return len(sql)


def _tokens(sql):
    """Locations of bind markers and delimiters outside SQL strings and comments."""
    pos = 0
    subscripts = []
    can_subscript = False
    scanner = _SOURCE if "[" in sql else _SQL_TOKEN
    while match := scanner.search(sql, pos):
        token = match.group()
        pos = match.end()
        if token == "/*":
            pos = _comment_end(sql, pos)
        elif token.startswith("--"):
            continue
        elif token.startswith("$") and token.endswith("$"):
            can_subscript = True
            end = sql.find(token, pos)
            if end < 0:
                return
            pos = end + len(token)
        else:
            if token in ("[", "("):
                subscripts.append(token == "[" and can_subscript)
            elif token in ("]", ")") and subscripts:
                subscripts.pop()
            if token != "::" and token[0] in "$:;?" and not (
                token.startswith(":") and subscripts and subscripts[-1]
            ):
                yield match
            can_subscript = (
                token in ("]", ")") or token[0] in "$:'\"`" or token[0].isdecimal()
                or token.isidentifier() and token.upper() not in _ARRAY_PREFIX
            )


_ARRAY_PREFIX = {"SELECT", "ARRAY", "WHERE", "WHEN", "THEN", "ELSE", "BY", "AS",
                 "AND", "OR", "IN", "RETURNING", "DISTINCT", "ALL"}
_SOURCE = re.compile(_SQL_TOKEN.pattern + r"|[a-zA-Z_][\w$]*|[^\s]")


def _source_tokens(sql):
    pos = 0
    while match := _SOURCE.search(sql, pos):
        token = match.group()
        pos = match.end()
        if token == "/*":
            pos = _comment_end(sql, pos)
        elif token.startswith("--"):
            continue
        elif token.startswith("$") and token.endswith("$"):
            end = sql.find(token, pos)
            pos = len(sql) if end < 0 else end + len(token)
            yield "''"
        else:
            yield token


def read_sources(sql):
    """Names in a read statement's FROM/JOIN clauses; quoted path literals remain distinct."""
    tokens = list(_source_tokens(sql))
    if not tokens or tokens[0].upper() not in ("SELECT", "WITH", "FROM"):
        return set()
    names = set()
    from_depths = set()
    candidate = False
    depth = 0
    for i, token in enumerate(tokens):
        word = token.upper()
        if candidate:
            quoted = token[:1] in ('"', "`")
            name = token[1:-1] if quoted else token.lower()
            if name.isidentifier() and (i+1 == len(tokens) or tokens[i+1] not in (".", "(")):
                names.add(name)
            candidate = False
        if word in ("FROM", "JOIN"):
            from_depths.add(depth)
            candidate = True
        elif token == "," and depth in from_depths:
            candidate = True
        elif token == "(":
            depth += 1
        elif token == ")":
            from_depths.discard(depth)
            depth -= 1
        elif word in ("WHERE","GROUP","HAVING","ORDER","LIMIT","OFFSET","UNION","INTERSECT","EXCEPT",
                      "QUALIFY","WINDOW","SELECT","RETURNING"):
            from_depths.discard(depth)
        elif depth == 0 and word in ("INSERT","DELETE","UPDATE","CREATE","ALTER","DROP","COPY","MERGE"):
            return set()
    return names


def _has_sql(text):
    pos = 0
    while pos < len(text):
        if text[pos].isspace():
            pos += 1
        elif text.startswith("--", pos):
            pos = _SQL_TOKEN.match(text, pos).end()
        elif text.startswith("/*", pos):
            pos = _comment_end(text, pos + 2)
        else:
            return True
    return False


def statements(sql):
    if ";" not in sql:
        return [sql]
    start = 0
    parts = []
    for token in _tokens(sql):
        if token.group() == ";":
            part = sql[start:token.start()]
            if _has_sql(part):
                parts.append(part)
            start = token.end()
    if _has_sql(sql[start:]):
        parts.append(sql[start:])
    return parts or [sql]


def _binding(value, remote):
    if isinstance(value, int) and not -(1 << 63) <= value < 1 << 64:
        raise OverflowError("integer parameter exceeds the 64-bit integer range")
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise _ParameterDataValueError("decimal parameter must be finite")
        _, digits, exponent = value.as_tuple()
        scale = max(-exponent, 0)
        precision = max(len(digits) + max(exponent, 0), scale)
        if precision > 38:
            raise OverflowError("decimal parameter exceeds 38 digits")
        return format(value, "f"), f"CAST({{}} AS DECIMAL({precision},{scale}))"
    if isinstance(value, datetime):
        if value.utcoffset() is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return value.isoformat(sep=" "), "CAST({} AS TIMESTAMP)"
    if isinstance(value, date):
        return value.isoformat(), "CAST({} AS DATE)"
    if isinstance(value, UUID):
        return str(value), "{}"
    if isinstance(value, (list, tuple, dict)):
        try:
            encoded = json.dumps(value, allow_nan=False, separators=(",", ":"))
        except ValueError as exc:
            if "Out of range float" in str(exc):
                raise _ParameterDataValueError("Non-finite numeric parameter") from exc
            raise
        return encoded, "parse_json({})"
    if isinstance(value, memoryview):
        memoryview(value)
    if remote and isinstance(value, (bytes, bytearray, memoryview)):
        return bytes(value).hex(), "unhex({})"
    if isinstance(value, float):
        if not math.isfinite(value):
            raise _ParameterDataValueError("Non-finite numeric parameter")
        if remote:
            # Parse the round-trip text directly as DOUBLE, including signed zero.
            return repr(float(value)), "CAST({} AS DOUBLE)"
        return value, "{}"
    if value is not None and not isinstance(value, (int, str, bytes, bytearray, memoryview)):
        raise TypeError(f"unsupported SQL parameter type {type(value).__name__}")
    return value, "{}"


def _reject_colon_placeholder(token):
    raise ValueError(f"Colon placeholder '{token}' is not supported; use '${token[1:]}' instead")


def _reject_qmark_placeholder():
    raise ValueError("Question-mark placeholder '?' is not supported; use '$1', '$2', ... instead")


def referenced_params(sql, params):
    """Keep unused local bindings out of a routed SQL request."""
    if not isinstance(params, Mapping):
        return params
    used = set()
    for match in _tokens(sql):
        token = match.group()
        if token == "?":
            _reject_qmark_placeholder()
        elif token.startswith(":"):
            name = token[1:]
            if name in params or name.isdigit():
                _reject_colon_placeholder(token)
        elif token.startswith("$"):
            used.add(token[1:])
    return {name: value for name, value in params.items() if name in used}


def validate_no_placeholders(sql):
    """Reject unbound `$name` placeholders when a DB-API cursor receives no parameters."""
    if "$" not in sql:
        return
    for match in _tokens(sql):
        token = match.group()
        if token.startswith("$"):
            raise ValueError(f"Missing parameter '{token[1:]}'")


def prepare(sql, params, *, remote=False):
    if params is None:
        return sql, None
    positional = not isinstance(params, Mapping)
    if positional:
        if not isinstance(params, Sequence) or isinstance(params, (str, bytes, bytearray, memoryview)):
            raise TypeError("params must be a mapping or positional sequence")
        params = {str(i): value for i, value in enumerate(params, 1)}
    else:
        for name in params:
            _validate_param_name(name)
    bindings = {name: _binding(value, remote) for name, value in params.items()}
    values = {name: value for name, (value, _) in bindings.items()}
    needs_rewrite = positional or any(wrapper != "{}" for _, wrapper in bindings.values())
    if not needs_rewrite and ":" not in sql and "?" not in sql and "$" not in sql:
        return sql, values
    parts = []
    copied = 0
    positional_names = set()
    for match in _tokens(sql):
        token = match.group()
        if token == ";":
            continue
        if token == "?":
            _reject_qmark_placeholder()
        name = token[1:]
        if token.startswith(":"):
            if name in bindings or name.isdigit():
                _reject_colon_placeholder(token)
            continue
        if positional:
            if not name.isdigit() or name not in bindings:
                raise ValueError("positional parameter count does not match SQL")
            positional_names.add(name)
        elif name not in bindings:
            raise ValueError(f"Missing parameter '{name}'")
        if needs_rewrite and name in bindings:
            parts.extend((sql[copied:match.start()], " " + bindings[name][1].format("$" + name) + " "))
            copied = match.end()
    if positional and positional_names != params.keys():
        raise ValueError("positional parameter count does not match SQL")
    if not needs_rewrite:
        return sql, values
    parts.append(sql[copied:])
    return "".join(parts), values


def _column(value):
    if value is None:
        return b"n", [], 1
    if isinstance(value, bool):
        return b"b", [None, C.c_uint8(value)], 0
    if isinstance(value, int):
        if -(1 << 63) <= value < 1 << 63:
            return b"l", [None, C.c_int64(value)], 0
        if 0 <= value < 1 << 64:
            return b"L", [None, C.c_uint64(value)], 0
        raise OverflowError("integer parameter exceeds the 64-bit integer range")
    if isinstance(value, float):
        return b"g", [None, C.c_double(value)], 0
    if isinstance(value, (str, bytes, bytearray, memoryview)):
        data = value.encode("utf-8") if isinstance(value, str) else bytes(value)
        offsets = (C.c_int64 * 2)(0, len(data))
        return (b"U" if isinstance(value, str) else b"Z"), [None, offsets, C.create_string_buffer(data)], 0
    raise TypeError(f"unsupported SQL parameter type {type(value).__name__}")


class Parameters:
    def __init__(self, params):
        if not isinstance(params, Mapping):
            raise TypeError("params must be a mapping")
        schemas, arrays = [], []
        self.buffers = []
        for name, value in params.items():
            _validate_param_name(name)
            fmt, buffers, null_count = _column(value)
            self.buffers.extend(buffers)
            schema = ArrowSchema(format=fmt, name=name.encode("ascii"), flags=2)
            addresses = (C.c_void_p * len(buffers))(*[C.addressof(b) if b is not None else None for b in buffers])
            array = ArrowArray(length=1, null_count=null_count, n_buffers=len(buffers), buffers=addresses if buffers else None)
            schemas.append(C.pointer(schema))
            arrays.append(C.pointer(array))
        n = len(schemas)
        self.schema = ArrowSchema(format=b"+s", n_children=n, children=(SchemaPointer * n)(*schemas) if n else None)
        self.row = ArrowArray(length=1, n_buffers=1, buffers=(C.c_void_p * 1)(),
                              n_children=n, children=(ArrayPointer * n)(*arrays) if n else None)
