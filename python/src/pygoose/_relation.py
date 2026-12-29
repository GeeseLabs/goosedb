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

"""Pure-Python zero-dependency lazy relational query builder over GooseDB SQL."""

from __future__ import annotations

import atexit
import os
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, replace
from threading import RLock
from typing import TYPE_CHECKING, Any, TextIO

from .dbapi import NotSupportedError
from ._params import _SQL_TOKEN, _comment_end, _tokens, statements as _statements

if TYPE_CHECKING:
    from ._stream import QueryResult, SchemaField

_OPTION_KEY_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_SIMPLE_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_QUOTED_IDENT_RE = re.compile(r'^"(?:""|[^"])+"$')
_PARAM_NAME_RE = re.compile(r"^[A-Za-z0-9_]+$")
_IDENT_SCAN_RE = re.compile(
    r"""--[^\r\n]*|/\*|(?<!\w)[eE]'(?:\\.|''|[^'\\])*'|(?:'(?:''|[^'])*'|"(?:""|[^"])*"|`(?:``|[^`])*`)|"""
    r"""(?<![\w$])(?:\$(?:[A-Za-z_][A-Za-z_0-9]*)?\$)|[A-Za-z_][A-Za-z0-9_]*"""
)

_JOIN_KINDS = {
    "inner": "INNER JOIN",
    "left": "LEFT JOIN",
    "left outer": "LEFT JOIN",
    "right": "RIGHT JOIN",
    "right outer": "RIGHT JOIN",
    "full": "FULL OUTER JOIN",
    "full outer": "FULL OUTER JOIN",
    "outer": "FULL OUTER JOIN",
    "cross": "CROSS JOIN",
    "semi": "LEFT SEMI JOIN",
    "left semi": "LEFT SEMI JOIN",
    "anti": "LEFT ANTI JOIN",
    "left anti": "LEFT ANTI JOIN",
}


_READ_FUNCTIONS = {
    "parquet": "read_parquet",
    "csv": "read_csv",
    "tsv": "read_tsv",
    "json": "read_jsonl",
    "jsonl": "read_jsonl",
    "ndjson": "read_jsonl",
    "goose": "read_goose",
}
_READ_EXTENSIONS = {
    "parquet": "parquet",
    "pq": "parquet",
    "csv": "csv",
    "tsv": "tsv",
    "json": "json",
    "jsonl": "jsonl",
    "ndjson": "jsonl",
    "goose": "goose",
}
_WRITE_FORMATS = {
    "parquet": "PARQUET",
    "csv": "CSV",
    "json": "JSONL",
    "jsonl": "JSONL",
    "ndjson": "JSONL",
    "goose": "GOOSE",
}
_WRITE_EXTENSIONS = {
    "parquet": "parquet",
    "pq": "parquet",
    "csv": "csv",
    "json": "jsonl",
    "jsonl": "jsonl",
    "ndjson": "jsonl",
    "goose": "goose",
}
_COMPRESSION_SUFFIXES = (".gz", ".zst", ".zstd")


class _DefaultConnection:
    """Lazily opened in-memory Session backing module-level pygoose relation constructors."""

    def __init__(self) -> None:
        self._lock = RLock()
        self._session: Any = None
        self._registered_cleanup = False

    def _get_session(self) -> Any:
        with self._lock:
            if self._session is None:
                from . import connect

                self._session = connect(":memory:")
                if not self._registered_cleanup:
                    atexit.register(self._close)
                    self._registered_cleanup = True
            return self._session

    def _close(self) -> None:
        with self._lock:
            session, self._session = self._session, None
        if session is not None:
            session._close(cancel=False)

    def sql(self, sql: str, params: Any = None, *, timeout: float | int | None = None) -> QueryResult:
        root = self._get_session()
        session = root.fork()
        try:
            return session.sql(sql, params, timeout=timeout)
        finally:
            session._close(cancel=False)


_DEFAULT_SESSION = _DefaultConnection()


def _validate_text(value: Any, name: str, *, allow_empty: bool = False) -> str:
    if not isinstance(value, str):
        raise TypeError(f"{name} must be a string")
    if "\x00" in value:
        raise ValueError(f"{name} cannot contain NUL")
    if not allow_empty and not value.strip():
        raise ValueError(f"{name} must be a non-empty string")
    return value


def _quote_ident(name: str) -> str:
    if not isinstance(name, str):
        raise TypeError("Identifier must be a string")
    if not name or "\x00" in name:
        raise ValueError("Identifier must be non-empty and cannot contain NUL")
    return '"' + name.replace('"', '""') + '"'


def _parse_dotted_segments(name: str) -> list[str]:
    text = _validate_text(name, "Table name").strip()
    parts: list[str] = []
    buf: list[str] = []
    quoted = False
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        if ch == '"':
            if quoted and i + 1 < n and text[i + 1] == '"':
                buf.append('"')
                i += 2
                continue
            quoted = not quoted
            i += 1
            continue
        if ch == "." and not quoted:
            parts.append("".join(buf))
            buf.clear()
            i += 1
            continue
        buf.append(ch)
        i += 1
    if quoted:
        raise ValueError(f"Unclosed double quote in table name: {name!r}")
    parts.append("".join(buf))
    cleaned: list[str] = []
    for seg in parts:
        trimmed = seg.strip()
        if not trimmed:
            raise ValueError(f"Invalid table name with empty segment: {name!r}")
        cleaned.append(trimmed)
    return cleaned


def _quote_table_name(name: str) -> str:
    return ".".join(_quote_ident(seg) for seg in _parse_dotted_segments(name))


def _quote_string(value: str, *, name: str = "String value", allow_empty: bool = True) -> str:
    text = _validate_text(value, name, allow_empty=allow_empty)
    return "'" + text.replace("'", "''") + "'"


def _coerce_path_text(path: str | os.PathLike[str], *, name: str = "Path") -> str:
    try:
        text = os.fspath(path)
    except TypeError as exc:
        raise TypeError(f"{name} must be a string or os.PathLike") from exc
    if not isinstance(text, str):
        raise TypeError(f"{name} must be a string path")
    return _validate_text(text, name, allow_empty=False)


def _format_path(path: str | os.PathLike[str], *, name: str = "Path") -> str:
    return _quote_string(_coerce_path_text(path, name=name), name=name, allow_empty=False)


def _infer_format(path_text: str, extensions: Mapping[str, str]) -> str | None:
    clean = path_text.strip().split("?", 1)[0].split("#", 1)[0]
    if not clean or clean.endswith(("/", "\\")):
        return None
    last = clean.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
    lower = last.lower()
    for suffix in _COMPRESSION_SUFFIXES:
        if lower.endswith(suffix):
            lower = lower[: -len(suffix)]
            break
    stem, dot, ext = lower.rpartition(".")
    if not dot or not stem:
        return None
    return extensions.get(ext)


def _resolve_read_function(source: str | os.PathLike[str], fmt: str | None) -> tuple[str, str]:
    path_text = _coerce_path_text(source, name="Path")
    if fmt is not None:
        if not isinstance(fmt, str):
            raise TypeError("format must be a string or None")
        key = fmt.strip().lower()
        func = _READ_FUNCTIONS.get(key)
        if func is None:
            raise ValueError(
                f"Unsupported read format {fmt!r}; expected one of: "
                "parquet, csv, tsv, json, jsonl, goose"
            )
        return func, path_text
    inferred = _infer_format(path_text, _READ_EXTENSIONS)
    if inferred is None:
        raise ValueError(
            f"Cannot infer format from {path_text!r}; pass "
            "format='parquet'|'csv'|'tsv'|'json'|'jsonl'|'goose'"
        )
    return _READ_FUNCTIONS[inferred], path_text


def _resolve_write_format(target_text: str, fmt: str | None) -> str:
    if fmt is not None:
        if not isinstance(fmt, str):
            raise TypeError("format must be a string or None")
        key = fmt.strip().lower()
        resolved = _WRITE_FORMATS.get(key)
        if resolved is None:
            raise ValueError(
                f"Unsupported write format {fmt!r}; expected one of: "
                "parquet, csv, jsonl, goose"
            )
        return resolved
    inferred = _infer_format(target_text, _WRITE_EXTENSIONS)
    if inferred is None:
        raise ValueError(
            f"Cannot infer format from {target_text!r}; pass "
            "format='parquet'|'csv'|'jsonl'|'goose'"
        )
    return _WRITE_FORMATS[inferred]


def _format_option_value(key: str, value: Any) -> str:
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, str):
        return _quote_string(value, name=f"Option {key!r}", allow_empty=True)
    if isinstance(value, (list, tuple)):
        items = [_quote_string(v, name=f"Option {key!r} item", allow_empty=True) for v in value]
        return "[" + ", ".join(items) + "]"
    if isinstance(value, Mapping):
        pairs = [
            f"{_quote_string(k, name=f'Option {key!r} key', allow_empty=False)}: "
            f"{_quote_string(v, name=f'Option {key!r} value', allow_empty=False)}"
            for k, v in value.items()
        ]
        return "{" + ", ".join(pairs) + "}"
    raise TypeError(f"Unsupported option value type for {key!r}: {type(value).__name__}")


def _table_fn_from(func: str, path: str | os.PathLike[str], options: Mapping[str, Any]) -> str:
    args = [_format_path(path)]
    for key, value in options.items():
        if not isinstance(key, str) or not _OPTION_KEY_RE.fullmatch(key):
            raise ValueError(f"Invalid option name: {key!r}")
        args.append(f"{key} = {_format_option_value(key, value)}")
    return f"{func}({', '.join(args)})"


def _normalize_exprs(
    exprs: tuple[Any, ...],
    method: str,
    *,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    if len(exprs) == 1 and not isinstance(exprs[0], str) and isinstance(exprs[0], Iterable):
        items = tuple(exprs[0])
    else:
        items = exprs
    if not items and not allow_empty:
        raise ValueError(f"{method}() requires at least one expression")
    result: list[str] = []
    for item in items:
        result.append(_validate_text(item, f"{method}() expression").strip())
    return tuple(result)


def _normalize_columns(cols: tuple[Any, ...], method: str) -> tuple[str, ...]:
    if len(cols) == 1 and not isinstance(cols[0], str) and isinstance(cols[0], Iterable):
        items = tuple(cols[0])
    else:
        items = cols
    if not items:
        raise ValueError(f"{method}() requires at least one column name")
    result: list[str] = []
    for item in items:
        if not isinstance(item, str) or not item or "\x00" in item:
            raise ValueError(f"{method}() column names must be non-empty strings without NUL")
        result.append(item)
    return tuple(result)


def _normalize_non_negative_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an integer")
    if value < 0:
        raise ValueError(f"{name} must be non-negative")
    return value


def _validate_positional_placeholders(sql: str, count: int) -> None:
    expected = {str(i) for i in range(1, count + 1)}
    found: set[str] = set()
    for match in _tokens(sql):
        token = match.group()
        if token == ";":
            continue
        if token == "?":
            raise ValueError("Question-mark placeholder '?' is not supported; use '$1', '$2', ... instead")
        if token.startswith(":"):
            name = token[1:]
            if name.isdigit():
                raise ValueError(f"Colon placeholder '{token}' is not supported; use '${name}' instead")
            continue
        if token.startswith("$"):
            name = token[1:]
            if not name.isdigit() or name not in expected:
                raise ValueError("positional parameter count does not match SQL")
            found.add(name)
    if found != expected:
        raise ValueError("positional parameter count does not match SQL")


def _normalize_params(params: Any, *, sql: str | None = None) -> dict[str, Any]:
    if params is None:
        return {}
    if isinstance(params, Mapping):
        out: dict[str, Any] = {}
        for key, value in params.items():
            if not isinstance(key, str) or not _PARAM_NAME_RE.fullmatch(key):
                raise ValueError(f"Invalid parameter name: {key!r}")
            out[key] = value
        if sql is not None and (":" in sql or "?" in sql):
            for match in _tokens(sql):
                token = match.group()
                if token == "?":
                    raise ValueError(
                        "Question-mark placeholder '?' is not supported; use '$1', '$2', ... instead"
                    )
                if token.startswith(":"):
                    name = token[1:]
                    if name in out or name.isdigit():
                        raise ValueError(
                            f"Colon placeholder '{token}' is not supported; use '${name}' instead"
                        )
        return out
    if isinstance(params, Sequence) and not isinstance(params, (str, bytes, bytearray, memoryview)):
        if sql is not None:
            _validate_positional_placeholders(sql, len(params))
        return {str(i): value for i, value in enumerate(params, 1)}
    raise TypeError("params must be a mapping or positional sequence")


def _rename_sql_params(sql: str, mapping: Mapping[str, str]) -> str:
    if not mapping or "$" not in sql:
        return sql
    parts: list[str] = []
    copied = 0
    for match in _tokens(sql):
        token = match.group()
        if not token.startswith("$"):
            continue
        name = token[1:]
        replacement = mapping.get(name)
        if replacement is not None:
            parts.append(sql[copied : match.start()])
            parts.append("$" + replacement)
            copied = match.end()
    if copied == 0:
        return sql
    parts.append(sql[copied:])
    return "".join(parts)


def _merge_params(
    left_params: Mapping[str, Any],
    right_params: Mapping[str, Any],
    right_sqls: Sequence[str],
) -> tuple[dict[str, Any], list[str]]:
    if not right_params:
        return dict(left_params), list(right_sqls)
    if not left_params:
        return dict(right_params), list(right_sqls)
    merged = dict(left_params)
    used = set(merged) | set(right_params)
    rename: dict[str, str] = {}
    for key, value in right_params.items():
        if key not in merged:
            merged[key] = value
            continue
        if key.isdigit():
            idx = 1
            while str(idx) in used:
                idx += 1
            fresh = str(idx)
        else:
            suffix = 2
            while f"{key}_{suffix}" in used:
                suffix += 1
            fresh = f"{key}_{suffix}"
        used.add(fresh)
        rename[key] = fresh
        merged[fresh] = value
    if not rename:
        return merged, list(right_sqls)
    return merged, [_rename_sql_params(sql, rename) for sql in right_sqls]


def _replace_unquoted_idents(sql: str, mapping: Mapping[str, str]) -> str:
    if not mapping:
        return sql
    parts: list[str] = []
    copied = 0
    pos = 0
    while match := _IDENT_SCAN_RE.search(sql, pos):
        token = match.group()
        pos = match.end()
        if token == "/*":
            pos = _comment_end(sql, pos)
        elif token.startswith("--"):
            continue
        elif token.startswith("$") and token.endswith("$"):
            end = sql.find(token, pos)
            if end < 0:
                break
            pos = end + len(token)
        elif token[0] in ("'", '"', "`") or (len(token) > 1 and token[0] in ("e", "E") and token[1] == "'"):
            continue
        else:
            replacement = mapping.get(token)
            if replacement is not None:
                parts.append(sql[copied : match.start()])
                parts.append(replacement)
                copied = match.end()
    if copied == 0:
        return sql
    parts.append(sql[copied:])
    return "".join(parts)


def _has_top_level_as(expr: str) -> bool:
    """Return True if expr contains an unparenthesized top-level AS alias."""
    depth = 0
    pos = 0
    scanner = re.compile(_SQL_TOKEN.pattern + r"|[()]|[A-Za-z_][A-Za-z0-9_]*")
    while match := scanner.search(expr, pos):
        token = match.group()
        pos = match.end()
        if token == "/*":
            pos = _comment_end(expr, pos)
        elif token.startswith("--"):
            continue
        elif token.startswith("$") and token.endswith("$"):
            end = expr.find(token, pos)
            if end < 0:
                break
            pos = end + len(token)
        elif token == "(":
            depth += 1
        elif token == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and token.upper() == "AS":
            return True
    return False


def _next_cte_index(ctes: Sequence[tuple[str, str]]) -> int:
    highest = 0
    for name, _ in ctes:
        if name.startswith("_cte_"):
            tail = name[5:]
            if tail.isdigit():
                highest = max(highest, int(tail))
    return highest + 1


@dataclass(frozen=True)
class _QuerySpec:
    ctes: tuple[tuple[str, str], ...] = ()
    from_clause: str = ""
    distinct: str | None = None
    select: tuple[str, ...] = ("*",)
    where: tuple[str, ...] = ()
    group_by: tuple[str, ...] = ()
    order_by: tuple[str, ...] = ()
    limit: int | None = None
    offset: int | None = None
    is_raw: bool = False
    raw_sql: str | None = None
    is_summary: bool = False
    depth: int = 0

    def body_sql(self) -> str:
        if self.is_raw:
            assert self.raw_sql is not None
            return self.raw_sql
        if self.is_summary:
            assert self.raw_sql is not None
            parts = [self.raw_sql]
            if self.order_by:
                parts.append("ORDER BY " + ", ".join(self.order_by))
            if self.limit is not None:
                parts.append(f"LIMIT {self.limit}")
            if self.offset is not None:
                parts.append(f"OFFSET {self.offset}")
            return " ".join(parts)
        parts = ["SELECT"]
        if self.distinct is not None:
            parts.append(self.distinct)
        parts.append(", ".join(self.select))
        parts.append("FROM " + self.from_clause)
        if self.where:
            if len(self.where) == 1:
                parts.append("WHERE " + self.where[0])
            else:
                parts.append("WHERE " + " AND ".join(f"({pred})" for pred in self.where))
        if self.group_by:
            parts.append("GROUP BY " + ", ".join(self.group_by))
        if self.order_by:
            parts.append("ORDER BY " + ", ".join(self.order_by))
        if self.limit is not None:
            parts.append(f"LIMIT {self.limit}")
        if self.offset is not None:
            parts.append(f"OFFSET {self.offset}")
        return " ".join(parts)

    def to_sql(self) -> str:
        body = self.body_sql()
        if not self.ctes:
            return body
        cte_sql = ", ".join(f"{name} AS ({sql})" for name, sql in self.ctes)
        return f"WITH {cte_sql}\n{body}"

    def wrapped(self) -> _QuerySpec:
        if self.is_summary:
            raise NotSupportedError(
                "Cannot apply relational transforms after summarize(); "
                "use order_by()/limit() or materialize the summary first"
            )
        alias = f"_q{self.depth + 1}"
        return _QuerySpec(
            ctes=self.ctes,
            from_clause=f"({self.body_sql()}) AS {alias}",
            select=("*",),
            depth=self.depth + 1,
        )

    def is_plain_star(self) -> bool:
        return (
            not self.is_raw
            and not self.is_summary
            and self.select == ("*",)
            and not self.group_by
            and self.distinct is None
            and self.limit is None
            and self.offset is None
        )


class GroupedRelation:
    """Lazy grouped relation produced by Relation.group_by(*keys)."""

    __slots__ = ("_relation", "_keys")

    def __init__(self, relation: Relation, keys: tuple[str, ...]) -> None:
        self._relation = relation
        self._keys = keys

    def agg(self, *aggs: str, **named_aggs: str) -> Relation:
        """Compute aggregate expressions over the grouping keys."""
        pos = _normalize_exprs(aggs, "agg", allow_empty=bool(named_aggs))
        extra: list[str] = []
        for col, expr in named_aggs.items():
            extra.append(f"{_validate_text(expr, f'agg({col}=...)').strip()} AS {_quote_ident(col)}")
        agg_items = pos + tuple(extra)
        if not agg_items:
            raise ValueError("agg() requires at least one aggregate expression")

        spec = self._relation._spec
        if not (spec.is_plain_star() and not spec.order_by):
            spec = spec.wrapped()

        select_items = self._keys + agg_items
        group_exprs = tuple(
            str(idx) if _has_top_level_as(key) else key
            for idx, key in enumerate(self._keys, 1)
        )
        new_spec = replace(spec, select=select_items, group_by=group_exprs)
        return Relation(self._relation._session, new_spec, self._relation._params)


class Relation:
    """Immutable lazy relational query builder over any pygoose session."""

    __slots__ = ("_session", "_spec", "_params")

    def __init__(self, session: Any, spec: _QuerySpec, params: Mapping[str, Any] | None = None) -> None:
        self._session = session
        self._spec = spec
        self._params = dict(params) if params else {}

    @classmethod
    def _from_table(cls, session: Any, name: str) -> Relation:
        return cls(session, _QuerySpec(from_clause=_quote_table_name(name)))

    @classmethod
    def _from_read(
        cls,
        session: Any,
        source: str | os.PathLike[str],
        *,
        format: str | None = None,
        options: Mapping[str, Any] = (),
    ) -> Relation:
        func, path_text = _resolve_read_function(source, format)
        opts = dict(options) if options else {}
        return cls(session, _QuerySpec(from_clause=_table_fn_from(func, path_text, opts)))

    @classmethod
    def _from_sql(cls, session: Any, sql: str, params: Any = None) -> Relation:
        text = _validate_text(sql, "SQL").strip()
        stmts = _statements(text)
        if len(stmts) != 1 or not stmts[0].strip():
            raise ValueError("relation() expects a single non-empty SQL statement")
        body = stmts[0].strip()
        return cls(
            session,
            _QuerySpec(is_raw=True, raw_sql=body),
            _normalize_params(params, sql=body),
        )

    def __repr__(self) -> str:
        return f"Relation({self.sql()!r})"

    @property
    def params(self) -> dict[str, Any] | None:
        """Return a copy of the bound SQL parameters, or None if unparameterized."""
        return dict(self._params) if self._params else None

    def sql(self) -> str:
        """Compile and return the GooseDB SQL query string."""
        return self._spec.to_sql()

    def select(self, *exprs: str) -> Relation:
        """Project the specified SQL expressions."""
        items = _normalize_exprs(exprs, "select")
        spec = self._spec
        if not (spec.is_plain_star() and not spec.order_by):
            spec = spec.wrapped()
        return Relation(self._session, replace(spec, select=items), self._params)

    def filter(self, predicate: str, params: Any = None) -> Relation:
        """Filter rows matching the SQL boolean predicate."""
        pred = _validate_text(predicate, "filter() predicate").strip()
        extra = _normalize_params(params, sql=pred)
        spec = self._spec
        if not spec.is_plain_star():
            spec = spec.wrapped()
        merged_params, (pred,) = _merge_params(self._params, extra, (pred,))
        return Relation(self._session, replace(spec, where=spec.where + (pred,)), merged_params)

    def where(self, predicate: str, params: Any = None) -> Relation:
        """Alias for filter()."""
        return self.filter(predicate, params=params)

    def with_columns(self, _mapping: Mapping[str, str] | None = None, /, **exprs: str) -> Relation:
        """Append computed columns to the relation."""
        combined: dict[str, str] = {}
        if _mapping is not None:
            if not isinstance(_mapping, Mapping):
                raise TypeError("with_columns() positional argument must be a mapping")
            for k, v in _mapping.items():
                combined[k] = v
        combined.update(exprs)
        if not combined:
            raise ValueError("with_columns() requires at least one column expression")
        additions = tuple(
            f"{_validate_text(expr, f'with_columns({name}=...)').strip()} AS {_quote_ident(name)}"
            for name, expr in combined.items()
        )
        spec = self._spec
        if not (spec.is_plain_star() and not spec.order_by):
            spec = spec.wrapped()
        return Relation(self._session, replace(spec, select=("*",) + additions), self._params)

    def drop(self, *cols: str) -> Relation:
        """Remove one or more columns using SELECT * EXCLUDE (...)."""
        names = _normalize_columns(cols, "drop")
        excluded = ", ".join(_quote_ident(c) for c in names)
        spec = self._spec
        if not (spec.is_plain_star() and not spec.order_by):
            spec = spec.wrapped()
        return Relation(self._session, replace(spec, select=(f"* EXCLUDE ({excluded})",)), self._params)

    def rename(self, mapping: Mapping[str, str]) -> Relation:
        """Rename columns in place using SELECT * RENAME (...)."""
        if not isinstance(mapping, Mapping) or not mapping:
            raise ValueError("rename() requires a non-empty {old: new} mapping")
        seen_old: set[str] = set()
        seen_new: set[str] = set()
        clauses: list[str] = []
        for old, new in mapping.items():
            if not isinstance(old, str) or not old or "\x00" in old:
                raise ValueError("rename() column names must be non-empty strings without NUL")
            if not isinstance(new, str) or not new or "\x00" in new:
                raise ValueError("rename() column names must be non-empty strings without NUL")
            if old in seen_old:
                raise ValueError(f"Duplicate source column in rename(): {old!r}")
            if new in seen_new:
                raise ValueError(f"Duplicate target column in rename(): {new!r}")
            seen_old.add(old)
            seen_new.add(new)
            clauses.append(f"{_quote_ident(old)} AS {_quote_ident(new)}")
        spec = self._spec
        if not (spec.is_plain_star() and not spec.order_by):
            spec = spec.wrapped()
        return Relation(
            self._session,
            replace(spec, select=(f"* RENAME ({', '.join(clauses)})",)),
            self._params,
        )

    def group_by(self, *keys: str) -> GroupedRelation:
        """Group rows by key expressions; follow with .agg(...)."""
        if self._spec.is_summary:
            raise NotSupportedError("Cannot group_by() after summarize()")
        norm_keys = _normalize_exprs(keys, "group_by", allow_empty=True)
        return GroupedRelation(self, norm_keys)

    def join(
        self,
        other: Relation,
        on: str | Sequence[str] | Mapping[str, str] | None = None,
        how: str = "inner",
        *,
        left_on: str | Sequence[str] | None = None,
        right_on: str | Sequence[str] | None = None,
    ) -> Relation:
        """Join with another Relation, hoisting both inputs into top-level CTEs."""
        if not isinstance(other, Relation):
            raise TypeError("join() requires another Relation")
        if self._spec.is_summary or other._spec.is_summary:
            raise NotSupportedError("Cannot join a summarize() relation directly")

        session = self._resolve_join_session(other)
        how_key = _validate_text(how, "join() how").strip().lower()
        how_key = " ".join(how_key.split())
        join_sql = _JOIN_KINDS.get(how_key)
        if join_sql is None:
            raise ValueError(
                f"Unsupported join type {how!r}; expected one of: "
                "inner, left, right, full, cross, semi, anti"
            )

        is_cross = join_sql == "CROSS JOIN"
        has_pair = left_on is not None or right_on is not None
        if is_cross:
            if on is not None or has_pair:
                raise ValueError("Cross join does not accept on, left_on, or right_on")
        else:
            if on is not None and has_pair:
                raise ValueError("Specify either on or left_on/right_on, not both")
            if on is None and (left_on is None or right_on is None):
                raise ValueError("Non-cross join requires on or both left_on and right_on")

        # Merge bound SQL parameters cleanly without colliding names/positions.
        right_cte_bodies = [body for _, body in other._spec.ctes]
        right_body = other._spec.body_sql()
        merged_params, rewritten = _merge_params(
            self._params, other._params, [*right_cte_bodies, right_body]
        )
        rewritten_right_ctes = [
            (name, body) for (name, _), body in zip(other._spec.ctes, rewritten[:-1])
        ]
        rewritten_right_body = rewritten[-1]

        # Hoist left & right CTEs with collision-free internal names.
        ctes: list[tuple[str, str]] = list(self._spec.ctes)
        next_idx = _next_cte_index(ctes)

        left_names = {name for name, _ in ctes}
        cte_rename: dict[str, str] = {}
        for name, body in rewritten_right_ctes:
            target = name
            if target in left_names:
                target = f"_cte_{next_idx}"
                next_idx += 1
                cte_rename[name] = target
            left_names.add(target)
            ctes.append((target, _replace_unquoted_idents(body, cte_rename)))
        rewritten_right_body = _replace_unquoted_idents(rewritten_right_body, cte_rename)

        next_idx = max(next_idx, _next_cte_index(ctes))
        left_alias = f"_cte_{next_idx}"
        right_alias = f"_cte_{next_idx + 1}"
        ctes.append((left_alias, self._spec.body_sql()))
        ctes.append((right_alias, rewritten_right_body))

        constraint = self._build_join_constraint(
            left_alias, right_alias, is_cross=is_cross, on=on, left_on=left_on, right_on=right_on
        )
        from_clause = (
            f"{left_alias} {join_sql} {right_alias}"
            if not constraint
            else f"{left_alias} {join_sql} {right_alias} {constraint}"
        )
        return Relation(
            session,
            _QuerySpec(ctes=tuple(ctes), from_clause=from_clause),
            merged_params,
        )

    def _resolve_join_session(self, other: Relation) -> Any:
        if self._session is other._session:
            return self._session
        if self._session is _DEFAULT_SESSION:
            return other._session
        if other._session is _DEFAULT_SESSION:
            return self._session
        raise ValueError("Cannot join relations bound to different sessions")

    @staticmethod
    def _build_join_constraint(
        left_alias: str,
        right_alias: str,
        *,
        is_cross: bool,
        on: str | Sequence[str] | Mapping[str, str] | None,
        left_on: str | Sequence[str] | None,
        right_on: str | Sequence[str] | None,
    ) -> str:
        if is_cross:
            return ""
        if left_on is not None or right_on is not None:
            l_cols = [left_on] if isinstance(left_on, str) else list(left_on or ())
            r_cols = [right_on] if isinstance(right_on, str) else list(right_on or ())
            if not l_cols or len(l_cols) != len(r_cols):
                raise ValueError("left_on and right_on must be non-empty and have the same length")
            preds = [
                f"{left_alias}.{_quote_ident(left)} = {right_alias}.{_quote_ident(right)}"
                for left, right in zip(l_cols, r_cols)
            ]
            return "ON " + " AND ".join(preds)
        if isinstance(on, Mapping):
            if not on:
                raise ValueError("join() on mapping must be non-empty")
            preds = [
                f"{left_alias}.{_quote_ident(left)} = {right_alias}.{_quote_ident(right)}"
                for left, right in on.items()
            ]
            return "ON " + " AND ".join(preds)
        if isinstance(on, str):
            text = _validate_text(on, "join() on").strip()
            if _SIMPLE_IDENT_RE.fullmatch(text):
                return f"USING ({_quote_ident(text)})"
            if _QUOTED_IDENT_RE.fullmatch(text):
                return f"USING ({text})"
            return f"ON ({text})"
        if isinstance(on, Sequence) and not isinstance(on, (bytes, bytearray)):
            cols = _normalize_columns(tuple(on), "join")
            return "USING (" + ", ".join(_quote_ident(c) for c in cols) + ")"
        raise TypeError("join() on must be a column name, SQL predicate, sequence of columns, or mapping")

    def order_by(self, *exprs: str) -> Relation:
        """Order rows by one or more SQL ordering expressions."""
        items = _normalize_exprs(exprs, "order_by")
        spec = self._spec
        if spec.is_summary:
            if spec.order_by or spec.limit is not None or spec.offset is not None:
                raise NotSupportedError("Cannot apply multiple order_by()/limit() clauses after summarize()")
            return Relation(self._session, replace(spec, order_by=items), self._params)
        if spec.is_raw or spec.order_by or spec.limit is not None or spec.offset is not None:
            spec = spec.wrapped()
        return Relation(self._session, replace(spec, order_by=items), self._params)

    def distinct(self, *on: str) -> Relation:
        """Deduplicate rows (SELECT DISTINCT, or SELECT DISTINCT ON (...))."""
        on_exprs = _normalize_exprs(on, "distinct", allow_empty=True)
        clause = f"DISTINCT ON ({', '.join(on_exprs)})" if on_exprs else "DISTINCT"
        spec = self._spec
        if (
            spec.is_raw
            or spec.is_summary
            or spec.distinct is not None
            or spec.limit is not None
            or spec.offset is not None
            or (spec.order_by and not on_exprs)
        ):
            spec = spec.wrapped()
        return Relation(self._session, replace(spec, distinct=clause), self._params)

    def limit(self, n: int, offset: int = 0) -> Relation:
        """Limit the number of returned rows, with optional non-negative offset."""
        limit_val = _normalize_non_negative_int(n, "limit")
        offset_val = _normalize_non_negative_int(offset, "offset")
        spec = self._spec
        if spec.is_summary:
            if spec.limit is not None or spec.offset is not None:
                raise NotSupportedError("Cannot apply multiple limit() clauses after summarize()")
            return Relation(
                self._session,
                replace(spec, limit=limit_val, offset=offset_val if offset_val else None),
                self._params,
            )
        if spec.is_raw or spec.limit is not None or spec.offset is not None:
            spec = spec.wrapped()
        return Relation(
            self._session,
            replace(spec, limit=limit_val, offset=offset_val if offset_val else None),
            self._params,
        )

    def summarize(self) -> Relation:
        """Return a lazy column statistics summary using GooseDB SUMMARIZE."""
        if self._spec.is_summary:
            return self
        summary_body = f"SUMMARIZE ({self._spec.body_sql()}) AS _goose_summary"
        return Relation(
            self._session,
            _QuerySpec(ctes=self._spec.ctes, is_summary=True, raw_sql=summary_body),
            self._params,
        )

    def describe(self) -> Relation:
        """Return a lazy descriptive summary of columns and statistics (alias for summarize())."""
        return self.summarize()

    def _run(self, sql: str, *, timeout: float | int | None = None) -> QueryResult:
        params = self._params if self._params else None
        if timeout is None:
            return self._session.sql(sql, params)
        return self._session.sql(sql, params, timeout=timeout)

    def explain(
        self,
        analyze: bool = False,
        verbose: bool = False,
        *,
        format: str | None = None,
        timeout: float | int | None = None,
    ) -> str:
        """Return the logical/physical query plan without (or with, if analyze=True) executing."""
        if not isinstance(analyze, bool):
            raise TypeError("analyze must be a bool")
        if not isinstance(verbose, bool):
            raise TypeError("verbose must be a bool")
        parts = ["EXPLAIN"]
        if analyze:
            parts.append("ANALYZE")
        if verbose:
            parts.append("VERBOSE")
        if format is not None:
            fmt = _validate_text(format, "format").strip().upper()
            if fmt not in ("TEXT", "JSON"):
                raise ValueError("explain() format must be 'text' or 'json'")
            parts.extend(("FORMAT", fmt))
        parts.append(self.sql())
        rows = self._run(" ".join(parts), timeout=timeout).fetchall()
        return "\n".join(str(row[0]) for row in rows)

    def execute(self, timeout: float | int | None = None) -> QueryResult:
        """Execute the compiled query and return a streaming QueryResult."""
        return self._run(self.sql(), timeout=timeout)

    @property
    def schema(self) -> tuple[SchemaField, ...]:
        """Inspect output column metadata via a zero-row execution."""
        if self._spec.is_summary:
            zero_sql = replace(self._spec, limit=0, offset=None).to_sql()
            return self._run(zero_sql).schema
        return self.limit(0).execute().schema

    @property
    def columns(self) -> tuple[str, ...]:
        """Return output column names in order."""
        return tuple(field.name for field in self.schema)

    def show(
        self,
        max_rows: int = 20,
        *,
        file: TextIO | None = None,
        timeout: float | int | None = None,
    ) -> None:
        """Execute and print a bounded preview table."""
        self.execute(timeout=timeout).show(max_rows, file=file)

    def format_table(
        self,
        max_rows: int = 20,
        *,
        timeout: float | int | None = None,
    ) -> str:
        """Execute and render a bounded ASCII preview table."""
        return self.execute(timeout=timeout).format_table(max_rows)

    def _repr_html_(self) -> str:
        return self.execute()._repr_html_()

    def fetchall(self, *, timeout: float | int | None = None) -> list[tuple]:
        """Execute and materialize all rows as Python tuples."""
        return self.execute(timeout=timeout).fetchall()

    def fetchone(self, *, timeout: float | int | None = None) -> tuple | None:
        """Execute and return the first row, or None if empty."""
        return self.execute(timeout=timeout).fetchone()

    def fetchmany(self, n: int = 1, *, timeout: float | int | None = None) -> list[tuple]:
        """Execute and return up to n rows."""
        return self.execute(timeout=timeout).fetchmany(n)

    def to_arrow(self, *, timeout: float | int | None = None) -> Any:
        """Execute and export as a pyarrow.Table."""
        return self.execute(timeout=timeout).to_arrow()

    def to_polars(self, *, timeout: float | int | None = None) -> Any:
        """Execute and export as a polars.DataFrame."""
        return self.execute(timeout=timeout).to_polars()

    def to_pandas(self, *, timeout: float | int | None = None, **kwargs: Any) -> Any:
        """Execute and export as a pandas.DataFrame."""
        return self.execute(timeout=timeout).to_pandas(**kwargs)

    def to_pylist(self, *, timeout: float | int | None = None) -> list[dict[str, Any]]:
        """Execute and materialize rows as a list of dictionaries."""
        return self.execute(timeout=timeout).to_pylist()

    def to_pydict(self, *, timeout: float | int | None = None) -> dict[str, list[Any]]:
        """Execute and materialize columns as a dictionary of Python lists."""
        return self.execute(timeout=timeout).to_pydict()

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        """Export an Arrow C Stream PyCapsule for zero-copy consumers (PyArrow, Polars)."""
        return self.execute().__arrow_c_stream__(requested_schema)

    def _write_sink(
        self,
        fmt: str,
        path: str | os.PathLike[str],
        *,
        overwrite: bool = True,
        options: Mapping[str, Any],
        timeout: float | int | None = None,
    ) -> None:
        if self._spec.is_summary:
            raise NotSupportedError("Cannot write a summarize() relation directly with COPY")
        if not isinstance(overwrite, bool):
            raise TypeError("overwrite must be a bool")
        opts = [f"FORMAT {fmt}", "OVERWRITE TRUE" if overwrite else "OVERWRITE FALSE"]
        for key, value in options.items():
            if not isinstance(key, str) or not _OPTION_KEY_RE.fullmatch(key):
                raise ValueError(f"Invalid write option name: {key!r}")
            if key.lower() in ("format", "overwrite"):
                raise ValueError(
                    f"Use the explicit {key.lower()}= keyword argument instead of {key!r}"
                )
            if value is None:
                continue
            opts.append(f"{key.upper()} {_format_option_value(key, value)}")
        copy_sql = f"COPY ({self.sql()}) TO {_format_path(path)} WITH ({', '.join(opts)})"
        self._run(copy_sql, timeout=timeout).fetchall()

    def write(
        self,
        target: str | os.PathLike[str],
        *,
        format: str | None = None,
        overwrite: bool = True,
        timeout: float | int | None = None,
        **options: Any,
    ) -> None:
        """Write the relation directly to a file or directory via COPY."""
        if self._spec.is_summary:
            raise NotSupportedError("Cannot write a summarize() relation directly with COPY")
        if not isinstance(overwrite, bool):
            raise TypeError("overwrite must be a bool")
        target_text = _coerce_path_text(target, name="Path")
        write_fmt = _resolve_write_format(target_text, format)
        self._write_sink(
            write_fmt,
            target_text,
            overwrite=overwrite,
            options=options,
            timeout=timeout,
        )
