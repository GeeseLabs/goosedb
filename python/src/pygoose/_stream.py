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

"""Ownership and materialization for the Arrow C Stream ABI."""

from __future__ import annotations

import ctypes as C
import json
import re
from collections import deque
from functools import cached_property
from html import escape
from itertools import islice, pairwise
from operator import index
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from struct import iter_unpack
from sys import byteorder, maxsize
from threading import Lock
from typing import Iterator, TextIO
from unicodedata import combining, east_asian_width

from ._ffi import ArrowArray, ArrowArrayStream, ArrowSchema, GooseError, StreamPointer, error_fields

_STREAM_CAPSULE_NAME = b"arrow_array_stream"
_LIVE_STREAMS: dict[int, ArrowArrayStream] = {}

_capsule_new = C.pythonapi.PyCapsule_New
_capsule_new.argtypes = (C.c_void_p, C.c_char_p, C.c_void_p)
_capsule_new.restype = C.py_object
_capsule_get = C.pythonapi.PyCapsule_GetPointer
_capsule_get.argtypes = (C.c_void_p, C.c_char_p)
_capsule_get.restype = C.c_void_p
_capsule_valid = C.pythonapi.PyCapsule_IsValid
_capsule_valid.argtypes = (C.c_void_p, C.c_char_p)
_capsule_valid.restype = C.c_int


@C.CFUNCTYPE(None, C.c_void_p)
def _release_capsule(
    capsule: int,
    is_valid=_capsule_valid,
    get_pointer=_capsule_get,
    streams=_LIVE_STREAMS,
    name=_STREAM_CAPSULE_NAME,
    byref=C.byref,
) -> None:
    # The capsule is already deallocating. A raw PyObject* avoids creating a new
    # Python reference to it inside the callback.
    if is_valid(capsule, name):
        stream = streams.pop(get_pointer(capsule, name), None)
        if stream is not None and stream.release:
            stream.release(byref(stream))


def capsule_pointer(capsule: object) -> StreamPointer:
    # The caller keeps this Python object alive until the native import returns.
    address = id(capsule)
    if not _capsule_valid(address, _STREAM_CAPSULE_NAME):
        raise TypeError("Expected an Arrow stream producer or an arrow_array_stream capsule")
    pointer = C.cast(_capsule_get(address, _STREAM_CAPSULE_NAME), StreamPointer)
    if not pointer.contents.release:
        raise GooseError("Arrow stream was already consumed")
    return pointer


@dataclass(frozen=True)
class SchemaField:
    """A field in a query result's Arrow schema."""

    name: str
    format: str
    nullable: bool
    metadata: dict[str, str]

    @cached_property
    def timestamp_zone(self):
        name = self.format[4:]
        return _timestamp_zone(name) if name else None


def _read_metadata(address: int | None) -> dict[str, str]:
    if not address:
        return {}
    count = C.c_int32.from_address(address).value
    address += C.sizeof(C.c_int32)
    metadata = {}
    for _ in range(count):
        key_len = C.c_int32.from_address(address).value
        address += C.sizeof(C.c_int32)
        key = C.string_at(address, key_len).decode("utf-8")
        address += key_len
        val_len = C.c_int32.from_address(address).value
        address += C.sizeof(C.c_int32)
        metadata[key] = C.string_at(address, val_len).decode("utf-8")
        address += val_len
    return metadata


def _stream_error(stream: ArrowArrayStream, what: str) -> GooseError:
    from ._ipc import _owners
    failure = getattr(_owners.get(stream.private_data), "failure", None)
    if failure is not None:
        return failure
    message = stream.get_last_error(C.byref(stream)) if stream.get_last_error else None
    text = message.decode("utf-8", errors="replace") if message else what
    if text.startswith("GooseError:"):
        try:
            report = json.loads(text.removeprefix("GooseError:"))
            if isinstance(report, dict) and isinstance(report.get("error"), str):
                return GooseError(report["error"], **error_fields(report))
        except (ValueError, KeyError, TypeError):
            pass
    return GooseError(text)


def _read_schema(stream: ArrowArrayStream) -> tuple[SchemaField, ...]:
    schema = ArrowSchema()
    try:
        if stream.get_schema(C.byref(stream), C.byref(schema)):
            raise _stream_error(stream, "Could not read the Arrow stream schema")
        if schema.format != b"+s":
            raise GooseError("Expected an Arrow struct schema")
        return tuple(
            SchemaField(
                (child.name or b"").decode("utf-8"),
                (child.format or b"").decode("ascii"),
                bool(child.flags & 2),
                _read_metadata(child.metadata),
            )
            for child in (schema.children[i].contents for i in range(schema.n_children))
        )
    finally:
        if schema.release:
            schema.release(C.byref(schema))


_PRIMITIVES = {
    "c": C.c_int8,
    "s": C.c_int16,
    "i": C.c_int32,
    "l": C.c_int64,
    "C": C.c_uint8,
    "S": C.c_uint16,
    "I": C.c_uint32,
    "L": C.c_uint64,
    "f": C.c_float,
    "g": C.c_double,
}
_EPOCH_DATE = date(1970, 1, 1)
_EPOCH_DATETIME = datetime(1970, 1, 1)


def _bit(address: int, index: int) -> bool:
    return bool(C.c_uint8.from_address(address + index // 8).value & (1 << (index % 8)))


def _valid(array: ArrowArray, index: int) -> bool:
    valid = array.buffers[0] if array.n_buffers and array.null_count != 0 else None
    return not valid or _bit(valid, index)


def _timestamp_zone(name):
    if name in ("UTC", "Z"):
        return timezone.utc
    match = re.fullmatch(r"([+-])(\d{2})(?::?(\d{2}))?", name)
    if match:
        hours, minutes = int(match[2]), int(match[3] or "0")
        if hours >= 24 or minutes >= 60:
            raise GooseError(f"Invalid Arrow timezone offset {name!r}")
        delta = timedelta(hours=hours, minutes=minutes)
        return timezone(-delta if match[1] == "-" else delta)
    from zoneinfo import ZoneInfo
    return ZoneInfo(name)


def _bytes_decoder(field):
    if field.format in ("z", "Z", "vz"):
        return bytes
    return json.loads if field.metadata.get("ARROW:extension:name") == "goose.variant_json" else bytes.decode


def _value_reader(field: SchemaField, array: ArrowArray):
    """Resolve Arrow buffer layout once per batch. Indices include the child's offset."""
    fmt = field.format
    if fmt == "n":
        return lambda index: None
    if array.null_count == array.length and array.length:
        return lambda index: None
    payload = array.buffers[1]
    prim = _PRIMITIVES.get(fmt)
    if prim is not None:
        return C.cast(payload, C.POINTER(prim)).__getitem__
    if fmt == "b":
        return lambda i: _bit(payload, i)
    if fmt in ("u", "U", "z", "Z", "vu", "vz"):
        decode = _bytes_decoder(field)
        if fmt in ("vu", "vz"):
            return lambda i: decode(_view_bytes(array, payload + 16 * i))
        offsets = C.cast(payload, C.POINTER(C.c_int64 if fmt.isupper() else C.c_int32))
        data = array.buffers[2] or 0
        def read_bytes(i):
            start, end = offsets[i], offsets[i + 1]
            if start < 0 or end < start or (end > start and not data):
                raise GooseError("Invalid Arrow byte offsets")
            return decode(C.string_at(data + start, end - start) if end > start else b"")
        return read_bytes
    return lambda i: _temporal_or_decimal(field, payload, i)


def _column_values(field, child, positions):
    """Read a complete column while the result batch owns its buffers."""
    start, stop = child.offset + positions.start, child.offset + positions.stop
    if field.format == "n" or child.null_count == child.length:
        return [None] * len(positions)

    valid = None
    if child.null_count != 0 and child.buffers[0]:
        first_byte = start // 8
        bitmap = C.string_at(child.buffers[0] + first_byte, (stop + 7) // 8 - first_byte)
        valid = [bool(bitmap[i // 8 - first_byte] & (1 << (i % 8))) for i in range(start, stop)]

    primitive = _PRIMITIVES.get(field.format)
    if primitive is not None:
        values = C.cast(child.buffers[1], C.POINTER(primitive))[start:stop]
        if valid is not None:
            return [v if present else None for v, present in zip(values, valid)]
        return values
    if field.format in ("u", "U", "z", "Z"):
        offset_type = C.c_int64 if field.format.isupper() else C.c_int32
        offsets = C.cast(child.buffers[1], C.POINTER(offset_type))[start:stop + 1]
        first, last = offsets[0], offsets[-1]
        data = child.buffers[2] or 0
        if 0 <= first <= last and last - first <= 1024 * 1024 and (data or last == first):
            # Read a bounded span in one call across the Python/C boundary.
            slab = C.string_at(data + first, last - first) if last > first else b""
            decode = _bytes_decoder(field)
            values = []
            for position, (left, right) in enumerate(pairwise(offsets)):
                if right < left or right > last:
                    raise GooseError("Invalid Arrow byte offsets")
                values.append(decode(slab[left - first:right - first])
                              if valid is None or valid[position] else None)
            return values
    if field.format.startswith("d:"):
        # Read signed decimal128 coefficients without a ctypes call per cell.
        exponent = f"e{-int(field.format.split(',')[1])}"
        slab = (C.c_ubyte * (len(positions) * 16)).from_address(child.buffers[1] + start * 16)
        if byteorder == "little":
            coefficients = (hi << 64 | lo for lo, hi in iter_unpack("<Qq", slab))
        else:
            coefficients = (hi << 64 | lo for hi, lo in iter_unpack(">qQ", slab))
        return [Decimal(f"{n}{exponent}") if valid is None or valid[i] else None
                for i, n in enumerate(coefficients)]

    read = _value_reader(field, child)
    if valid is None:
        return map(read, range(start, stop))
    return [read(i) if present else None for i, present in zip(range(start, stop), valid)]


def _view_bytes(array, view):
    size = C.c_int32.from_address(view).value
    if size < 0:
        raise GooseError("Negative Arrow byte view length")
    if size <= 12:
        data = C.string_at(view + 4, size)
    else:
        buf = C.c_int32.from_address(view + 8).value
        offset = C.c_int32.from_address(view + 12).value
        if not 0 <= buf < array.n_buffers - 3 or offset < 0:
            raise GooseError("Invalid Arrow byte view extent")
        limit = C.cast(array.buffers[array.n_buffers - 1], C.POINTER(C.c_int64))[buf]
        if offset + size > limit:
            raise GooseError("Arrow byte view exceeds its data buffer")
        data = C.string_at(array.buffers[2 + buf] + offset, size)
    return data


def _temporal_or_decimal(field, payload, index):
    fmt = field.format
    if fmt.startswith("d:"):
        scale = int(fmt.split(",")[1])
        coefficient = int.from_bytes(C.string_at(payload + index * 16, 16), byteorder, signed=True)
        digits = tuple(map(int, str(abs(coefficient))))
        return Decimal((int(coefficient < 0), digits, -scale))
    if fmt == "tdD":
        days = C.c_int32.from_address(payload + index * 4).value
        return _EPOCH_DATE + timedelta(days=days)
    if fmt == "tdm":
        millis = C.c_int64.from_address(payload + index * 8).value
        return (_EPOCH_DATETIME + timedelta(milliseconds=millis)).date()
    if fmt.startswith("ts") and fmt[3:4] == ":":
        micros = C.c_int64.from_address(payload + index * 8).value
        unit = fmt[2]
        if unit == "n":
            micros //= 1000
        else:
            micros *= {"s": 1_000_000, "m": 1000, "u": 1}[unit]
        result = _EPOCH_DATETIME + timedelta(microseconds=micros)
        if field.timestamp_zone is not None:
            result = result.replace(tzinfo=timezone.utc).astimezone(field.timestamp_zone)
        return result
    raise GooseError(f"Unsupported Arrow result type {fmt!r}")


_TYPE_NAMES = {
    "n": "null", "b": "bool", "c": "int8", "s": "int16", "i": "int32", "l": "int64",
    "C": "uint8", "S": "uint16", "I": "uint32", "L": "uint64", "f": "float32",
    "g": "float64", "u": "utf8", "U": "large_utf8", "z": "binary", "Z": "large_binary",
    "vu": "utf8_view", "vz": "binary_view", "tdD": "date32", "tdm": "date64",
}


def _type_name(field: SchemaField) -> str:
    if field.metadata.get("ARROW:extension:name") == "goose.variant_json":
        return "variant"
    fmt = field.format
    if fmt.startswith("d:"):
        return f"decimal({fmt[2:]})"
    if fmt.startswith("ts") and fmt[3:4] == ":":
        unit = {"s": "s", "m": "ms", "u": "us", "n": "ns"}.get(fmt[2], fmt[2])
        return f"timestamp[{unit}{', ' + fmt[4:] if fmt[4:] else ''}]"
    return _TYPE_NAMES.get(fmt, fmt)


def _cell_text(value: object) -> str:
    if value is None:
        return "NULL"
    text = str(value)
    return "".join(ch if ch.isprintable() else ascii(ch)[1:-1] for ch in text)


def _width(text: str) -> int:
    return sum(2 if east_asian_width(ch) in {"W", "F"} else 1 for ch in text if not combining(ch))


def _require_optional(package: str, method: str):
    try:
        return __import__(package)
    except ImportError as exc:
        raise ImportError(
            f"{package} is required for {method}. Install it with: pip install {package}"
        ) from exc


def _require_pandas_deps(method: str):
    missing: list[str] = []
    pd = pa = None
    first_exc: ImportError | None = None
    try:
        import pandas as pd
    except ImportError as exc:
        missing.append("pandas")
        first_exc = exc
    try:
        import pyarrow as pa
    except ImportError as exc:
        missing.append("pyarrow")
        if first_exc is None:
            first_exc = exc
    if missing:
        if len(missing) == 1:
            pkg = missing[0]
            raise ImportError(
                f"{pkg} is required for {method}. Install it with: pip install {pkg}"
            ) from first_exc
        pkgs = " ".join(missing)
        raise ImportError(
            f"pandas and pyarrow are required for {method}. Install them with: pip install {pkgs}"
        ) from first_exc
    return pd, pa


class QueryResult:
    """A single-pass Arrow stream returned by a session query."""

    def __init__(self, stream: ArrowArrayStream) -> None:
        self._stream: ArrowArrayStream | None = stream
        self._schema: tuple[SchemaField, ...] | None = None
        self._lock = Lock()
        self._prefix = deque()
        self._prefix_rows = 0
        self._preview_error: str | None = None
        self._eof = False
        self._cursor = None

    def __del__(self) -> None:
        self._release()

    def _release(self, byref=C.byref) -> None:
        prefix = getattr(self, "_prefix", None)
        while prefix:
            batch = prefix.popleft()
            if batch.release:
                batch.release(byref(batch))
        self._prefix_rows = 0
        stream = getattr(self, "_stream", None)
        self._stream = None
        if stream is not None and stream.release:
            stream.release(byref(stream))

    def _require_stream(self) -> ArrowArrayStream:
        if self._preview_error is not None:
            raise GooseError(self._preview_error)
        if self._stream is None:
            raise GooseError("Query result was already consumed")
        return self._stream

    def _take_stream(self):
        stream = self._require_stream()
        if self._prefix:
            from ._ipc import PrefixedReader
            stream = PrefixedReader(stream, self._prefix).stream()
            self._prefix = deque()
        self._stream = None
        return stream

    def _cached_schema(self) -> tuple[SchemaField, ...]:
        # The caller holds the ownership lock during get_schema.
        if self._schema is None:
            self._schema = _read_schema(self._require_stream())
        return self._schema

    @property
    def schema(self) -> tuple[SchemaField, ...]:
        with self._lock:
            return self._cached_schema()

    @property
    def columns(self) -> tuple[str, ...]:
        """Column names in result order, including duplicates."""
        return tuple(field.name for field in self.schema)

    def __repr__(self) -> str:
        with self._lock:
            schema = self._cached_schema()
            state = "consumed" if self._stream is None else "unconsumed"
        fields = ", ".join(f"{_cell_text(field.name)}: {_type_name(field)}" for field in schema)
        return f"<QueryResult columns=[{fields}] {state}>"

    def __arrow_c_stream__(self, requested_schema: object | None = None) -> object:
        if requested_schema is not None:
            raise NotImplementedError("Request a schema with SQL casts before exporting the result")
        with self._lock:
            self._cached_schema()
            stream = self._take_stream()
            address = C.addressof(stream)
            _LIVE_STREAMS[address] = stream
            try:
                capsule = _capsule_new(address, _STREAM_CAPSULE_NAME, _release_capsule)
            except BaseException:
                del _LIVE_STREAMS[address]
                self._stream = stream
                raise
            self._stream = None
            return capsule

    @staticmethod
    def _batch_rows(batch, schema, eager=False):
        if batch.n_children != len(schema):
            raise GooseError("Arrow batch column count does not match the schema")
        if batch.length == 0:
            return
        children = [batch.children[i].contents for i in range(len(schema))]
        positions = range(batch.offset, batch.offset + batch.length)
        if not children:
            yield from (() for _ in positions)
            return
        if eager and batch.null_count == 0:
            yield from zip(*(_column_values(field, child, positions) for field, child in zip(schema, children)))
            return
        readers = [_value_reader(field, child) for field, child in zip(schema, children)]
        if batch.null_count == 0 and all(child.null_count == 0 for child in children):
            yield from zip(*(map(read, range(child.offset + positions.start, child.offset + positions.stop))
                             for read, child in zip(readers, children)))
            return
        null_row = (None,) * len(children)
        for i in positions:
            if _valid(batch, i):
                yield tuple(read(child.offset + i) if _valid(child, child.offset + i) else None
                            for read, child in zip(readers, children))
            else:
                yield null_row

    @staticmethod
    def _rows(stream: ArrowArrayStream, schema: tuple[SchemaField, ...], eager: bool) -> Iterator[tuple]:
        try:
            while True:
                batch = ArrowArray()
                try:
                    if stream.get_next(C.byref(stream), C.byref(batch)):
                        raise _stream_error(stream, "Could not read the next Arrow batch")
                    if not batch.release:
                        return
                    yield from QueryResult._batch_rows(batch, schema, eager)
                finally:
                    if batch.release:
                        batch.release(C.byref(batch))
        finally:
            if stream.release:
                stream.release(C.byref(stream))

    def __iter__(self) -> Iterator[tuple]:
        # Enter the generator on the first next(), so discarding an untouched
        # iterator leaves ownership with this result.
        yield from self._start_rows()

    def _start_rows(self, eager=False):
        with self._lock:
            schema = self._cached_schema()
            stream = self._take_stream()
        return self._rows(stream, schema, eager)

    def _preview(self, max_rows):
        if isinstance(max_rows, bool) or not isinstance(max_rows, int):
            raise TypeError("max_rows must be an integer")
        if max_rows < 0:
            raise ValueError("max_rows must be non-negative")
        with self._lock:
            stream = self._require_stream()
            try:
                schema = self._cached_schema()
                while self._prefix_rows <= max_rows and not self._eof:
                    batch = ArrowArray()
                    if stream.get_next(C.byref(stream), C.byref(batch)):
                        raise _stream_error(stream, "Could not preview the next Arrow batch")
                    if not batch.release:
                        self._eof = True
                    elif batch.length:
                        self._prefix.append(batch)
                        self._prefix_rows += batch.length
                    else:
                        batch.release(C.byref(batch))
                rows = (row for batch in self._prefix for row in self._batch_rows(batch, schema))
                return list(islice(rows, max_rows)), self._prefix_rows > max_rows
            except GooseError as exc:
                self._preview_error = str(exc)
                self._release()
                raise

    def format_table(self, max_rows: int = 20) -> str:
        """Format a bounded preview without consuming the result."""
        data, truncated = self._preview(max_rows)
        header = [_cell_text(name) for name in self.columns]
        rows = [[_cell_text(cell) for cell in row] for row in data]
        widths = [_width(cell) for cell in header]
        for row in rows:
            widths = [max(width, _width(cell)) for width, cell in zip(widths, row)]

        def line(row):
            cells = [cell + " " * (width - _width(cell)) for cell, width in zip(row, widths)]
            return "| " + " | ".join(cells) + " |"

        border = "+" + "+".join("-" * (width + 2) for width in widths) + "+"
        lines = [border, line(header), border, *(line(row) for row in rows), border]
        if truncated:
            lines.append(f"... (showing first {max_rows} rows)")
        return "\n".join(lines)

    def show(self, max_rows: int = 20, *, file: TextIO | None = None) -> None:
        """Print a bounded preview to file (stdout by default)."""
        print(self.format_table(max_rows), file=file)

    def _repr_html_(self):
        data, truncated = self._preview(20)
        header = "".join(f"<th>{escape(name)}</th>" for name in self.columns)
        rows = "".join("<tr>" + "".join(f"<td>{escape(_cell_text(v))}</td>" for v in row)
                       + "</tr>" for row in data)
        caption = "<caption>Showing first 20 rows</caption>" if truncated else ""
        return f"<table>{caption}<thead><tr>{header}</tr></thead><tbody>{rows}</tbody></table>"

    def fetchone(self):
        if self._cursor is None:
            self._cursor = self._start_rows()
        return next(self._cursor, None)

    def fetchmany(self, size=1):
        size = index(size)
        if size == 0:
            return []
        if size < 0:
            raise ValueError("size must be non-negative")
        if size > maxsize:
            raise ValueError("size exceeds sys.maxsize")
        if self._cursor is None:
            self._cursor = self._start_rows()
        return list(islice(self._cursor, size))

    def fetchall(self) -> list[tuple]:
        # Keep the exhausted cursor so later fetch calls return no rows instead of failing.
        if self._cursor is None:
            self._cursor = self._start_rows(eager=True)
        return list(self._cursor)

    def to_arrow(self):
        """Export as a pyarrow.Table via zero-copy Arrow C Stream."""
        pa = _require_optional("pyarrow", "to_arrow()")
        return pa.RecordBatchReader.from_stream(self).read_all()

    def _to_polars(self, method: str):
        pl = _require_optional("polars", method)
        frame = pl.from_arrow(self)
        if isinstance(frame, pl.Series):
            return frame.struct.unnest()
        return frame

    def to_polars(self):
        """Export as a polars.DataFrame via zero-copy Arrow PyCapsule."""
        return self._to_polars("to_polars()")

    def pl(self):
        """Export as a polars.DataFrame via zero-copy Arrow PyCapsule."""
        return self._to_polars("pl()")

    def _to_pandas(self, method: str, **kwargs):
        pd, pa = _require_pandas_deps(method)
        table = pa.RecordBatchReader.from_stream(self).read_all()
        if "types_mapper" in kwargs:
            return table.to_pandas(**kwargs)

        # Arrow otherwise routes nullable integers through float64.
        nullable = {col.type for col in table.columns if col.null_count and pa.types.is_integer(col.type)}
        if not nullable:
            return table.to_pandas(**kwargs)
        dtypes = {}
        for t in nullable:
            prefix = "UInt" if pa.types.is_unsigned_integer(t) else "Int"
            dtypes[t] = pd.api.types.pandas_dtype(f"{prefix}{t.bit_width}")
        # A mapper applies to every column of a type, even those without nulls.
        dense = [(i, dtypes[col.type].numpy_dtype) for i, col in enumerate(table.columns)
                 if not col.null_count and col.type in dtypes]
        frame = table.to_pandas(types_mapper=dtypes.get, **kwargs)
        for i, dtype in dense:
            frame.isetitem(i, frame.iloc[:, i].to_numpy(dtype=dtype))
        return frame

    def to_pandas(self, **kwargs):
        """Export as a pandas.DataFrame (requires optional pandas and pyarrow)."""
        return self._to_pandas("to_pandas()", **kwargs)

    def df(self, **kwargs):
        """Export as a pandas.DataFrame (requires optional pandas and pyarrow)."""
        return self._to_pandas("df()", **kwargs)

    def _mapping_keys(self):
        # Reserve even later aliases, matching the coordinator's NDJSON keys.
        names = self.columns
        reserved = set(names)
        suffixes = {}
        keys = []
        for name in names:
            suffix = suffixes.get(name, 1)
            key = name
            if suffix > 1:
                while f"{name}_{suffix}" in reserved:
                    suffix += 1
                key = f"{name}_{suffix}"
            suffixes[name] = suffix + 1
            keys.append(key)
        return keys

    def to_pylist(self) -> list[dict[str, object]]:
        names = self._mapping_keys()
        rows = self._cursor if self._cursor is not None else self
        return [dict(zip(names, row)) for row in rows]

    def to_pydict(self) -> dict[str, list[object]]:
        names = self._mapping_keys()
        columns: list[list[object]] = [[] for _ in names]
        rows = self._cursor if self._cursor is not None else self
        for row in rows:
            for column, value in zip(columns, row):
                column.append(value)
        return dict(zip(names, columns))
