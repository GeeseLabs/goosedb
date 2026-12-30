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

"""Read Goose's uncompressed Arrow IPC frames and export owned C Data buffers."""
import ctypes as C
import errno
import struct
import sys

from ._ffi import ArrowArray, ArrowArrayStream, ArrowSchema, GooseError
from ._stream import QueryResult, _stream_error

# An importer may move a C structure and keep individual children after releasing
# the parent. Ownership travels in private_data with the structure.
_owners = {}


def _valid(condition):
    if not condition:
        raise GooseError("Invalid or unsupported Arrow IPC stream")


def _read(source, size):
    data = source.read(size)
    _valid(len(data) == size)
    return data


class Table:
    """A bounds-checked view of a FlatBuffers table in a single metadata frame."""

    def __init__(self, data, pos):
        self.data, self.pos = data, pos
        self.vtable = pos - self.at("i", pos)
        self.size = self.at("H", self.vtable)
        _valid(self.size >= 4 and self.vtable + self.size <= len(data))

    def at(self, fmt, pos):
        _valid(0 <= pos <= len(self.data) - struct.calcsize("<" + fmt))
        return struct.unpack_from("<" + fmt, self.data, pos)[0]

    def field(self, index):
        offset = 4 + 2 * index
        rel = self.at("H", self.vtable + offset) if offset < self.size else 0
        return self.pos + rel if rel else None

    def number(self, i, fmt, default=0):
        p = self.field(i)
        return default if p is None else self.at(fmt, p)

    def indirect(self, pos):
        _valid(pos is not None)
        return pos + self.at("I", pos)

    def table(self, i):
        return Table(self.data, self.indirect(self.field(i)))

    def vector(self, i, width):
        field = self.field(i)
        if field is None:
            return range(0)
        pos = self.indirect(field)
        count = self.at("I", pos)
        end = pos + 4 + count * width
        _valid(end <= len(self.data))
        return range(pos + 4, end, width)

    def string(self, i):
        offsets = self.vector(i, 1)
        value = self.data[offsets.start:offsets.stop]
        _valid(b"\0" not in value)
        value.decode("utf8")
        return value

    def children(self, i):
        return (Table(self.data, self.indirect(p)) for p in self.vector(i, 4))


def _message(source):
    prefix = _read(source, 4)
    size, = struct.unpack("<I", _read(source, 4) if prefix == b"\xff" * 4 else prefix)
    if size == 0:
        return None
    _valid(4 <= size <= 16 << 20)
    meta = _read(source, size)
    msg = Table(meta, struct.unpack_from("<I", meta)[0])
    length = msg.number(3, "q")
    _valid(0 <= length <= 256 << 20)
    return msg.number(1, "B"), msg.table(2), length


def _format(field):
    kind, layout = field.number(2, "B"), field.table(3)
    if kind == 2:
        fmt = {8: "c", 16: "s", 32: "i", 64: "l"}.get(layout.number(0, "i"))
        _valid(fmt)
        return fmt if layout.number(1, "B") else fmt.upper()
    if kind == 3:
        precision = layout.number(0, "h")
        _valid(precision in (1, 2))
        return "f" if precision == 1 else "g"
    if kind == 7:
        precision, scale = layout.number(0, "i"), layout.number(1, "i")
        _valid(1 <= precision <= 38 and -128 <= scale <= 127 and layout.number(2, "i", 128) == 128)
        return f"d:{precision},{scale}"
    if kind == 8:
        unit = layout.number(0, "h", 1)
        _valid(unit in (0, 1))
        return ("tdD", "tdm")[unit]
    if kind == 10:
        unit = layout.number(0, "h")
        _valid(0 <= unit <= 3)
        return "ts" + "smun"[unit] + ":" + layout.string(1).decode()
    fmt = {1: "n", 4: "z", 5: "u", 6: "b", 19: "Z", 20: "U", 23: "vz", 24: "vu"}.get(kind)
    _valid(fmt)
    return fmt


def _fields(schema):
    _valid(sys.byteorder == "little" and schema.number(0, "h") == 0)
    fields = []
    for f in schema.children(1):
        _valid(f.field(4) is None and not f.vector(5, 4))
        pairs = [(kv.string(0), kv.string(1)) for kv in f.children(6)]
        meta = bytearray(struct.pack("<i", len(pairs)))
        for pair in pairs:
            for value in pair:
                meta.extend(struct.pack("<i", len(value)))
                meta.extend(value)
        fields.append((f.string(0), _format(f), 2 if f.number(1, "B") else 0, bytes(meta)))
    return fields


def _callback(cls, name):
    return dict(cls._fields_)[name]


def _release(ptr):
    if not ptr:
        return
    node = ptr.contents
    node.release = type(node.release)()
    owner = _owners.pop(node.private_data, None)
    if owner is not None:
        for i in range(node.n_children):
            child = node.children[i]
            if child and child.contents.release:
                child.contents.release(child)


_release_schema = _callback(ArrowSchema, "release")(_release)
_release_array = _callback(ArrowArray, "release")(_release)


def _export(node, children, keep=()):
    cls = type(node)
    pointers = (C.POINTER(cls) * len(children))(*(C.pointer(c) for c in children))
    node.children, node.n_children = pointers, len(children)
    node.release = _release_array if cls is ArrowArray else _release_schema
    owner = [node, children, pointers, keep]
    node.private_data = id(owner)
    _owners[id(owner)] = owner
    return node


def _export_struct(parent, columns):
    children = [child for child, _ in columns]
    try:
        for child, keep in columns:
            _export(child, [], keep)
        return _export(parent, children)
    except BaseException:
        # No structure has escaped to a consumer yet.
        _owners.pop(parent.private_data, None)
        for child in children:
            _owners.pop(child.private_data, None)
        raise


def _copy_out(out, node):
    C.memmove(out, C.byref(node), C.sizeof(node))


def _schema(fields):
    children = []
    for name, fmt, flags, meta in fields:
        buf = C.create_string_buffer(meta)
        child = ArrowSchema(format=fmt.encode(), name=name, flags=flags, metadata=C.addressof(buf))
        children.append((child, buf))
    return _export_struct(ArrowSchema(format=b"+s", name=b""), children)


def _check_column(fmt, rows, nulls, parts):
    if fmt == "n":
        _valid(nulls == rows)
        return
    validity, data = parts[:2]
    bitmap = (rows + 7) // 8
    _valid((not nulls and not validity) or len(validity) >= bitmap)
    if validity:
        valid = sum(b.bit_count() for b in validity[:rows // 8])
        if rows % 8:
            valid += (validity[rows // 8] & ((1 << (rows % 8)) - 1)).bit_count()
        _valid(rows - valid == nulls)
    if fmt in ("vu", "vz"):
        _valid(len(data) >= rows * 16)
        for i in range(rows):
            if validity and not validity[i // 8] & (1 << (i % 8)):
                continue
            view = data[16*i:16*(i+1)]
            size, = struct.unpack_from("<i", view)
            _valid(size >= 0)
            if size <= 12:
                value = view[4:4+size]
            else:
                buf, offset = struct.unpack_from("<ii", view, 8)
                _valid(0 <= buf < len(parts)-2 and 0 <= offset <= len(parts[buf+2])-size)
                value = parts[buf+2][offset:offset+size]
                _valid(value[:4] == view[4:8])
            if fmt == "vu":
                bytes(value).decode()
    elif fmt in ("u", "z", "U", "Z"):
        width = 8 if fmt.isupper() else 4
        _valid(len(data) >= (rows + 1) * width)
        previous = 0
        for (offset,) in struct.iter_unpack("<q" if width == 8 else "<i", data[:(rows + 1) * width]):
            _valid(previous <= offset <= len(parts[2]))
            if fmt.lower() == "u":
                bytes(parts[2][previous:offset]).decode()
            previous = offset
    else:
        width = {"c": 1, "s": 2, "i": 4, "l": 8, "f": 4, "g": 8,
                 "tdD": 4, "tdm": 8}.get(fmt.lower() if len(fmt) == 1 else fmt)
        if fmt.startswith("d:"):
            width = 16
        elif fmt.startswith("ts"):
            width = 8
        _valid(len(data) >= (bitmap if fmt == "b" else rows * width))


def _batch(fields, batch, body):
    _valid(batch.field(3) is None)
    rows = batch.number(0, "q")
    nodes = batch.vector(1, 16)
    _valid(0 <= rows <= (1 << 31) and len(nodes) == len(fields))
    buffers = iter(batch.vector(2, 16))
    variadics = iter(batch.vector(4, 8))
    body_view = memoryview(body)
    columns = []
    for (_, fmt, _, _), node in zip(fields, nodes):
        length, nulls = struct.unpack_from("<qq", batch.data, node)
        _valid(length == rows and 0 <= nulls <= rows)
        count = 0 if fmt == "n" else (3 if fmt in ("z", "u", "Z", "U") else 2)
        if fmt in ("vu", "vz"):
            n = batch.at("q", next(variadics))
            _valid(0 <= n <= (1 << 20))
            count += n
        spans = []
        for _ in range(count):
            off, size = struct.unpack_from("<qq", batch.data, next(buffers))
            _valid(off >= 0 and size >= 0 and off % 8 == 0 and off + size <= len(body))
            spans.append((off, size))
        _check_column(fmt, rows, nulls, [body_view[o:o+s] for o, s in spans])
        columns.append((fmt, nulls, spans))
    _valid(next(buffers, None) is None and next(variadics, None) is None)
    backing = C.create_string_buffer(body)
    children = []
    for fmt, nulls, spans in columns:
        pointers = [C.addressof(backing) + o if s else None for o, s in spans]
        sizes = None
        if fmt in ("vu", "vz"):
            sizes = (C.c_int64 * (len(spans)-2))(*(s for _, s in spans[2:]))
            pointers.append(C.addressof(sizes))
        addresses = (C.c_void_p * len(pointers))(*pointers)
        child = ArrowArray(length=rows, null_count=nulls, n_buffers=len(pointers), buffers=addresses)
        children.append((child, (backing, sizes)))
    return _export_struct(ArrowArray(length=rows, n_buffers=1, buffers=(C.c_void_p * 1)()), children)


def _fail(state, exc):
    try:
        if isinstance(exc, KeyboardInterrupt):
            state.interrupt()
        return state.error(exc)
    except BaseException:
        return errno.EIO


@_callback(ArrowArrayStream, "get_schema")
def _get_schema(ptr, out):
    state = None
    try:
        if out:
            C.memset(out, 0, C.sizeof(ArrowSchema))
        if not ptr or not out:
            return errno.EINVAL
        state = _owners.get(ptr.contents.private_data)
        if state is None:
            return errno.EINVAL
        state.get_schema(out)
        return 0
    except BaseException as exc:
        if out:
            try:
                if out.contents.release:
                    out.contents.release(out)
            except BaseException:
                pass
            C.memset(out, 0, C.sizeof(ArrowSchema))
        if state is None:
            return errno.EINVAL
        return _fail(state, exc)


@_callback(ArrowArrayStream, "get_next")
def _get_next(ptr, out):
    state = None
    try:
        if out:
            C.memset(out, 0, C.sizeof(ArrowArray))
        if not ptr or not out:
            return errno.EINVAL
        state = _owners.get(ptr.contents.private_data)
        if state is None:
            return errno.EINVAL
        state.next_batch(out)
        return 0
    except BaseException as exc:
        if out:
            try:
                if out.contents.release:
                    out.contents.release(out)
            except BaseException:
                pass
            C.memset(out, 0, C.sizeof(ArrowArray))
        if state is None:
            return errno.EINVAL
        return _fail(state, exc)


# Use a raw pointer return to keep the error buffer alive across the C call.
@C.CFUNCTYPE(C.c_void_p, C.POINTER(ArrowArrayStream))
def _last_error(ptr):
    try:
        if not ptr:
            return 0
        state = _owners.get(ptr.contents.private_data)
        if state is None:
            return 0
        return C.addressof(state.message)
    except BaseException:
        return 0


@_callback(ArrowArrayStream, "release")
def _release_stream(ptr):
    try:
        if not ptr:
            return
        ptr.contents.release = _callback(ArrowArrayStream, "release")()
        state = _owners.pop(ptr.contents.private_data, None)
        if state:
            state.close()
    except BaseException:
        pass


class Reader:
    def __init__(self, source, interrupt):
        self.source, self.interrupt = source, interrupt
        self.message = C.create_string_buffer(b"Invalid Arrow IPC data")
        try:
            frame = _message(source)
            _valid(frame is not None and frame[0] == 1 and frame[2] == 0)
            self.fields = _fields(frame[1])
        except BaseException:
            self.close()
            raise

    def get_schema(self, out):
        _copy_out(out, _schema(self.fields))

    def next_batch(self, out):
        if self.source is not None:
            frame = _message(self.source)
            if frame is None:
                self.close()
            else:
                kind, metadata, size = frame
                _valid(kind == 3)
                _copy_out(out, _batch(self.fields, metadata, _read(self.source, size)))

    def error(self, exc):
        self.close()
        if isinstance(exc, GooseError):
            self.failure = exc.with_traceback(None)
        self.message = C.create_string_buffer((str(exc) or "Arrow stream interrupted").encode())
        return errno.EIO

    def close(self):
        if self.source is not None:
            self.source.close()
            self.source = None

    def stream(self):
        stream = ArrowArrayStream(get_schema=_get_schema, get_next=_get_next,
                                  get_last_error=C.cast(_last_error, _callback(ArrowArrayStream, "get_last_error")),
                                  release=_release_stream, private_data=id(self))
        _owners[id(self)] = self
        return stream

    def result(self):
        return QueryResult(self.stream())


class PrefixedReader(Reader):
    """Transfer retained Arrow batches first, then delegate to their original stream."""

    def __init__(self, source, batches):
        self.source = source
        self.batches = batches
        self._closed = False
        self.message = C.create_string_buffer(b"Arrow stream error")

    def get_schema(self, out):
        if self._closed or not self.source.release or not self.source.get_schema:
            raise GooseError("Arrow stream was already closed")
        if self.source.get_schema(C.byref(self.source), out):
            raise _stream_error(self.source, "Could not read the Arrow schema")

    def next_batch(self, out):
        if self._closed:
            raise GooseError("Arrow stream was already closed")
        if self.batches:
            _copy_out(out, self.batches.popleft())
        elif not self.source.release or not self.source.get_next:
            raise GooseError("Arrow stream was already closed")
        elif self.source.get_next(C.byref(self.source), out):
            raise _stream_error(self.source, "Could not read the next Arrow batch")

    def interrupt(self):
        self.close()

    def close(self):
        was_closed = self._closed
        self._closed = True
        while self.batches:
            batch = self.batches.popleft()
            if batch.release:
                batch.release(C.byref(batch))
        if not was_closed and self.source.release:
            self.source.release(C.byref(self.source))
