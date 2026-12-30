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

"""Borrowed Arrow protocol objects used by statement-local table arguments."""

import ctypes as C
from ._ffi import ArrowArray, ArrowSchema, GooseError
from ._ipc import Reader, _callback, _copy_out, _export
from ._stream import _capsule_get, _capsule_valid, capsule_pointer, _stream_error


def _pointer(capsule, name, struct_type):
    if not _capsule_valid(id(capsule), name):
        raise TypeError(f"Invalid Arrow capsule {name.decode()}")
    ptr = C.cast(_capsule_get(id(capsule), name), C.POINTER(struct_type))
    if not ptr.contents.release:
        raise GooseError("Arrow capsule was already consumed")
    return ptr


_borrowed = {}


def _release_borrowed(ptr):
    if not ptr:
        return
    node = ptr.contents
    node.release = type(node.release)()
    owner = _borrowed.pop(node.private_data, None)
    if owner is not None:
        for child in owner[1]:
            if child.release:
                child.release(C.byref(child))


_schema_release = _callback(ArrowSchema, "release")(_release_borrowed)
_array_release = _callback(ArrowArray, "release")(_release_borrowed)


def _metadata_bytes(address):
    if not address:
        return None
    # Metadata contains length-prefixed binary pairs, including embedded NULs.
    count = C.c_int32.from_address(address).value
    if not 0 <= count <= 4096:
        raise GooseError("Invalid Arrow metadata pair count")
    end = address + 4
    for _ in range(2 * count):
        size = C.c_int32.from_address(end).value
        if size < 0:
            raise GooseError("Negative Arrow metadata length")
        end += 4 + size
    return C.string_at(address, end - address)


def _clone_schema(source, depth=0):
    if depth > 64 or source.n_children < 0 or (source.n_children and not source.children):
        raise GooseError("Invalid Arrow schema tree")
    buffers = []

    def copy_bytes(value):
        if value is None:
            return None
        buf = C.create_string_buffer(value)
        buffers.append(buf)
        return C.addressof(buf)

    node = ArrowSchema(format=copy_bytes(source.format), name=copy_bytes(source.name),
                       flags=source.flags, metadata=copy_bytes(_metadata_bytes(source.metadata)),
                       release=_schema_release)
    # Every node can be moved and released independently of its parent.
    children = []
    owner = (node, children, buffers)
    node.private_data = id(owner)
    _borrowed[id(owner)] = owner
    try:
        for i in range(source.n_children):
            children.append(_clone_schema(source.children[i].contents, depth + 1))
        node.n_children = len(children)
        if children:
            node.children = (C.POINTER(ArrowSchema) * len(children))(*(C.pointer(c) for c in children))
        if source.dictionary:
            dictionary = _clone_schema(source.dictionary.contents, depth + 1)
            children.append(dictionary)
            node.dictionary = C.pointer(dictionary)
        return node
    except BaseException:
        node.release(C.byref(node))
        raise


def _borrow_node(ptr, capsule):
    node = ArrowArray.from_buffer_copy(ptr.contents)
    node.release = _array_release
    owner = (node, (), capsule)
    node.private_data = id(owner)
    _borrowed[id(owner)] = owner
    return node


class ArrayReader(Reader):
    def __init__(self, obj):
        self.schema_capsule, self.array_capsule = obj.__arrow_c_array__()
        self.schema_ptr = _pointer(self.schema_capsule, b"arrow_schema", ArrowSchema)
        self.array_ptr = _pointer(self.array_capsule, b"arrow_array", ArrowArray)
        self.struct = self.schema_ptr.contents.format == b"+s"
        self.sent = False
        self.message = C.create_string_buffer(b"Arrow array import error")

    def __arrow_c_stream__(self):
        return self.result().__arrow_c_stream__()

    def get_schema(self, out):
        if self.schema_capsule is None or self.schema_ptr is None or not self.schema_ptr.contents.release:
            raise GooseError("Arrow array reader was already closed")
        field = _clone_schema(self.schema_ptr.contents)
        if not self.struct:
            field.name = b"value"
        node = field if self.struct else _export(ArrowSchema(format=b"+s"), [field])
        _copy_out(out, node)

    def next_batch(self, out):
        if self.array_capsule is None or self.array_ptr is None:
            raise GooseError("Arrow array reader was already closed")
        if self.sent:
            return
        if not self.array_ptr.contents.release:
            raise GooseError("Arrow array reader was already closed")
        self.sent = True
        field = _borrow_node(self.array_ptr, self.array_capsule)
        node = field if self.struct else _export(
            ArrowArray(length=field.length, n_buffers=1, buffers=(C.c_void_p * 1)()), [field])
        _copy_out(out, node)

    def close(self):
        self.sent = True
        self.schema_ptr = self.array_ptr = None
        self.schema_capsule = self.array_capsule = None

    interrupt = close


_FIXED_WIDTH = {
    b"c": 1, b"C": 1, b"s": 2, b"S": 2, b"e": 2, b"i": 4, b"I": 4, b"f": 4,
    b"tdD": 4, b"tts": 4, b"ttm": 4, b"l": 8, b"L": 8, b"g": 8, b"tdm": 8,
    b"ttu": 8, b"ttn": 8,
}


def _batch_extent(schema, array, depth=0):
    """Size of the declared Arrow buffers retained by a borrowed record batch."""
    if depth > 64 or array.length < 0 or array.offset < 0 or schema.n_children != array.n_children:
        raise GooseError("Invalid bound Arrow array")
    n = array.length + array.offset
    fmt = schema.format or b""
    def buffer(i):
        if i >= array.n_buffers or not array.buffers:
            raise GooseError("Missing bound Arrow buffers")
        return array.buffers[i]
    total = C.sizeof(ArrowArray)
    if array.n_buffers and buffer(0):
        total += (n + 7) // 8
    if fmt == b"b":
        total += (n + 7) // 8
    elif fmt in (b"z", b"u", b"Z", b"U", b"+l", b"+L", b"+m"):
        unit = C.c_int64 if fmt in (b"Z", b"U", b"+L") else C.c_int32
        total += (n + 1) * C.sizeof(unit)
        if fmt in (b"z", b"u", b"Z", b"U") and n:
            offsets = buffer(1)
            if not offsets:
                raise GooseError("Missing Arrow offsets")
            end = unit.from_address(offsets + n * C.sizeof(unit)).value
            if end < 0:
                raise GooseError("Invalid Arrow byte extent")
            total += end
    elif fmt in (b"vu", b"vz"):
        total += n * 16
        if array.n_buffers < 2:
            raise GooseError("Invalid Arrow view buffers")
        sizes = buffer(array.n_buffers - 1) if array.n_buffers > 3 else None
        for i in range(array.n_buffers - 3):
            if not sizes:
                raise GooseError("Missing Arrow view sizes")
            size = C.c_int64.from_address(sizes + i * 8).value
            if size < 0:
                raise GooseError("Invalid Arrow view size")
            total += size + 8
    elif fmt.startswith(b"w:"):
        total += n * int(fmt[2:])
    elif fmt.startswith(b"d:"):
        parts = fmt[2:].split(b",")
        if len(parts) not in (2, 3) or (len(parts) == 3 and parts[2] != b"128"):
            raise GooseError("Only 128-bit Arrow decimals are supported")
        total += n * 16
    elif fmt.startswith((b"ts", b"tD")):
        total += n * 8
    elif fmt in _FIXED_WIDTH:
        total += n * _FIXED_WIDTH[fmt]
    elif fmt not in (b"n", b"+s") and not fmt.startswith(b"+w:"):
        raise GooseError(f"Unsupported bound Arrow format {fmt!r}")
    for i in range(array.n_children):
        if not array.children or not schema.children or not array.children[i] or not schema.children[i]:
            raise GooseError("Missing Arrow child")
        total += _batch_extent(schema.children[i].contents, array.children[i].contents, depth + 1)
    if schema.dictionary:
        if not array.dictionary:
            raise GooseError("Missing Arrow dictionary")
        total += _batch_extent(schema.dictionary.contents, array.dictionary.contents, depth + 1)
    return total


class TableBinding:
    def __init__(self, obj, remaining):
        self.schema = ArrowSchema()
        self.batches = []
        self.remaining = remaining
        capsule = obj.__arrow_c_stream__()
        ptr = capsule_pointer(capsule)
        try:
            if ptr.contents.get_schema(ptr, C.byref(self.schema)):
                raise _stream_error(ptr.contents, "Could not read bound table schema")
            while True:
                batch = ArrowArray()
                if ptr.contents.get_next(ptr, C.byref(batch)):
                    if batch.release:
                        batch.release(C.byref(batch))
                    raise _stream_error(ptr.contents, "Could not read bound table batch")
                if not batch.release:
                    break
                self.batches.append(batch)
                if self.remaining is not None:
                    self.remaining -= _batch_extent(self.schema, batch)
                    if self.remaining < 0:
                        raise GooseError("Bound Arrow batches exceed remaining memory_limit_bytes")
        except BaseException:
            self.close()
            raise
        finally:
            if ptr.contents.release:
                ptr.contents.release(ptr)

    def close(self):
        for node in self.batches:
            if node.release:
                node.release(C.byref(node))
        self.batches.clear()
        if self.schema.release:
            self.schema.release(C.byref(self.schema))

    __del__ = close
