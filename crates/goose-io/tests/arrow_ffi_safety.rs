// Copyright 2026 GooseDB Developers
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::ffi::CStr;
use std::ffi::CString;
use std::os::raw::c_char;
use std::os::raw::c_int;
use std::os::raw::c_void;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::arrow_ffi::*;
use goose_io::test_utils::arrow_ffi::export::ArrayPrivateData;
use goose_io::test_utils::arrow_ffi::export::release_arrow_array;
use goose_io::test_utils::arrow_ffi::export::stream_get_next;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

const EINVAL: c_int = 22;

struct SchemaNode {
    _format: CString,
    _name: CString,
    _metadata: Option<Vec<u8>>,
    _children: Vec<SchemaNode>,
    _child_ptrs: Vec<*mut ArrowSchema>,
    _dictionary: Option<Box<SchemaNode>>,
    raw: ArrowSchema,
}

fn field_node(
    format: &str,
    name: &str,
    metadata: Option<Vec<u8>>,
    children: Vec<SchemaNode>,
    dictionary: Option<SchemaNode>,
) -> SchemaNode {
    let mut node = SchemaNode {
        _format: CString::new(format).unwrap(),
        _name: CString::new(name).unwrap(),
        _metadata: metadata,
        _children: children,
        _child_ptrs: Vec::new(),
        _dictionary: dictionary.map(Box::new),
        raw: ArrowSchema::empty(),
    };
    node._child_ptrs = node
        ._children
        .iter_mut()
        .map(|c| ptr::from_mut(&mut c.raw))
        .collect();
    node.raw.format = node._format.as_ptr();
    node.raw.name = node._name.as_ptr();
    node.raw.metadata = node
        ._metadata
        .as_ref()
        .map_or(ptr::null(), |m| m.as_ptr().cast::<c_char>());
    node.raw.flags = ARROW_FLAG_NULLABLE;
    node.raw.n_children = node._child_ptrs.len() as i64;
    node.raw.children = if node._child_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        node._child_ptrs.as_mut_ptr()
    };
    node.raw.dictionary = node
        ._dictionary
        .as_mut()
        .map_or(ptr::null_mut(), |d| ptr::from_mut(&mut d.raw));
    node
}

fn leaf(format: &str, name: &str) -> SchemaNode {
    field_node(format, name, None, Vec::new(), None)
}

struct ArrayNode {
    _buffers: Vec<*const c_void>,
    _children: Vec<ArrayNode>,
    _child_ptrs: Vec<*mut ArrowArray>,
    _dictionary: Option<Box<ArrayNode>>,
    raw: ArrowArray,
}

fn array_node(
    length: i64,
    null_count: i64,
    buffers: Vec<*const c_void>,
    children: Vec<ArrayNode>,
) -> ArrayNode {
    let mut node = ArrayNode {
        _buffers: buffers,
        _children: children,
        _child_ptrs: Vec::new(),
        _dictionary: None,
        raw: ArrowArray::empty(),
    };
    node._child_ptrs = node
        ._children
        .iter_mut()
        .map(|c| ptr::from_mut(&mut c.raw))
        .collect();
    node.raw.length = length;
    node.raw.null_count = null_count;
    node.raw.n_buffers = node._buffers.len() as i64;
    node.raw.buffers = if node._buffers.is_empty() {
        ptr::null_mut()
    } else {
        node._buffers.as_mut_ptr()
    };
    node.raw.n_children = node._child_ptrs.len() as i64;
    node.raw.children = if node._child_ptrs.is_empty() {
        ptr::null_mut()
    } else {
        node._child_ptrs.as_mut_ptr()
    };
    node
}

fn with_dictionary(mut node: ArrayNode, dictionary: ArrayNode) -> ArrayNode {
    let dictionary = node._dictionary.insert(Box::new(dictionary));
    node.raw.dictionary = ptr::from_mut(&mut dictionary.raw);
    node
}

fn import_columns(
    fields: Vec<SchemaNode>,
    columns: Vec<ArrayNode>,
    rows: i64,
) -> exn::Result<RowVector, goose_io::IoError> {
    let schema = field_node("+s", "", None, fields, None);
    let array = array_node(rows, 0, vec![ptr::null()], columns);
    // SAFETY: All descriptors and buffers live on this stack frame for the duration of the call.
    unsafe { import_arrow_batch(&schema.raw, &array.raw) }
}

fn encode_metadata(pairs: &[(&str, &str)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(pairs.len() as i32).to_ne_bytes());
    for &(k, v) in pairs {
        out.extend_from_slice(&(k.len() as i32).to_ne_bytes());
        out.extend_from_slice(k.as_bytes());
        out.extend_from_slice(&(v.len() as i32).to_ne_bytes());
        out.extend_from_slice(v.as_bytes());
    }
    out
}

/// Writes serialized native-endian bytes into a buffer guaranteed to be shifted +1 byte off
/// `align`.
fn misaligned_bytes(align: usize, payload: &[u8]) -> (Vec<u8>, *const c_void) {
    let mut backing = vec![0u8; payload.len() + align + 8];
    let base = backing.as_ptr().addr();
    let aligned_offset = (align - (base % align)) % align;
    let unaligned_offset = aligned_offset + 1;
    backing[unaligned_offset..unaligned_offset + payload.len()].copy_from_slice(payload);
    // SAFETY: `unaligned_offset < backing.len()` stays within the heap allocation of `backing`.
    let ptr = unsafe { backing.as_ptr().add(unaligned_offset) }.cast::<c_void>();
    assert_ne!(ptr.addr() % align, 0);
    (backing, ptr)
}

#[test]
fn rejects_unaligned_or_null_pointer_tables_and_child_descriptors() {
    let values = [10i32, 20];
    let mut unaligned_bytes = [0u64; 8];
    // SAFETY: Stepping +1 byte inside `[u64; 8]` produces a non-null, non-8-byte-aligned address.
    let unaligned_addr = unsafe { unaligned_bytes.as_mut_ptr().cast::<u8>().add(1) };

    // 1. Unaligned `ArrowSchema::children` table when `n_children > 0`.
    let mut bad_schema = field_node("+s", "", None, vec![leaf("i", "x")], None);
    bad_schema.raw.children = unaligned_addr.cast::<*mut ArrowSchema>();
    // SAFETY: `bad_schema` is an initialized root struct; `children` must be rejected on alignment.
    let err = unsafe { import_arrow_schema(&bad_schema.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 2. Unaligned child `*mut ArrowSchema` entry inside an aligned `children` table.
    let mut bad_child_schema = field_node("+s", "", None, vec![leaf("i", "x")], None);
    bad_child_schema._child_ptrs[0] = unaligned_addr.cast::<ArrowSchema>();
    // SAFETY: `_child_ptrs` is an aligned table of length 1; the unaligned child slot is rejected.
    let err = unsafe { import_arrow_schema(&bad_child_schema.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 3. Unaligned `dictionary` `*mut ArrowSchema` pointer.
    let mut dict_field = leaf("i", "x");
    dict_field.raw.dictionary = unaligned_addr.cast::<ArrowSchema>();
    let dict_schema = field_node("+s", "", None, vec![dict_field], None);
    // SAFETY: Root and child schema descriptors are valid; unaligned dictionary pointer is
    // rejected.
    let err = unsafe { import_arrow_schema(&dict_schema.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 4. Unaligned `ArrowArray::children` table when `n_children > 0`.
    let valid_schema = field_node("+s", "", None, vec![leaf("i", "x")], None);
    let col = array_node(2, 0, vec![ptr::null(), values.as_ptr().cast()], Vec::new());
    let mut bad_array = array_node(2, 0, vec![ptr::null()], vec![col]);
    bad_array.raw.children = unaligned_addr.cast::<*mut ArrowArray>();
    // SAFETY: Root descriptors are live; unaligned `children` table is rejected before dereference.
    let err = unsafe { import_arrow_batch(&valid_schema.raw, &bad_array.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 5. Unaligned child `*mut ArrowArray` entry inside an aligned `children` table.
    let col = array_node(2, 0, vec![ptr::null(), values.as_ptr().cast()], Vec::new());
    let mut bad_child_array = array_node(2, 0, vec![ptr::null()], vec![col]);
    bad_child_array._child_ptrs[0] = unaligned_addr.cast::<ArrowArray>();
    // SAFETY: `_child_ptrs` is aligned; the unaligned child descriptor pointer is rejected.
    let err = unsafe { import_arrow_batch(&valid_schema.raw, &bad_child_array.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 6. Unaligned `ArrowArray::buffers` table when `n_buffers > 0`.
    let mut bad_buf_col = array_node(2, 0, vec![ptr::null(), values.as_ptr().cast()], Vec::new());
    bad_buf_col.raw.buffers = unaligned_addr.cast::<*const c_void>();
    let parent_array = array_node(2, 0, vec![ptr::null()], vec![bad_buf_col]);
    // SAFETY: Descriptors are valid; unaligned `buffers` pointer table is rejected before read.
    let err = unsafe { import_arrow_batch(&valid_schema.raw, &parent_array.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 7. Unaligned or missing `ArrowArray::dictionary` pointer on a dictionary-encoded column.
    let dict_col_schema = field_node(
        "+s",
        "",
        None,
        vec![field_node(
            "i",
            "d",
            None,
            Vec::new(),
            Some(leaf("i", "vals")),
        )],
        None,
    );
    for dict_ptr in [ptr::null_mut(), unaligned_addr.cast::<ArrowArray>()] {
        let idx = [0i32, 0];
        let mut col = array_node(2, 0, vec![ptr::null(), idx.as_ptr().cast()], Vec::new());
        col.raw.dictionary = dict_ptr;
        let arr = array_node(2, 0, vec![ptr::null()], vec![col]);
        // SAFETY: Descriptors and index buffer are live; null/unaligned dictionary is rejected.
        let err = unsafe { import_arrow_batch(&dict_col_schema.raw, &arr.raw) }.unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }
}

#[test]
fn decodes_unaligned_multi_byte_scalar_and_offset_buffers() {
    let i16_bytes: Vec<u8> = [-99i16, -7, 42]
        .into_iter()
        .flat_map(i16::to_ne_bytes)
        .collect();
    let u64_bytes: Vec<u8> = [0u64, 9_000_000_000_000, u64::MAX - 5]
        .into_iter()
        .flat_map(u64::to_ne_bytes)
        .collect();
    let f32_bytes: Vec<u8> = [0.0f32, 1.25, -3.5]
        .into_iter()
        .flat_map(f32::to_ne_bytes)
        .collect();
    let f64_bytes: Vec<u8> = [0.0f64, -6.25, 1024.5]
        .into_iter()
        .flat_map(f64::to_ne_bytes)
        .collect();
    let dec_bytes: Vec<u8> = [0i128, -123_456_789_012_345, 987_654_321_098_765]
        .into_iter()
        .flat_map(i128::to_ne_bytes)
        .collect();
    let large_utf8_offs: Vec<u8> = [0i64, 2, 7, 12]
        .into_iter()
        .flat_map(i64::to_ne_bytes)
        .collect();
    let large_utf8_data = b"xxhello_rust";

    let (_g1, p_i16) = misaligned_bytes(align_of::<i16>(), &i16_bytes);
    let (_g2, p_u64) = misaligned_bytes(align_of::<u64>(), &u64_bytes);
    let (_g3, p_f32) = misaligned_bytes(align_of::<f32>(), &f32_bytes);
    let (_g4, p_f64) = misaligned_bytes(align_of::<f64>(), &f64_bytes);
    let (_g5, p_dec) = misaligned_bytes(align_of::<i128>(), &dec_bytes);
    let (_g6, p_off) = misaligned_bytes(align_of::<i64>(), &large_utf8_offs);

    let schema = field_node(
        "+s",
        "",
        None,
        vec![
            leaf("s", "c_i16"),
            leaf("L", "c_u64"),
            leaf("f", "c_f32"),
            leaf("g", "c_f64"),
            leaf("d:20,2", "c_dec"),
            leaf("U", "c_utf8"),
        ],
        None,
    );
    let mut array = array_node(
        2,
        0,
        vec![ptr::null()],
        vec![
            array_node(3, 0, vec![ptr::null(), p_i16], Vec::new()),
            array_node(3, 0, vec![ptr::null(), p_u64], Vec::new()),
            array_node(3, 0, vec![ptr::null(), p_f32], Vec::new()),
            array_node(3, 0, vec![ptr::null(), p_f64], Vec::new()),
            array_node(3, 0, vec![ptr::null(), p_dec], Vec::new()),
            array_node(
                3,
                0,
                vec![ptr::null(), p_off, large_utf8_data.as_ptr().cast()],
                Vec::new(),
            ),
        ],
    );
    // Slice starting at offset 1 so every column exercises non-zero offset + unaligned decode.
    array.raw.offset = 1;

    // SAFETY: All backing allocations (`_g1..=_g6`) remain alive across `import_arrow_batch`.
    let batch = unsafe { import_arrow_batch(&schema.raw, &array.raw) }.unwrap();
    assert_eq!(batch.num_rows, 2);
    assert_eq!(
        batch.get_row(0),
        vec![
            ScalarValue::Int16(-7),
            ScalarValue::UInt64(9_000_000_000_000),
            ScalarValue::Float32(1.25),
            ScalarValue::Float64(-6.25),
            ScalarValue::Decimal128(-123_456_789_012_345, 20, 2),
            ScalarValue::Utf8("hello".into()),
        ]
    );
    assert_eq!(
        batch.get_row(1),
        vec![
            ScalarValue::Int16(42),
            ScalarValue::UInt64(u64::MAX - 5),
            ScalarValue::Float32(-3.5),
            ScalarValue::Float64(1024.5),
            ScalarValue::Decimal128(987_654_321_098_765, 20, 2),
            ScalarValue::Utf8("_rust".into()),
        ]
    );
}

#[test]
fn zero_length_arrays_tolerate_null_buffers_and_reject_missing_buffer_slots() {
    let variant_meta = Some(encode_metadata(&[(
        ARROW_EXTENSION_NAME_KEY,
        VARIANT_EXTENSION_NAME,
    )]));

    // 1. Valid zero-length imports with `ptr::null()` buffer slots across all layout families.
    let valid_empty_cases: Vec<(SchemaNode, ArrayNode)> = vec![
        (
            leaf("i", "i32"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("b", "bool"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("d:12,2", "dec"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("w:0", "fb0"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("w:8", "fb8"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("u", "utf8"),
            array_node(0, 0, vec![ptr::null(); 3], vec![]),
        ),
        (
            leaf("U", "lutf8"),
            array_node(0, 0, vec![ptr::null(); 3], vec![]),
        ),
        (
            leaf("z", "bin"),
            array_node(0, 0, vec![ptr::null(); 3], vec![]),
        ),
        (
            leaf("Z", "lbin"),
            array_node(0, 0, vec![ptr::null(); 3], vec![]),
        ),
        (
            field_node("u", "var_u", variant_meta.clone(), vec![], None),
            array_node(0, 0, vec![ptr::null(); 3], vec![]),
        ),
        (
            leaf("vu", "view2"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("vu", "view4"),
            array_node(0, 0, vec![ptr::null(); 4], vec![]),
        ),
        (
            leaf("vz", "bview4"),
            array_node(0, 0, vec![ptr::null(); 4], vec![]),
        ),
        (
            field_node("vu", "var_vu", variant_meta, vec![], None),
            array_node(0, 0, vec![ptr::null(); 4], vec![]),
        ),
        (
            field_node("+s", "st", None, vec![leaf("i", "a")], None),
            array_node(
                0,
                0,
                vec![ptr::null()],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node("+l", "lst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![ptr::null(); 2],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node("+L", "llst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![ptr::null(); 2],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node("+w:3", "flst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![ptr::null()],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node(
                "+m",
                "mp",
                None,
                vec![field_node(
                    "+s",
                    "entries",
                    None,
                    vec![leaf("u", "key"), leaf("i", "val")],
                    None,
                )],
                None,
            ),
            array_node(
                0,
                0,
                vec![ptr::null(); 2],
                vec![array_node(
                    0,
                    0,
                    vec![ptr::null()],
                    vec![
                        array_node(0, 0, vec![ptr::null(); 3], vec![]),
                        array_node(0, 0, vec![ptr::null(); 2], vec![]),
                    ],
                )],
            ),
        ),
        (
            field_node("i", "dict", None, vec![], Some(leaf("u", "vals"))),
            with_dictionary(
                array_node(0, 0, vec![ptr::null(); 2], vec![]),
                array_node(0, 0, vec![ptr::null(); 3], vec![]),
            ),
        ),
    ];
    let (fields, cols): (Vec<_>, Vec<_>) = valid_empty_cases.into_iter().unzip();
    let expected_cols = fields.len();
    let batch = import_columns(fields, cols, 0).unwrap();
    assert_eq!(batch.num_rows, 0);
    assert_eq!(batch.columns.len(), expected_cols);

    // 2. Missing required buffer slots on `length == 0` must still fail closed.
    let missing_buffer_cases: Vec<(SchemaNode, ArrayNode)> = vec![
        (
            leaf("i", "i32"),
            array_node(0, 0, vec![ptr::null()], vec![]),
        ),
        (
            leaf("b", "bool"),
            array_node(0, 0, vec![ptr::null()], vec![]),
        ),
        (
            leaf("w:4", "fb"),
            array_node(0, 0, vec![ptr::null()], vec![]),
        ),
        (
            leaf("vu", "vu"),
            array_node(0, 0, vec![ptr::null()], vec![]),
        ),
        (
            leaf("u", "utf8"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("U", "lutf8"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            leaf("z", "bin"),
            array_node(0, 0, vec![ptr::null(); 2], vec![]),
        ),
        (
            field_node("+w:3", "flst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node("+l", "lst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![ptr::null()],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
        (
            field_node("+L", "llst", None, vec![leaf("i", "item")], None),
            array_node(
                0,
                0,
                vec![ptr::null()],
                vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
            ),
        ),
    ];
    for (field, col) in missing_buffer_cases {
        let label = field._name.to_string_lossy().into_owned();
        let err = import_columns(vec![field], vec![col], 0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "case {label}");
    }

    // 3. A borrowed struct array with `null_count == 0` may omit its validity buffer table
    // (`n_buffers == 0`), whereas `null_count != 0` with `n_buffers == 0` must fail closed.
    let struct_schema = field_node("+s", "", None, vec![leaf("i", "x")], None);
    let mut borrowed_root = array_node(
        0,
        0,
        vec![],
        vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
    );
    // Give `children` a non-null table while leaving `n_buffers == 0` and `buffers == null`.
    assert_eq!(borrowed_root.raw.n_buffers, 0);
    // SAFETY: `struct_schema` and `borrowed_root` live on this stack frame.
    let empty_batch =
        unsafe { import_arrow_batch(&struct_schema.raw, &borrowed_root.raw) }.unwrap();
    assert_eq!(empty_batch.num_rows, 0);

    borrowed_root.raw.null_count = -1;
    // SAFETY: Same descriptors with `null_count = -1` and `n_buffers = 0`.
    let err = unsafe { import_arrow_batch(&struct_schema.raw, &borrowed_root.raw) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
}

#[test]
fn rejects_negative_and_overflowing_offsets_lengths_and_metadata() {
    let dummy = [0u8; 32];

    // 1. Negative length, negative offset, and `offset + length > isize::MAX` at root or child.
    for (length, offset) in [
        (-1i64, 0i64),
        (1, -1),
        (1, isize::MAX as i64),
        (2, isize::MAX as i64 - 1),
        (1, i64::MAX),
    ] {
        let mut col = array_node(1, 0, vec![ptr::null(), dummy.as_ptr().cast()], vec![]);
        col.raw.length = length;
        col.raw.offset = offset;
        let err = import_columns(vec![leaf("i", "x")], vec![col], 1).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // 2. `offset + length <= isize::MAX`, yet `(offset + length) * elem_width > isize::MAX`.
    for (format, offset, len) in [
        ("d:38,0", (isize::MAX as usize / 16) as i64, 2i64),
        ("w:1024", (isize::MAX as usize / 1024 + 1) as i64, 0),
        ("vu", (isize::MAX as usize / 16 + 1) as i64, 0),
        ("u", isize::MAX as i64, 0),
        ("U", (isize::MAX as usize / 8) as i64, 0),
    ] {
        let mut col = array_node(len, 0, vec![ptr::null(); 3], vec![]);
        col.raw.offset = offset;
        let schema = field_node("+s", "", None, vec![leaf(format, "x")], None);
        let parent = array_node(len, 0, vec![ptr::null()], vec![col]);
        // SAFETY: Descriptors use null/stack buffers and must fail bounds arithmetic before read.
        let err = unsafe { import_arrow_batch(&schema.raw, &parent.raw) }.unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "format {format}");
    }

    // 3. Nested list zero-length trailing offset overflow.
    for (format, offset) in [
        ("+l", isize::MAX as i64),
        ("+L", (isize::MAX as usize / 8) as i64),
        ("+w:4", 1i64),
    ] {
        let field = field_node(format, "lst", None, vec![leaf("i", "item")], None);
        let mut col = array_node(
            0,
            0,
            vec![ptr::null(); 2],
            vec![array_node(0, 0, vec![ptr::null(); 2], vec![])],
        );
        col.raw.offset = offset;
        let schema = field_node("+s", "", None, vec![field], None);
        let parent = array_node(0, 0, vec![ptr::null()], vec![col]);
        // SAFETY: All descriptors live on stack; extent overflow is rejected before buffer access.
        let err = unsafe { import_arrow_batch(&schema.raw, &parent.raw) }.unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "nested {format}");
    }

    // 4. Malformed `ArrowSchema` metadata framing (negative/excessive pair count or negative
    //    lengths).
    let bad_meta_blobs = [
        (-1i32).to_ne_bytes().to_vec(),
        5000i32.to_ne_bytes().to_vec(),
        [1i32.to_ne_bytes(), (-4i32).to_ne_bytes()].concat(),
        [
            1i32.to_ne_bytes().as_slice(),
            &1i32.to_ne_bytes(),
            b"k",
            &(-1i32).to_ne_bytes(),
        ]
        .concat(),
    ];
    for blob in bad_meta_blobs {
        let root = field_node(
            "+s",
            "",
            None,
            vec![field_node("i", "x", Some(blob), vec![], None)],
            None,
        );
        // SAFETY: Each malformed metadata buffer covers all bytes read up to the rejected header.
        let err = unsafe { import_arrow_schema(&root.raw) }.unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }
}

#[test]
fn stream_import_and_exported_callbacks_reject_null_unaligned_and_overlapping_pointers() {
    // 1. `import_arrow_stream` null, unaligned, and already-released pointers.
    // SAFETY: Testing explicit null-pointer rejection on `import_arrow_stream`.
    let err = unsafe { import_arrow_stream(ptr::null_mut()) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);

    let mut raw_words = [0u64; 16];
    // SAFETY: `+1` byte inside `[u64; 16]` yields a non-null, unaligned `*mut ArrowArrayStream`.
    let unaligned_stream =
        unsafe { raw_words.as_mut_ptr().cast::<u8>().add(1) }.cast::<ArrowArrayStream>();
    // SAFETY: Testing explicit alignment check before dereferencing `stream`.
    let err = unsafe { import_arrow_stream(unaligned_stream) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    let mut released_stream = ArrowArrayStream::empty();
    // SAFETY: `released_stream` is a valid empty slot.
    let err = unsafe { import_arrow_stream(&mut released_stream) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);

    // 2. Stream missing required callbacks still triggers its `release` callback once on error.
    static INCOMPLETE_STREAM_RELEASES: AtomicUsize = AtomicUsize::new(0);
    unsafe extern "C" fn count_stream_release(s: *mut ArrowArrayStream) {
        INCOMPLETE_STREAM_RELEASES.fetch_add(1, Ordering::SeqCst);
        // SAFETY: Callback owns `s`; `ptr::write` clears the C descriptor without re-entering
        // `ArrowArrayStream::drop` while `release` is still non-null.
        unsafe { s.write(ArrowArrayStream::empty()) };
    }
    // SAFETY: `count_stream_release` uses no `private_data`.
    let mut incomplete =
        unsafe { ArrowArrayStream::from_raw_for_test(count_stream_release, ptr::null_mut()) };
    // SAFETY: `incomplete` is a valid `ArrowArrayStream` missing `get_schema`.
    let err = unsafe { import_arrow_stream(&mut incomplete) }.unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(incomplete.is_released());
    assert_eq!(INCOMPLETE_STREAM_RELEASES.load(Ordering::SeqCst), 1);

    // 3. Exported `ArrowArrayStream` callback pointer/alignment/overlap defenses.
    let goose_schema = Schema::new(vec![Field::new("v", DataType::Int32, false)]);
    let batch = RowVector::new(
        Arc::new(goose_schema.clone()),
        vec![Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(7)]).unwrap()],
    )
    .unwrap();
    let mut exported = export_arrow_stream(goose_schema, vec![batch]);
    let get_schema = exported.get_schema.unwrap();
    let get_last_error = exported.get_last_error.unwrap();

    let mut schema_out = ArrowSchema::empty();
    let mut array_out = ArrowArray::empty();
    let unaligned_schema = unaligned_stream.cast::<ArrowSchema>();
    let unaligned_array = unaligned_stream.cast::<ArrowArray>();

    // SAFETY: Exercise null and unaligned pointer validation across all exported stream callbacks.
    unsafe {
        assert_eq!(get_schema(ptr::null_mut(), &mut schema_out), EINVAL);
        assert_eq!(get_schema(unaligned_stream, &mut schema_out), EINVAL);
        assert_eq!(get_schema(&mut exported, ptr::null_mut()), EINVAL);
        assert_eq!(get_schema(&mut exported, unaligned_schema), EINVAL);

        assert_eq!(stream_get_next(ptr::null_mut(), &mut array_out), EINVAL);
        assert_eq!(stream_get_next(unaligned_stream, &mut array_out), EINVAL);
        assert_eq!(stream_get_next(&mut exported, ptr::null_mut()), EINVAL);
        assert_eq!(stream_get_next(&mut exported, unaligned_array), EINVAL);

        assert!(get_last_error(ptr::null_mut()).is_null());
        assert!(get_last_error(unaligned_stream).is_null());
    }

    // Place `exported` inside a raw aligned word buffer and test an 8-byte-shifted overlapping
    // `out` pointer (aligned for `ArrowSchema` / `ArrowArray`, distinct base address, overlapping
    // byte range!).
    let mut arena = [0u64; 32];
    let stream_in_arena = arena.as_mut_ptr().cast::<ArrowArrayStream>();
    // SAFETY: `arena` is 256 bytes, 8-byte aligned, and large enough for `ArrowArrayStream`.
    unsafe {
        ptr::write(stream_in_arena, exported);
        let overlapping_schema = arena.as_mut_ptr().add(1).cast::<ArrowSchema>();
        let overlapping_array = arena.as_mut_ptr().add(1).cast::<ArrowArray>();
        assert_eq!(get_schema(stream_in_arena, overlapping_schema), EINVAL);
        assert_eq!(stream_get_next(stream_in_arena, overlapping_array), EINVAL);

        // The stream must remain completely intact and readable after rejecting overlapping `out`.
        assert_eq!(get_schema(stream_in_arena, &mut schema_out), 0);
        assert_eq!(CStr::from_ptr(schema_out.format).to_str().unwrap(), "+s");
        assert_eq!(stream_get_next(stream_in_arena, &mut array_out), 0);
        let imported = import_arrow_batch(&schema_out, &array_out).unwrap();
        assert_eq!(imported.get_row(0), vec![ScalarValue::Int32(7)]);

        // Reclaim `stream_in_arena` cleanly into a stack `ArrowArrayStream` so `Drop` releases it.
        let reclaimed = ptr::read(stream_in_arena);
        drop(reclaimed);
    }
}

#[test]
fn release_and_drop_are_idempotent_and_unwind_safe() {
    struct DropCounter(Arc<AtomicUsize>);
    impl Drop for DropCounter {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    // 1. Repeated `release_arrow_array` calls + `Drop` free private payload exactly once, and
    // null/unaligned pointers to `release_arrow_array` are safe no-ops.
    let count = Arc::new(AtomicUsize::new(0));
    let data = Box::new(ArrayPrivateData {
        _kept_alive: vec![Box::new(DropCounter(Arc::clone(&count)))],
        _buffer_ptrs: Vec::new(),
        _children_ptrs: Vec::new(),
        _children: Box::default(),
    });
    // SAFETY: `release_arrow_array` takes exclusive ownership of `Box<ArrayPrivateData>`.
    let mut array =
        unsafe { ArrowArray::from_raw_for_test(release_arrow_array, Box::into_raw(data).cast()) };
    let mut scratch = [0u64; 4];
    // SAFETY: Null, unaligned, and repeated release calls are explicitly guarded in `raw.rs`.
    unsafe {
        release_arrow_array(ptr::null_mut());
        release_arrow_array(
            scratch
                .as_mut_ptr()
                .cast::<u8>()
                .add(1)
                .cast::<ArrowArray>(),
        );
        release_arrow_array(&mut array);
        assert!(array.is_released());
        assert_eq!(count.load(Ordering::SeqCst), 1);
        release_arrow_array(&mut array);
        assert_eq!(count.load(Ordering::SeqCst), 1);
    }
    drop(array);
    assert_eq!(count.load(Ordering::SeqCst), 1);

    // 2. Exported `ArrowArray` and `ArrowArrayStream` catch Rust destructor panics inside their
    // `extern "C"` release callbacks when dropped, avoiding unwind aborts across the C ABI.
    static PANIC_PAYLOAD_DROPS: AtomicUsize = AtomicUsize::new(0);
    static PANIC_ITER_DROPS: AtomicUsize = AtomicUsize::new(0);

    struct PanicPayload;
    impl Drop for PanicPayload {
        fn drop(&mut self) {
            PANIC_PAYLOAD_DROPS.fetch_add(1, Ordering::SeqCst);
            panic!("owned array payload panic on drop");
        }
    }

    struct PanicIter;
    impl Iterator for PanicIter {
        type Item = exn::Result<RowVector, goose_io::IoError>;
        fn next(&mut self) -> Option<Self::Item> {
            None
        }
    }
    impl Drop for PanicIter {
        fn drop(&mut self) {
            PANIC_ITER_DROPS.fetch_add(1, Ordering::SeqCst);
            panic!("owned stream iterator panic on drop");
        }
    }

    let panic_data = Box::new(ArrayPrivateData {
        _kept_alive: vec![Box::new(PanicPayload)],
        _buffer_ptrs: Vec::new(),
        _children_ptrs: Vec::new(),
        _children: Box::default(),
    });
    // SAFETY: `release_arrow_array` owns `Box<ArrayPrivateData>` and catches panics before C exit.
    let panicking_array = unsafe {
        ArrowArray::from_raw_for_test(release_arrow_array, Box::into_raw(panic_data).cast())
    };
    drop(panicking_array);
    assert_eq!(PANIC_PAYLOAD_DROPS.load(Ordering::SeqCst), 1);

    let panicking_stream = export_arrow_stream_from_iter(Schema::empty(), PanicIter);
    drop(panicking_stream);
    assert_eq!(PANIC_ITER_DROPS.load(Ordering::SeqCst), 1);

    // 3. Foreign `ArrowArray` and `ArrowArrayStream` callbacks that neglect to clear `release`
    // are still forcibly marked released by `Drop`.
    static FORGETFUL_ARRAY_RELEASES: AtomicUsize = AtomicUsize::new(0);
    static FORGETFUL_STREAM_RELEASES: AtomicUsize = AtomicUsize::new(0);

    unsafe extern "C" fn forgetful_array_release(_a: *mut ArrowArray) {
        FORGETFUL_ARRAY_RELEASES.fetch_add(1, Ordering::SeqCst);
    }
    unsafe extern "C" fn forgetful_stream_release(_s: *mut ArrowArrayStream) {
        FORGETFUL_STREAM_RELEASES.fetch_add(1, Ordering::SeqCst);
    }

    // SAFETY: Neither callback dereferences `private_data`.
    let mut bad_array = std::mem::ManuallyDrop::new(unsafe {
        ArrowArray::from_raw_for_test(forgetful_array_release, ptr::null_mut())
    });
    // SAFETY: Neither callback dereferences `private_data`.
    let mut bad_stream = std::mem::ManuallyDrop::new(unsafe {
        ArrowArrayStream::from_raw_for_test(forgetful_stream_release, ptr::null_mut())
    });
    // SAFETY: Explicit `drop_in_place` runs `Drop` once; the second call verifies `release` was
    // cleared to `None` even though the foreign callback forgot to clear it.
    unsafe {
        ptr::drop_in_place(&mut *bad_array);
        assert!(bad_array.is_released());
        ptr::drop_in_place(&mut *bad_array);

        ptr::drop_in_place(&mut *bad_stream);
        assert!(bad_stream.is_released());
        ptr::drop_in_place(&mut *bad_stream);
    }
    assert_eq!(FORGETFUL_ARRAY_RELEASES.load(Ordering::SeqCst), 1);
    assert_eq!(FORGETFUL_STREAM_RELEASES.load(Ordering::SeqCst), 1);
}
