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

use std::ffi::CString;
use std::os::raw::c_int;
use std::os::raw::c_void;
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::arrow_ffi::*;
use goose_io::test_utils::arrow_ffi::export::ArrayPrivateData;
use goose_io::test_utils::arrow_ffi::export::release_arrow_array;
use goose_io::test_utils::arrow_ffi::export::split_arrow_batch;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn import_honors_struct_offset_validity_and_decimal_precision() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Int64,
        true,
    )]));
    let vector = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(3),
        ],
    )
    .unwrap();
    let batch = RowVector::new(schema, vec![vector]).unwrap();
    let (schema, mut array) = export_arrow_batch(&batch).unwrap();
    let bits = [0b0000_0010u8];
    let mut buffers = [bits.as_ptr().cast::<c_void>()];
    array.length = 2;
    array.offset = 1;
    array.null_count = 1;
    array.buffers = buffers.as_mut_ptr();
    // SAFETY: Both structs and the replacement validity buffer live through import.
    let batch = unsafe { import_arrow_batch(&schema, &array) }.unwrap();
    assert_eq!(batch.get_row(0), vec![ScalarValue::Int64(2)]);
    assert_eq!(batch.get_row(1), vec![ScalarValue::Null(DataType::Int64)]);

    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        DataType::Decimal(2, 0),
        false,
    )]));
    let decimal = Vector::Flat(FlatVector::Decimal128 {
        values: goose_vector::AlignedBuffer::from_slice(&[123i128]),
        precision: 2,
        scale: 0,
        nulls: None,
    });
    let batch = RowVector::new(schema, vec![decimal]).unwrap();
    let (schema, array) = export_arrow_batch(&batch).unwrap();
    // SAFETY: Both structs originate in the exporter and remain alive through import.
    let error = unsafe { import_arrow_batch(&schema, &array) }.unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::Overflow);
}

#[test]
fn arrow_stream_partitions_utf8_and_variant_at_the_offset_limit() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("text", DataType::Utf8, false),
        Field::new("variant", DataType::Variant, false),
    ]));
    let text: Vec<_> = ["abcd", "ef", "ghij"]
        .into_iter()
        .map(|text| ScalarValue::Utf8(text.to_owned()))
        .collect();
    let values: Vec<_> = ["1", "\"abcdef\"", "3"]
        .into_iter()
        .map(|json| ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap()))
        .collect();
    let batch = RowVector::new_with_rows(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &text).unwrap(),
            Vector::from_scalars(&DataType::Variant, &values).unwrap(),
        ],
        3,
    )
    .unwrap();
    let chunks = split_arrow_batch(batch.clone(), 8).unwrap();
    assert_eq!(
        chunks
            .iter()
            .map(|chunk| chunk.num_rows)
            .collect::<Vec<_>>(),
        [1, 1, 1]
    );
    for (row, chunk) in chunks.iter().enumerate() {
        assert_eq!(chunk.get_row(0), batch.get_row(row));
    }
    assert!(split_arrow_batch(batch, 7).is_err());
}

#[test]
fn arrow_array_release_catches_panicking_owned_buffer() {
    struct PanicOnDrop;
    impl Drop for PanicOnDrop {
        fn drop(&mut self) {
            panic!("panicking buffer destructor");
        }
    }
    let data = Box::new(ArrayPrivateData {
        _kept_alive: vec![Box::new(PanicOnDrop)],
        _buffer_ptrs: Vec::new(),
        _children_ptrs: Vec::new(),
        _children: Box::default(),
    });
    // SAFETY: The callback takes sole ownership of this boxed ArrayPrivateData.
    let mut array =
        unsafe { ArrowArray::from_raw_for_test(release_arrow_array, Box::into_raw(data).cast()) };
    // SAFETY: The array owns a matching private state and release callback.
    unsafe { release_arrow_array(&mut array) };
    assert!(array.is_released());
    drop(array);
}

#[test]
fn arrow_c_stream_roundtrip_all_types_nulls_and_variant_extension() {
    let schema = Schema::new(vec![
        Field::new("b", DataType::Boolean, true),
        Field::new("i32", DataType::Int32, true),
        Field::new("i64", DataType::Int64, true),
        Field::new("f32", DataType::Float32, true),
        Field::new("f64", DataType::Float64, true),
        Field::new("dt", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("dec", DataType::Decimal(10, 2), true),
        Field::new("s", DataType::Utf8, true),
        Field::new("v", DataType::Variant, true),
        Field::new("n", DataType::Null, true),
    ]);

    let v0 = goose_ir::variant::parse_json(r#"{"role":"user","steps":[1,2]}"#).unwrap();
    let v2 = goose_ir::variant::parse_json(r#"["ok",true]"#).unwrap();

    let batch = RowVector::new_with_rows(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Boolean,
                &[
                    ScalarValue::Boolean(true),
                    ScalarValue::Null(DataType::Boolean),
                    ScalarValue::Boolean(false),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(-7),
                    ScalarValue::Null(DataType::Int32),
                    ScalarValue::Int32(42),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1_000_000_000_000),
                    ScalarValue::Int64(0),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float32,
                &[
                    ScalarValue::Float32(1.5),
                    ScalarValue::Null(DataType::Float32),
                    ScalarValue::Float32(-2.25),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Float64,
                &[
                    ScalarValue::Float64(3.125),
                    ScalarValue::Float64(-0.5),
                    ScalarValue::Null(DataType::Float64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Date32,
                &[
                    ScalarValue::Date32(20_000),
                    ScalarValue::Null(DataType::Date32),
                    ScalarValue::Date32(20_001),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::TimestampMicros,
                &[
                    ScalarValue::TimestampMicros(1_700_000_000_123_456),
                    ScalarValue::Null(DataType::TimestampMicros),
                    ScalarValue::TimestampMicros(0),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(10, 2),
                &[
                    ScalarValue::Decimal128(12345, 10, 2),
                    ScalarValue::Null(DataType::Decimal(10, 2)),
                    ScalarValue::Decimal128(-99, 10, 2),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("short".into()),
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("a much longer out-of-line utf8 string".into()),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Variant,
                &[
                    ScalarValue::Variant(v0.clone()),
                    ScalarValue::Null(DataType::Variant),
                    ScalarValue::Variant(v2.clone()),
                ],
            )
            .unwrap(),
            Vector::new_null(DataType::Null, 3),
        ],
        3,
    )
    .unwrap();

    let mut stream = export_arrow_stream(schema.clone(), vec![batch.clone(), batch.clone()]);
    assert!(!stream.is_released());
    // SAFETY: `stream` was just initialized by `export_arrow_stream`.
    let (imported_schema, imported_batches) = unsafe { import_arrow_stream(&mut stream) }.unwrap();
    assert!(stream.is_released());
    assert_eq!(imported_schema.fields.len(), schema.fields.len());
    for (a, b) in imported_schema.fields.iter().zip(schema.fields.iter()) {
        assert_eq!(a.name, b.name);
        assert_eq!(a.data_type, b.data_type);
        assert_eq!(a.nullable, b.nullable);
    }
    assert_eq!(imported_batches.len(), 2);
    for rb in &imported_batches {
        assert_eq!(rb.num_rows, 3);
        for r in 0..3 {
            assert_eq!(rb.get_row(r), batch.get_row(r));
        }
    }
}

#[test]
fn arrow_c_stream_release_callback_always_fires() {
    static RELEASED: AtomicUsize = AtomicUsize::new(0);

    unsafe extern "C" fn dummy_get_schema(
        _s: *mut ArrowArrayStream,
        out: *mut ArrowSchema,
    ) -> c_int {
        let schema =
            export_arrow_schema(&Schema::new(vec![Field::new("x", DataType::Int64, false)]))
                .unwrap();
        // SAFETY: `out` is caller-allocated.
        unsafe { ptr::write(out, schema) };
        0
    }
    unsafe extern "C" fn dummy_get_next(_s: *mut ArrowArrayStream, out: *mut ArrowArray) -> c_int {
        // SAFETY: `out` is caller-allocated.
        unsafe { ptr::write(out, ArrowArray::empty()) };
        0
    }
    unsafe extern "C" fn dummy_release(s: *mut ArrowArrayStream) {
        RELEASED.fetch_add(1, Ordering::SeqCst);
        // SAFETY: The callback owns this slot and has no private data.
        unsafe { s.write(ArrowArrayStream::empty()) };
    }

    // SAFETY: The dummy release callback requires no private state.
    let mut st = unsafe { ArrowArrayStream::from_raw_for_test(dummy_release, ptr::null_mut()) };
    st.get_schema = Some(dummy_get_schema);
    st.get_next = Some(dummy_get_next);
    let before = RELEASED.load(Ordering::SeqCst);
    // SAFETY: `st` is a valid ArrowArrayStream.
    let (schema, batches) = unsafe { import_arrow_stream(&mut st) }.unwrap();
    assert_eq!(schema.len(), 1);
    assert!(batches.is_empty());
    assert_eq!(RELEASED.load(Ordering::SeqCst), before + 1);
    assert!(st.is_released());
}

/// Hand-built Arrow schema node; buffers and children live as long as the node.
struct SchemaNode {
    _format: CString,
    _name: CString,
    _children: Vec<SchemaNode>,
    _child_ptrs: Vec<*mut ArrowSchema>,
    _dictionary: Option<Box<SchemaNode>>,
    raw: ArrowSchema,
}

fn field_node(
    format: &str,
    name: &str,
    children: Vec<SchemaNode>,
    dictionary: Option<SchemaNode>,
) -> SchemaNode {
    let mut node = SchemaNode {
        _format: CString::new(format).unwrap(),
        _name: CString::new(name).unwrap(),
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
    node.raw.flags = ARROW_FLAG_NULLABLE;
    node.raw.n_children = node._child_ptrs.len() as i64;
    node.raw.children = node._child_ptrs.as_mut_ptr();
    node.raw.dictionary = node
        ._dictionary
        .as_mut()
        .map_or(ptr::null_mut(), |d| ptr::from_mut(&mut d.raw));
    node
}

fn leaf(format: &str, name: &str) -> SchemaNode {
    field_node(format, name, Vec::new(), None)
}

/// Hand-built Arrow array node referencing caller-owned buffers.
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
    node.raw.buffers = node._buffers.as_mut_ptr();
    node.raw.n_children = node._child_ptrs.len() as i64;
    node.raw.children = node._child_ptrs.as_mut_ptr();
    node
}

fn with_dictionary(mut node: ArrayNode, dictionary: ArrayNode) -> ArrayNode {
    let dictionary = node._dictionary.insert(Box::new(dictionary));
    node.raw.dictionary = ptr::from_mut(&mut dictionary.raw);
    node
}

fn buf<T>(values: &[T]) -> *const c_void {
    values.as_ptr().cast()
}

/// Imports one row-aligned struct batch built from the given fields and columns.
fn import_columns(
    fields: Vec<SchemaNode>,
    columns: Vec<ArrayNode>,
    rows: i64,
) -> exn::Result<RowVector, goose_io::IoError> {
    let schema = field_node("+s", "", fields, None);
    let array = array_node(rows, 0, vec![ptr::null()], columns);
    // SAFETY: Every descriptor and buffer is owned by this frame or the caller for the call.
    unsafe { import_arrow_batch(&schema.raw, &array.raw) }
}

#[test]
fn timestamp_formats_import_signed_utc_microseconds() {
    let values = [-1_i64, 0, 1_700_000_000_123_456];
    for format in ["tsu:", "tsu:UTC"] {
        let column = array_node(3, 0, vec![ptr::null(), buf(&values)], vec![]);
        let batch = import_columns(vec![leaf(format, "ts")], vec![column], 3).unwrap();
        for (row, value) in values.into_iter().enumerate() {
            assert_eq!(batch.get_row(row), [ScalarValue::TimestampMicros(value)]);
        }
    }
}

fn variant(json: &str) -> ScalarValue {
    ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap())
}

fn int32_column(values: &[i32]) -> ArrayNode {
    array_node(
        values.len() as i64,
        0,
        vec![ptr::null(), buf(values)],
        Vec::new(),
    )
}

fn utf8_column(offsets: &[i32], data: &[u8]) -> ArrayNode {
    array_node(
        offsets.len() as i64 - 1,
        0,
        vec![ptr::null(), buf(offsets), buf(data)],
        Vec::new(),
    )
}

/// Builds 16-byte Arrow view descriptors: inline values carry their bytes, others point at
/// `(buffer, offset)` in a variadic data buffer.
fn view(len: i32, inline: &[u8], buffer: i32, offset: i32) -> [u8; 16] {
    let mut out = [0u8; 16];
    out[..4].copy_from_slice(&len.to_le_bytes());
    if len <= 12 {
        out[4..4 + inline.len()].copy_from_slice(inline);
    } else {
        out[4..8].copy_from_slice(&inline[..4]);
        out[8..12].copy_from_slice(&buffer.to_le_bytes());
        out[12..].copy_from_slice(&offset.to_le_bytes());
    }
    out
}

#[test]
fn import_nested_struct_list_and_map_columns() {
    let a = [1i32, 2];
    let (b_off, b_data) = ([0i32, 1, 3], *b"xyz");
    let list_off = [0i32, 2, 3];
    let list_items = [10i32, 20, 30];
    let list_valid = [0b01u8];
    let map_off = [0i32, 1, 3];
    let (key_off, key_data) = ([0i32, 1, 2, 3], *b"kmn");
    let map_values = [5i32, 6, 7];

    let fields = vec![
        field_node("+s", "st", vec![leaf("i", "a"), leaf("u", "b")], None),
        field_node("+l", "list", vec![leaf("i", "item")], None),
        field_node(
            "+m",
            "map",
            vec![field_node(
                "+s",
                "entries",
                vec![leaf("u", "key"), leaf("i", "value")],
                None,
            )],
            None,
        ),
    ];
    let columns = vec![
        array_node(
            2,
            0,
            vec![ptr::null()],
            vec![int32_column(&a), utf8_column(&b_off, &b_data)],
        ),
        array_node(
            2,
            1,
            vec![buf(&list_valid), buf(&list_off)],
            vec![int32_column(&list_items)],
        ),
        array_node(
            2,
            0,
            vec![ptr::null(), buf(&map_off)],
            vec![array_node(
                3,
                0,
                vec![ptr::null()],
                vec![utf8_column(&key_off, &key_data), int32_column(&map_values)],
            )],
        ),
    ];
    let batch = import_columns(fields, columns, 2).unwrap();
    assert_eq!(
        batch.get_row(0),
        [
            variant(r#"{"a":1,"b":"x"}"#),
            variant("[10,20]"),
            variant(r#"{"k":5}"#),
        ]
    );
    assert_eq!(
        batch.get_row(1),
        [
            variant(r#"{"a":2,"b":"yz"}"#),
            ScalarValue::Null(DataType::Variant),
            variant(r#"{"m":6,"n":7}"#),
        ]
    );
}

#[test]
fn import_dictionary_float16_date64_and_byte_views() {
    let indices = [1i32, 0, 1];
    let (dict_off, dict_data) = ([0i32, 1, 3], *b"abc");
    let halves = [0x3c00u16, 0xc000, 0x3800];
    let millis = [0i64, 3 * 86_400_000, -1];
    let long = b"an out-of-line view value";
    let views = [
        view(2, b"hi", 0, 0),
        view(long.len() as i32, long, 0, 0),
        view(0, b"", 0, 0),
    ]
    .concat();
    let sizes = [long.len() as i64];

    let fields = vec![
        field_node("i", "dict", Vec::new(), Some(leaf("u", "values"))),
        leaf("e", "half"),
        leaf("tdm", "date"),
        leaf("vu", "text"),
        leaf("vz", "bytes"),
    ];
    let view_column = || {
        array_node(
            3,
            0,
            vec![ptr::null(), buf(&views), buf(long), buf(&sizes)],
            Vec::new(),
        )
    };
    let columns = vec![
        with_dictionary(int32_column(&indices), utf8_column(&dict_off, &dict_data)),
        array_node(3, 0, vec![ptr::null(), buf(&halves)], Vec::new()),
        array_node(3, 0, vec![ptr::null(), buf(&millis)], Vec::new()),
        view_column(),
        view_column(),
    ];
    let batch = import_columns(fields, columns, 3).unwrap();
    let text = String::from_utf8(long.to_vec()).unwrap();
    let expected = [
        ("bc", 1.0, 0, "hi"),
        ("a", -2.0, 3, text.as_str()),
        ("bc", 0.5, -1, ""),
    ];
    for (row, (dict, half, date, text)) in expected.into_iter().enumerate() {
        assert_eq!(
            batch.get_row(row),
            [
                ScalarValue::Utf8(dict.into()),
                ScalarValue::Float32(half),
                ScalarValue::Date32(date),
                ScalarValue::Utf8(text.into()),
                ScalarValue::Binary(text.as_bytes().to_vec()),
            ]
        );
    }
}

#[test]
fn import_rejects_offsets_beyond_the_addressable_extent() {
    let offsets = [0i64; 4];
    let data = [0u8; 4];
    for (format, width) in [("u", 4), ("U", 8), ("z", 4), ("+l", 4), ("+L", 8)] {
        // `offset + len` fits, but the trailing offset slot `offset + len + 1` does not.
        let start = (isize::MAX as usize / width - 1) as i64;
        let field = if format.starts_with('+') {
            field_node(format, "c", vec![leaf("i", "item")], None)
        } else {
            leaf(format, "c")
        };
        let mut column = array_node(
            1,
            0,
            vec![ptr::null(), buf(&offsets), buf(&data)],
            if format.starts_with('+') {
                vec![int32_column(&[1])]
            } else {
                Vec::new()
            },
        );
        column.raw.offset = start;
        let error = import_columns(vec![field], vec![column], 1).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption, "{format}");
    }

    // Decreasing and negative offsets are rejected as well.
    for offsets in [[0i32, 3, 1], [0, -1, 2]] {
        let error = import_columns(vec![leaf("u", "c")], vec![utf8_column(&offsets, b"abc")], 2)
            .unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    }
}

#[test]
fn import_rejects_map_entries_beyond_the_addressable_extent() {
    let map_off = [0i32, 1];
    let entry_valid = [0xffu8];
    let keys = [0i32, 1];
    let field = field_node(
        "+m",
        "map",
        vec![field_node(
            "+s",
            "entries",
            vec![leaf("i", "key"), leaf("i", "value")],
            None,
        )],
        None,
    );
    let mut entries = array_node(
        1,
        -1,
        vec![buf(&entry_valid)],
        vec![int32_column(&keys), int32_column(&keys)],
    );
    entries.raw.offset = isize::MAX as i64;
    let column = array_node(1, 0, vec![ptr::null(), buf(&map_off)], vec![entries]);
    let error = import_columns(vec![field], vec![column], 1).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn import_rejects_null_count_without_validity_or_out_of_range() {
    let values = [7i32, 8];
    let valid = [0b10u8];
    let column = |null_count: i64, validity: *const c_void| {
        array_node(2, null_count, vec![validity, buf(&values)], Vec::new())
    };
    for (null_count, validity) in [
        (1, ptr::null()),
        (2, ptr::null()),
        (3, buf(&valid)),
        (-2, buf(&valid)),
    ] {
        let error = import_columns(vec![leaf("i", "c")], vec![column(null_count, validity)], 2)
            .unwrap_err();
        assert_eq!(
            error.code,
            goose_ir::ErrorCode::DataCorruption,
            "{null_count}"
        );
    }
    // An unknown null count without a bitmap means every slot is valid.
    let batch = import_columns(vec![leaf("i", "c")], vec![column(-1, ptr::null())], 2).unwrap();
    assert_eq!(batch.get_row(0), [ScalarValue::Int32(7)]);
    let batch = import_columns(vec![leaf("i", "c")], vec![column(-1, buf(&valid))], 2).unwrap();
    assert_eq!(batch.get_row(0), [ScalarValue::Null(DataType::Int32)]);
    assert_eq!(batch.get_row(1), [ScalarValue::Int32(8)]);

    // The parent struct of the batch follows the same rule.
    let schema = field_node("+s", "", vec![leaf("i", "c")], None);
    let mut array = array_node(2, 1, vec![ptr::null()], vec![column(0, ptr::null())]);
    // SAFETY: All descriptors and buffers outlive the call.
    let error = unsafe { import_arrow_batch(&schema.raw, &array.raw) }.unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    array.raw.null_count = 0;
    // SAFETY: As above.
    unsafe { import_arrow_batch(&schema.raw, &array.raw) }.unwrap();
}

#[test]
fn import_views_bound_the_declared_buffer_count() {
    let long = b"an out-of-line view value";
    let inline = view(2, b"ok", 0, 0);
    // Only buffers that views reference are resolved, so a large real buffer table is cheap.
    let variadic = 1 << 16;
    let sizes = vec![0i64; variadic];
    let mut buffers = vec![ptr::null(); variadic + 3];
    buffers[1] = buf(&inline);
    buffers[variadic + 2] = buf(&sizes);
    let batch = import_columns(
        vec![leaf("vu", "c")],
        vec![array_node(1, 0, buffers, Vec::new())],
        1,
    )
    .unwrap();
    assert_eq!(batch.get_row(0), [ScalarValue::Utf8("ok".into())]);

    // A declared count beyond the 32-bit buffer index space is rejected before any read.
    for n_buffers in [i32::MAX as i64 + 4, i64::MAX] {
        let mut column = array_node(1, 0, vec![ptr::null(), buf(&inline)], Vec::new());
        column.raw.n_buffers = n_buffers;
        let error = import_columns(vec![leaf("vu", "c")], vec![column], 1).unwrap_err();
        assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
    }

    // A view naming a buffer past the declared count is rejected.
    let missing = view(long.len() as i32, long, 1, 0);
    let sizes = [long.len() as i64];
    let column = array_node(
        1,
        0,
        vec![ptr::null(), buf(&missing), buf(long), buf(&sizes)],
        Vec::new(),
    );
    let error = import_columns(vec![leaf("vz", "c")], vec![column], 1).unwrap_err();
    assert_eq!(error.code, goose_ir::ErrorCode::DataCorruption);
}

#[test]
fn exported_descriptors_survive_moves_and_reimport() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("i", DataType::Int64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("n", DataType::Null, true),
    ]));
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[ScalarValue::Int64(4), ScalarValue::Null(DataType::Int64)],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Null(DataType::Utf8),
                    ScalarValue::Utf8("ok".into()),
                ],
            )
            .unwrap(),
            Vector::new_null(DataType::Null, 2),
        ],
    )
    .unwrap();
    let (schema, array) = export_arrow_batch(&batch).unwrap();
    // Moving the descriptors must not invalidate the pointers into their private state.
    let moved = Box::new((schema, array));
    let (schema, array) = *moved;
    assert_eq!(schema.n_children, 3);
    assert_eq!(array.n_children, 3);
    let Vector::Flat(FlatVector::Int64 { values, .. }) = batch.column(0) else {
        panic!("expected a flat primitive column");
    };
    // SAFETY: Child zero is a live primitive export with its values in slot one.
    let exported = unsafe { *(**array.children).buffers.add(1) };
    assert_eq!(exported, buf(values.as_slice()));
    // SAFETY: The exporter keeps every child descriptor alive until release.
    let child = unsafe { &**array.children.add(1) };
    assert_eq!(child.n_buffers, 3);
    assert_eq!(child.null_count, 1);
    // SAFETY: Both descriptors originate in the exporter and remain alive through import.
    let imported = unsafe { import_arrow_batch(&schema, &array) }.unwrap();
    for row in 0..2 {
        assert_eq!(imported.get_row(row), batch.get_row(row));
    }
    let (mut schema, mut array) = (schema, array);
    drop(std::mem::take(&mut schema));
    drop(std::mem::take(&mut array));
    assert!(schema.is_released() && array.is_released());
}

mod export_tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::IoError;
    use goose_io::arrow_ffi::*;
    use goose_io::test_utils::arrow_ffi::ERRNO_EIO;
    use goose_io::test_utils::arrow_ffi::export::*;
    use goose_ir::Schema;
    use goose_vector::RowVector;

    struct TrackedIterator {
        calls: Arc<AtomicUsize>,
        dropped: Arc<AtomicBool>,
        fail: bool,
    }

    impl Iterator for TrackedIterator {
        type Item = exn::Result<RowVector, IoError>;

        fn next(&mut self) -> Option<Self::Item> {
            match self.calls.fetch_add(1, Ordering::Relaxed) {
                0 => Some(Ok(RowVector::empty(Arc::new(Schema::empty())))),
                1 if self.fail => Some(Err(IoError::internal("Iterator failed").into())),
                _ => None,
            }
        }
    }

    impl Drop for TrackedIterator {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Relaxed);
        }
    }

    #[test]
    fn arrow_stream_pulls_one_batch_and_releases_source_on_terminal_next() {
        for fail in [false, true] {
            let calls = Arc::new(AtomicUsize::new(0));
            let dropped = Arc::new(AtomicBool::new(false));
            let mut stream = export_arrow_stream_from_iter(
                Schema::empty(),
                TrackedIterator {
                    calls: Arc::clone(&calls),
                    dropped: Arc::clone(&dropped),
                    fail,
                },
            );
            assert_eq!(calls.load(Ordering::Relaxed), 0);
            let mut array = ArrowArray::empty();
            // SAFETY: the stream and output slot use Goose's Arrow C layout.
            assert_eq!(unsafe { stream_get_next(&mut stream, &mut array) }, 0);
            assert!(!array.is_released());
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            assert!(!dropped.load(Ordering::Relaxed));
            drop(array);

            let mut end = ArrowArray::empty();
            // SAFETY: end is an empty output slot and stream remains valid.
            let code = unsafe { stream_get_next(&mut stream, &mut end) };
            assert_eq!(code, if fail { ERRNO_EIO } else { 0 });
            assert!(end.is_released());
            assert!(dropped.load(Ordering::Relaxed));
            // SAFETY: the terminal callback leaves a valid reusable empty slot.
            assert_eq!(unsafe { stream_get_next(&mut stream, &mut end) }, 0);
            assert_eq!(calls.load(Ordering::Relaxed), 2);
        }
    }
}

#[test]
fn arrow_buffers_accept_unaligned_slices_and_null_empty_storage() {
    let mut bytes = [0u8; 16];
    let start = usize::from(bytes.as_ptr().cast::<i32>().is_aligned());
    let bytes = &mut bytes[start..];
    for (i, value) in [0i32, 1, 3].into_iter().enumerate() {
        bytes[i * 4..i * 4 + 4].copy_from_slice(&value.to_ne_bytes());
    }
    let mut ints = array_node(1, 0, vec![ptr::null(), buf(bytes)], vec![]);
    ints.raw.offset = 1;
    let mut text = array_node(1, 0, vec![ptr::null(), buf(bytes), buf(b"abc")], vec![]);
    text.raw.offset = 1;
    let row = import_columns(vec![leaf("i", "i"), leaf("u", "s")], vec![ints, text], 1).unwrap();
    assert_eq!(
        row.get_row(0),
        [ScalarValue::Int32(1), ScalarValue::Utf8("bc".into())]
    );

    for format in ["i", "b", "u", "vu", "w:4"] {
        let empty = array_node(0, 0, vec![ptr::null(); 3], vec![]);
        assert_eq!(
            import_columns(vec![leaf(format, "x")], vec![empty], 0)
                .unwrap()
                .num_rows,
            0
        );
    }
}

#[test]
fn arrow_rejects_invalid_counts_and_cleared_descriptors() {
    for count in [-1, i64::MAX] {
        let mut field = leaf("i", "x");
        field.raw.n_children = count;
        assert!(import_columns(vec![field], vec![int32_column(&[1])], 1).is_err());
        for children in [true, false] {
            let mut column = int32_column(&[1]);
            if children {
                column.raw.n_children = count;
            } else {
                column.raw.n_buffers = count;
            }
            assert!(import_columns(vec![leaf("i", "x")], vec![column], 1).is_err());
        }
    }
    let schema = export_arrow_schema(&Schema::new(vec![])).unwrap();
    // SAFETY: Both slots are initialized and contain no child or data pointers.
    assert!(unsafe { import_arrow_batch(&schema, &ArrowArray::empty()) }.is_err());
}

#[test]
fn arrow_borrowed_null_parameter_child_with_zero_buffers_imports_cleanly() {
    let mut null_col = array_node(1, 1, vec![], vec![]);
    null_col.raw.buffers = ptr::null_mut();
    null_col.raw.children = ptr::null_mut();
    assert!(null_col.raw.is_released());
    assert!(null_col.raw.buffers.is_null());
    assert!(null_col.raw.children.is_null());

    let schema = field_node("+s", "", vec![leaf("i", "n"), leaf("n", "z")], None);
    let row = array_node(1, 0, vec![ptr::null()], vec![int32_column(&[42]), null_col]);
    // SAFETY: `schema` and `row` own their borrowed Arrow C descriptors and buffers for this call.
    let params = unsafe { import_arrow_parameter_row(&schema.raw, &row.raw) }.unwrap();
    assert_eq!(params.num_rows, 1);
    assert_eq!(
        params.get_row(0),
        [ScalarValue::Int32(42), ScalarValue::Null(DataType::Null)]
    );
}

#[test]
fn arrow_inline_byte_views_without_variadic_sizes_buffer_import_and_reject_out_of_line() {
    let mut inline_str_view = [0u8; 16];
    let s = "短";
    inline_str_view[0..4].copy_from_slice(&(s.len() as i32).to_ne_bytes());
    inline_str_view[4..4 + s.len()].copy_from_slice(s.as_bytes());
    let mut str_views = Vec::with_capacity(32);
    str_views.extend_from_slice(&inline_str_view);
    str_views.extend_from_slice(&[0u8; 16]);
    let validity = [0b01u8];
    let str_col = array_node(2, 1, vec![buf(&validity), buf(&str_views)], vec![]);

    let mut inline_bin_view = [0u8; 16];
    inline_bin_view[0..4].copy_from_slice(&3i32.to_ne_bytes());
    inline_bin_view[4..7].copy_from_slice(b"abc");
    let mut bin_views = Vec::with_capacity(32);
    bin_views.extend_from_slice(&inline_bin_view);
    bin_views.extend_from_slice(&[0u8; 16]);
    let bin_col = array_node(2, 1, vec![buf(&validity), buf(&bin_views)], vec![]);

    let batch = import_columns(
        vec![leaf("vu", "s"), leaf("vz", "b")],
        vec![str_col, bin_col],
        2,
    )
    .unwrap();
    assert_eq!(
        batch.get_row(0),
        [
            ScalarValue::Utf8(s.to_owned()),
            ScalarValue::Binary(b"abc".to_vec()),
        ]
    );
    assert_eq!(
        batch.get_row(1),
        [
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Null(DataType::Binary),
        ]
    );

    // Non-inline view (length 13 > 12) with 0 variadic buffers must fail cleanly.
    let mut out_of_line = [0u8; 16];
    out_of_line[0..4].copy_from_slice(&13i32.to_ne_bytes());
    let bad_col = array_node(1, 0, vec![ptr::null(), buf(&out_of_line)], vec![]);
    assert!(import_columns(vec![leaf("vu", "s")], vec![bad_col], 1).is_err());
}
