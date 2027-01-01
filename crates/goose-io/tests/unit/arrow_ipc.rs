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

use std::sync::Arc;

use arrow_ipc::writer::StreamWriter;
use arrow_schema::DataType as A;
use arrow_schema::Schema as ArrowSchema;
use goose_io::arrow_ffi::ARROW_EXTENSION_NAME_KEY;
use goose_io::arrow_ffi::VARIANT_EXTENSION_NAME;
use goose_io::arrow_ipc::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_kit::fault::TruncatingReader;
use goose_test_kit::fault::truncation_cutoffs;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn ipc_parses_variant_extension_with_utf8_view_storage() {
    let field = arrow_schema::Field::new("v", A::Utf8View, true).with_metadata([(
        ARROW_EXTENSION_NAME_KEY.to_owned(),
        VARIANT_EXTENSION_NAME.to_owned(),
    )]);
    let schema = Arc::new(ArrowSchema::new(vec![field]));
    let values = arrow_array::StringViewArray::from(vec![Some(r#"{"n":12}"#), None]);
    let batch = arrow_array::RecordBatch::try_new(schema.clone(), vec![Arc::new(values)]).unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let (schema, rows) = decode_batches_from_arrow_ipc(bytes.as_slice()).unwrap();
    assert_eq!(schema.fields[0].data_type, DataType::Variant);
    assert_eq!(
        rows[0].get_row(0),
        [ScalarValue::Variant(
            goose_ir::variant::parse_json(r#"{"n":12}"#).unwrap()
        )]
    );
    assert_eq!(rows[0].get_row(1), [ScalarValue::Null(DataType::Variant)]);
}

#[test]
fn ipc_preserves_schema_rows_and_empty_streams() {
    let vals = [
        ScalarValue::Null(DataType::Null),
        ScalarValue::UInt64(u64::MAX),
        ScalarValue::Binary(vec![0, 255]),
        ScalarValue::Decimal128(12345, 20, 3),
        ScalarValue::Date32(-14),
        ScalarValue::TimestampMicros(12345),
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"n":1}"#).unwrap()),
        ScalarValue::Utf8("héllo".into()),
    ];
    let schema = Schema::new(
        vals.iter()
            .map(|v| Field::new("duplicate", v.data_type(), true))
            .collect(),
    );
    let cols = vals
        .iter()
        .map(|v| {
            Vector::from_scalars(
                &v.data_type(),
                &[v.clone(), ScalarValue::Null(v.data_type())],
            )
            .unwrap()
        })
        .collect();
    let batch = RowVector::new_with_rows(Arc::new(schema.clone()), cols, 2).unwrap();
    let encoded = encode_batches_to_arrow_ipc(&schema, &[batch.clone(), batch.clone()]).unwrap();
    let raw = arrow_ipc::reader::StreamReader::try_new(encoded.as_slice(), None).unwrap();
    assert_eq!(
        raw.schema()
            .field(6)
            .metadata()
            .get(ARROW_EXTENSION_NAME_KEY)
            .unwrap(),
        VARIANT_EXTENSION_NAME
    );
    let (decoded, batches) = decode_batches_from_arrow_ipc(encoded.as_slice()).unwrap();
    assert_eq!(decoded, schema);
    assert_eq!(batches, [batch.clone(), batch]);
    let encoded = encode_batches_to_arrow_ipc(&schema, &[]).unwrap();
    let (decoded, batches) = decode_batches_from_arrow_ipc(encoded.as_slice()).unwrap();
    assert_eq!(decoded, schema);
    assert!(batches.is_empty());
    assert!(decode_batches_from_arrow_ipc(&encoded[..6]).is_err());
}

#[test]
fn ipc_reports_cut_streams_and_never_returns_partial_batches() {
    let schema = Schema::new(vec![Field::new("s", DataType::Utf8, true)]);
    let values = [
        ScalarValue::Utf8("goose".into()),
        ScalarValue::Null(DataType::Utf8),
    ];
    let column = Vector::from_scalars(&DataType::Utf8, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    let encoded = encode_batches_to_arrow_ipc(&schema, &[batch.clone(), batch.clone()]).unwrap();
    for cutoff in truncation_cutoffs(encoded.len()) {
        // A stream may end after any whole frame, so a cut on a frame boundary is valid.
        let cut = TruncatingReader::truncate_at(encoded.as_slice(), cutoff).with_max_chunk(7);
        if let Ok((_, batches)) = decode_batches_from_arrow_ipc(cut) {
            assert!(batches.iter().all(|b| *b == batch), "cutoff {cutoff}");
        }
        let kind = std::io::ErrorKind::ConnectionReset;
        let mut failing = TruncatingReader::fail_at(encoded.as_slice(), cutoff, kind, "peer reset");
        let err = decode_batches_from_arrow_ipc(&mut failing).unwrap_err();
        assert!(failing.fault_triggered());
        assert!(err.to_string().contains("peer reset"), "{cutoff}: {err:?}");
    }
}

#[test]
fn ipc_decodes_extended_scalar_json_and_nested_types() {
    use arrow_array::ArrayRef;
    use arrow_array::FixedSizeBinaryArray;
    use arrow_array::Float16Array;
    use arrow_array::Int32Array;
    use arrow_array::ListArray;
    use arrow_array::MapArray;
    use arrow_array::StringArray;
    use arrow_array::StructArray;
    use arrow_array::Time32MillisecondArray;
    use arrow_array::Time64MicrosecondArray;
    use arrow_array::types::ArrowPrimitiveType;
    use arrow_array::types::Float16Type;
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::Fields;
    use arrow_schema::TimeUnit;

    let struct_fields: Fields = vec![
        arrow_schema::Field::new("k", A::Int32, false),
        arrow_schema::Field::new("v", A::Utf8, true),
    ]
    .into();
    let list_item = Arc::new(arrow_schema::Field::new("item", A::Int32, true));
    let map_entries = Arc::new(arrow_schema::Field::new(
        "entries",
        A::Struct(
            vec![
                arrow_schema::Field::new("keys", A::Utf8, false),
                arrow_schema::Field::new("values", A::Int32, true),
            ]
            .into(),
        ),
        false,
    ));

    let schema = Arc::new(ArrowSchema::new(vec![
        arrow_schema::Field::new("f16", A::Float16, true),
        arrow_schema::Field::new("t32", A::Time32(TimeUnit::Millisecond), true),
        arrow_schema::Field::new("t64", A::Time64(TimeUnit::Microsecond), true),
        arrow_schema::Field::new("fsb", A::FixedSizeBinary(3), true),
        arrow_schema::Field::new("json", A::Utf8, true)
            .with_metadata([(ARROW_EXTENSION_NAME_KEY.to_owned(), "arrow.json".to_owned())]),
        arrow_schema::Field::new("st", A::Struct(struct_fields.clone()), true),
        arrow_schema::Field::new("lst", A::List(list_item.clone()), true),
        arrow_schema::Field::new("mp", A::Map(map_entries.clone(), false), true),
    ]));

    let f16_col: ArrayRef = Arc::new(Float16Array::from(vec![
        Some(<Float16Type as ArrowPrimitiveType>::Native::from_f32(1.5)),
        None,
    ]));
    let t32_col: ArrayRef = Arc::new(Time32MillisecondArray::from(vec![Some(2_500), None]));
    let t64_col: ArrayRef = Arc::new(Time64MicrosecondArray::from(vec![Some(42_000), None]));
    let fsb_col: ArrayRef = Arc::new(
        FixedSizeBinaryArray::try_from_sparse_iter_with_size(
            vec![Some([1u8, 2, 3]), None].into_iter(),
            3,
        )
        .unwrap(),
    );
    let json_col: ArrayRef = Arc::new(StringArray::from(vec![Some(r#"{"a":7}"#), None]));
    let st_col: ArrayRef = Arc::new(StructArray::new(
        struct_fields,
        vec![
            Arc::new(Int32Array::from(vec![10, 20])),
            Arc::new(StringArray::from(vec![Some("hi"), None])),
        ],
        Some(arrow_buffer::NullBuffer::from(vec![true, false])),
    ));
    let lst_col: ArrayRef = Arc::new(ListArray::new(
        list_item,
        OffsetBuffer::new(vec![0i32, 2, 2].into()),
        Arc::new(Int32Array::from(vec![Some(1), Some(2)])),
        Some(arrow_buffer::NullBuffer::from(vec![true, false])),
    ));
    let map_struct = StructArray::new(
        vec![
            arrow_schema::Field::new("keys", A::Utf8, false),
            arrow_schema::Field::new("values", A::Int32, true),
        ]
        .into(),
        vec![
            Arc::new(StringArray::from(vec!["x"])),
            Arc::new(Int32Array::from(vec![Some(9)])),
        ],
        None,
    );
    let mp_col: ArrayRef = Arc::new(MapArray::new(
        map_entries,
        OffsetBuffer::new(vec![0i32, 1, 1].into()),
        map_struct,
        Some(arrow_buffer::NullBuffer::from(vec![true, false])),
        false,
    ));

    let batch = arrow_array::RecordBatch::try_new(
        schema.clone(),
        vec![
            f16_col, t32_col, t64_col, fsb_col, json_col, st_col, lst_col, mp_col,
        ],
    )
    .unwrap();
    let mut bytes = Vec::new();
    {
        let mut writer = StreamWriter::try_new(&mut bytes, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }

    let (decoded_schema, batches) = decode_batches_from_arrow_ipc(bytes.as_slice()).unwrap();
    assert_eq!(
        decoded_schema
            .fields
            .iter()
            .map(|f| f.data_type.clone())
            .collect::<Vec<_>>(),
        vec![
            DataType::Float32,
            DataType::Int64,
            DataType::Int64,
            DataType::Binary,
            DataType::Variant,
            DataType::Variant,
            DataType::Variant,
            DataType::Variant,
        ]
    );
    assert_eq!(batches.len(), 1);
    let row0 = batches[0].get_row(0);
    assert_eq!(row0[0], ScalarValue::Float32(1.5));
    assert_eq!(row0[1], ScalarValue::Int64(2_500_000));
    assert_eq!(row0[2], ScalarValue::Int64(42_000));
    assert_eq!(row0[3], ScalarValue::Binary(vec![1, 2, 3]));
    assert_eq!(
        row0[4],
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"a":7}"#).unwrap())
    );
    assert_eq!(
        row0[5],
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"k":10,"v":"hi"}"#).unwrap())
    );
    assert_eq!(
        row0[6],
        ScalarValue::Variant(goose_ir::variant::parse_json("[1,2]").unwrap())
    );
    assert_eq!(
        row0[7],
        ScalarValue::Variant(goose_ir::variant::parse_json(r#"{"x":9}"#).unwrap())
    );
    for (col_idx, cell) in batches[0].get_row(1).iter().enumerate() {
        assert!(cell.is_null(), "row 1 col {col_idx} should be null");
    }
}
