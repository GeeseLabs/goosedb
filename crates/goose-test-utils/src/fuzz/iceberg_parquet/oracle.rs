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

//! Independent unpruned `arrow-rs` reference decoder for Parquet equivalence checking.
//!
//! Decodes the exact Parquet byte buffer through upstream `ParquetRecordBatchReaderBuilder`
//! with zero row-group, page-index, Bloom, or column-projection pruning, and converts Arrow
//! arrays independently into Goose `Schema`, `RowVector`, and `Vec<Vec<ScalarValue>>`.

use std::sync::Arc;

use goose_io::test_utils::parquet_reader::arrow_array::Array;
use goose_io::test_utils::parquet_reader::arrow_array::ListArray;
use goose_io::test_utils::parquet_reader::arrow_array::MapArray;
use goose_io::test_utils::parquet_reader::arrow_array::StructArray;
use goose_io::test_utils::parquet_reader::arrow_array::cast::AsArray;
use goose_io::test_utils::parquet_reader::arrow_array::types::Date32Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Decimal32Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Decimal64Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Decimal128Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Float32Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Float64Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Int32Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::Int64Type;
use goose_io::test_utils::parquet_reader::arrow_array::types::TimestampMicrosecondType;
use goose_io::test_utils::parquet_reader::arrow_schema::DataType as ArrowDataType;
use goose_io::test_utils::parquet_reader::bytes::Bytes;
use goose_io::test_utils::parquet_reader::parquet::arrow::arrow_reader::ArrowReaderOptions;
use goose_io::test_utils::parquet_reader::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use goose_io::test_utils::parquet_reader::parquet::basic::LogicalType;
use goose_io::test_utils::parquet_reader::parquet::basic::Repetition;
use goose_io::test_utils::parquet_reader::parquet::schema::types::Type as ParquetType;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::VariantBuilder;
use goose_ir::variant::VariantValue;
use goose_vector::RowVector;
use goose_vector::Vector;

pub struct ReferenceTable {
    pub schema: Schema,
    pub rows: Vec<Vec<ScalarValue>>,
    pub batch: RowVector,
}

pub fn decode_reference_parquet(bytes: Bytes) -> ReferenceTable {
    let options = ArrowReaderOptions::new().with_skip_arrow_metadata(true);
    let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(bytes, options)
        .expect("upstream arrow-rs ParquetRecordBatchReaderBuilder");
    let pq_roots = builder.parquet_schema().root_schema().get_fields().to_vec();
    let arrow_schema = Arc::clone(builder.schema());
    assert_eq!(pq_roots.len(), arrow_schema.fields().len());

    let fields: Vec<Field> = pq_roots
        .iter()
        .zip(arrow_schema.fields())
        .map(|(pq_type, arrow_field)| {
            let nullable = pq_type.get_basic_info().repetition() != Repetition::REQUIRED;
            let dt = reference_root_type(pq_type, arrow_field.data_type());
            Field::new(pq_type.name().to_owned(), dt, nullable)
        })
        .collect();
    let schema = Schema::new(fields);

    let reader = builder
        .with_batch_size(2048)
        .build()
        .expect("build upstream ParquetRecordBatchReader");

    let mut rows = Vec::new();
    for batch_res in reader {
        let rb = batch_res.expect("upstream arrow-rs batch decode");
        for row_idx in 0..rb.num_rows() {
            let mut row = Vec::with_capacity(schema.len());
            for (col_idx, (field, pq_type)) in schema.fields.iter().zip(&pq_roots).enumerate() {
                let col = rb.column(col_idx).as_ref();
                row.push(reference_scalar(col, row_idx, &field.data_type, pq_type));
            }
            rows.push(row);
        }
    }

    let vectors: Vec<Vector> = (0..schema.len())
        .map(|col_idx| {
            let dt = &schema.field(col_idx).data_type;
            let col_vals: Vec<ScalarValue> = rows.iter().map(|r| r[col_idx].clone()).collect();
            Vector::from_scalars(dt, &col_vals).expect("build reference column Vector")
        })
        .collect();
    let batch = if schema.is_empty() {
        RowVector::new_with_rows(Arc::new(schema.clone()), Vec::new(), rows.len())
            .expect("empty-column reference RowVector")
    } else {
        RowVector::new(Arc::new(schema.clone()), vectors).expect("reference RowVector")
    };

    ReferenceTable {
        schema,
        rows,
        batch,
    }
}

fn is_uuid_leaf(pq_type: &ParquetType) -> bool {
    pq_type.is_primitive()
        && matches!(
            pq_type.get_basic_info().logical_type_ref(),
            Some(LogicalType::Uuid)
        )
}

fn format_uuid_hyphenated(bytes: &[u8]) -> String {
    assert_eq!(bytes.len(), 16);
    format!(
        "{:02x}{:02x}{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}-{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
        bytes[0],
        bytes[1],
        bytes[2],
        bytes[3],
        bytes[4],
        bytes[5],
        bytes[6],
        bytes[7],
        bytes[8],
        bytes[9],
        bytes[10],
        bytes[11],
        bytes[12],
        bytes[13],
        bytes[14],
        bytes[15],
    )
}

fn reference_root_type(pq_type: &ParquetType, arrow_dt: &ArrowDataType) -> DataType {
    if pq_type.is_group() || pq_type.get_basic_info().repetition() == Repetition::REPEATED {
        return DataType::Variant;
    }
    if is_uuid_leaf(pq_type) {
        return DataType::Utf8;
    }
    match arrow_dt {
        ArrowDataType::Boolean => DataType::Boolean,
        ArrowDataType::Int32 => DataType::Int32,
        ArrowDataType::Int64 => DataType::Int64,
        ArrowDataType::Float32 => DataType::Float32,
        ArrowDataType::Float64 => DataType::Float64,
        ArrowDataType::Decimal32(p, s)
        | ArrowDataType::Decimal64(p, s)
        | ArrowDataType::Decimal128(p, s) => DataType::Decimal(*p, *s),
        ArrowDataType::Date32 => DataType::Date32,
        ArrowDataType::Timestamp(_, _) => DataType::TimestampMicros,
        ArrowDataType::Utf8 | ArrowDataType::LargeUtf8 | ArrowDataType::Utf8View => DataType::Utf8,
        ArrowDataType::Binary
        | ArrowDataType::LargeBinary
        | ArrowDataType::BinaryView
        | ArrowDataType::FixedSizeBinary(_) => DataType::Binary,
        other => panic!("unexpected Arrow root type in reference oracle: {other:?}"),
    }
}

fn reference_scalar(
    arr: &dyn Array,
    row: usize,
    target_dt: &DataType,
    pq_type: &ParquetType,
) -> ScalarValue {
    if arr.is_null(row) {
        return ScalarValue::Null(target_dt.clone());
    }
    match target_dt {
        DataType::Boolean => ScalarValue::Boolean(arr.as_boolean().value(row)),
        DataType::Int32 => ScalarValue::Int32(arr.as_primitive::<Int32Type>().value(row)),
        DataType::Int64 => ScalarValue::Int64(arr.as_primitive::<Int64Type>().value(row)),
        DataType::Float32 => ScalarValue::Float32(arr.as_primitive::<Float32Type>().value(row)),
        DataType::Float64 => ScalarValue::Float64(arr.as_primitive::<Float64Type>().value(row)),
        DataType::Decimal(p, s) => {
            let v = match arr.data_type() {
                ArrowDataType::Decimal32(_, _) => {
                    i128::from(arr.as_primitive::<Decimal32Type>().value(row))
                }
                ArrowDataType::Decimal64(_, _) => {
                    i128::from(arr.as_primitive::<Decimal64Type>().value(row))
                }
                ArrowDataType::Decimal128(_, _) => arr.as_primitive::<Decimal128Type>().value(row),
                other => panic!("unexpected decimal Arrow array: {other:?}"),
            };
            ScalarValue::Decimal128(v, *p, *s)
        }
        DataType::Date32 => ScalarValue::Date32(arr.as_primitive::<Date32Type>().value(row)),
        DataType::TimestampMicros => {
            ScalarValue::TimestampMicros(arr.as_primitive::<TimestampMicrosecondType>().value(row))
        }
        DataType::Utf8 => {
            if is_uuid_leaf(pq_type) {
                ScalarValue::Utf8(format_uuid_hyphenated(
                    arr.as_fixed_size_binary().value(row),
                ))
            } else {
                let s = match arr.data_type() {
                    ArrowDataType::Utf8 => arr.as_string::<i32>().value(row),
                    ArrowDataType::LargeUtf8 => arr.as_string::<i64>().value(row),
                    ArrowDataType::Utf8View => arr.as_string_view().value(row),
                    other => panic!("unexpected Utf8 Arrow array: {other:?}"),
                };
                ScalarValue::Utf8(s.to_owned())
            }
        }
        DataType::Binary => {
            let b = match arr.data_type() {
                ArrowDataType::Binary => arr.as_binary::<i32>().value(row),
                ArrowDataType::LargeBinary => arr.as_binary::<i64>().value(row),
                ArrowDataType::BinaryView => arr.as_binary_view().value(row),
                ArrowDataType::FixedSizeBinary(_) => arr.as_fixed_size_binary().value(row),
                other => panic!("unexpected Binary Arrow array: {other:?}"),
            };
            ScalarValue::Binary(b.to_vec())
        }
        DataType::Variant => {
            let mut vb = VariantBuilder::new();
            encode_reference_variant(arr, row, pq_type, &mut vb);
            let bytes = vb.finish_into_vec().expect("finalize reference Variant");
            ScalarValue::Variant(
                VariantValue::from_bytes(&bytes).expect("validate reference Variant bytes"),
            )
        }
        other => panic!("unexpected target DataType in reference oracle: {other:?}"),
    }
}

fn encode_reference_variant(
    arr: &dyn Array,
    row: usize,
    pq_type: &ParquetType,
    vb: &mut VariantBuilder,
) {
    if arr.is_null(row) {
        vb.add_json_null();
        return;
    }
    match arr.data_type() {
        ArrowDataType::Boolean => vb.add_bool(arr.as_boolean().value(row)),
        ArrowDataType::Int32 => vb.add_i64(i64::from(arr.as_primitive::<Int32Type>().value(row))),
        ArrowDataType::Int64 => vb.add_i64(arr.as_primitive::<Int64Type>().value(row)),
        ArrowDataType::Float32 => vb.add_f32(arr.as_primitive::<Float32Type>().value(row)),
        ArrowDataType::Float64 => vb.add_f64(arr.as_primitive::<Float64Type>().value(row)),
        ArrowDataType::Decimal128(_, scale) => {
            vb.add_decimal128(arr.as_primitive::<Decimal128Type>().value(row), *scale);
        }
        ArrowDataType::Date32 => vb.add_date32(arr.as_primitive::<Date32Type>().value(row)),
        ArrowDataType::Timestamp(_, _) => {
            vb.add_timestamp_micros(arr.as_primitive::<TimestampMicrosecondType>().value(row));
        }
        ArrowDataType::Utf8 => vb
            .add_string(arr.as_string::<i32>().value(row))
            .expect("variant string"),
        ArrowDataType::LargeUtf8 => vb
            .add_string(arr.as_string::<i64>().value(row))
            .expect("variant string"),
        ArrowDataType::Utf8View => vb
            .add_string(arr.as_string_view().value(row))
            .expect("variant string"),
        ArrowDataType::Binary => vb
            .add_binary(arr.as_binary::<i32>().value(row))
            .expect("variant binary"),
        ArrowDataType::FixedSizeBinary(16) if is_uuid_leaf(pq_type) => vb
            .add_string(&format_uuid_hyphenated(
                arr.as_fixed_size_binary().value(row),
            ))
            .expect("variant uuid"),
        ArrowDataType::FixedSizeBinary(_) => vb
            .add_binary(arr.as_fixed_size_binary().value(row))
            .expect("variant fixed binary"),
        ArrowDataType::Struct(fields) => {
            let sa = arr
                .as_any()
                .downcast_ref::<StructArray>()
                .expect("StructArray");
            let pq_children = pq_type.get_fields();
            vb.begin_object();
            for (idx, (field, col)) in fields.iter().zip(sa.columns()).enumerate() {
                vb.add_string(field.name()).expect("struct key");
                let child_pq = pq_children.get(idx).map_or(pq_type, Arc::as_ref);
                encode_reference_variant(col.as_ref(), row, child_pq, vb);
            }
            vb.end_object().expect("end struct object");
        }
        ArrowDataType::List(_) => {
            let la = arr.as_any().downcast_ref::<ListArray>().expect("ListArray");
            let elem_pq = pq_type
                .get_fields()
                .first()
                .and_then(|repeated| repeated.get_fields().first())
                .map_or(pq_type, Arc::as_ref);
            let offsets = la.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            vb.begin_array();
            for i in start..end {
                encode_reference_variant(la.values().as_ref(), i, elem_pq, vb);
            }
            vb.end_array().expect("end list array");
        }
        ArrowDataType::Map(_, _) => {
            let ma = arr.as_any().downcast_ref::<MapArray>().expect("MapArray");
            let kv_fields = pq_type
                .get_fields()
                .first()
                .map(|kv| kv.get_fields())
                .unwrap_or(&[]);
            let key_pq = kv_fields.first().map_or(pq_type, Arc::as_ref);
            let val_pq = kv_fields.get(1).map_or(pq_type, Arc::as_ref);
            let offsets = ma.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            vb.begin_object();
            for i in start..end {
                let key_text = map_key_string(ma.keys().as_ref(), i, key_pq);
                vb.add_string(&key_text).expect("map key");
                encode_reference_variant(ma.values().as_ref(), i, val_pq, vb);
            }
            vb.end_object().expect("end map object");
        }
        other => panic!("unsupported nested Arrow type in reference oracle: {other:?}"),
    }
}

fn map_key_string(keys: &dyn Array, idx: usize, pq_type: &ParquetType) -> String {
    match keys.data_type() {
        ArrowDataType::Int32 => keys.as_primitive::<Int32Type>().value(idx).to_string(),
        ArrowDataType::Int64 => keys.as_primitive::<Int64Type>().value(idx).to_string(),
        ArrowDataType::Utf8 => keys.as_string::<i32>().value(idx).to_owned(),
        ArrowDataType::LargeUtf8 => keys.as_string::<i64>().value(idx).to_owned(),
        ArrowDataType::Utf8View => keys.as_string_view().value(idx).to_owned(),
        ArrowDataType::FixedSizeBinary(16) if is_uuid_leaf(pq_type) => {
            format_uuid_hyphenated(keys.as_fixed_size_binary().value(idx))
        }
        other => panic!("unsupported map key type in reference oracle: {other:?}"),
    }
}
