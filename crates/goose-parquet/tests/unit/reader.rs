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

use std::io::Write;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_array::Decimal128Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use arrow_array::StructArray;
use arrow_schema::Field;
use bytes::Bytes;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::variant::VariantRef;
use goose_parquet::ByteRange;
use goose_parquet::BytesChunkReader;
use goose_parquet::ChunkRangeReader;
use goose_parquet::ColumnChunkSlice;
use goose_parquet::IoError;
use goose_parquet::ParquetReadOptions;
use goose_parquet::ParquetReader;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use parquet::file::reader::Length;

fn encode(batch: RecordBatch, props: WriterProperties) -> Bytes {
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.into_inner().unwrap().into()
}

fn flat() -> Bytes {
    let prices = Decimal128Array::from(vec![Some(125), None, Some(-315), Some(425), Some(50)])
        .with_precision_and_scale(10, 2)
        .unwrap();
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as ArrayRef,
        ),
        (
            "label",
            Arc::new(StringArray::from(vec![
                Some("a"),
                Some("b"),
                Some("a"),
                None,
                Some("a"),
            ])) as ArrayRef,
        ),
        ("price", Arc::new(prices) as ArrayRef),
    ])
    .unwrap();
    encode(
        batch,
        WriterProperties::builder()
            .set_dictionary_enabled(true)
            .build(),
    )
}

#[test]
fn dictionary_predicate_and_runtime_filter_preserve_projection_order() {
    let reader = ParquetReader::from_bytes(flat()).unwrap();
    assert_eq!(reader.schema().field(2).data_type, DataType::Decimal(10, 2));
    assert!(
        reader
            .metadata()
            .row_group(0)
            .column(1)
            .dictionary_page_offset()
            .is_some()
    );
    let output = reader
        .read(&ParquetReadOptions {
            projection: Some(vec![2, 1, 2]),
            filters: vec![col("label").eq(lit("a"))],
            runtime_filters: vec![RuntimeFilter::from_i64_keys("id", &[2, 3, 5])],
            batch_size: 1,
        })
        .unwrap();
    assert_eq!(output.len(), 2);
    for (batch, amount) in output.iter().zip([-315, 50]) {
        assert_eq!(batch.num_rows, 1);
        let price = ScalarValue::Decimal128(amount, 10, 2);
        assert_eq!(
            batch.get_row(0),
            vec![price.clone(), ScalarValue::Utf8("a".into()), price]
        );
    }
}

#[test]
fn file_reader_preserves_nulls_and_counts_empty_projections() {
    let mut file = tempfile::tempfile().unwrap();
    file.write_all(&flat()).unwrap();
    let reader = ParquetReader::from_file(file).unwrap();
    let output = reader
        .read(&ParquetReadOptions {
            filters: vec![col("id").gt(lit(1_i64))],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(
        output[0].get_row(0)[2],
        ScalarValue::Null(DataType::Decimal(10, 2))
    );
    assert_eq!(output[0].get_row(2)[1], ScalarValue::Null(DataType::Utf8));
    let counts = reader
        .read(&ParquetReadOptions {
            projection: Some(vec![]),
            filters: vec![goose_ir::is_null(col("label"))],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(counts[0].num_rows, 1);
    assert!(counts[0].columns.is_empty());
}

#[test]
fn selected_struct_is_decoded_as_variant() {
    let profile = StructArray::from(vec![(
        Arc::new(Field::new("score", arrow_schema::DataType::Int64, false)),
        Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef,
    )]);
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
        ("profile", Arc::new(profile) as ArrayRef),
    ])
    .unwrap();
    let reader = ParquetReader::from_bytes(encode(batch, Default::default())).unwrap();
    assert_eq!(reader.schema().field(1).data_type, DataType::Variant);
    let output = reader
        .read(&ParquetReadOptions {
            projection: Some(vec![1]),
            filters: vec![col("id").eq(lit(2_i64))],
            ..Default::default()
        })
        .unwrap();
    assert_eq!(output[0].num_rows, 1);
    let ScalarValue::Variant(value) = &output[0].get_row(0)[0] else {
        panic!("expected nested value")
    };
    assert!(matches!(
        value.as_ref().get_field("score"),
        Some(VariantRef::Int(20))
    ));
}

struct Traced {
    input: BytesChunkReader,
    reads: Arc<parking_lot::Mutex<Vec<ByteRange>>>,
}

impl Length for Traced {
    fn len(&self) -> u64 {
        self.input.len()
    }
}

impl ChunkRangeReader for Traced {
    fn read_column_chunk(&self, start: u64, len: usize) -> exn::Result<ColumnChunkSlice, IoError> {
        self.reads.lock().push(ByteRange::new(start, len));
        self.input.read_column_chunk(start, len)
    }
}

#[test]
fn statistics_bloom_and_page_indexes_avoid_data_reads() {
    let batch = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(Int64Array::from_iter_values((0..512).map(|i| i * 2))) as ArrayRef,
        ),
        (
            "payload",
            Arc::new(Int64Array::from_iter_values(0..512)) as ArrayRef,
        ),
    ])
    .unwrap();
    let bytes = encode(
        batch,
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(256))
            .set_dictionary_enabled(false)
            .set_bloom_filter_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_data_page_row_count_limit(32)
            .set_write_batch_size(32)
            .build(),
    );
    let traced_reads: Arc<parking_lot::Mutex<Vec<ByteRange>>> = Default::default();
    let reader = ParquetReader::new(Traced {
        input: BytesChunkReader::new(bytes),
        reads: Arc::clone(&traced_reads),
    })
    .unwrap();
    let scan = |key: i64| {
        traced_reads.lock().clear();
        reader
            .read(&ParquetReadOptions {
                projection: Some(vec![1]),
                filters: vec![col("key").eq(lit(key))],
                ..Default::default()
            })
            .unwrap()
    };
    assert!(scan(-1).is_empty());
    assert!(traced_reads.lock().is_empty());
    let group = reader.metadata().row_group(0);
    let bloom = group.column(0).bloom_filter_offset().unwrap() as u64;
    assert!(scan(17).is_empty());
    let reads = traced_reads.lock().clone();
    assert!(reads.iter().any(|r| r.start == bloom));
    assert!(reads.iter().all(|r| r.start >= bloom));
    let output = scan(514);
    assert_eq!(output[0].get_row(0), vec![ScalarValue::Int64(257)]);
    let (start, len) = reader.metadata().row_group(1).column(1).byte_range();
    assert!(
        traced_reads
            .lock()
            .iter()
            .any(|r| r.start == start && (r.len as u64) < len)
    );
}

#[test]
fn rejects_unhandled_predicates_and_bad_ranges() {
    let reader = ParquetReader::from_bytes(flat()).unwrap();
    assert!(
        reader
            .read(&ParquetReadOptions {
                filters: vec![col("id").eq(col("id"))],
                ..Default::default()
            })
            .is_err()
    );
    assert!(
        reader
            .read(&ParquetReadOptions {
                projection: Some(vec![3]),
                ..Default::default()
            })
            .is_err()
    );
    assert!(ParquetReader::from_bytes(Bytes::from_static(b"PAR1")).is_err());
    assert!(
        BytesChunkReader::new(flat())
            .read_column_chunk(u64::MAX, 1)
            .is_err()
    );
}

#[test]
fn shredded_variant_reads_typed_and_binary_values() {
    use parquet::basic::LogicalType;
    use parquet::basic::Repetition;
    use parquet::data_type::ByteArray;
    use parquet::data_type::ByteArrayType;
    use parquet::data_type::Int32Type;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::Type;

    let fields = parse_message_type(
        "message fields {
        REQUIRED BINARY metadata;
        OPTIONAL BINARY value;
        OPTIONAL INT32 typed_value;
    }",
    )
    .unwrap();
    let variant = Type::group_type_builder("payload")
        .with_logical_type(Some(LogicalType::variant(Some(1))))
        .with_repetition(Repetition::REQUIRED)
        .with_fields(fields.get_fields().to_vec())
        .build()
        .unwrap();
    let schema = Type::group_type_builder("root")
        .with_fields(vec![Arc::new(variant)])
        .build()
        .unwrap();
    let mut writer =
        SerializedFileWriter::new(Vec::new(), Arc::new(schema), Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    // Both rows use an empty key dictionary. The second carries a binary true.
    let mut metadata = group.next_column().unwrap().unwrap();
    metadata
        .typed::<ByteArrayType>()
        .write_batch(
            &[ByteArray::from(vec![1, 0]), ByteArray::from(vec![1, 0])],
            None,
            None,
        )
        .unwrap();
    metadata.close().unwrap();
    let mut raw = group.next_column().unwrap().unwrap();
    raw.typed::<ByteArrayType>()
        .write_batch(&[ByteArray::from(vec![4])], Some(&[0, 1]), None)
        .unwrap();
    raw.close().unwrap();
    let mut typed = group.next_column().unwrap().unwrap();
    typed
        .typed::<Int32Type>()
        .write_batch(&[42], Some(&[1, 0]), None)
        .unwrap();
    typed.close().unwrap();
    group.close().unwrap();
    let reader = ParquetReader::from_bytes(writer.into_inner().unwrap().into()).unwrap();
    let output = reader.read(&ParquetReadOptions::default()).unwrap();
    for (i, json) in ["42", "true"].iter().enumerate() {
        assert_eq!(
            output[0].get_row(i)[0],
            ScalarValue::Variant(goose_ir::variant::parse_json(json).unwrap())
        );
    }
}

#[test]
fn typed_struct_filters_match_full_variant_reads() {
    use arrow_array::BooleanArray;
    use arrow_array::Float64Array;
    use goose_ir::ScalarFunc;
    use goose_ir::cast;
    use goose_ir::scalar_fn;
    use goose_ir::try_cast;

    let fields: Vec<(&str, ArrayRef)> = vec![
        (
            "n",
            Arc::new(Int64Array::from(vec![Some(150), None, Some(42)])),
        ),
        (
            "ratio",
            Arc::new(Float64Array::from(vec![Some(-0.0), Some(1.5), None])),
        ),
        (
            "flag",
            Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
        ),
        (
            "mixed",
            Arc::new(StringArray::from(vec![Some("bad"), Some("151"), None])),
        ),
    ];
    let payload = StructArray::from(
        fields
            .into_iter()
            .map(|(name, array)| {
                (
                    Arc::new(Field::new(name, array.data_type().clone(), true)),
                    array,
                )
            })
            .collect::<Vec<_>>(),
    );
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
        ("payload", Arc::new(payload) as ArrayRef),
    ])
    .unwrap();
    let reader = ParquetReader::from_bytes(encode(batch, Default::default())).unwrap();
    let full = reader.read(&Default::default()).unwrap();
    let path = |key: &str| scalar_fn(ScalarFunc::VariantGetField, vec![col("payload"), lit(key)]);
    for (key, bound, expected) in [
        ("n", ScalarValue::Int64(100), vec![1]),
        ("ratio", ScalarValue::Float64(0.0), vec![2]),
        ("flag", ScalarValue::Boolean(false), vec![1]),
        ("mixed", ScalarValue::Int64(100), vec![2]),
        ("absent", ScalarValue::Int64(100), vec![]),
    ] {
        let dt = bound.data_type();
        let value = goose_function::variant::eval_variant_field_path(
            &full[0].columns[1],
            &[key],
            false,
            None,
        )
        .unwrap();
        let typed = goose_function::eval_try_cast(&value, None, &dt).unwrap();
        let reference = (0..3)
            .filter(|&i| {
                typed
                    .get_scalar(i)
                    .sql_partial_cmp(&bound)
                    .is_some_and(|c| c.is_gt())
            })
            .map(|i| i as i64 + 1)
            .collect::<Vec<_>>();
        assert_eq!(reference, expected);
        let expr = if matches!(key, "mixed" | "absent") {
            try_cast(path(key), dt)
        } else {
            cast(path(key), dt)
        };
        let output = reader
            .read(&ParquetReadOptions {
                projection: Some(vec![0]),
                filters: vec![lit(bound).lt(expr)],
                batch_size: 1,
                ..Default::default()
            })
            .unwrap();
        let rows = output
            .iter()
            .flat_map(|batch| batch.active_indices().map(|i| batch.get_row(i)[0].clone()))
            .collect::<Vec<_>>();
        assert_eq!(
            rows,
            reference
                .into_iter()
                .map(ScalarValue::Int64)
                .collect::<Vec<_>>(),
            "{key}"
        );
    }
    assert!(
        reader
            .read(&ParquetReadOptions {
                filters: vec![cast(path("mixed"), DataType::Int64).gt(lit(100_i64))],
                ..Default::default()
            })
            .is_err()
    );
}
