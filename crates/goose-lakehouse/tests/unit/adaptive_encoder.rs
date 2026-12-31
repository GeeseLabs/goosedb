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

use arrow_array::Int64Array;
use goose_io::test_utils::adaptive_encoder::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_lakehouse::ParquetWriterIcebergExt as _;
use goose_vector::RowVector;
use goose_vector::Vector;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

fn setup() -> (RowVector, AdaptiveParquetWriter) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let values = (0..9).map(ScalarValue::Int64).collect::<Vec<_>>();
    let vector = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let config = AdaptiveEncoderConfig {
        row_group_rows_override: Some(2),
        ..Default::default()
    };
    let writer = AdaptiveParquetWriter::new_in_memory(&schema, config, None).unwrap();
    (RowVector::new(schema, vec![vector]).unwrap(), writer)
}

#[test]
fn reverse_start_keeps_row_groups_in_arrival_order() {
    let (batch, mut writer) = setup();
    let first = writer
        .prepare_shared_batch(&batch.slice(0, 5))
        .unwrap()
        .unwrap();
    let second = writer
        .prepare_shared_batch(&batch.slice(5, 4))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        let later = scope.spawn(second);
        first().unwrap();
        later.join().unwrap().unwrap();
    });
    let (bytes, summary) = writer.finish_to_vec().unwrap();
    assert_eq!(summary.rows_written, 9);
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
    assert_eq!(reader.metadata().num_row_groups(), 5);
    let mut actual = Vec::new();
    for rb in reader.build().unwrap() {
        let rb = rb.unwrap();
        let col = rb.column(0).as_any().downcast_ref::<Int64Array>().unwrap();
        actual.extend_from_slice(col.values());
    }
    assert_eq!(actual, (0..9).collect::<Vec<_>>());
}

#[test]
fn abandoned_group_wakes_later_writers_and_blocks_publication() {
    let (batch, mut writer) = setup();
    let first = writer
        .prepare_shared_batch(&batch.slice(0, 2))
        .unwrap()
        .unwrap();
    let second = writer
        .prepare_shared_batch(&batch.slice(2, 2))
        .unwrap()
        .unwrap();
    std::thread::scope(|scope| {
        let later = scope.spawn(second);
        drop(first);
        assert!(later.join().unwrap().is_err());
    });
    assert!(writer.finish_to_vec().is_err());
}

#[test]
fn sample_spans_batches_and_selects_physical_encodings() {
    use parquet::basic::Compression;
    use parquet::basic::Encoding;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("key", DataType::Binary, false),
        Field::new("metric", DataType::Float64, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("uuid", DataType::Utf8, false),
    ]));
    let mut seed = 17u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed.to_le_bytes()
    };
    // The sampled values occupy 8 + 1 + 16 + 8 + 10 + 16 bytes per row.
    let config = AdaptiveEncoderConfig {
        target_row_group_bytes: 59 * 131_072,
        ..Default::default()
    };
    let mut writer = AdaptiveParquetWriter::new_in_memory(&schema, config, None).unwrap();
    let fields = schema
        .fields
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let ty = ["long", "string", "binary", "double", "string", "uuid"][i];
            serde_json::from_value(serde_json::json!({
                "id": i+1, "name": f.name, "type":ty, "required":true
            }))
            .unwrap()
        })
        .collect::<Vec<_>>();
    writer.set_iceberg_types(&fields).unwrap();
    for start in [0, 1024, 2048, 3072] {
        let columns = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| {
                let values = (start..start + 1024)
                    .map(|j| match i {
                        0 => ScalarValue::Int64(j),
                        1 => ScalarValue::Utf8((j % 3).to_string()),
                        2 => ScalarValue::Binary([next(), next()].concat()),
                        3 => ScalarValue::Float64(j as f64),
                        4 => ScalarValue::Utf8(format!("/path/{j:04}")),
                        _ => {
                            let id = goose_parquet::schema::uuid_text(&[next(), next()].concat())
                                .unwrap();
                            ScalarValue::Utf8(String::from_utf8(id.to_vec()).unwrap())
                        }
                    })
                    .collect::<Vec<_>>();
                Vector::from_scalars(&f.data_type, &values).unwrap()
            })
            .collect();
        let batch = RowVector::new(schema.clone(), columns).unwrap();
        assert!(writer.prepare_shared_batch(&batch).unwrap().is_none());
    }
    let (bytes, summary) = writer.finish_to_vec().unwrap();
    let report = summary.encode_report;
    assert_eq!(report.chosen_row_group_rows, 131_072);
    assert_eq!(report.sample_rows_analyzed, 2048);
    assert_eq!(report.column_profiles[1].ndv_sample, 3);
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes)).unwrap();
    let group = reader.metadata().row_group(0);
    for (i, encoding) in [
        Encoding::DELTA_BINARY_PACKED,
        Encoding::RLE_DICTIONARY,
        Encoding::DELTA_LENGTH_BYTE_ARRAY,
        Encoding::BYTE_STREAM_SPLIT,
        Encoding::DELTA_BYTE_ARRAY,
        Encoding::PLAIN,
    ]
    .into_iter()
    .enumerate()
    {
        let col = group.column(i);
        assert!(col.encodings().any(|e| e == encoding), "{i}: {encoding}");
        assert_eq!(col.bloom_filter_offset().is_some(), matches!(i, 2 | 5));
        assert_eq!(col.dictionary_page_offset().is_some(), i == 1);
    }
    assert_eq!(group.column(2).compression(), Compression::UNCOMPRESSED);
    assert_eq!(group.column(5).compression(), Compression::UNCOMPRESSED);
    assert_eq!(group.num_rows(), 4096);
}

#[test]
fn empty_and_oversized_single_row_batches_fallback_cleanly() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("blob", DataType::Binary, false),
    ]));

    // 1. Zero-row empty writer finishes cleanly with 0 sampled rows.
    let empty_writer =
        AdaptiveParquetWriter::new_in_memory(&schema, Default::default(), None).unwrap();
    let (empty_bytes, empty_summary) = empty_writer.finish_to_vec().unwrap();
    assert_eq!(empty_summary.rows_written, 0);
    assert_eq!(empty_summary.encode_report.sample_rows_analyzed, 0);
    let empty_reader =
        ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(empty_bytes)).unwrap();
    assert_eq!(empty_reader.metadata().file_metadata().num_rows(), 0);

    // 2. Oversized row 0 (> 4 MiB SAMPLE_BYTES) yields `sample_rows == 0` without panic or
    //    div-by-zero.
    let huge_blob = vec![0xab; (4 << 20) + 64 * 1024];
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(7)]).unwrap(),
            Vector::from_scalars(&DataType::Binary, &[ScalarValue::Binary(huge_blob.clone())])
                .unwrap(),
        ],
    )
    .unwrap();
    let mut writer =
        AdaptiveParquetWriter::new_in_memory(&schema, Default::default(), None).unwrap();
    writer.write_batch(&batch).unwrap();
    let (bytes, summary) = writer.finish_to_vec().unwrap();
    assert_eq!(summary.rows_written, 1);
    assert_eq!(summary.encode_report.sample_rows_analyzed, 0);
    let mut reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap();
    let rb = reader.next().unwrap().unwrap();
    assert_eq!(rb.num_rows(), 1);
}
