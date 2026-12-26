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

use arrow_array::ArrayRef;
use arrow_array::BinaryArray;
use arrow_array::Decimal128Array;
use arrow_array::Float32Array;
use arrow_array::Float64Array;
use arrow_array::Int32Array;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use arrow_array::StringArray;
use bytes::Bytes;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::BytesChunkReader;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::decoder::MorselWindow;
use goose_parquet::decoder::supports_native_col;
use goose_parquet::decoder::test_utils::filter_column_morsel;
use goose_parquet::decoder::test_utils::gather_payload_column;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::basic::Encoding;
use parquet::file::properties::WriterProperties;
use parquet::file::properties::WriterVersion;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

fn check(
    version: WriterVersion,
    encoding: Encoding,
    array: ArrayRef,
    ty: DataType,
    expected: impl Fn(usize) -> ScalarValue,
) {
    let n = array.len();
    let batch = RecordBatch::try_from_iter([("v", array)]).unwrap();
    let props = WriterProperties::builder()
        .set_writer_version(version)
        .set_dictionary_enabled(false)
        .set_encoding(encoding)
        .set_compression(Compression::LZ4_RAW)
        .set_write_batch_size(64)
        .set_data_page_row_count_limit(256)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Bytes::from(writer.into_inner().unwrap());
    let reader = SerializedFileReader::new(bytes.clone()).unwrap();
    let rg = reader.metadata().row_group(0);
    assert!(rg.column(0).encodings().any(|e| e == encoding));
    assert!(supports_native_col(rg, 0, &ty));
    let input = BytesChunkReader::new(bytes);
    for selection in [None, Some(&[0, 1, 13, 127, 252, 256, 518, 997][..])] {
        let v = gather_payload_column(
            &input,
            rg,
            0,
            &ty,
            MorselWindow {
                start: 3,
                rows: n - 3,
                active: selection,
            },
        )
        .unwrap()
        .expect("native gather");
        assert_eq!(v.len(), selection.map_or(n - 3, <[u32]>::len));
        for i in 0..v.len() {
            let row = 3 + selection.map_or(i, |s| s[i] as usize);
            if row.is_multiple_of(13) {
                assert!(v.is_null(i));
            } else {
                assert_eq!(v.get_scalar(i), expected(row));
            }
        }
    }
    let lit = expected(508);
    let hits: Vec<_> = (0..n)
        .filter(|i| i % 13 != 0 && expected(*i) == lit)
        .map(|i| i as u32)
        .collect();
    let (rows, _) = filter_column_morsel(
        &input,
        rg,
        0,
        &ty,
        MorselWindow {
            start: 0,
            rows: n,
            active: None,
        },
        &[EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        }],
        true,
    )
    .unwrap()
    .expect("native predicate");
    assert_eq!(rows, hits);
}

#[test]
fn nullable_pages_preserve_selection_and_filter_positions() {
    for version in [WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0] {
        let rows = || (0..1021usize).map(|i| (i % 13 != 0).then_some(i));
        let long = |i: usize| (i as i64).wrapping_mul(i64::MAX - 953);
        check(
            version,
            Encoding::DELTA_BINARY_PACKED,
            Arc::new(Int64Array::from_iter(rows().map(|i| i.map(long)))),
            DataType::Int64,
            |i| ScalarValue::Int64(long(i)),
        );
        let int = |i: usize| {
            if i.is_multiple_of(17) {
                i32::MIN
            } else {
                (i * i) as i32
            }
        };
        check(
            version,
            Encoding::DELTA_BINARY_PACKED,
            Arc::new(Int32Array::from_iter(rows().map(|i| i.map(int)))),
            DataType::Int32,
            |i| ScalarValue::Int32(int(i)),
        );
        let float = |i: usize| i as f64 * -0.125;
        check(
            version,
            Encoding::BYTE_STREAM_SPLIT,
            Arc::new(Float64Array::from_iter(rows().map(|i| i.map(float)))),
            DataType::Float64,
            |i| ScalarValue::Float64(float(i)),
        );
        check(
            version,
            Encoding::BYTE_STREAM_SPLIT,
            Arc::new(Float32Array::from_iter(
                rows().map(|i| i.map(|x| float(x) as f32)),
            )),
            DataType::Float32,
            |i| ScalarValue::Float32(float(i) as f32),
        );
        let decimal = |i: usize| (i as i128 - 512) * 10_000_000_000_000_000;
        check(
            version,
            Encoding::DELTA_BYTE_ARRAY,
            Arc::new(
                Decimal128Array::from_iter(rows().map(|i| i.map(decimal)))
                    .with_precision_and_scale(22, 2)
                    .unwrap(),
            ),
            DataType::Decimal(22, 2),
            |i| ScalarValue::Decimal128(decimal(i), 22, 2),
        );
        let string = |i: usize| {
            if i.is_multiple_of(11) {
                String::new()
            } else {
                format!("group/雪/{i}")
            }
        };
        for enc in [
            Encoding::DELTA_LENGTH_BYTE_ARRAY,
            Encoding::DELTA_BYTE_ARRAY,
        ] {
            check(
                version,
                enc,
                Arc::new(StringArray::from_iter(rows().map(|i| i.map(string)))),
                DataType::Utf8,
                |i| ScalarValue::Utf8(string(i)),
            );
            check(
                version,
                enc,
                Arc::new(BinaryArray::from_iter(
                    rows().map(|i| i.map(usize::to_le_bytes)),
                )),
                DataType::Binary,
                |i| ScalarValue::Binary(i.to_le_bytes().to_vec()),
            );
        }
    }
}
