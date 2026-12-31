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

use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::ScanField;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::next_column_id;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::ConstantVector;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanRequest;
use goose_vector::SubColumnFallbackTableSource;
use goose_vector::TableSource;
use goose_vector::Vector;
use goose_vector::eval_sub_column;

#[test]
fn eval_sub_column_handles_flat_constant_dictionary_utf8_binary_and_nulls() {
    // 1. Flat Utf8 with ASCII, multi-byte UTF-8, empty string, and NULL.
    let utf8 = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("abc".into()),
            ScalarValue::Utf8("café東京🚀".into()),
            ScalarValue::Utf8(String::new()),
            ScalarValue::Null(DataType::Utf8),
        ],
    )
    .unwrap();
    let bl = eval_sub_column(&utf8, ColumnProjection::ByteLen).unwrap();
    let cl = eval_sub_column(&utf8, ColumnProjection::CharLen).unwrap();
    let iv = eval_sub_column(&utf8, ColumnProjection::IsValid).unwrap();
    assert_eq!(bl.get_scalar(0), ScalarValue::Int32(3));
    assert_eq!(
        bl.get_scalar(1),
        ScalarValue::Int32("café東京🚀".len() as i32)
    );
    assert_eq!(bl.get_scalar(2), ScalarValue::Int32(0));
    assert_eq!(bl.get_scalar(3), ScalarValue::Null(DataType::Int32));

    assert_eq!(cl.get_scalar(0), ScalarValue::Int32(3));
    assert_eq!(cl.get_scalar(1), ScalarValue::Int32(7)); // c, a, f, é, 東, 京, 🚀
    assert_eq!(cl.get_scalar(2), ScalarValue::Int32(0));
    assert_eq!(cl.get_scalar(3), ScalarValue::Null(DataType::Int32));

    assert_eq!(iv.get_scalar(0), ScalarValue::Boolean(true));
    assert_eq!(iv.get_scalar(1), ScalarValue::Boolean(true));
    assert_eq!(iv.get_scalar(2), ScalarValue::Boolean(true));
    assert_eq!(iv.get_scalar(3), ScalarValue::Boolean(false));
    assert!(!iv.may_have_nulls());

    // 2. Flat Binary with arbitrary non-UTF-8 bytes and NULL.
    let bin = Vector::from_scalars(
        &DataType::Binary,
        &[
            ScalarValue::Binary(vec![0xFF, 0xFE, 0x80]),
            ScalarValue::Binary(vec![]),
            ScalarValue::Null(DataType::Binary),
        ],
    )
    .unwrap();
    let bin_bl = eval_sub_column(&bin, ColumnProjection::ByteLen).unwrap();
    let bin_cl = eval_sub_column(&bin, ColumnProjection::CharLen).unwrap();
    assert_eq!(bin_bl.get_scalar(0), ScalarValue::Int32(3));
    assert_eq!(bin_bl.get_scalar(1), ScalarValue::Int32(0));
    assert_eq!(bin_bl.get_scalar(2), ScalarValue::Null(DataType::Int32));
    assert_eq!(bin_cl.get_scalar(0), ScalarValue::Int32(3));

    // 3. Dictionary Utf8 preserves Vector::Dictionary with Int32 length dictionary!
    let dict_vals = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8(String::new()),
            ScalarValue::Utf8("東京".into()),
            ScalarValue::Utf8("ascii".into()),
        ],
    )
    .unwrap();
    let dict = Vector::from_dictionary(
        AlignedBuffer::from_slice(&[0u32, 1, 2, 1, 0]),
        dict_vals,
        Some(Bitmap::from_bools(&[true, true, true, false, true])),
    )
    .unwrap();
    let dict_cl = eval_sub_column(&dict, ColumnProjection::CharLen).unwrap();
    assert!(matches!(dict_cl, Vector::Dictionary(_)));
    assert_eq!(dict_cl.get_scalar(0), ScalarValue::Int32(0));
    assert_eq!(dict_cl.get_scalar(1), ScalarValue::Int32(2));
    assert_eq!(dict_cl.get_scalar(2), ScalarValue::Int32(5));
    assert_eq!(dict_cl.get_scalar(3), ScalarValue::Null(DataType::Int32));
    assert_eq!(dict_cl.get_scalar(4), ScalarValue::Int32(0));

    let dict_bl = eval_sub_column(&dict, ColumnProjection::ByteLen).unwrap();
    assert!(matches!(dict_bl, Vector::Dictionary(_)));
    assert_eq!(dict_bl.get_scalar(1), ScalarValue::Int32(6));

    // 4. Constant vectors (non-null and all-null).
    let const_utf8 = Vector::Constant(ConstantVector::new(ScalarValue::Utf8("日本語".into()), 4));
    assert_eq!(
        eval_sub_column(&const_utf8, ColumnProjection::CharLen)
            .unwrap()
            .get_scalar(2),
        ScalarValue::Int32(3)
    );
    assert_eq!(
        eval_sub_column(&const_utf8, ColumnProjection::ByteLen)
            .unwrap()
            .get_scalar(2),
        ScalarValue::Int32(9)
    );
    let const_null = Vector::new_null(DataType::Utf8, 3);
    assert_eq!(
        eval_sub_column(&const_null, ColumnProjection::ByteLen)
            .unwrap()
            .get_scalar(1),
        ScalarValue::Null(DataType::Int32)
    );
    assert_eq!(
        eval_sub_column(&const_null, ColumnProjection::IsValid)
            .unwrap()
            .get_scalar(1),
        ScalarValue::Boolean(false)
    );
}

#[test]
fn sub_column_fallback_table_source_wraps_memory_table_source() {
    let f_id = Field {
        id: next_column_id(),
        qualifier: Some("t".into()),
        name: "id".into(),
        data_type: DataType::Int64,
        nullable: false,
    };
    let f_url = Field {
        id: next_column_id(),
        qualifier: Some("t".into()),
        name: "url".into(),
        data_type: DataType::Utf8,
        nullable: true,
    };
    let base_schema = Arc::new(Schema::new(vec![f_id.clone(), f_url.clone()]));
    let batch = RowVector::new_with_rows(
        Arc::clone(&base_schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &[
                    ScalarValue::Utf8("https://a.io".into()),
                    ScalarValue::Utf8("日本".into()),
                    ScalarValue::Null(DataType::Utf8),
                ],
            )
            .unwrap(),
        ],
        3,
    )
    .unwrap();
    let mem: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(
        "t",
        (*base_schema).clone(),
        vec![batch],
    ));

    let mut spec = TableScanSpec::new("t", (*base_schema).clone());
    spec.scan_fields = vec![
        ScanField {
            col: 0,
            projection: ColumnProjection::Full,
            id: f_id.id,
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: next_column_id(),
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::ByteLen,
            id: next_column_id(),
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::IsValid,
            id: next_column_id(),
        },
    ];
    let out_schema = Arc::new(spec.try_projected_schema().unwrap());
    let wrapped =
        SubColumnFallbackTableSource::new(mem, &spec.scan_fields, Arc::clone(&out_schema)).unwrap();

    let (morsels, _) = wrapped
        .plan_morsels(ScanPlanRequest::new(None, &[], 1024))
        .unwrap();
    assert_eq!(morsels.len(), 1);
    let out_batches = wrapped.read_morsel(&morsels[0], 1024).unwrap();
    assert_eq!(out_batches.len(), 1);
    let b = &out_batches[0];
    assert_eq!(b.num_rows, 3);
    assert_eq!(b.columns.len(), 4);
    assert_eq!(b.columns[0].get_scalar(1), ScalarValue::Int64(2));
    assert_eq!(b.columns[1].get_scalar(0), ScalarValue::Int32(12));
    assert_eq!(b.columns[1].get_scalar(1), ScalarValue::Int32(2));
    assert_eq!(
        b.columns[1].get_scalar(2),
        ScalarValue::Null(DataType::Int32)
    );
    assert_eq!(b.columns[2].get_scalar(1), ScalarValue::Int32(6));
    assert_eq!(b.columns[3].get_scalar(0), ScalarValue::Boolean(true));
    assert_eq!(b.columns[3].get_scalar(2), ScalarValue::Boolean(false));
}
