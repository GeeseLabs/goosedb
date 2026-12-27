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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::filter::test_utils::Shift;

#[test]
fn bounds_must_prove_both_endpoints_and_the_inverse_representable() {
    let e = binary(
        lit(5i64),
        BinaryOp::Lt,
        binary(col("k"), BinaryOp::Add, lit(2i64)),
    );
    let mut s = Shift::parse(&e).unwrap();
    s.arithmetic_type = &DataType::Int64;
    assert!(matches!(
        s.invert(
            &ScalarValue::Int64(-8),
            &ScalarValue::Int64(9),
            &DataType::Int64
        ),
        Some(EarlyPredicate::Cmp {
            op: BinaryOp::Gt,
            lit: ScalarValue::Int64(3)
        })
    ));
    assert!(
        s.invert(
            &ScalarValue::Int64(0),
            &ScalarValue::Int64(i64::MAX),
            &DataType::Int64
        )
        .is_none()
    );
    s.delta = -2;
    assert!(
        s.invert(
            &ScalarValue::Int64(i64::MIN),
            &ScalarValue::Int64(0),
            &DataType::Int64
        )
        .is_none()
    );
    s.bound = i128::from(i64::MAX);
    assert!(
        s.invert(
            &ScalarValue::Int64(0),
            &ScalarValue::Int64(10),
            &DataType::Int64
        )
        .is_none()
    );
}

#[test]
fn shifted_int32_parse_rejection_branches_and_reader_row_group_pushdown() {
    use std::sync::Arc;

    use bytes::Bytes;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_parquet::ParquetReader;
    use goose_parquet::filter::collect_early_stages;
    use parquet::data_type::Int32Type;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    // 1. Int32 `c - 3 >= -5` -> `c >= -2`, `3 + c <= 10` -> `c <= 7`, and rejection branches.
    let sub_i32 = binary(
        binary(col("c"), BinaryOp::Sub, lit(3i32)),
        BinaryOp::GtEq,
        lit(-5i32),
    );
    let mut s32 = Shift::parse(&sub_i32).unwrap();
    s32.arithmetic_type = &DataType::Int32;
    assert_eq!(s32.delta, -3);
    assert!(matches!(
        s32.invert(
            &ScalarValue::Int32(-100),
            &ScalarValue::Int32(100),
            &DataType::Int32
        ),
        Some(EarlyPredicate::Cmp {
            op: BinaryOp::GtEq,
            lit: ScalarValue::Int32(-2)
        })
    ));
    // Inverted bounds (`hi < lo`), Int32 underflow at `i32::MIN`, and unsupported types return
    // None.
    assert!(
        s32.invert(
            &ScalarValue::Int32(10),
            &ScalarValue::Int32(-10),
            &DataType::Int32
        )
        .is_none()
    );
    assert!(
        s32.invert(
            &ScalarValue::Int32(i32::MIN),
            &ScalarValue::Int32(0),
            &DataType::Int32
        )
        .is_none()
    );
    assert!(
        s32.invert(
            &ScalarValue::Int32(0),
            &ScalarValue::Int32(10),
            &DataType::Float64
        )
        .is_none()
    );

    // Non-shift expression shapes return `None`.
    for non_shift in [
        col("c"),
        binary(col("a"), BinaryOp::Eq, col("b")),
        binary(
            binary(col("c"), BinaryOp::Mul, lit(2i32)),
            BinaryOp::Lt,
            lit(10i32),
        ),
        binary(col("c"), BinaryOp::Add, lit(1i32)),
        binary(
            binary(col("c"), BinaryOp::Add, lit("x")),
            BinaryOp::Eq,
            lit(1i32),
        ),
    ] {
        assert!(Shift::parse(&non_shift).is_none(), "{non_shift:?}");
    }

    // 2. `collect_early_stages` exercises `shifted::at_row_group` over exact Int32 row-group
    //    statistics (positive inversion + mismatched column type / missing file_meta guards).
    let pq_schema = Arc::new(parse_message_type("message m { REQUIRED INT32 c; }").unwrap());
    let mut buf = Vec::new();
    {
        let mut w =
            SerializedFileWriter::new(&mut buf, pq_schema, Arc::new(WriterProperties::default()))
                .unwrap();
        let mut rg = w.next_row_group().unwrap();
        let mut col_w = rg.next_column().unwrap().unwrap();
        let vals: Vec<i32> = (-5..=10).collect();
        col_w
            .typed::<Int32Type>()
            .write_batch(&vals, None, None)
            .unwrap();
        col_w.close().unwrap();
        rg.close().unwrap();
        w.close().unwrap();
    }
    let reader = ParquetReader::from_bytes(Bytes::from(buf)).unwrap();
    let full_schema = Schema::new(vec![Field::new("c", DataType::Int32, false)]);
    let rg_meta = reader.metadata().row_group(0);
    let file_meta = reader.metadata().file_metadata();

    let typed_c = goose_ir::Expr::Column {
        id: goose_ir::ColumnId::UNBOUND,
        qualifier: None,
        name: "c".to_owned(),
        data_type: DataType::Int32,
    };
    let mut add_expr = binary(lit(2i32), BinaryOp::Add, typed_c);
    if let goose_ir::Expr::BinaryExpr { data_type, .. } = &mut add_expr {
        *data_type = DataType::Int32;
    }
    let pred = binary(add_expr, BinaryOp::LtEq, lit(0i32)); // 2 + c <= 0 <=> c <= -2
    let stages = collect_early_stages(
        &[0],
        &full_schema,
        rg_meta,
        Some(file_meta),
        &[],
        std::slice::from_ref(&pred),
    );
    assert_eq!(stages.len(), 1);
    assert_eq!(stages[0].col_idx, 0);
    assert!(matches!(
        stages[0].preds.as_slice(),
        [EarlyPredicate::Cmp {
            op: BinaryOp::LtEq,
            lit: ScalarValue::Int32(-2),
        }]
    ));

    // Missing `file_meta` or mismatched column type (`Int64` expr against `Int32` schema) leaves
    // the shifted predicate for the table-source residual filter.
    assert!(collect_early_stages(&[0], &full_schema, rg_meta, None, &[], &[pred]).is_empty());
    let wrong_type_c = goose_ir::Expr::Column {
        id: goose_ir::ColumnId::UNBOUND,
        qualifier: None,
        name: "c".to_owned(),
        data_type: DataType::Int64,
    };
    let mut wrong_add = binary(lit(2i64), BinaryOp::Add, wrong_type_c);
    if let goose_ir::Expr::BinaryExpr { data_type, .. } = &mut wrong_add {
        *data_type = DataType::Int64;
    }
    let wrong_pred = binary(wrong_add, BinaryOp::LtEq, lit(0i64));
    assert!(
        collect_early_stages(
            &[0],
            &full_schema,
            rg_meta,
            Some(file_meta),
            &[],
            &[wrong_pred],
        )
        .is_empty()
    );
}
