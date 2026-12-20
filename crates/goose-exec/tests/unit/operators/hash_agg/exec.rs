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

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::exec::*;
use goose_exec::test_utils::operators::hash_agg::filtered;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::sum;

use crate::unit::operators::scalar_batch;

#[test]
fn rewritten_groups_and_arguments_use_new_slots() {
    let field = |name| Field::new(name, DataType::Int64, false);
    let schema = Schema::new(vec![field("a"), field("b")]);
    let mut agg = HashAggExec::new(
        vec![col("a")],
        &[sum(goose_ir::cast(col("a"), DataType::Int64))],
        &schema,
        HashAggMode::Single,
        Arc::new(schema.clone()),
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    assert!(agg.compiled_groups.get().unwrap().is_some());
    assert!(agg.prepared_args.is_some());
    agg.rewrite_inputs(|expr| *expr = col("c"));
    assert!(agg.compiled_groups.get().is_none());
    assert!(agg.prepared_args.is_none());
    let batch = scalar_batch(
        Arc::new(Schema::new(vec![field("a"), field("c")])),
        &[&[1i64.into()], &[2i64.into()]],
    );
    let keys = agg.eval_group_exprs(&batch).unwrap();
    assert_eq!(
        keys[0].storage_identity(),
        batch.column(1).storage_identity()
    );
    assert!(agg.compiled_groups.get().unwrap().is_some());
    let args =
        filtered::arguments_for_execution(&agg.agg_specs, &batch, agg.prepared_args.as_ref(), true)
            .unwrap();
    assert!(
        matches!(&args[0], filtered::Argument::Ordinary(Some(v)) if v.storage_identity() == batch.column(1).storage_identity())
    );
}

#[test]
fn clustered_i64_run_collapse_preserves_nulls_selection_and_overflow_fallback() {
    use std::collections::BTreeMap;

    use goose_ir::ScalarValue;
    use goose_ir::max;
    use goose_ir::min;
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    // 1. Clustered Int64 keys with NULL key run, all-NULL arg run, mixed-NULL arg run, and sparse
    //    SelectivityVector across SUM(Decimal(15, 2)), MIN(Int32), MAX(Int64).
    let input_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("d", DataType::Decimal(15, 2), true),
        Field::new("lo", DataType::Int32, true),
        Field::new("hi", DataType::Int64, true),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("s", DataType::Decimal(38, 2), true),
        Field::new("mn", DataType::Int32, true),
        Field::new("mx", DataType::Int64, true),
    ]));
    let mut keys = Vec::new();
    let mut decs = Vec::new();
    let mut los = Vec::new();
    let mut his = Vec::new();
    let mut active = Vec::new();

    // 16 runs of 4 rows each = 64 rows, including NULL key run (run 0) and all-NULL arg run (run
    // 1).
    for run in 0..16i64 {
        for j in 0..4i64 {
            let is_active = !(run == 3 && j == 2);
            active.push(is_active);
            if run == 0 {
                keys.push(ScalarValue::Null(DataType::Int64));
                decs.push(ScalarValue::Decimal128(100 + j as i128, 15, 2));
                los.push(ScalarValue::Int32((10 - j) as i32));
                his.push(ScalarValue::Int64(50 + j));
            } else if run == 1 {
                keys.push(ScalarValue::Int64(1));
                decs.push(ScalarValue::Null(DataType::Decimal(15, 2)));
                los.push(ScalarValue::Null(DataType::Int32));
                his.push(ScalarValue::Null(DataType::Int64));
            } else if run == 2 && j % 2 == 0 {
                keys.push(ScalarValue::Int64(2));
                decs.push(ScalarValue::Null(DataType::Decimal(15, 2)));
                los.push(ScalarValue::Null(DataType::Int32));
                his.push(ScalarValue::Null(DataType::Int64));
            } else {
                keys.push(ScalarValue::Int64(run));
                decs.push(ScalarValue::Decimal128((run * 10 + j) as i128, 15, 2));
                los.push(ScalarValue::Int32((run * 5 - j) as i32));
                his.push(ScalarValue::Int64(run * 100 + j));
            }
        }
    }

    let mut batch = scalar_batch(Arc::clone(&input_schema), &[&keys, &decs, &los, &his]);
    batch.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&active)));

    let agg = HashAggExec::new(
        vec![col("k")],
        &[sum(col("d")), min(col("lo")), max(col("hi"))],
        &input_schema,
        HashAggMode::Single,
        Arc::clone(&out_schema),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = agg.new_driver_state();
    // Ingest twice to also test cross-batch merging of collapsed runs.
    agg.ingest_batch(&mut state, &batch).unwrap();
    agg.ingest_batch(&mut state, &batch).unwrap();
    let out = agg.finalize_parallel(vec![state], 1, 1024).unwrap();

    let mut got: BTreeMap<Option<i64>, (ScalarValue, ScalarValue, ScalarValue)> = BTreeMap::new();
    for b in out {
        for r in 0..b.num_rows {
            let k = match b.column(0).get_scalar(r) {
                ScalarValue::Null(_) => None,
                ScalarValue::Int64(v) => Some(v),
                other => panic!("unexpected key {other:?}"),
            };
            got.insert(
                k,
                (
                    b.column(1).get_scalar(r),
                    b.column(2).get_scalar(r),
                    b.column(3).get_scalar(r),
                ),
            );
        }
    }
    assert_eq!(got.len(), 16);
    assert_eq!(
        got[&None],
        (
            ScalarValue::Decimal128(812, 38, 2),
            ScalarValue::Int32(7),
            ScalarValue::Int64(53),
        )
    );
    assert_eq!(
        got[&Some(1)],
        (
            ScalarValue::Null(DataType::Decimal(38, 2)),
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Null(DataType::Int64),
        )
    );
    assert_eq!(
        got[&Some(2)],
        (
            ScalarValue::Decimal128(88, 38, 2),
            ScalarValue::Int32(7),
            ScalarValue::Int64(203),
        )
    );
    // Run 3 had row j=2 filtered out (values 30, 31, 33 -> sum 94 per batch -> 188 across 2).
    assert_eq!(
        got[&Some(3)],
        (
            ScalarValue::Decimal128(188, 38, 2),
            ScalarValue::Int32(12),
            ScalarValue::Int64(303),
        )
    );

    // 2. Overflow fallback: SUM(Int32) exceeding i32::MAX and SUM(Decimal(3, 0)) exceeding 999.
    let ov_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("i", DataType::Int32, false),
        Field::new("d", DataType::Decimal(3, 0), false),
    ]));
    let ov_out = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("si", DataType::Int64, true),
        Field::new("sd", DataType::Decimal(38, 0), true),
    ]));
    let mut ok = Vec::new();
    let mut oi = Vec::new();
    let mut od = Vec::new();
    for run in 0..10i64 {
        for _ in 0..4 {
            ok.push(ScalarValue::Int64(run));
            oi.push(ScalarValue::Int32(1_000_000_000));
            od.push(ScalarValue::Decimal128(500, 3, 0));
        }
    }
    let ov_batch = scalar_batch(Arc::clone(&ov_schema), &[&ok, &oi, &od]);
    let ov_agg = HashAggExec::new(
        vec![col("k")],
        &[sum(col("i")), sum(col("d"))],
        &ov_schema,
        HashAggMode::Single,
        Arc::clone(&ov_out),
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut ov_state = ov_agg.new_driver_state();
    ov_agg.ingest_batch(&mut ov_state, &ov_batch).unwrap();
    let ov_res = ov_agg.finalize_parallel(vec![ov_state], 1, 1024).unwrap();
    let mut seen = 0usize;
    for b in ov_res {
        for r in 0..b.num_rows {
            seen += 1;
            assert_eq!(b.column(1).get_scalar(r), ScalarValue::Int64(4_000_000_000));
            assert_eq!(
                b.column(2).get_scalar(r),
                ScalarValue::Decimal128(2000, 38, 0)
            );
        }
    }
    assert_eq!(seen, 10);
}
