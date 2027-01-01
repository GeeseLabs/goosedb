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

use goose_exec::memory_pool::MemoryPool;
use goose_exec::test_utils::operators::asof_join::*;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn asof_cursor_adopts_evaluated_keys_at_the_live_byte_limit() {
    let schema = Schema::new(vec![goose_ir::Field::new("t", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Int64(1), 1)],
    )
    .unwrap();
    let run = |limit| {
        let mut cursor = Cursor::new(
            BatchStream::from_references(vec![batch.clone()]),
            vec![goose_ir::lit("k".repeat(64 << 10))],
            goose_ir::col("t"),
            schema.clone(),
        );
        // Isolate adoption from the one-time program admission.
        drop(cursor.keys.eval(&batch).unwrap());
        let pool = MemoryPool::new(limit);
        assert!(cursor.ensure_batch(Some(pool.clone()), &|| Ok(())).unwrap());
        let live = pool.reserved_bytes();
        assert!(live >= 64 << 10);
        assert_eq!(pool.peak_bytes(), live);
        drop(cursor);
        assert_eq!(pool.reserved_bytes(), 0);
        live
    };
    let live = run(1 << 20);
    assert_eq!(run(live), live);
}

#[test]
fn computed_asof_cursors_match_interpreted_predecessors() {
    use goose_exec::test_utils::expr_compile::eval_expr;
    use goose_ir::BinaryOp;
    use goose_ir::Field;
    use goose_ir::binary;
    use goose_ir::col;
    use goose_ir::lit;

    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let group = binary(col("x"), BinaryOp::IntDiv, lit(10_i64));
    let time = binary(col("x"), BinaryOp::Add, lit(1_i64));
    let side = |values: &[i64]| {
        let values = values
            .iter()
            .copied()
            .map(ScalarValue::Int64)
            .collect::<Vec<_>>();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let groups = eval_expr(&group, &batch).unwrap();
        let times = eval_expr(&time, &batch).unwrap();
        let rows = values
            .into_iter()
            .enumerate()
            .map(|(i, v)| (groups.get_scalar(i), times.get_scalar(i), v))
            .collect::<Vec<_>>();
        let input =
            BatchStream::from_references((0..batch.num_rows).map(|i| batch.slice(i, 1)).collect());
        (
            Cursor::new(input, vec![group.clone()], time.clone(), schema.clone()),
            rows,
        )
    };
    let (left, probes) = side(&[1, 4, 11, 15]);
    let (right, build) = side(&[2, 3, 10, 12, 14]);
    let mut merge = AsofMerge {
        left,
        right,
        best: None,
        pool: None,
        batch_size: 2,
        output_schema: Arc::new(schema.clone()),
        left_columns: vec![],
        right_columns: vec![0],
        right_types: vec![DataType::Int64],
        join_type: AsofJoinType::Left,
        match_op: AsofMatchOp::GtEq,
    };
    for (group, time, _) in probes {
        let expected = build
            .iter()
            .rev()
            .find(|(g, t, _)| *g == group && cmp_value(t, &time).unwrap().is_le())
            .map_or(ScalarValue::Null(DataType::Int64), |row| row.2.clone());
        assert_eq!(
            merge.next(&|| Ok(())).unwrap().unwrap().get_row(0),
            [expected]
        );
    }
}

#[test]
fn asof_merge_spans_right_batches_with_nulls_ties_and_pool_accounting() {
    use goose_ir::Field;
    use goose_ir::col;

    let l_schema = Schema::new(vec![
        Field::new("sym", DataType::Int64, true),
        Field::new("ts", DataType::Int64, true),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("sym", DataType::Int64, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
    ]);
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Int64, true),
        Field::new("ts", DataType::Int64, true),
        Field::new("tag", DataType::Utf8, true),
    ]));

    let make_l = |rows: &[(Option<i64>, Option<i64>)]| {
        let syms: Vec<_> = rows
            .iter()
            .map(|(s, _)| s.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        let ts: Vec<_> = rows
            .iter()
            .map(|(_, t)| t.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        RowVector::new(
            Arc::new(l_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &syms).unwrap(),
                Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
            ],
        )
        .unwrap()
    };
    let make_r = |rows: &[(Option<i64>, Option<i64>, Option<&str>)]| {
        let syms: Vec<_> = rows
            .iter()
            .map(|(s, _, _)| s.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        let ts: Vec<_> = rows
            .iter()
            .map(|(_, t, _)| t.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        let tags: Vec<_> = rows
            .iter()
            .map(|(_, _, tag)| {
                tag.map_or(ScalarValue::Null(DataType::Utf8), |v| {
                    ScalarValue::Utf8(v.into())
                })
            })
            .collect();
        RowVector::new(
            Arc::new(r_schema.clone()),
            vec![
                Vector::from_scalars(&DataType::Int64, &syms).unwrap(),
                Vector::from_scalars(&DataType::Int64, &ts).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
            ],
        )
        .unwrap()
    };

    // Right rows split across 3 tiny batches so `best` must be snapshotted across boundaries,
    // including duplicate right timestamps (must keep first: "r1_first" over "r1_dup").
    let right_batches = vec![
        make_r(&[
            (Some(1), Some(10), Some("r1_first")),
            (Some(1), Some(10), Some("r1_dup")),
        ]),
        make_r(&[(Some(1), Some(20), Some("r1_20")), (Some(2), Some(5), None)]),
        make_r(&[
            (Some(2), Some(15), Some("r2_15")),
            (None, Some(1), Some("null_sym")),
        ]),
    ];
    let left_batches = vec![make_l(&[
        (Some(1), Some(5)),
        (Some(1), Some(10)),
        (Some(1), Some(12)),
        (Some(1), Some(25)),
        (Some(2), Some(7)),
        (Some(2), Some(20)),
        (None, Some(10)),
    ])];

    let pool = MemoryPool::new(4 << 20);
    let mut merge = AsofMerge {
        left: Cursor::new(
            BatchStream::from_references(left_batches),
            vec![col("sym")],
            col("ts"),
            l_schema,
        ),
        right: Cursor::new(
            BatchStream::from_references(right_batches),
            vec![col("sym")],
            col("ts"),
            r_schema,
        ),
        best: None,
        pool: Some(pool.clone()),
        batch_size: 4,
        output_schema: out_schema,
        left_columns: vec![0, 1],
        right_columns: vec![2],
        right_types: vec![DataType::Utf8],
        join_type: AsofJoinType::Left,
        match_op: AsofMatchOp::GtEq,
    };

    let mut got = Vec::new();
    while let Some(batch) = merge.next(&|| Ok(())).unwrap() {
        for r in 0..batch.num_rows {
            got.push(batch.get_row(r));
        }
    }
    drop(merge);
    assert_eq!(pool.reserved_bytes(), 0);

    let tags: Vec<_> = got.into_iter().map(|r| r[2].clone()).collect();
    assert_eq!(
        tags,
        vec![
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("r1_first".into()),
            ScalarValue::Utf8("r1_first".into()),
            ScalarValue::Utf8("r1_20".into()),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Utf8("r2_15".into()),
            ScalarValue::Null(DataType::Utf8),
        ]
    );
}

#[test]
fn asof_merge_rejects_large_utf8_fanout_before_materializing_under_tight_pool() {
    use goose_ir::ErrorCode;
    use goose_ir::Field;
    use goose_ir::col;

    let l_schema = Schema::new(vec![
        Field::new("sym", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
    ]);
    let r_schema = Schema::new(vec![
        Field::new("sym", DataType::Int64, false),
        Field::new("ts", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]);
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("sym", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));

    let n_left = 16usize;
    let left_batch = RowVector::new(
        Arc::new(l_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &vec![ScalarValue::Int64(1); n_left]).unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(10..10 + n_left as i64)
                    .map(ScalarValue::Int64)
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let big = "x".repeat(128 << 10);
    let right_batch = RowVector::new(
        Arc::new(r_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(1)]).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &[ScalarValue::Utf8(big)]).unwrap(),
        ],
    )
    .unwrap();

    // 16 * 128 KiB = 2 MiB output fanout must be denied before materializing under a 512 KiB pool.
    let limit = 512 << 10;
    let pool = MemoryPool::new(limit);
    let mut merge = AsofMerge {
        left: Cursor::new(
            BatchStream::from_references(vec![left_batch]),
            vec![col("sym")],
            col("ts"),
            l_schema,
        ),
        right: Cursor::new(
            BatchStream::from_references(vec![right_batch]),
            vec![col("sym")],
            col("ts"),
            r_schema,
        ),
        best: None,
        pool: Some(pool.clone()),
        batch_size: n_left,
        output_schema: out_schema,
        left_columns: vec![0],
        right_columns: vec![2],
        right_types: vec![DataType::Utf8],
        join_type: AsofJoinType::Inner,
        match_op: AsofMatchOp::GtEq,
    };

    let err = merge
        .next(&|| Ok(()))
        .expect_err("fanout exceeding tight pool must return MemoryLimitExceeded");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert!(
        pool.peak_bytes() <= limit,
        "peak {} exceeded limit {}",
        pool.peak_bytes(),
        limit
    );
    drop(merge);
    assert_eq!(pool.reserved_bytes(), 0);
}
