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

//! Tests for co-partitioned `HashAgg`-to-`HashJoin` execution.

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::metrics::ExecutionProfileNode;
use goose_io::DiskSpillRuntime;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::engine::ExecutionContext;
use crate::engine::execute_node;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

fn collect_sorted_rows(
    plan: &PhysicalPlan,
    ctx: &ExecutionContext<'_>,
) -> (Vec<Vec<ScalarValue>>, ExecutionProfileNode) {
    let (batches, profile) = execute_node(plan, ctx, &mut None).expect("execute_node");
    let mut rows = Vec::new();
    for batch in batches {
        let n = batch.active_rows();
        let ncols = batch.schema.len();
        for r in 0..n {
            let mut row = Vec::with_capacity(ncols);
            for c in 0..ncols {
                row.push(batch.column(c).get_scalar(r));
            }
            rows.push(row);
        }
    }
    rows.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
    (rows, profile)
}

fn has_operator_substr(node: &ExecutionProfileNode, needle: &str) -> bool {
    node.operator.contains(needle) || node.children.iter().any(|c| has_operator_substr(c, needle))
}

fn make_agg_join(
    left_rows: Vec<Vec<ScalarValue>>,
    right_rows: Vec<Vec<ScalarValue>>,
    key_types: &[DataType],
    join_type: JoinType,
    null_equals_null: Vec<bool>,
    reverse_right_keys: bool,
) -> PhysicalPlan {
    let build_side_plan = |prefix: &str, rows: Vec<Vec<ScalarValue>>, reverse: bool| {
        let in_fields: Vec<Field> = key_types
            .iter()
            .enumerate()
            .map(|(i, dt)| Field::new(format!("{prefix}_k{i}"), dt.clone(), true))
            .collect();
        let in_schema = Schema::new(in_fields);
        let values = PhysicalPlan::Values {
            schema: in_schema,
            rows,
        };
        let key_indices: Vec<usize> = if reverse {
            (0..key_types.len()).rev().collect()
        } else {
            (0..key_types.len()).collect()
        };
        let group_exprs: Vec<Expr> = key_indices
            .iter()
            .map(|&i| goose_ir::col(format!("{prefix}_k{i}")))
            .collect();
        let agg_fields: Vec<Field> = key_indices
            .iter()
            .map(|&i| Field::new(format!("{prefix}_k{i}"), key_types[i].clone(), true))
            .collect();
        let agg = PhysicalPlan::HashAgg {
            input: Box::new(values),
            group_exprs,
            aggr_exprs: vec![],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: Schema::new(agg_fields),
        };
        if reverse {
            let proj_exprs: Vec<Expr> = (0..key_types.len())
                .map(|i| goose_ir::col(format!("{prefix}_k{i}")))
                .collect();
            let proj_fields: Vec<Field> = key_types
                .iter()
                .enumerate()
                .map(|(i, dt)| Field::new(format!("{prefix}_k{i}"), dt.clone(), true))
                .collect();
            PhysicalPlan::Project {
                input: Box::new(agg),
                exprs: proj_exprs,
                schema: Schema::new(proj_fields),
            }
        } else {
            agg
        }
    };

    let left = build_side_plan("l", left_rows, false);
    let right = build_side_plan("r", right_rows, reverse_right_keys);
    let on: Vec<(Expr, Expr)> = (0..key_types.len())
        .map(|i| {
            (
                goose_ir::col(format!("l_k{i}")),
                goose_ir::col(format!("r_k{i}")),
            )
        })
        .collect();
    let out_fields = match join_type {
        JoinType::LeftSemi | JoinType::LeftAnti => left.schema().fields,
        JoinType::RightSemi => right.schema().fields,
        _ => {
            let mut f = left.schema().fields;
            f.extend(right.schema().fields);
            f
        }
    };
    PhysicalPlan::HashJoin {
        left: Box::new(left),
        right: Box::new(right),
        build_side: Default::default(),
        join_type,
        on,
        filter: None,
        null_equals_null,
        schema: Schema::new(out_fields.into_vec()),
        output_projection: None,
    }
}

/// Reference execution via standard HashJoin (forces non-candidate by adding a trivial `true`
/// residual filter, which is semantically identical for all join types).
fn make_reference_plan(plan: &PhysicalPlan) -> PhysicalPlan {
    let PhysicalPlan::HashJoin {
        left,
        right,
        build_side,
        join_type,
        on,
        null_equals_null,
        schema,
        output_projection,
        ..
    } = plan
    else {
        unreachable!()
    };
    PhysicalPlan::HashJoin {
        left: left.clone(),
        right: right.clone(),
        build_side: build_side.clone(),
        join_type: *join_type,
        on: on.clone(),
        filter: Some(Expr::Literal(ScalarValue::Boolean(true))),
        null_equals_null: null_equals_null.clone(),
        schema: schema.clone(),
        output_projection: output_projection.clone(),
    }
}

#[test]
fn copartitioned_all_join_types_i64_including_out_of_index_and_nulls() {
    // Populate >= 80 dense keys [0..90] so right I64KeyStore builds its direct-mapped `index`,
    // plus sparse outlier keys (10_000_000, -5_000_000) outside `index`'s range, plus NULLs.
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for k in 0..90i64 {
        left_rows.push(vec![ScalarValue::Int64(k)]);
        left_rows.push(vec![ScalarValue::Int64(k)]);
    }
    for k in 20..110i64 {
        right_rows.push(vec![ScalarValue::Int64(k)]);
    }
    left_rows.push(vec![ScalarValue::Int64(10_000_000)]);
    right_rows.push(vec![ScalarValue::Int64(10_000_000)]);
    left_rows.push(vec![ScalarValue::Int64(-5_000_000)]);
    right_rows.push(vec![ScalarValue::Int64(-7_000_000)]);
    left_rows.push(vec![ScalarValue::Null(DataType::Int64)]);
    right_rows.push(vec![ScalarValue::Null(DataType::Int64)]);

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    let join_types = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ];
    for &jt in &join_types {
        for null_eq in [vec![], vec![false], vec![true]] {
            let plan = make_agg_join(
                left_rows.clone(),
                right_rows.clone(),
                &[DataType::Int64],
                jt,
                null_eq.clone(),
                false,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, profile) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert!(
                has_operator_substr(&profile, "co-partitioned"),
                "expected co-partitioned profile for {jt:?}"
            );
            assert_eq!(got, expected, "mismatch for I64 {jt:?} null_eq={null_eq:?}");
        }
    }
}

#[test]
fn copartitioned_utf8_inline_and_out_of_line_with_nulls() {
    let make_str = |i: usize, long: bool| -> ScalarValue {
        if long {
            ScalarValue::Utf8(format!("long_out_of_line_key_prefix_{i:06}"))
        } else {
            ScalarValue::Utf8(format!("k{i}"))
        }
    };
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for i in 0..40 {
        left_rows.push(vec![make_str(i, i % 2 == 0)]);
    }
    for i in 15..55 {
        right_rows.push(vec![make_str(i, i % 2 == 0)]);
    }
    left_rows.push(vec![ScalarValue::Null(DataType::Utf8)]);
    right_rows.push(vec![ScalarValue::Null(DataType::Utf8)]);

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 8,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    for &jt in &[
        JoinType::Inner,
        JoinType::Full,
        JoinType::Left,
        JoinType::Right,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::RightSemi,
    ] {
        for null_eq in [vec![], vec![false], vec![true]] {
            let plan = make_agg_join(
                left_rows.clone(),
                right_rows.clone(),
                &[DataType::Utf8],
                jt,
                null_eq.clone(),
                false,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, profile) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert!(has_operator_substr(&profile, "co-partitioned"));
            assert_eq!(
                got, expected,
                "mismatch for Utf8 {jt:?} null_eq={null_eq:?}"
            );
        }
    }
}

#[test]
fn copartitioned_multi_key_packed_and_columns_reordered_and_empty_null_flags() {
    // 1) PackedSmall (Int32, Int32) with right keys reversed via Project, testing empty `[]`,
    //    `[false, false]`, `[false, true]`, `[true, false]`, and `[true, true]`.
    let l_int = vec![
        vec![ScalarValue::Int32(1), ScalarValue::Null(DataType::Int32)],
        vec![ScalarValue::Null(DataType::Int32), ScalarValue::Int32(5)],
        vec![
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Null(DataType::Int32),
        ],
        vec![ScalarValue::Int32(10), ScalarValue::Int32(20)],
        vec![ScalarValue::Int32(11), ScalarValue::Int32(21)],
    ];
    let r_int = vec![
        vec![ScalarValue::Int32(1), ScalarValue::Null(DataType::Int32)],
        vec![ScalarValue::Null(DataType::Int32), ScalarValue::Int32(5)],
        vec![
            ScalarValue::Null(DataType::Int32),
            ScalarValue::Null(DataType::Int32),
        ],
        vec![ScalarValue::Int32(10), ScalarValue::Int32(20)],
        vec![ScalarValue::Int32(12), ScalarValue::Int32(22)],
    ];

    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    // Focused check on single (1, NULL) pair: [] and [false, false] emit 2 rows, [false, true]
    // emits 1.
    let single_null_row = vec![vec![
        ScalarValue::Int32(1),
        ScalarValue::Null(DataType::Int32),
    ]];
    for (flags, expected_rows) in [
        (vec![], 2usize),
        (vec![false, false], 2),
        (vec![false, true], 1),
    ] {
        let plan = make_agg_join(
            single_null_row.clone(),
            single_null_row.clone(),
            &[DataType::Int32, DataType::Int32],
            JoinType::Full,
            flags.clone(),
            false,
        );
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(got.len(), expected_rows, "flags={flags:?}");
        assert_eq!(got, expected, "flags={flags:?}");
    }

    for null_eq in [
        vec![],
        vec![false, false],
        vec![false, true],
        vec![true, false],
        vec![true, true],
    ] {
        let plan = make_agg_join(
            l_int.clone(),
            r_int.clone(),
            &[DataType::Int32, DataType::Int32],
            JoinType::Full,
            null_eq.clone(),
            true,
        );
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(got, expected, "PackedSmall mismatch null_eq={null_eq:?}");
    }

    // 2) Columns / non-static-packed (Int32, Utf8) with reordered right keys.
    let mut l_mix = Vec::new();
    let mut r_mix = Vec::new();
    for i in 0..30i32 {
        l_mix.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("multi_col_long_value_{i:04}")),
        ]);
    }
    for i in 10..40i32 {
        r_mix.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("multi_col_long_value_{i:04}")),
        ]);
    }
    l_mix.push(vec![
        ScalarValue::Int32(500),
        ScalarValue::Null(DataType::Utf8),
    ]);
    r_mix.push(vec![
        ScalarValue::Int32(500),
        ScalarValue::Null(DataType::Utf8),
    ]);

    for null_eq in [vec![], vec![false, false], vec![false, true]] {
        let plan = make_agg_join(
            l_mix.clone(),
            r_mix.clone(),
            &[DataType::Int32, DataType::Utf8],
            JoinType::Full,
            null_eq.clone(),
            true,
        );
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(
            got, expected,
            "Row (Int32, Utf8) mismatch null_eq={null_eq:?}"
        );
    }
}

#[test]
fn copartitioned_distinct_reordered_keys_and_unsupported_agg_fallback_without_recursion() {
    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    // 1) Distinct(a, b) FULL JOIN Distinct(x, y) with single-side reverse, both-side reverse, and
    //    heterogeneous (Int32, Utf8) reversed keys.
    let run_distinct_case = |l_fields: Vec<Field>,
                             r_fields: Vec<Field>,
                             l_rows: Vec<Vec<ScalarValue>>,
                             r_rows: Vec<Vec<ScalarValue>>,
                             on: Vec<(Expr, Expr)>,
                             expect_copart: bool| {
        let mut out_fields = l_fields.clone();
        out_fields.extend(r_fields.clone());
        let plan = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Distinct {
                input: Box::new(PhysicalPlan::Values {
                    schema: Schema::new(l_fields),
                    rows: l_rows,
                }),
                partial: false,
            }),
            right: Box::new(PhysicalPlan::Distinct {
                input: Box::new(PhysicalPlan::Values {
                    schema: Schema::new(r_fields),
                    rows: r_rows,
                }),
                partial: false,
            }),
            build_side: Default::default(),
            join_type: JoinType::Full,
            on,
            filter: None,
            null_equals_null: vec![false, false],
            schema: Schema::new(out_fields),
            output_projection: None,
        };
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert_eq!(
            has_operator_substr(&profile, "co-partitioned"),
            expect_copart
        );
        assert_eq!(got, expected);
    };

    let int_l = vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
    ];
    let int_r = vec![
        Field::new("x", DataType::Int32, true),
        Field::new("y", DataType::Int32, true),
    ];
    // Single-side reversed: a = y AND b = x -> (1, 2) matches (2, 1).
    run_distinct_case(
        int_l.clone(),
        int_r.clone(),
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
        ],
        vec![
            vec![ScalarValue::Int32(2), ScalarValue::Int32(1)],
            vec![ScalarValue::Int32(3), ScalarValue::Int32(4)],
        ],
        vec![
            (goose_ir::col("a"), goose_ir::col("y")),
            (goose_ir::col("b"), goose_ir::col("x")),
        ],
        false,
    );
    // Both-side reversed: b = y AND a = x -> (1, 2) matches (1, 2).
    run_distinct_case(
        int_l.clone(),
        int_r.clone(),
        vec![vec![ScalarValue::Int32(1), ScalarValue::Int32(2)]],
        vec![vec![ScalarValue::Int32(1), ScalarValue::Int32(2)]],
        vec![
            (goose_ir::col("b"), goose_ir::col("y")),
            (goose_ir::col("a"), goose_ir::col("x")),
        ],
        false,
    );
    // Heterogeneous reversed: (Int32, Utf8) vs (Utf8, Int32) ON a = y AND b = x.
    run_distinct_case(
        vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Utf8, true),
        ],
        vec![
            Field::new("x", DataType::Utf8, true),
            Field::new("y", DataType::Int32, true),
        ],
        vec![vec![
            ScalarValue::Int32(7),
            ScalarValue::Utf8("hello_world_long_key".into()),
        ]],
        vec![vec![
            ScalarValue::Utf8("hello_world_long_key".into()),
            ScalarValue::Int32(7),
        ]],
        vec![
            (goose_ir::col("a"), goose_ir::col("y")),
            (goose_ir::col("b"), goose_ir::col("x")),
        ],
        false,
    );
    // Identity Distinct order hits co-partitioned cleanly.
    run_distinct_case(
        int_l,
        int_r,
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
        ],
        vec![
            vec![ScalarValue::Int32(1), ScalarValue::Int32(2)],
            vec![ScalarValue::Int32(3), ScalarValue::Int32(4)],
        ],
        vec![
            (goose_ir::col("a"), goose_ir::col("x")),
            (goose_ir::col("b"), goose_ir::col("y")),
        ],
        true,
    );

    // 2) Non-empty aggregates including COUNT(DISTINCT v) fall back cleanly without recursing.
    let agg_side = |prefix: &str, distinct: bool| {
        let in_schema = Schema::new(vec![
            Field::new(format!("{prefix}_k"), DataType::Int64, true),
            Field::new(format!("{prefix}_v"), DataType::Int64, true),
        ]);
        let agg_schema = Schema::new(vec![
            Field::new(format!("{prefix}_k"), DataType::Int64, true),
            Field::new(format!("{prefix}_c"), DataType::Int64, false),
        ]);
        PhysicalPlan::HashAgg {
            input: Box::new(PhysicalPlan::Values {
                schema: in_schema,
                rows: vec![
                    vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
                    vec![ScalarValue::Int64(1), ScalarValue::Int64(10)],
                    vec![ScalarValue::Int64(1), ScalarValue::Int64(20)],
                    vec![ScalarValue::Int64(2), ScalarValue::Int64(30)],
                ],
            }),
            group_exprs: vec![goose_ir::col(format!("{prefix}_k"))],
            aggr_exprs: vec![Expr::Aggregate {
                func: AggFunc::Count,
                args: vec![goose_ir::col(format!("{prefix}_v"))],
                distinct,
                filter: None,
                order_by: vec![],
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            }],
            mode: HashAggMode::Single,
            default_groups: vec![],
            default_key_positions: vec![],
            schema: agg_schema,
        }
    };
    for distinct in [true, false] {
        let left = agg_side("l", distinct);
        let right = agg_side("r", false);
        let mut out_fields = left.schema().fields;
        out_fields.extend(right.schema().fields);
        let plan = PhysicalPlan::HashJoin {
            left: Box::new(left),
            right: Box::new(right),
            build_side: Default::default(),
            join_type: JoinType::Full,
            on: vec![(goose_ir::col("l_k"), goose_ir::col("r_k"))],
            filter: None,
            null_equals_null: vec![false],
            schema: Schema::new(out_fields.into_vec()),
            output_projection: None,
        };
        let ref_plan = make_reference_plan(&plan);
        let (got, profile) = collect_sorted_rows(&plan, &ctx);
        let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
        assert!(!has_operator_substr(&profile, "co-partitioned"));
        assert_eq!(got, expected);
    }
}

#[test]
fn copartitioned_empty_sides() {
    let catalog = Default::default();
    let config = ExecutionConfig {
        num_drivers: 4,
        batch_size: 16,
        ..Default::default()
    };
    let ctx = ExecutionContext::local(&config, &catalog);

    let some_rows = vec![
        vec![ScalarValue::Int64(1)],
        vec![ScalarValue::Int64(1)],
        vec![ScalarValue::Int64(2)],
    ];
    for (l, r) in [
        (vec![], some_rows.clone()),
        (some_rows, vec![]),
        (vec![], vec![]),
    ] {
        for &jt in &[
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftAnti,
        ] {
            let plan = make_agg_join(
                l.clone(),
                r.clone(),
                &[DataType::Int64],
                jt,
                vec![false],
                false,
            );
            let ref_plan = make_reference_plan(&plan);
            let (got, _) = collect_sorted_rows(&plan, &ctx);
            let (expected, _) = collect_sorted_rows(&ref_plan, &ctx);
            assert_eq!(got, expected, "empty-side mismatch for {jt:?}");
        }
    }
}

#[test]
fn copartitioned_wide_pool_with_scratch_stays_direct_and_tight_pool_falls_back_to_grace() {
    let pad = "x".repeat(4096);
    let mut left_rows = Vec::new();
    let mut right_rows = Vec::new();
    for i in 0..3500i32 {
        left_rows.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("spill_payload_key_{i:06}_{pad}")),
        ]);
    }
    for i in 1000..4500i32 {
        right_rows.push(vec![
            ScalarValue::Int32(i),
            ScalarValue::Utf8(format!("spill_payload_key_{i:06}_{pad}")),
        ]);
    }
    let plan = make_agg_join(
        left_rows,
        right_rows,
        &[DataType::Int32, DataType::Utf8],
        JoinType::Full,
        vec![false, false],
        true,
    );
    let catalog = Default::default();
    let dir = tempfile::tempdir().expect("tempdir");
    let spill: Arc<dyn goose_vector::SpillRuntime> =
        Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));

    // Compare all memory tiers against the standard HashJoin reference plan (never against itself).
    let ref_plan = make_reference_plan(&plan);
    let wide_cfg = ExecutionConfig {
        num_drivers: 4,
        batch_size: 64,
        ..Default::default()
    };
    let unbounded = ExecutionContext::local(&wide_cfg, &catalog);
    let (expected, _) = collect_sorted_rows(&ref_plan, &unbounded);

    // 1) Wide bounded pool + scratch + multi-driver must hit `co-partitioned` (not `grace-spill`).
    let mut wide = ExecutionContext::local(&wide_cfg, &catalog);
    wide.memory_pool = Some(MemoryPool::new(256 << 20));
    wide.spill_runtime = Some(Arc::clone(&spill));
    let (got_wide, wide_profile) = collect_sorted_rows(&plan, &wide);
    assert!(
        has_operator_substr(&wide_profile, "co-partitioned"),
        "expected co-partitioned with wide 256 MiB pool + scratch, got: {}",
        wide_profile.operator
    );
    assert_eq!(got_wide, expected);

    // 2) Mid-budget bounded pool (36 MiB, 2 drivers) + scratch on high-cardinality fixed-width
    //    `(Int64, Int64)` keys where all state is private (`memory_breakdown().0`): ingestion fits
    //    without spilling, but `available_bytes() < 3 * private_held + fanout`, so the headroom
    //    guard must divert cleanly to `grace-spill` with zero OOM and exact parity.
    let mut hc_left = Vec::with_capacity(120_000);
    let mut hc_right = Vec::with_capacity(120_000);
    for i in 0..120_000i64 {
        hc_left.push(vec![ScalarValue::Int64(i), ScalarValue::Int64(i * 3 + 1)]);
    }
    for i in 60_000..180_000i64 {
        hc_right.push(vec![ScalarValue::Int64(i), ScalarValue::Int64(i * 3 + 1)]);
    }
    let hc_plan = make_agg_join(
        hc_left,
        hc_right,
        &[DataType::Int64, DataType::Int64],
        JoinType::Full,
        vec![false, false],
        false,
    );
    let hc_ref = make_reference_plan(&hc_plan);
    let mid_cfg = ExecutionConfig {
        num_drivers: 2,
        batch_size: 256,
        ..Default::default()
    };
    let hc_unbounded = ExecutionContext::local(&mid_cfg, &catalog);
    let (hc_expected, _) = collect_sorted_rows(&hc_ref, &hc_unbounded);

    let mut mid = ExecutionContext::local(&mid_cfg, &catalog);
    mid.memory_pool = Some(MemoryPool::new(36 << 20));
    mid.spill_runtime = Some(Arc::clone(&spill));
    let (got_mid, mid_profile) = collect_sorted_rows(&hc_plan, &mid);
    assert!(
        has_operator_substr(&mid_profile, "grace-spill"),
        "expected grace-spill fallback under mid 36 MiB pool + scratch, got: {}",
        mid_profile.operator
    );
    assert_eq!(got_mid, hc_expected);

    // 3) Tight bounded pool (16 MiB) + scratch forces ingestion spill -> `grace-spill` fallback.
    let tight_cfg = ExecutionConfig {
        num_drivers: 1,
        batch_size: 64,
        ..Default::default()
    };
    let mut bounded = ExecutionContext::local(&tight_cfg, &catalog);
    bounded.memory_pool = Some(MemoryPool::new(16 << 20));
    bounded.spill_runtime = Some(spill);
    let (got_tight, tight_profile) = collect_sorted_rows(&plan, &bounded);
    assert!(
        has_operator_substr(&tight_profile, "grace-spill"),
        "expected grace-spill fallback under tight 16 MiB pool, got: {}",
        tight_profile.operator
    );
    assert_eq!(got_tight, expected);
}
