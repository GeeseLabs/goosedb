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
use goose_exec::test_utils::operators::subquery_join::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue::Boolean;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Null;
use goose_ir::ScalarValue::Utf8;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

fn batch(fields: Vec<Field>, columns: Vec<Vec<goose_ir::ScalarValue>>) -> RowVector {
    let schema = Arc::new(Schema::new(fields));
    let columns = schema
        .fields
        .iter()
        .zip(columns)
        .map(|(field, values)| Vector::from_scalars(&field.data_type, &values).unwrap())
        .collect();
    RowVector::new(schema, columns).unwrap()
}

fn int_field(name: &str) -> Field {
    Field::new(name, DataType::Int64, true).with_id(goose_ir::next_column_id())
}

#[test]
fn exists_bitmap_tracks_only_present_non_null_keys_and_releases_memory() {
    let left = batch(
        vec![int_field("probe")],
        vec![vec![
            Int64(-65),
            Int64(-64),
            Int64(0),
            Int64(1),
            Null(DataType::Int64),
        ]],
    );
    let right = batch(
        vec![int_field("member")],
        vec![
            (0..65_536)
                .map(|i| match i % 3 {
                    0 => Int64(-65),
                    1 => Int64(0),
                    _ => Null(DataType::Int64),
                })
                .collect(),
        ],
    );
    let keys = [(
        col_ref(&left.schema.fields[0]),
        col_ref(&right.schema.fields[0]),
    )];
    let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
        "mark",
        DataType::Boolean,
        false,
    )])));
    let pool = MemoryPool::new(600 * 1024);
    let join = SubqueryJoin::build(
        &left.schema,
        &right,
        JoinType::LeftMark,
        &keys,
        &[],
        None,
        output,
        2,
        64,
        Some(pool.clone()),
        &goose_exec::FastPathSwitches::default(),
        None,
    )
    .unwrap();
    let (min, _, bits, _) = join.domain.int_bitset_info().unwrap();
    assert_eq!((min, bits), (-65, [1, 2].as_slice()));
    let held = pool.reserved_bytes();
    assert_eq!(held, key_slabs(&join.build).values().sum::<usize>() + 16);
    let out = join.probe(&[left]).unwrap();
    for (i, expected) in [true, false, true, false, false].into_iter().enumerate() {
        assert_eq!(out[0].column(1).get_scalar(i), Boolean(expected));
    }
    drop(join);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn exists_preserves_row_ids_for_residuals_and_falls_back_for_sparse_keys() {
    let left = batch(vec![int_field("probe")], vec![vec![Int64(1), Int64(2)]]);
    let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
        "mark",
        DataType::Boolean,
        false,
    )])));
    let right = batch(
        vec![int_field("member"), int_field("flag")],
        vec![
            vec![Int64(1), Int64(1), Int64(2)],
            vec![Int64(0), Int64(1), Int64(0)],
        ],
    );
    let predicate = col_ref(&right.schema.fields[1]).eq(lit(1_i64));
    let sparse = batch(
        vec![int_field("member")],
        vec![vec![Int64(i64::MIN), Int64(1), Int64(i64::MAX)]],
    );
    for (build, filter) in [(&right, Some(&predicate)), (&sparse, None)] {
        let keys = [(
            col_ref(&left.schema.fields[0]),
            col_ref(&build.schema.fields[0]),
        )];
        let join = SubqueryJoin::build(
            &left.schema,
            build,
            JoinType::LeftMark,
            &keys,
            &[],
            filter,
            output.clone(),
            1,
            64,
            None,
            &goose_exec::FastPathSwitches::default(),
            None,
        )
        .unwrap();
        assert!(join.domain.int_bitset_info().is_none());
        let out = join.probe(std::slice::from_ref(&left)).unwrap();
        assert_eq!(out[0].column(1).get_scalar(0), Boolean(true));
        assert_eq!(out[0].column(1).get_scalar(1), Boolean(false));
    }
}

#[test]
fn correlated_membership_holds_all_indexes_with_deduplicated_key_buffers() {
    let left = Schema::new(vec![int_field("domain"), int_field("needle")]);
    let right = batch(
        vec![int_field("d"), int_field("member")],
        vec![
            (0..256).map(|i| Int64(i % 8)).collect(),
            (0..256)
                .map(|i| {
                    if i % 3 == 0 {
                        Null(DataType::Int64)
                    } else {
                        Int64(i)
                    }
                })
                .collect(),
        ],
    );
    let keys = (0..2)
        .map(|i| (col_ref(&left.fields[i]), col_ref(&right.schema.fields[i])))
        .collect::<Vec<_>>();
    let make_join = |pool: Arc<MemoryPool>| {
        SubqueryJoin::build(
            &left,
            &right,
            JoinType::LeftMarkIn,
            &keys,
            &[],
            None,
            Arc::new(left.clone()),
            2,
            64,
            Some(pool),
            &goose_exec::FastPathSwitches::default(),
            None,
        )
    };
    let pool = MemoryPool::unbounded();
    let join = make_join(pool.clone()).unwrap();
    let held = pool.reserved_bytes();
    let membership = join.membership.as_ref().unwrap();
    assert!(
        held >= membership.index.approx_memory_bytes()
            + membership.null_rows.len() * size_of::<u32>()
    );
    assert!(membership.null_domains.is_some());
    drop(join);
    assert_eq!(pool.reserved_bytes(), 0);
    let limited = MemoryPool::new(held - 1);
    let err = make_join(limited.clone()).err().unwrap();
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert!(err.message.contains("SubqueryJoinLookup"));
    assert_eq!(limited.reserved_bytes(), 0);
}

#[test]
fn exists_short_circuits_a_wide_domain_but_in_keeps_fallible_nonmatches() {
    let left = batch(vec![int_field("probe")], vec![vec![Int64(1)]]);
    let count = 4096;
    let right = batch(
        vec![
            int_field("member"),
            int_field("denominator"),
            Field::new("unused", DataType::Utf8, false),
        ],
        vec![
            vec![Int64(2); count],
            std::iter::once(Int64(1))
                .chain(std::iter::repeat_n(Int64(0), count - 1))
                .collect(),
            vec![Utf8("wide unused data".repeat(32)); count],
        ],
    );
    let filter = (lit(1_i64) / col_ref(&right.schema.fields[1])).eq(lit(1_i64));
    let projection = ResidualProjection::new(&filter, &left.schema, &right.schema).unwrap();
    assert!(projection.left_filter_cols.is_empty());
    assert_eq!(projection.right_filter_cols, [1]);
    let output = Arc::new(left.schema.merge(&Schema::new(vec![Field::new(
        "mark",
        DataType::Boolean,
        true,
    )])));
    let exists = execute(
        vec![left.clone()],
        &right,
        JoinType::LeftMark,
        &[],
        Some(&filter),
        output.clone(),
        1,
        1,
    )
    .unwrap();
    assert_eq!(exists[0].column(1).get_scalar(0), Boolean(true));
    let failure = execute(
        vec![left.clone()],
        &right,
        JoinType::LeftMarkIn,
        &[(
            col_ref(&left.schema.fields[0]),
            col_ref(&right.schema.fields[0]),
        )],
        Some(&filter),
        output,
        1,
        1,
    )
    .unwrap_err();
    assert_eq!(failure.code, ErrorCode::DivisionByZero);
}

#[test]
fn scalar_reports_a_second_match_across_chunks() {
    let left = batch(vec![int_field("left")], vec![vec![Int64(0)]]);
    let right = batch(vec![int_field("right")], vec![vec![Int64(7), Int64(8)]]);
    let schema = Arc::new(left.schema.merge(&right.schema));
    let result = execute(
        vec![left],
        &right,
        JoinType::Single,
        &[],
        Some(&lit(true)),
        schema,
        1,
        1,
    )
    .unwrap_err();
    assert_eq!(result.code, ErrorCode::InvalidSql);
    assert_eq!(result.message, "Scalar subquery returned more than one row");
}

#[test]
fn uncorrelated_single_preserves_selection_and_sql_errors() {
    let mut left = batch(
        vec![int_field("left")],
        vec![vec![Int64(10), Int64(20), Int64(30)]],
    );
    let mut bits = MutableBitmap::with_capacity(3);
    bits.push(true);
    bits.push(false);
    bits.push(true);
    let sel = goose_vector::SelectivityVector::from_bitmap(bits.freeze());
    left = left.with_selection(sel);

    let right_one = batch(vec![int_field("right")], vec![vec![Int64(99)]]);
    let schema = Arc::new(left.schema.merge(&right_one.schema));
    let out = execute(
        vec![left.clone()],
        &right_one,
        JoinType::Single,
        &[],
        None,
        schema.clone(),
        4,
        1024,
    )
    .unwrap();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].active_rows(), 2);
    let active_rows: Vec<_> = out[0]
        .active_indices()
        .map(|i| {
            (
                out[0].column(0).get_scalar(i),
                out[0].column(1).get_scalar(i),
            )
        })
        .collect();
    assert_eq!(
        active_rows,
        vec![(Int64(10), Int64(99)), (Int64(30), Int64(99))]
    );

    // Empty right yields NULL of the target data type.
    let right_empty = batch(vec![int_field("right")], vec![vec![]]);
    let out_null = execute(
        vec![left.clone()],
        &right_empty,
        JoinType::Single,
        &[],
        None,
        schema.clone(),
        4,
        1024,
    )
    .unwrap();
    let null_rows: Vec<_> = out_null[0]
        .active_indices()
        .map(|i| {
            (
                out_null[0].column(0).get_scalar(i),
                out_null[0].column(1).get_scalar(i),
            )
        })
        .collect();
    assert_eq!(
        null_rows,
        vec![
            (Int64(10), Null(DataType::Int64)),
            (Int64(30), Null(DataType::Int64))
        ]
    );

    // >1 right rows with active left rows errors.
    let right_two = batch(vec![int_field("right")], vec![vec![Int64(1), Int64(2)]]);
    let err = execute(
        vec![left.clone()],
        &right_two,
        JoinType::Single,
        &[],
        None,
        schema.clone(),
        4,
        1024,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert_eq!(err.message, "Scalar subquery returned more than one row");

    // >1 right rows with 0 active left rows does not error.
    let left_inactive = left
        .clone()
        .with_selection(goose_vector::SelectivityVector::empty(3));
    let ok = execute(
        vec![left_inactive],
        &right_two,
        JoinType::Single,
        &[],
        None,
        schema,
        4,
        1024,
    )
    .unwrap();
    assert_eq!(ok[0].active_rows(), 0);

    // Variable-width scalar (e.g. wide Utf8) stays on the regular flat path so each batch
    // does not deep-clone heap payloads outside the pool reservation.
    let right_str = batch(
        vec![Field::new("s", DataType::Utf8, true)],
        vec![vec![Utf8("wide".repeat(64))]],
    );
    let str_schema = Arc::new(left.schema.merge(&right_str.schema));
    let out_str = execute(
        vec![left],
        &right_str,
        JoinType::Single,
        &[],
        None,
        str_schema,
        2,
        1024,
    )
    .unwrap();
    assert_eq!(out_str.len(), 1);
    assert!(matches!(out_str[0].column(1), Vector::Flat(_)));
    assert_eq!(out_str[0].column(1).get_scalar(0), Utf8("wide".repeat(64)));
}

#[test]
fn uncorrelated_single_join_short_circuits_cascading_cross_join_build() {
    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_exec::planner::BuildSide;

    let leaf_schema = Schema::new(vec![int_field("a")]);
    let rows_600: Vec<Vec<goose_ir::ScalarValue>> = vec![vec![Int64(1)]; 600];
    let make_leaf = || PhysicalPlan::Values {
        schema: leaf_schema.clone(),
        rows: rows_600.clone(),
    };

    // Build an unoptimized 7-way Cartesian product (600^7 pairs) on the build side of an
    // uncorrelated Single join with a Filter above the CrossJoins to verify execution-side
    // short-circuiting even without LimitPushdown.
    let mut cartesian = make_leaf();
    for _ in 0..6 {
        let rhs = make_leaf();
        let schema = cartesian.schema().merge(&rhs.schema());
        cartesian = PhysicalPlan::HashJoin {
            left: Box::new(cartesian),
            right: Box::new(rhs),
            join_type: JoinType::Cross,
            on: vec![],
            null_equals_null: vec![],
            filter: None,
            build_side: BuildSide::Right,
            output_projection: None,
            schema,
        };
    }
    let filtered = PhysicalPlan::Filter {
        input: Box::new(cartesian),
        predicate: lit(true),
    };
    let right_schema = Schema::new(vec![Field::new("v", DataType::Null, true)]);
    let right = PhysicalPlan::Project {
        input: Box::new(filtered),
        exprs: vec![lit(Null(DataType::Null))],
        schema: right_schema.clone(),
    };

    let left_non_empty = PhysicalPlan::Values {
        schema: leaf_schema.clone(),
        rows: vec![vec![Int64(1)]],
    };
    let out_schema = leaf_schema.merge(&right_schema);
    let plan = PhysicalPlan::HashJoin {
        left: Box::new(left_non_empty),
        right: Box::new(right.clone()),
        join_type: JoinType::Single,
        on: vec![],
        null_equals_null: vec![],
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: out_schema.clone(),
    };

    let cfg = ExecutionConfig::default().with_num_drivers(4);
    let catalog = std::collections::HashMap::new();
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let err = execute_physical_plan(&plan, &ctx).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert_eq!(err.message, "Scalar subquery returned more than one row");

    // Empty probe side must still return 0 rows without raising a cardinality error,
    // and the Single join build must stop after collecting 2 rows.
    let empty_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::EmptyRelation {
            schema: leaf_schema,
            produce_one_row: false,
        }),
        right: Box::new(right),
        join_type: JoinType::Single,
        on: vec![],
        null_equals_null: vec![],
        filter: None,
        build_side: BuildSide::Right,
        output_projection: None,
        schema: out_schema,
    };
    let (batches, profile) = execute_physical_plan(&empty_plan, &ctx).unwrap();
    let total_rows: usize = batches.iter().map(RowVector::active_rows).sum();
    assert_eq!(total_rows, 0);
    assert_eq!(profile.root.as_ref().unwrap().metrics.rows_in, 2);
}
