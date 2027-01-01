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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::col_ref;

use super::*;

#[test]
fn window_distinct_and_set_require_colocated_rows() {
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]).with_global_ids();
    let k = col_ref(schema.field(0));
    let source = P::ExchangeSource {
        exchange_id: 1,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    let window = P::Window {
        input: Box::new(source.clone()),
        partition_limit: None,
        partial: false,
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![k.clone()],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        schema: schema.clone(),
    };
    let distinct = P::Distinct {
        input: Box::new(source.clone()),
        partial: false,
    };
    for (mut plan, operator) in [(window, "Window"), (distinct, "Distinct")] {
        let layouts = Layouts::strict(None, 0);
        let catalog = HashMap::new();
        let state = StageExchanges::new(&catalog, None);
        let mut run = |_: &P, _: u64, _: Partitioning, _: bool| panic!("unexpected dispatch");
        layouts.publish(1, &Partitioning::RoundRobin(4), &source);
        let error = layouts
            .check_fragment(&mut plan, 4, &state, &mut run)
            .unwrap_err();
        assert!(error.message.starts_with(operator), "{}", error.message);
        layouts.publish(1, &Partitioning::Hash(vec![k.clone()], 4), &source);
        layouts
            .check_fragment(&mut plan, 4, &state, &mut run)
            .unwrap();
    }
}

#[test]
fn missing_probe_exchange_needs_the_build_key_position() {
    let left_schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]).with_global_ids();
    let right_schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]).with_global_ids();
    let lk = col_ref(left_schema.field(0));
    let rk = col_ref(right_schema.field(0));
    let source = |exchange_id, schema: &Schema| P::ExchangeSource {
        exchange_id,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    let mut join = P::HashJoin {
        left: Box::new(source(1, &left_schema)),
        right: Box::new(source(2, &right_schema)),
        on: vec![(lk.clone(), rk.clone())],
        join_type: JoinType::Inner,
        null_equals_null: vec![],
        output_projection: None,
        filter: None,
        build_side: Default::default(),
        schema: left_schema.merge(&right_schema),
    };
    let layouts = Layouts::strict(None, 0);
    let left_part = Partitioning::Hash(vec![lk], 4);
    let right_part = Partitioning::Hash(vec![rk], 4);
    layouts.publish(1, &Partitioning::RoundRobin(4), &source(1, &left_schema));
    layouts.publish(2, &right_part, &source(2, &right_schema));
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    let mut run =
        |_: &P, _: u64, _: Partitioning, _: bool| panic!("debug validation must not dispatch");
    let error = layouts
        .check_fragment(&mut join, 4, &state, &mut run)
        .unwrap_err();
    assert!(
        error
            .message
            .contains("Join requires an additional distributed exchange Hash")
    );
    layouts.publish(1, &left_part, &source(1, &left_schema));
    layouts
        .check_fragment(&mut join, 4, &state, &mut run)
        .unwrap();
    layouts.promoted(2);
    layouts
        .check_fragment(&mut join, 4, &state, &mut run)
        .unwrap();
}

#[test]
fn partial_window_and_prefix_colocated_rollup_validate_soundly() {
    use goose_ir::AggFunc;
    use goose_ir::ScalarValue;
    use goose_ir::SortExpr;
    use goose_ir::WindowExpr;
    use goose_ir::WindowFunc;

    let schema = Schema::new(vec![
        Field::new("k0", DataType::Int64, true),
        Field::new("k1", DataType::Int64, true),
        Field::new("k2", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ])
    .with_global_ids();
    let k0 = col_ref(schema.field(0));
    let k1 = col_ref(schema.field(1));
    let k2 = col_ref(schema.field(2));
    let v = col_ref(schema.field(3));
    let source = P::ExchangeSource {
        exchange_id: 1,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    let layouts = Layouts::strict(None, 0);
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    let mut run = |_: &P, _: u64, _: Partitioning, _: bool| panic!("unexpected dispatch");

    // 1. Pre-exchange partial Window passes over unpartitioned RoundRobin input.
    layouts.publish(1, &Partitioning::RoundRobin(4), &source);
    let win_expr = WindowExpr {
        func: WindowFunc::Rank,
        args: vec![],
        partition_by: vec![k0.clone()],
        order_by: vec![SortExpr::new(v.clone(), false, false)],
        frame: None,
        filter: None,
        data_type: DataType::Int64,
        ignore_nulls: false,
    };
    let mut partial_win = P::Window {
        input: Box::new(source.clone()),
        window_exprs: vec![win_expr],
        partition_limit: Some(5),
        partial: true,
        schema: schema.merge(&Schema::new(vec![
            Field::new("rk", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ])),
    };
    layouts
        .check_fragment(&mut partial_win, 4, &state, &mut run)
        .unwrap();

    // 2. Prefix-colocated Rollup passes when Expand retains [k0, k1] and input is Hash([k0, k1]).
    let expand_schema = Schema::new(vec![
        schema.field(0).clone(),
        schema.field(1).clone(),
        schema.field(2).clone(),
        Field::new("gid", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        schema.field(3).clone(),
    ]);
    let gid = col_ref(expand_schema.field(3));
    let lower_expand = P::Expand {
        input: Box::new(source.clone()),
        projections: vec![
            vec![
                k0.clone(),
                k1.clone(),
                k2.clone(),
                goose_ir::lit(0i64),
                v.clone(),
            ],
            vec![
                k0.clone(),
                k1.clone(),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(1i64),
                v.clone(),
            ],
        ],
        schema: expand_schema.clone(),
    };
    let agg_expr = goose_ir::Expr::Aggregate {
        func: AggFunc::Sum,
        args: vec![v.clone()],
        distinct: false,
        filter: None,
        order_by: vec![],
        data_type: DataType::Int64,
        ignore_nulls: false,
        limit: None,
    };
    let mut lower_rollup = P::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(lower_expand),
        group_exprs: vec![k0.clone(), k1.clone(), k2.clone(), gid.clone()],
        aggr_exprs: vec![agg_expr.clone()],
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: expand_schema.clone(),
    };
    // RoundRobin fails; Hash([k0, k1], 4) passes.
    let err = layouts
        .check_fragment(&mut lower_rollup, 4, &state, &mut run)
        .unwrap_err();
    assert!(err.message.starts_with("Rollup"), "{}", err.message);
    layouts.publish(
        1,
        &Partitioning::Hash(vec![k0.clone(), k1.clone()], 4),
        &source,
    );
    layouts
        .check_fragment(&mut lower_rollup, 4, &state, &mut run)
        .unwrap();

    // 3. Full Rollup including grand-total row fails on Hash([k0, k1], 4) and requires Single.
    let full_expand = P::Expand {
        input: Box::new(source),
        projections: vec![
            vec![
                k0.clone(),
                k1.clone(),
                k2.clone(),
                goose_ir::lit(0i64),
                v.clone(),
            ],
            vec![
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(1i64),
                v.clone(),
            ],
        ],
        schema: expand_schema.clone(),
    };
    let mut full_rollup = P::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(full_expand),
        group_exprs: vec![k0.clone(), k1.clone(), k2.clone(), gid.clone()],
        aggr_exprs: vec![agg_expr],
        mode: HashAggMode::Rollup,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: expand_schema.clone(),
    };
    let err = layouts
        .check_fragment(&mut full_rollup, 4, &state, &mut run)
        .unwrap_err();
    assert!(err.message.starts_with("Rollup"), "{}", err.message);

    // 4. RollupPrunedPartial requires prefix co-location only for `0..complete_levels`.
    let pruned_expand = P::Expand {
        input: Box::new(P::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        }),
        projections: vec![
            vec![
                k0.clone(),
                k1.clone(),
                k2.clone(),
                goose_ir::lit(0i64),
                v.clone(),
            ],
            vec![
                k0.clone(),
                k1.clone(),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(1i64),
                v.clone(),
            ],
            vec![
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::Expr::Literal(ScalarValue::Null(DataType::Int64)),
                goose_ir::lit(2i64),
                v.clone(),
            ],
        ],
        schema: expand_schema.clone(),
    };
    let mut pruned_rollup = P::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(pruned_expand),
        group_exprs: vec![k0.clone(), k1, k2, gid],
        aggr_exprs: vec![goose_ir::Expr::Aggregate {
            func: AggFunc::Sum,
            args: vec![v.clone()],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        }],
        mode: HashAggMode::RollupPrunedPartial(Box::new(
            crate::operators::hash_agg::RollupPruneSpec {
                final_schema: expand_schema.clone(),
                complete_levels: 2,
                window_exprs: vec![WindowExpr {
                    func: WindowFunc::Rank,
                    args: vec![],
                    partition_by: vec![k0],
                    order_by: vec![SortExpr::new(v, false, false)],
                    frame: None,
                    filter: None,
                    data_type: DataType::Int64,
                    ignore_nulls: false,
                }],
                partition_limit: 5,
            },
        )),
        default_groups: vec![],
        default_key_positions: vec![],
        schema: expand_schema,
    };
    // Still published as Hash([k0, k1], 4): passes because complete_levels=2 keeps [k0, k1].
    layouts
        .check_fragment(&mut pruned_rollup, 4, &state, &mut run)
        .unwrap();
    // RoundRobin fails.
    let rr_src = P::ExchangeSource {
        exchange_id: 1,
        schema,
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    layouts.publish(1, &Partitioning::RoundRobin(4), &rr_src);
    let err = layouts
        .check_fragment(&mut pruned_rollup, 4, &state, &mut run)
        .unwrap_err();
    assert!(err.message.starts_with("Rollup"), "{}", err.message);
}

#[test]
fn layout_repair_on_partitioned_left_mark_in_tracks_null_key() {
    use goose_ir::DataType;
    use goose_ir::Expr;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::Schema;

    let col = |name: &str| Expr::Column {
        id: goose_ir::ColumnId::default(),
        qualifier: None,
        name: name.to_string(),
        data_type: DataType::Int64,
    };
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let mark_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("__mark", DataType::Boolean, true),
    ]);
    let source = |exchange_id| P::ExchangeSource {
        exchange_id,
        schema: schema.clone(),
        has_filter_or_reduction: false,
        estimated_base_rows: None,
    };
    let mut join = P::HashJoin {
        left: Box::new(source(1)),
        right: Box::new(source(2)),
        join_type: JoinType::LeftMarkIn,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![],
        filter: None,
        schema: mark_schema,
        build_side: crate::planner::BuildSide::Right,
        output_projection: None,
    };
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    let mut layouts = Layouts::new(None, 0);
    layouts.reject = false;
    // Planned for 4 workers, now executing on 2 workers -> triggers LayoutRepair on both sides.
    let old_part = Partitioning::Hash(vec![col("k")], 4);
    layouts.publish(1, &old_part, &source(1));
    layouts.publish(2, &old_part, &source(2));
    let mut repairs = Vec::new();
    layouts
        .check_fragment(&mut join, 2, &state, &mut |_, _, part, track_null_key| {
            repairs.push((part, track_null_key));
            Ok(())
        })
        .unwrap();
    assert_eq!(repairs.len(), 2);
    assert!(!repairs[0].1, "left probe repair must not track null key");
    assert!(
        repairs[1].1 && matches!(repairs[1].0, Partitioning::Hash(_, 2)),
        "right build repair on uncorrelated LeftMarkIn must track null key"
    );
}
