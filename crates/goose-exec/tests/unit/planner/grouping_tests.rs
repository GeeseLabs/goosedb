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

//! Unit tests for formal `planner::grouping` algebraic planning passes and `planner::guards`.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::planner::PhysicalPlan;
use goose_exec::planner::grouping;
use goose_exec::planner::guards;
use goose_io::MemoryTableSource;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::sum;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::operators::hash_agg::HashAggMode;

fn bound_field(name: &str, dt: DataType) -> Field {
    Field::new(name, dt, true).with_id(next_column_id())
}

#[test]
fn prepare_attaches_unique_bypass_and_speculative_dead_key_prune() {
    let f_sk = bound_field("ss_customer_sk", DataType::Int32);
    let f_amt = bound_field("amt", DataType::Float64);
    let fact_schema = Schema::new(vec![f_sk.clone(), f_amt.clone()]);

    let d_sk = bound_field("c_customer_sk", DataType::Int32);
    let d_id = bound_field("c_customer_id", DataType::Utf8);
    let d_dead = bound_field("c_email", DataType::Utf8);
    let dim_schema = Schema::new(vec![d_sk.clone(), d_id.clone(), d_dead.clone()]);

    let p_sum = bound_field("p_sum", DataType::Float64);
    let partial_schema = Schema::new(vec![f_sk.clone(), p_sum.clone()]);
    let join_schema = partial_schema.merge(&dim_schema);
    let inner_proj_schema = Schema::new(vec![d_id.clone(), d_dead.clone(), p_sum.clone()]);
    let final_sum = bound_field("total", DataType::Float64);
    let final_schema = Schema::new(vec![d_id.clone(), d_dead.clone(), final_sum.clone()]);
    let outer_schema = Schema::new(vec![d_id.clone(), final_sum.clone()]);

    let sum_expr = sum(col_ref(&f_amt));
    let mut plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(PhysicalPlan::Project {
                input: Box::new(PhysicalPlan::HashJoin {
                    build_side: Default::default(),
                    left: Box::new(PhysicalPlan::HashAgg {
                        grouping_plan: Default::default(),
                        default_key_positions: vec![],
                        default_groups: vec![],
                        input: Box::new(PhysicalPlan::EmptyRelation {
                            produce_one_row: false,
                            schema: fact_schema,
                        }),
                        group_exprs: vec![col_ref(&f_sk)],
                        aggr_exprs: vec![sum_expr.clone()],
                        mode: HashAggMode::Partial,
                        schema: partial_schema,
                    }),
                    right: Box::new(PhysicalPlan::Scan {
                        spec: TableScanSpec::new("dim", dim_schema),
                    }),
                    join_type: JoinType::Inner,
                    on: vec![(col_ref(&f_sk), col_ref(&d_sk))],
                    null_equals_null: vec![false],
                    filter: None,
                    schema: join_schema,
                    output_projection: None,
                }),
                exprs: vec![col_ref(&d_id), col_ref(&d_dead), col_ref(&p_sum)],
                schema: inner_proj_schema,
            }),
            group_exprs: vec![col_ref(&d_id), col_ref(&d_dead)],
            aggr_exprs: vec![sum_expr],
            mode: HashAggMode::Final,
            schema: final_schema,
        }),
        exprs: vec![col_ref(&d_id), col_ref(&final_sum)],
        schema: outer_schema,
    };

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    grouping::prepare(&mut plan, &catalog);

    let PhysicalPlan::Project { input, .. } = &plan else {
        unreachable!()
    };
    let PhysicalPlan::HashAgg { grouping_plan, .. } = input.as_ref() else {
        unreachable!()
    };
    let bypass = grouping_plan
        .unique_bypass
        .as_ref()
        .expect("unique_bypass must be planned on Final over Partial+Inner");
    assert_eq!(bypass.partial_k, 1);
    let prune = bypass
        .speculative_prune
        .as_ref()
        .expect("dead c_email column must trigger speculative prune");
    assert!(prune.saved_cols > 0);
    assert_eq!(prune.pruned_col_names, vec!["c_email"]);
}

#[test]
fn prepare_attaches_deferred_keys_with_topn_rank_protection() {
    let fk = bound_field("fk", DataType::Int64);
    let dk = bound_field("dk", DataType::Int64);
    let rank_label = bound_field("rank_label", DataType::Utf8);
    let extra_label = bound_field("extra_label", DataType::Utf8);

    let left_schema = Schema::new(vec![fk.clone()]);
    let right_schema = Schema::new(vec![dk.clone(), rank_label.clone(), extra_label.clone()]);
    let join_schema = left_schema.merge(&right_schema);
    let agg_schema = Schema::new(vec![fk.clone(), rank_label.clone(), extra_label.clone()]);

    let mut plan = PhysicalPlan::TopN {
        input: Box::new(PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            default_key_positions: vec![],
            default_groups: vec![],
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: Default::default(),
                left: Box::new(PhysicalPlan::EmptyRelation {
                    produce_one_row: false,
                    schema: left_schema,
                }),
                right: Box::new(PhysicalPlan::EmptyRelation {
                    produce_one_row: false,
                    schema: right_schema,
                }),
                join_type: JoinType::Inner,
                on: vec![(col_ref(&fk), col_ref(&dk))],
                null_equals_null: vec![false],
                filter: None,
                schema: join_schema,
                output_projection: None,
            }),
            group_exprs: vec![col_ref(&fk), col_ref(&rank_label), col_ref(&extra_label)],
            aggr_exprs: vec![],
            mode: HashAggMode::Single,
            schema: agg_schema,
        }),
        exprs: vec![SortExpr::new(col_ref(&rank_label), true, false)],
        fetch: 10,
    };

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    grouping::prepare(&mut plan, &catalog);

    let PhysicalPlan::TopN { input, .. } = &plan else {
        unreachable!()
    };
    let PhysicalPlan::HashAgg { grouping_plan, .. } = input.as_ref() else {
        unreachable!()
    };
    assert_eq!(grouping_plan.deferred_keys.len(), 1);
    let deferred = &grouping_plan.deferred_keys[0];
    // Anchor fk (0) and TopN rank_label (1) stay in reduced keys; extra_label (2) is deferred.
    assert_eq!(deferred.reduced_group_len, 2);
    assert!(deferred.group_slots[0].is_ok());
    assert!(deferred.group_slots[1].is_ok());
    assert_eq!(deferred.group_slots[2], Err(2));
}

#[test]
fn prepare_attaches_dictionary_joins_and_respects_filter_reads() {
    let fk = bound_field("fk", DataType::Int32);
    let dk = bound_field("dk", DataType::Int32);
    let label = bound_field("label", DataType::Utf8);

    let fact_schema = Schema::new(vec![fk.clone()]);
    let dim_schema = Schema::new(vec![dk.clone(), label.clone()]);
    let join_schema = fact_schema.merge(&dim_schema);
    let agg_schema = Schema::new(vec![label.clone()]);

    let fact_batch = RowVector::new(
        Arc::new(fact_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &(0..512)
                    .map(|i| ScalarValue::Int32(i % 8))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "fact".into(),
        Arc::new(MemoryTableSource::new(
            "fact",
            fact_schema.clone(),
            vec![fact_batch],
        )),
    );

    let join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact", fact_schema),
        }),
        right: Box::new(PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: dim_schema,
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(&fk), col_ref(&dk))],
        null_equals_null: vec![false],
        filter: None,
        schema: join_schema,
        output_projection: None,
    };

    // Unread Utf8 payload -> planned with catalog probe-row estimate 512.
    let mut clean_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(join.clone()),
        group_exprs: vec![col_ref(&label)],
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: agg_schema.clone(),
    };
    grouping::prepare(&mut clean_agg, &catalog);
    let PhysicalPlan::HashAgg { grouping_plan, .. } = &clean_agg else {
        unreachable!()
    };
    assert_eq!(grouping_plan.dictionary_joins.len(), 1);
    assert_eq!(grouping_plan.dictionary_joins[0].candidates.len(), 1);
    assert_eq!(
        grouping_plan.dictionary_joins[0].candidates[0].estimate,
        512
    );

    // Filter reading `label` above the join -> declines dictionary planning.
    let mut filtered_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Filter {
            input: Box::new(join),
            predicate: binary(
                col_ref(&label),
                BinaryOp::NotEq,
                lit(ScalarValue::Utf8("skip".into())),
            ),
        }),
        group_exprs: vec![col_ref(&label)],
        aggr_exprs: vec![],
        mode: HashAggMode::Single,
        schema: agg_schema,
    };
    grouping::prepare(&mut filtered_agg, &catalog);
    let PhysicalPlan::HashAgg { grouping_plan, .. } = &filtered_agg else {
        unreachable!()
    };
    assert!(grouping_plan.dictionary_joins.is_empty());
}

#[test]
fn guards_classify_empty_side_volatility_and_fallibility() {
    assert!(guards::empty_left_means_empty_output(JoinType::Inner));
    assert!(!guards::empty_left_means_empty_output(JoinType::Right));
    assert!(guards::empty_right_means_empty_output(JoinType::LeftSemi));
    assert!(!guards::empty_right_means_empty_output(JoinType::Left));

    let empty = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: Schema::empty(),
    };
    assert!(!guards::plan_may_error(&empty));
    assert!(!guards::plan_is_volatile_or_oneshot(&empty));

    let exch = PhysicalPlan::ExchangeSource {
        has_filter_or_reduction: false,
        estimated_base_rows: None,
        exchange_id: 1,
        schema: Schema::empty(),
    };
    assert!(guards::plan_is_volatile_or_oneshot(&exch));
}
