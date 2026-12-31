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

//! Uniqueness verification before deferring join-determined group keys.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ProfileOperatorKind as Kind;
use goose_exec::config::ExecutionConfig;
use goose_exec::metrics::ExecutionProfileNode;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_vector::Vector;

use super::build_sparse_int64_join;
use crate::engine::ExecutionContext;
use crate::engine::grouping::GroupingRequest;
use crate::engine::grouping::deferred_keys::try_defer_unique_join_group_keys;
use crate::engine::steps::StreamStep;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan;

#[test]
fn q9_shaped_orders_join_skips_uniqueness_scans_in_defer_and_dictionary() {
    // The orders join outputs only Date32 (no Utf8), and GROUP BY uses
    // (nation, o_year) — not o_orderkey. Neither try_defer_unique_join_group_keys nor
    // dictionary::prepare should touch Lookup::unique_integer_type().
    let sparse_keys: Vec<i64> = (0..64).map(|i| (i + 1) * 1_000_000_000_i64).collect();
    let dates = Vector::from_scalars(
        &DataType::Date32,
        &(0..64)
            .map(|i| ScalarValue::Date32(10_000 + i))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let build_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("o_orderdate", DataType::Date32, false),
    ]);
    let table = build_sparse_int64_join(build_schema, &sparse_keys, dates);

    let probe_schema = Schema::new(vec![
        Field::new("l_orderkey", DataType::Int64, false),
        Field::new("nation", DataType::Utf8, false),
    ]);
    let join_out_schema = Arc::new(Schema::new(vec![
        Field::new("nation", DataType::Utf8, false),
        Field::new("o_orderdate", DataType::Date32, false),
    ]));
    let mut steps = vec![StreamStep::HashJoinProbe {
        table: Arc::clone(&table),
        probe_keys: vec![col("l_orderkey")].into(),
        residual_filter: None,
        probe_schema,
        output_schema: Arc::clone(&join_out_schema),
        output_projection: Some((vec![1], vec![1])),
        batch_size: 1024,
        early_stop: false,
        name: "HashJoinExec (Inner)".into(),
        right_profile: ExecutionProfileNode {
            kind: Kind::Values,
            rf_meta: Default::default(),
            operator: "ValuesExec".into(),
            metrics: Default::default(),
            children: vec![],
        },
    }];

    let input_plan = PhysicalPlan::EmptyRelation {
        produce_one_row: false,
        schema: join_out_schema.as_ref().clone(),
    };
    let agg_schema = Schema::new(vec![
        Field::new("nation", DataType::Utf8, false),
        Field::new("o_orderdate", DataType::Date32, false),
    ]);
    let req = GroupingRequest {
        plan: None,
        input: &input_plan,
        group_exprs: vec![col("nation"), col("o_orderdate")],
        aggr_exprs: &[],
        mode: HashAggMode::Single,
        schema: &agg_schema,
        default_groups: &[],
        default_key_positions: &[],
        operator: "HashAggExec (Single)".into(),
        needed_output_cols: None,
        positional_input: None,
    };

    assert!(try_defer_unique_join_group_keys(&mut steps, &req, &[], usize::MAX).is_none());
    assert!(
        !table.unique_single_int_checked(),
        "defer_build_keys must not scan DomainU64 uniqueness when join key is not in GROUP BY"
    );

    // Drop our extra Arc ref so dictionary::prepare passes Arc::get_mut
    // and reaches the per-column Utf8 guard.
    let mut steps_for_dict = steps;
    let weak = Arc::downgrade(&table);
    drop(table);
    let catalog = HashMap::new();
    let config = ExecutionConfig::default();
    let ctx = ExecutionContext::local(&config, &catalog);
    let dicts = crate::engine::grouping::dictionary::prepare(&mut steps_for_dict, None, &req, &ctx);
    assert!(dicts.is_empty());
    let strong = weak.upgrade().expect("step holds sole table ref");
    assert!(
        !strong.unique_single_int_checked(),
        "crate::engine::grouping::dictionary::prepare must not scan DomainU64 uniqueness when join has no Utf8 outputs"
    );
}

#[test]
fn defer_build_keys_verifies_uniqueness_when_structurally_eligible() {
    let sparse_keys: Vec<i64> = (0..64).map(|i| (i + 1) * 1_000_000_000_i64).collect();
    let names = Vector::from_scalars(
        &DataType::Utf8,
        &(0..64)
            .map(|i| ScalarValue::Utf8(format!("customer_name_{i:04}")))
            .collect::<Vec<_>>(),
    )
    .unwrap();
    let build_schema = Schema::new(vec![
        Field::new("o_orderkey", DataType::Int64, false),
        Field::new("c_name", DataType::Utf8, false),
    ])
    .with_global_ids();

    let make_case = |keys: &[i64]| {
        let table = build_sparse_int64_join(build_schema.clone(), keys, names.clone());
        let probe_schema =
            Schema::new(vec![Field::new("l_orderkey", DataType::Int64, false)]).with_global_ids();
        let join_out_schema = Arc::new(Schema::new(vec![
            probe_schema.field(0).clone(),
            build_schema.field(1).clone(),
        ]));
        let l_orderkey = goose_ir::col_ref(probe_schema.field(0));
        let c_name = goose_ir::col_ref(build_schema.field(1));
        let mut steps = vec![StreamStep::HashJoinProbe {
            table: Arc::clone(&table),
            probe_keys: vec![l_orderkey.clone()].into(),
            residual_filter: None,
            probe_schema,
            output_schema: Arc::clone(&join_out_schema),
            output_projection: Some((vec![0], vec![1])),
            batch_size: 1024,
            early_stop: false,
            name: "HashJoinExec (Inner)".into(),
            right_profile: ExecutionProfileNode {
                kind: Kind::Values,
                rf_meta: Default::default(),
                operator: "ValuesExec".into(),
                metrics: Default::default(),
                children: vec![],
            },
        }];
        let input_plan = PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: join_out_schema.as_ref().clone(),
        };
        let agg_schema = join_out_schema.as_ref().clone();
        let req = GroupingRequest {
            plan: None,
            input: &input_plan,
            group_exprs: vec![l_orderkey, c_name],
            aggr_exprs: &[],
            mode: HashAggMode::Single,
            schema: &agg_schema,
            default_groups: &[],
            default_key_positions: &[],
            operator: "HashAggExec (Single)".into(),
            needed_output_cols: None,
            positional_input: None,
        };
        let deferred = try_defer_unique_join_group_keys(&mut steps, &req, &[], usize::MAX);
        (deferred.is_some(), table.unique_single_int_checked())
    };

    // Unique sparse Int64 keys -> verifies uniqueness and defers c_name.
    assert_eq!(make_case(&sparse_keys), (true, true));

    // Duplicate sparse Int64 keys -> verifies uniqueness and safely rejects deferral.
    let mut dup_keys = sparse_keys;
    dup_keys[31] = dup_keys[7];
    assert_eq!(make_case(&dup_keys), (false, true));
}
