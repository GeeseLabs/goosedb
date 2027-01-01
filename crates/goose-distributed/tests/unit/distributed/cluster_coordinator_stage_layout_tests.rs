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
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::count;
use goose_ir::lit;

use super::*;
use crate::operators::hash_agg::HashAggMode;
use crate::planner::PhysicalPlan as P;

#[test]
fn count_repair_reads_replicas_once_and_partitioned_inputs_in_full() {
    let schema = Schema::new(vec![Field::new("state", DataType::Int64, false)]);
    let states = |rows: &[i64]| P::Values {
        schema: schema.clone(),
        rows: rows.iter().map(|&v| vec![ScalarValue::Int64(v)]).collect(),
    };
    let replicated = || P::Filter {
        predicate: lit(true),
        input: Box::new(P::Exchange {
            partitioning: Partitioning::Broadcast,
            input: Box::new(states(&[1])),
        }),
    };
    let mixed = P::Union {
        inputs: vec![replicated(), states(&[1])],
        schema: schema.clone(),
    };
    let joined = P::HashJoin {
        left: Box::new(states(&[1, 1, 1, 1])),
        right: Box::new(replicated()),
        on: vec![(col("state"), col("state"))],
        join_type: JoinType::Inner,
        filter: None,
        null_equals_null: vec![],
        output_projection: Some((vec![0], vec![])),
        build_side: Default::default(),
        schema: schema.clone(),
    };
    for (input, expected) in [(replicated(), 1), (mixed, 2), (joined, 4)] {
        let plan = P::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(input),
            mode: HashAggMode::Final,
            group_exprs: vec![],
            aggr_exprs: vec![count(col("state"))],
            default_groups: vec![],
            default_key_positions: vec![],
            schema: schema.clone(),
        };
        let catalog = HashMap::new();
        let config = ExecutionConfig::default();
        let mut layouts = super::super::stage_layout::Layouts::new(None, 0);
        layouts.reject = false;
        let state = StageExchanges::new(&catalog, None);
        let local = LocalStages {
            execution: 1,
            workers: 4,
            state: &state,
            config: &config,
            inboxes: Default::default(),
            output: None,
        };
        let (rows, _, _) = local.execute(&plan, &layouts, None).unwrap();
        let values: Vec<_> = rows
            .iter()
            .flat_map(|batch| {
                batch
                    .active_indices()
                    .map(|r| batch.columns[0].get_scalar(r))
            })
            .collect();
        assert_eq!(values, [ScalarValue::Int64(expected)]);
    }
}
