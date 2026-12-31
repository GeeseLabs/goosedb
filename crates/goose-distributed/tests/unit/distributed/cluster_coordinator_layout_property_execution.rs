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

#[path = "cluster_coordinator_cases.rs"]
mod cases;

use cases::Table;
use cases::arb_tables;
use cases::operation;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use proptest::prelude::*;

use super::super::stage_layout::Layouts;
use super::layout_test_workers;
use super::layout_test_workers::Row;
use super::layout_test_workers::rows;
use super::*;
use crate::layout_gen;
use crate::layout_gen::Case;
use crate::layout_gen::Layout;
use crate::layout_gen::Operator;
use crate::layout_gen::columns;
use crate::planner::PhysicalPlan as P;
use crate::planner::properties::PhysicalLayout;

fn with_workers<T>(
    workers: usize,
    reject_repairs: bool,
    test: impl FnOnce(&LocalStages<'_>, &Layouts) -> T,
) -> T {
    let config = ExecutionConfig::default().with_num_drivers(1);
    layout_test_workers::with_workers(workers, &config, reject_repairs, test)
}

fn install(
    local: &LocalStages<'_>,
    layouts: &Layouts,
    schema: &Schema,
    input: &[Row],
    layout: &Layout,
) -> P {
    let partition = layout
        .partition(schema, local.workers)
        .unwrap_or(Partitioning::RoundRobin(local.workers));
    layout_test_workers::install(local, layouts, schema, input, &partition)
}

fn reference(case: &Case, tables: &[Table]) -> Vec<Row> {
    let inputs = tables
        .iter()
        .map(|t| P::Values {
            schema: t.schema.clone(),
            rows: t.rows.clone(),
        })
        .collect();
    let plan = operation(case, inputs, false);
    let catalog = HashMap::new();
    let config = ExecutionConfig::default().with_num_drivers(1);
    rows(
        &execute_physical_plan(&plan, &ExecutionContext::local(&config, &catalog))
            .unwrap()
            .0,
    )
}

proptest! {
    #![proptest_config(layout_gen::config())]
    #[test]
    fn layout_multiset_is_conserved((case, tables) in layout_gen::arb_case().prop_flat_map(arb_tables)) {
        check_conservation(case, tables);
    }
}

// The shared-stage path retains the emitting worker's bucket. Applying a new
// hash exchange here would conceal precisely the misplaced output we test for.
fn observed(
    local: &LocalStages<'_>,
    layouts: &Layouts,
    mut plan: P,
) -> (PhysicalLayout, Vec<(usize, Row)>) {
    let exchange = |child: &P, id, part, track_null_key| {
        local
            .dispatch(child, Some((id, part, track_null_key)), None)
            .map(|_| ())
    };
    local
        .state
        .resolve(&mut plan, local.workers, layouts, &exchange)
        .unwrap();
    let delivered = layouts
        .check_fragment(&mut plan, local.workers, local.state, &mut |_, _, _, _| {
            panic!("resolved fragment still needs repair")
        })
        .unwrap();
    crate::planner::build_side::prepare(&mut plan, local.state.catalog);
    let capture = SHARED_EXCHANGE | local.state.next_exchange.fetch_add(1, Ordering::Relaxed);
    local
        .dispatch(&plan, Some((capture, Partitioning::Single, false)), None)
        .unwrap();
    let mut inboxes = local.inboxes.lock();
    let mut output = Vec::new();
    for worker in 0..local.workers {
        let Some(LocalExchange::Shared(input)) = inboxes.remove(&(worker, capture)) else {
            panic!("missing capture")
        };
        let batches = input
            .reader(Arc::new(plan.schema()))
            .into_batches()
            .unwrap();
        output.extend(rows(&batches).into_iter().map(|r| (worker, r)));
    }
    (delivered, output)
}

fn colocated(output: &[(usize, Row)], keys: &[usize]) -> bool {
    let mut owners = HashMap::new();
    for (worker, row) in output {
        let key: Vec<_> = keys.iter().map(|&k| &row[k]).collect();
        if owners
            .insert(key, *worker)
            .is_some_and(|previous| previous != *worker)
        {
            return false;
        }
    }
    true
}

fn projection(input: P, schema: &Schema) -> P {
    let mut fields = schema.fields.clone();
    fields.reverse();
    let exprs = fields.iter().map(goose_ir::col_ref).collect();
    for f in &mut fields {
        f.name = format!("alias_{}", f.name);
        f.id = goose_ir::next_column_id();
    }
    P::Project {
        input: Box::new(input),
        exprs,
        schema: Schema::new(fields.into_vec()),
    }
}

proptest! {
    #![proptest_config(layout_gen::config())]
    #[test]
    fn hash_output_owns_equal_keys((case, tables) in layout_gen::arb_case().prop_flat_map(arb_tables)) {
        check_hash(case, tables);
    }

    #[test]
    fn satisfied_requirement_needs_no_exchange(
        (case,tables) in layout_gen::arb_case().prop_flat_map(arb_tables),
        use_input_keys in any::<bool>(),
        subset in any::<bool>()
    ) {
        check_satisfaction(case, tables, use_input_keys, subset);
    }
}

// A Final on the join key can omit its own shuffle. A subsequent adaptive
// broadcast must therefore keep the probe's hash exchange through Partial.
#[test]
fn adaptive_join_keeps_group_ownership_on_tcp_workers() {
    use super::super::WorkerNode;
    let base = ExecutionConfig {
        num_drivers: 1,
        pipeline_overlap_enabled: false,
        aqe_enabled: true,
        aqe_broadcast_join_threshold_bytes: 1 << 20,
        ..Default::default()
    };
    let workers: Vec<_> = (0..4)
        .map(|_| WorkerNode::start("127.0.0.1:0", base.clone()).unwrap())
        .collect();
    let coordinator = Coordinator::default();
    proptest!(layout_gen::config(), |(workers_used in 2usize..=4, extra in prop::collection::vec(-3i32..=3,0..=24))| {
        let config = base.clone().with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: workers[..workers_used].iter().map(WorkerNode::addr).collect(),
        });
        check_adaptive_group(&coordinator, &config, workers_used, extra);
    });
}

fn check_adaptive_group(
    coordinator: &Coordinator,
    config: &ExecutionConfig,
    workers_used: usize,
    extra: Vec<i32>,
) {
    let catalog = HashMap::new();
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, false)]).with_global_ids();
    let rs = Schema::new(vec![Field::new("rk", DataType::Int32, false)]).with_global_ids();
    // Place the hot key on every probe worker before any hash exchange.
    let probe: Vec<_> = std::iter::repeat_n(0, workers_used).chain(extra).collect();
    let values = |s: &Schema, v: Vec<i32>| P::Values {
        schema: s.clone(),
        rows: v.into_iter().map(|k| vec![ScalarValue::Int32(k)]).collect(),
    };
    let hash = |input: P, field: &Field| P::Exchange {
        input: Box::new(input),
        partitioning: Partitioning::Hash(vec![goose_ir::col_ref(field)], workers_used),
    };
    let grouped = Case {
        schema: schema.clone(),
        workers: workers_used,
        op: Operator::Final,
        keys: vec![0],
        inputs: vec![],
    };
    let join = P::HashJoin {
        left: Box::new(hash(values(&schema, probe.clone()), schema.field(0))),
        right: Box::new(hash(values(&rs, (-3..=3).collect()), rs.field(0))),
        on: vec![(
            goose_ir::col_ref(schema.field(0)),
            goose_ir::col_ref(rs.field(0)),
        )],
        join_type: JoinType::Inner,
        filter: None,
        null_equals_null: vec![],
        schema: schema.clone(),
        output_projection: Some((vec![0], vec![])),
        build_side: Default::default(),
    };
    let plan = operation(&grouped, vec![join], true);
    let mut actual = rows(&coordinator.execute_plan(&plan, config, &catalog).unwrap().0);
    let mut counts = std::collections::BTreeMap::new();
    for key in probe {
        *counts.entry(key).or_insert(0i64) += 1;
    }
    let expected: Vec<_> = counts
        .into_iter()
        .map(|(k, n)| vec![ScalarValue::Int32(k), ScalarValue::Int64(n)])
        .collect();
    actual.sort();
    assert_eq!(actual, expected);
}

fn check_conservation(case: Case, tables: Vec<Table>) {
    let mut expected = reference(&case, &tables);
    let mut actual = with_workers(case.workers, false, |local, layouts| {
        let inputs = tables
            .iter()
            .zip(&case.inputs)
            .map(|(t, d)| install(local, layouts, &t.schema, &t.rows, d))
            .collect();
        let plan = operation(&case, inputs, true);
        let schema = plan.schema();
        let (distribution, buckets) = observed(local, layouts, plan);
        if let PhysicalLayout::Hash { keys: classes, .. } = distribution {
            let key_slots: Vec<_> = classes
                .iter()
                .map(|choices| goose_ir::properties::column_slot(&choices[0].0, &schema).unwrap())
                .collect();
            assert!(
                colocated(&buckets, &key_slots),
                "declared hash keys {key_slots:?}"
            );
        }
        buckets.into_iter().map(|(_, row)| row).collect::<Vec<_>>()
    });
    if !matches!(case.op, Operator::Limit | Operator::Sort) {
        actual.sort();
        expected.sort();
    }
    assert_eq!(actual, expected);
}

fn check_hash(case: Case, tables: Vec<Table>) {
    let table = &tables[0];
    let mut keys = case.keys;
    if keys.is_empty() {
        keys.push(0);
    }
    // Adjacent copies start on different round-robin workers whenever there are at least two.
    let input: Vec<_> = table
        .rows
        .iter()
        .flat_map(|row| [row.clone(), row.clone()])
        .collect();
    let (layout, output) = with_workers(case.workers, true, |local, layouts| {
        let source = install(local, layouts, &table.schema, &input, &Layout::Any);
        let exchange = P::Exchange {
            input: Box::new(source),
            partitioning: Partitioning::Hash(columns(&table.schema, &keys), case.workers),
        };
        observed(local, layouts, projection(exchange, &table.schema))
    });
    let slots: Vec<_> = keys.iter().map(|&k| table.schema.len() - 1 - k).collect();
    assert!(
        case.workers == 1 || matches!(layout,PhysicalLayout::Hash{workers:n,..} if n==case.workers)
    );
    assert!(colocated(&output, &slots));
    let mut actual: Vec<_> = output.into_iter().map(|(_, r)| r).collect();
    let mut expected: Vec<_> = input
        .into_iter()
        .map(|mut r| {
            r.reverse();
            r
        })
        .collect();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
}

fn check_satisfaction(case: Case, tables: Vec<Table>, matching: bool, subset: bool) {
    let table = &tables[0];
    let mut keys = case.keys.clone();
    if keys.is_empty() {
        keys.push(0);
    }
    let candidate = if matching {
        Layout::Hash(keys.clone())
    } else {
        case.inputs[0].clone()
    };
    let Some(part) = candidate.partition(&table.schema, case.workers) else {
        return;
    };
    let dist = PhysicalLayout::from_partition(&part, &table.schema);
    let req = match candidate {
        Layout::Single => Partitioning::Single,
        Layout::Broadcast => Partitioning::Broadcast,
        _ => {
            if subset && !keys.contains(&0) {
                keys.push(0);
            }
            Partitioning::Hash(columns(&table.schema, &keys), case.workers)
        }
    };
    if !dist.satisfies(&table.schema, &req, subset) {
        return;
    }
    if req == Partitioning::Single || subset && matches!(req, Partitioning::Hash(..)) {
        if req == Partitioning::Single {
            keys.clear();
        }
        let grouped = Case {
            op: Operator::Final,
            keys: keys.clone(),
            ..case
        };
        let (result, output) = with_workers(grouped.workers, true, |local, layouts| {
            let source = install(local, layouts, &table.schema, &table.rows, &candidate);
            strict_output(local, layouts, operation(&grouped, vec![source], true))
        });
        if grouped.workers > 1 && !keys.is_empty() {
            assert!(matches!(result, PhysicalLayout::Hash { .. }));
        }
        assert!(colocated(&output, &(0..keys.len()).collect::<Vec<_>>()));
        compare_multiset(output, reference(&grouped, std::slice::from_ref(table)));
    } else {
        // An exact hash must match an independently partitioned peer bucket-for-bucket.
        // A broadcast build must contribute each match once on every probe owner.
        let right = Table {
            schema: Schema::new(
                table
                    .schema
                    .fields
                    .iter()
                    .map(|f| {
                        Field::new(format!("peer_{}", f.name), f.data_type.clone(), f.nullable)
                    })
                    .collect(),
            )
            .with_global_ids(),
            rows: table.rows.iter().rev().cloned().collect(),
        };
        let (probe, build) = if req == Partitioning::Broadcast {
            (Layout::RoundRobin, candidate)
        } else {
            (candidate, Layout::Hash(keys.clone()))
        };
        let join = Case {
            op: Operator::Join(JoinType::Inner),
            keys,
            ..case
        };
        let (_, output) = with_workers(join.workers, true, |local, layouts| {
            let sources = vec![
                install(local, layouts, &table.schema, &table.rows, &probe),
                install(local, layouts, &right.schema, &right.rows, &build),
            ];
            strict_output(local, layouts, operation(&join, sources, true))
        });
        let pair = [tables.into_iter().next().unwrap(), right];
        compare_multiset(output, reference(&join, &pair));
    }
}

fn strict_output(
    local: &LocalStages<'_>,
    layouts: &Layouts,
    plan: P,
) -> (PhysicalLayout, Vec<(usize, Row)>) {
    let before = local.state.next_exchange.load(Ordering::Relaxed);
    let result = observed(local, layouts, plan);
    // Observation reserves one ID. Any other ID represents an added exchange.
    assert_eq!(
        local.state.next_exchange.load(Ordering::Relaxed),
        before + 1
    );
    result
}

fn compare_multiset(output: Vec<(usize, Row)>, mut expected: Vec<Row>) {
    let mut actual: Vec<_> = output.into_iter().map(|(_, row)| row).collect();
    actual.sort();
    expected.sort();
    assert_eq!(actual, expected);
}
