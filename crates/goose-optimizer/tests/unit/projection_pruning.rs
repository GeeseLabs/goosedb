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

use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::cte::TEST_REPLAY_FIELDS;
use goose_optimizer::test_utils::projection_pruning::*;

#[test]
fn row_count_projection_is_stable_and_drops_the_scan_payload() {
    let schema = Schema::new(vec![Field::new("payload", DataType::Utf8, true)]);
    let project = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "t",
            schema.clone(),
        ))),
        exprs: vec![col("payload")],
        schema,
    };
    let (pruned, changed) = prune_node(project, &HashSet::new(), false).unwrap();
    assert!(changed);
    let (pruned, changed) = prune_node(pruned, &HashSet::new(), false).unwrap();
    assert!(!changed);
    let LogicalPlan::Project { input, exprs, .. } = &pruned else {
        panic!()
    };
    assert_eq!(*exprs, vec![goose_ir::lit(true)]);
    let LogicalPlan::TableScan(scan) = input.as_ref() else {
        panic!()
    };
    assert_eq!(scan.projection, Some(vec![]));
}

#[test]
fn count_uses_the_same_narrow_slot_across_branches_and_shared_inputs() {
    let schema = Schema::new(vec![
        Field::new("payload", DataType::Utf8, true),
        Field::new("flag", DataType::Boolean, true),
    ])
    .with_global_ids();
    let scan = || LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let reference = || LogicalPlan::CteRef {
        id: 1,
        schema: schema.clone(),
    };
    for body in [
        reference(),
        LogicalPlan::Union {
            inputs: vec![reference(), scan()],
            schema: schema.clone(),
        },
    ] {
        let plan = LogicalPlan::WithCtes {
            ctes: vec![goose_ir::CteDef {
                id: 1,
                materialized: true,
                plan: scan(),
            }],
            body: Box::new(body),
        };
        let (out, changed) = prune_node(plan, &HashSet::new(), false).unwrap();
        assert!(changed);
        assert_eq!(out.schema(), schema.project(&[1]).unwrap());
        assert!(!prune_node(out, &HashSet::new(), false).unwrap().1);
    }
}

#[test]
fn wide_cte_replay_indexes_the_producer_once_only_when_narrowing() {
    const WIDTH: usize = 4096;
    let layout = |prefix: &str| {
        Schema::new(
            (0..WIDTH)
                .map(|i| {
                    Field::new(format!("{prefix}{i}"), DataType::Int64, false)
                        .with_id(goose_ir::ColumnId(i as u32 + 1))
                })
                .collect(),
        )
    };
    let producer = layout("p");
    let consumer = layout("c");
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::TableScan(TableScanSpec::new("t", producer)),
        }],
        body: Box::new(LogicalPlan::Union {
            inputs: ["c", "d"]
                .map(|prefix| LogicalPlan::CteRef {
                    id: 1,
                    schema: layout(prefix),
                })
                .to_vec(),
            schema: consumer.clone(),
        }),
    };
    for width in [WIDTH, WIDTH / 2] {
        let required = consumer
            .fields
            .iter()
            .take(width)
            .map(Field::column_id)
            .collect();
        let mut found = CteUses::default();
        TEST_REPLAY_FIELDS.set(0);
        TEST_PRUNE_FIELD_COMPARISONS.set(0);
        collect_cte_uses(&plan, &required, &mut found).unwrap();
        assert!(TEST_PRUNE_FIELD_COMPARISONS.get() <= 14 * WIDTH);
        if width == WIDTH {
            assert!(!found.slots.contains_key(&1));
            assert_eq!(TEST_REPLAY_FIELDS.get(), 0);
        } else {
            assert_eq!(found.slots[&1].len(), width);
            assert_eq!(TEST_REPLAY_FIELDS.get(), WIDTH + 2 * width);
        }
    }
    // Exercise both walks, including the Projects added above each branch
    // and the narrowing projection needed when the producer cannot prune.
    let required = consumer
        .fields
        .iter()
        .take(WIDTH / 2)
        .map(Field::column_id)
        .collect();
    for values in [false, true] {
        let mut input = plan.clone();
        if values && let LogicalPlan::WithCtes { ctes, .. } = &mut input {
            ctes[0].plan = LogicalPlan::Values {
                schema: layout("p"),
                rows: vec![vec![goose_ir::ScalarValue::Int64(1); WIDTH]],
            };
        }
        TEST_REPLAY_FIELDS.set(0);
        TEST_PRUNE_FIELD_COMPARISONS.set(0);
        let (pruned, changed) = prune_node(input, &required, false).unwrap();
        assert!(changed);
        let LogicalPlan::WithCtes { ctes, body } = &pruned else {
            unreachable!()
        };
        assert_eq!(ctes[0].plan.schema_ref().len(), WIDTH / 2);
        assert_eq!(matches!(ctes[0].plan, LogicalPlan::Project { .. }), values);
        let LogicalPlan::Union { inputs, .. } = &**body else {
            unreachable!()
        };
        assert!(inputs.iter().all(|p| p.schema_ref().len() == WIDTH / 2));
        let work = TEST_REPLAY_FIELDS.get() + TEST_PRUNE_FIELD_COMPARISONS.get();
        // The extra pass over Values builds the producer projection.
        assert_eq!(work, if values { 31 * WIDTH } else { 30 * WIDTH });
    }
}

#[test]
fn swapped_cte_keys_prevent_positional_pruning() {
    let producer = Schema::new(vec![
        Field::new("k", DataType::Int64, true).with_id(ColumnId(1)),
        Field::new("n", DataType::Int64, true).with_id(ColumnId(2)),
    ]);
    let consumer = Schema::new(vec![producer.field(1).clone(), producer.field(0).clone()]);
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::TableScan(TableScanSpec::new("t", producer.clone())),
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: consumer.clone(),
        }),
    };
    let required = HashSet::from([consumer.field(1).column_id()]);
    let (out, changed) = prune_node(plan, &required, false).unwrap();
    assert!(!changed);
    let LogicalPlan::WithCtes { ctes, body } = &out else {
        panic!()
    };
    assert_eq!(ctes[0].plan.schema(), producer);
    assert_eq!(body.schema(), consumer);
    assert!(!prune_node(out, &required, false).unwrap().1);
}

#[test]
fn cte_replay_checks_every_slot_retained_by_a_duplicate_key() {
    let field = |name, id| Field::new(name, DataType::Int64, false).with_id(ColumnId(id));
    let schema = Schema::new(vec![
        field("x", 1).with_qualifier("l"),
        field("x", 1).with_qualifier("r"),
        field("unused", 3),
    ]);
    // The requested x agrees at position zero, but retaining x also
    // retains position one, where the consumer expects y.
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                schema,
                rows: vec![],
            },
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: Schema::new(vec![field("x", 1), field("y", 2), field("unused", 3)]),
        }),
    };
    let required = HashSet::from([ColumnId(1)]);
    TEST_CTE_USE_VISITS.set(0);
    assert_eq!(
        prune_node(plan.clone(), &required, false).unwrap(),
        (plan, false)
    );
    assert_eq!(TEST_CTE_USE_VISITS.get(), 3);
}

#[test]
fn cte_projection_requires_each_retained_reference_to_round_trip() {
    let schema = Schema::new(vec![
        Field::new("x", DataType::Int64, false).with_id(goose_ir::ColumnId(17)),
        Field::new("x", DataType::Int64, false)
            .with_id(goose_ir::ColumnId(18))
            .with_qualifier("r"),
    ]);
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::Values {
                schema: schema.clone(),
                rows: vec![],
            },
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: schema.clone(),
        }),
    };
    TEST_PRUNE_VISITS.set(0);
    let (out, changed) =
        prune_node(plan, &HashSet::from([schema.field(1).column_id()]), false).unwrap();
    assert_eq!(TEST_PRUNE_VISITS.get(), 3);
    assert!(changed);
    let LogicalPlan::WithCtes { ctes, body } = &out else {
        panic!()
    };
    assert_eq!(ctes[0].plan.schema(), body.schema());
    let LogicalPlan::Project { exprs, .. } = &ctes[0].plan else {
        panic!()
    };
    assert_eq!(exprs.len(), 1);
    assert_eq!(
        goose_optimizer::test_utils::bindings::slot(&exprs[0], &schema),
        Some(1)
    );
}

#[test]
fn pruning_only_removes_visible_scan_slots() {
    let schema = Schema::new(vec![
        Field::new("hidden", DataType::Int64, false).with_id(goose_ir::ColumnId(17)),
        Field::new("k", DataType::Int64, false).with_id(goose_ir::ColumnId(18)),
        Field::new("unused", DataType::Int64, false).with_id(goose_ir::ColumnId(19)),
    ]);
    let mut scan = TableScanSpec::new("t", schema.clone());
    scan.projection = Some(vec![2, 1]);
    scan.filters
        .push(col_ref(schema.field(0)).gt(goose_ir::lit(0i64)));
    let required = HashSet::from([schema.field(1).column_id()]);
    TEST_PRUNE_VISITS.set(0);
    let (out, changed) = prune_node(LogicalPlan::TableScan(scan), &required, false).unwrap();
    assert!(changed);
    assert_eq!(TEST_PRUNE_VISITS.get(), 1);
    assert!(matches!(&out, LogicalPlan::TableScan(s) if s.projection.as_deref() == Some(&[1])));
    assert!(!prune_node(out, &required, false).unwrap().1);
}

#[test]
fn deep_union_cte_is_visited_once_per_pruning_walk() {
    const DEPTH: usize = 4096;
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false).with_id(ColumnId(1)),
    ]);
    let leaf = LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone()));
    let mut producer = leaf.clone();
    for _ in 0..DEPTH {
        producer = LogicalPlan::Union {
            inputs: vec![producer, leaf.clone()],
            schema: schema.clone(),
        };
    }
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: producer,
        }],
        body: Box::new(LogicalPlan::CteRef { id: 1, schema }),
    };
    TEST_CTE_USE_VISITS.set(0);
    TEST_PRUNE_VISITS.set(0);
    let (_, changed) = ProjectionPruning::new().optimize(plan).unwrap();
    assert!(!changed);
    // Memo feature flags let collect_cte_uses skip the CTE-free producer in O(1)
    // (visiting only WithCtes and CteRef), and PlanMemo hash-consing caches the
    // repeated leaf scan so pruning visits only unique nodes (WithCtes, CteRef,
    // DEPTH unions, and 1 leaf).
    assert_eq!(TEST_CTE_USE_VISITS.get(), 2);
    assert_eq!(TEST_PRUNE_VISITS.get(), DEPTH + 3);
}

#[test]
fn right_join_requires_a_unique_infallible_left_key() {
    let left = Schema::new(vec![
        Field::new("l", DataType::Int64, false).with_id(ColumnId(1)),
    ]);
    let right = Schema::new(vec![
        Field::new("r", DataType::Int64, false).with_id(ColumnId(2)),
    ]);
    for rows in [1, 2] {
        let plan = LogicalPlan::Join {
            left: Box::new(LogicalPlan::Values {
                schema: left.clone(),
                rows: vec![vec![goose_ir::ScalarValue::Int64(1)]; rows],
            }),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "t",
                right.clone(),
            ))),
            kind: goose_ir::JoinKind::Regular(JoinType::Right),
            condition: Some(col_ref(left.field(0)).eq(col_ref(right.field(0)))),
            schema: left.merge(&right),
        };
        let (plan, _) =
            prune_node(plan, &HashSet::from([right.field(0).column_id()]), false).unwrap();
        assert_eq!(matches!(plan, LogicalPlan::TableScan(_)), rows == 1);
    }
}

#[test]
fn join_elimination_prunes_a_shared_reference_once() {
    let int = |name, id| Field::new(name, DataType::Int64, false).with_id(ColumnId(id));
    let shared = Schema::new(vec![int("a", 1), int("b", 2), int("c", 3)]);
    let lookup = Schema::new(vec![int("r", 4)]);
    let join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: shared.clone(),
        }),
        right: Box::new(LogicalPlan::Values {
            schema: lookup.clone(),
            rows: vec![vec![goose_ir::ScalarValue::Int64(1)]],
        }),
        kind: goose_ir::JoinKind::Regular(JoinType::Left),
        condition: Some(col_ref(shared.field(0)).eq(col_ref(lookup.field(0)))),
        schema: shared.merge(&lookup),
    };
    let plan = LogicalPlan::WithCtes {
        ctes: vec![goose_ir::CteDef {
            id: 1,
            materialized: true,
            plan: LogicalPlan::TableScan(TableScanSpec::new("t", shared.clone())),
        }],
        body: Box::new(join),
    };
    // Eliminating the join walks the preserved side again, which already reads [a, c].
    let required = HashSet::from([shared.field(2).column_id()]);
    let (pruned, changed) = prune_node(plan, &required, false).unwrap();
    assert!(changed);
    let LogicalPlan::WithCtes { body, .. } = &pruned else {
        panic!()
    };
    let LogicalPlan::CteRef { schema, .. } = body.as_ref() else {
        panic!("{body}")
    };
    assert_eq!(*schema, shared.project(&[0, 2]).unwrap());
}
