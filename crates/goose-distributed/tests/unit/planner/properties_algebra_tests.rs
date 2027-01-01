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

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::config::ExecutionMode;
use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::cast;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;
use proptest::prelude::*;

use super::*;
use crate::distributed::Coordinator;
use crate::layout_gen::Layout;
use crate::layout_gen::arb_case;
use crate::layout_gen::columns;
use crate::layout_gen::config;
use crate::planner::PhysicalPlanner;

#[test]
fn layout_property_moving_per_worker_distinct_rows_can_reintroduce_duplicates() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]).with_global_ids();
    let scan = P::Scan {
        spec: TableScanSpec::new("input", schema.clone()),
    };
    let scatter = Partitioning::RoundRobin(3);
    let mut goal = OutputLayout::partition(scatter.clone(), 3, false);
    goal.distinct = true;
    for partial in [false, true] {
        let local = P::Distinct {
            input: Box::new(scan.clone()),
            partial,
        };
        let moved = exchange(local, scatter.clone());
        assert!(!rows_already_distinct(&moved, 3, false));
        let first = goal.enforce(moved);
        assert!(rows_already_distinct(&first, 3, false));
        assert_eq!(
            goal.enforce(first.clone()).display_tree(),
            first.display_tree()
        );
    }
    let global = OutputLayout::distinct(&schema, 3).enforce(scan);
    let replicas = exchange(global, Partitioning::Broadcast);
    assert!(!rows_already_distinct(&replicas, 3, false));
    assert!(rows_already_distinct(&replicas, 3, true));
    assert!(!rows_already_distinct(
        &exchange(replicas, scatter),
        3,
        false
    ));
}

proptest! {
    #![proptest_config(config())]

    #[test]
    fn layout_property_enforcing_partition_and_order_twice_is_idempotent(
        case in arb_case(), subset in any::<bool>(), order in any::<bool>(), distinct in any::<bool>(), request in 0..4usize
    ) {
        let input = P::Scan { spec: TableScanSpec::new("input", case.schema.clone()) };
        let input = match case.inputs[0].partition(&case.schema,case.workers) {
            Some(part) => exchange(input, part),
            None => input,
        };
        let keys = columns(&case.schema,&case.keys);
        let part = match request {
            0 => Partitioning::Single,
            1 => Partitioning::RoundRobin(case.workers),
            2 => Partitioning::Broadcast,
            _ if keys.is_empty() => Partitioning::Single,
            _ => Partitioning::Hash(keys,case.workers),
        };
        let mut demand = OutputLayout::partition(part,case.workers,subset);
        demand.distinct = distinct;
        if order {
            demand.order = vec![SortExpr::new(goose_ir::col_ref(case.schema.field(0)), true, false)];
        }
        let once = demand.enforce(input);
        let twice = demand.enforce(once.clone());
        prop_assert_eq!(once.display_tree(),twice.display_tree());
    }

    #[test]
    fn layout_property_hash_subset_is_stronger_for_colocation_only(case in arb_case()) {
        let schema = &case.schema;
        let mut required = case.keys.clone();
        if required.is_empty() { required.push(0); }
        let width = required.len();
        let part = Partitioning::Hash(columns(schema,&required),case.workers);
        for keep in 1..=width {
            let stronger = PhysicalLayout::from_partition(
                &Partitioning::Hash(columns(schema,&required[width-keep..]),case.workers),schema);
            prop_assert!(stronger.colocates(schema,&part,true));
            prop_assert_eq!(stronger.satisfies(schema,&part,false),keep==width);
        }
        let unknown = PhysicalLayout::Any;
        prop_assert!(!unknown.satisfies(schema,&part,true));
        let single = PhysicalLayout::Single;
        prop_assert!(single.colocates(schema,&part,true));
        prop_assert_eq!(single.satisfies(schema,&part,false),case.workers==1);
        prop_assert!(!PhysicalLayout::Broadcast.colocates(schema,&part,true));
    }

    #[test]
    fn layout_property_project_alias_and_partial_keep_only_visible_hash_keys(case in arb_case()) {
        let schema = case.schema;
        let keys = if case.keys.is_empty() {vec![0]} else {case.keys};
        let layout = Layout::Hash(keys.clone());
        let part = layout.partition(&schema,case.workers).unwrap();
        let base = exchange(P::Values{schema:schema.clone(),rows:vec![]},part.clone());
        let filtered = P::Filter{input:Box::new(base),predicate:goose_ir::lit(true)};
        prop_assert!(delivered_distribution(&filtered).satisfies(&schema,&part,false));
        let projected_schema = Schema::new(schema.fields.iter().rev().enumerate()
            .map(|(i,f)|Field::new(format!("p{i}"),f.data_type.clone(),f.nullable).with_id(goose_ir::next_column_id())).collect());
        let project = P::Project{exprs:schema.fields.iter().rev()
            .map(goose_ir::col_ref).collect(),input:Box::new(filtered),schema:projected_schema.clone()};
        let indices:Vec<_>=keys.iter().map(|k|schema.len()-1-k).collect();
        let exprs = columns(&projected_schema,&indices);
        prop_assert!(delivered_distribution(&project).satisfies(&projected_schema,
            &Partitioning::Hash(exprs.clone(),case.workers),false));
        // A streaming Partial may flush a group more than once, but each group
        // still stays on the same worker if its grouping retains every hash key.
        for count in 0..=exprs.len() {
            let out=Schema::new(indices[..count].iter().map(|&i|projected_schema.field(i).clone()).collect());
            let partial=P::HashAgg{grouping_plan:Default::default(),input:Box::new(project.clone()),mode:HashAggMode::Partial,
                default_key_positions:vec![],default_groups:vec![],group_exprs:exprs[..count].to_vec(),
                aggr_exprs:vec![],schema:out.clone()};
            let actual=delivered_distribution(&partial);
            if count==exprs.len() {
                prop_assert!(actual.satisfies(&out,&Partitioning::Hash(exprs.clone(),case.workers),false));
            } else {
                prop_assert_eq!(actual,PhysicalLayout::Any);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Phase 0 · L3: Random 2-8 table Join / Filter / Project / Aggregate Proptest
// verifying zero single-worker exchanges, Layouts::check(reject=true), and
// exact 1-worker vs 4-worker multiset parity (including NULL, skew, empty,
// and Int64 = Float64 coercion keys).
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
enum TableDataKind {
    Empty,
    AllNullKeys,
    HighSkew,
    Mixed,
}

#[derive(Clone, Debug)]
struct TableSpec {
    float_key: bool,
    kind: TableDataKind,
    rows: Vec<(Option<i64>, Option<i64>, Option<i64>)>,
}

#[derive(Clone, Copy, Debug)]
struct JoinStep {
    left_pick: usize,
    right_pick: usize,
    join_type: JoinType,
    left_key_idx: usize,
    right_key_idx: usize,
    wrap_filter: u8,
    wrap_project: bool,
}

#[derive(Clone, Debug)]
struct MultiTableQueryCase {
    tables: Vec<TableSpec>,
    steps: Vec<JoinStep>,
    root_agg: u8, // 0 = none, 1 = global count/sum, 2 = 1-key group, 3 = 2-key group
    broadcast_threshold: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum CanonicalScalar {
    Null,
    Bool(bool),
    Int(i128),
    Float(u64),
    Other(String),
}

fn canonicalize_scalar(v: ScalarValue) -> CanonicalScalar {
    match v {
        ScalarValue::Null(_) => CanonicalScalar::Null,
        ScalarValue::Boolean(b) => CanonicalScalar::Bool(b),
        ScalarValue::Int8(n) => CanonicalScalar::Int(i128::from(n)),
        ScalarValue::Int16(n) => CanonicalScalar::Int(i128::from(n)),
        ScalarValue::Int32(n) => CanonicalScalar::Int(i128::from(n)),
        ScalarValue::Int64(n) => CanonicalScalar::Int(i128::from(n)),
        ScalarValue::UInt64(n) => CanonicalScalar::Int(i128::from(n)),
        ScalarValue::Float64(f) => {
            if f.is_nan() {
                CanonicalScalar::Float(f64::NAN.to_bits())
            } else if f == 0.0 {
                CanonicalScalar::Float(0.0f64.to_bits())
            } else {
                CanonicalScalar::Float(f.to_bits())
            }
        }
        ScalarValue::Float32(f) => canonicalize_scalar(ScalarValue::Float64(f64::from(f))),
        other => CanonicalScalar::Other(format!("{other:?}")),
    }
}

fn extract_sorted_rows(batches: &[RowVector]) -> Vec<Vec<CanonicalScalar>> {
    let mut out = Vec::new();
    for batch in batches {
        for row_idx in batch.active_indices() {
            let row = batch
                .columns
                .iter()
                .map(|c| canonicalize_scalar(c.get_scalar(row_idx)))
                .collect();
            out.push(row);
        }
    }
    out.sort();
    out
}

fn count_exchanges(plan: &P) -> usize {
    let mut n = 0;
    plan.visit(&mut |node| {
        if matches!(node, P::Exchange { .. }) {
            n += 1;
        }
    });
    n
}

fn build_memory_table(idx: usize, spec: &TableSpec) -> (String, Schema, Arc<dyn TableSource>) {
    let name = format!("t{idx}");
    let key_ty = if spec.float_key {
        DataType::Float64
    } else {
        DataType::Int64
    };
    let schema = Schema::new(vec![
        Field::new(format!("t{idx}_k"), key_ty.clone(), true),
        Field::new(format!("t{idx}_g"), DataType::Int64, true),
        Field::new(format!("t{idx}_v"), DataType::Int64, true),
    ]);

    let tuples: Vec<(Option<i64>, Option<i64>, Option<i64>)> = match spec.kind {
        TableDataKind::Empty => Vec::new(),
        TableDataKind::AllNullKeys => spec
            .rows
            .iter()
            .take(5)
            .map(|&(_, g, v)| (None, g, v))
            .collect(),
        TableDataKind::HighSkew => {
            let mut rows = Vec::with_capacity(8);
            for i in 0..5 {
                rows.push((Some(1), Some(i % 2), Some(i + 1)));
            }
            rows.push((None, Some(0), Some(10)));
            rows.push((Some(2), None, Some(20)));
            rows
        }
        TableDataKind::Mixed => spec.rows.clone(),
    };

    // Split rows into multiple small batches so multi-worker scans distribute shards across
    // workers.
    let mut batches = Vec::new();
    for chunk in tuples.chunks(2) {
        let mut k_vals = Vec::with_capacity(chunk.len());
        let mut g_vals = Vec::with_capacity(chunk.len());
        let mut v_vals = Vec::with_capacity(chunk.len());
        for &(k, g, v) in chunk {
            let kv = match (spec.float_key, k) {
                (true, Some(n)) => {
                    // Preserve exact integers plus occasional fractional 1.5 to exercise
                    // Int64=Float64.
                    let fv = if n == 3 { 1.5 } else { n as f64 };
                    ScalarValue::Float64(fv)
                }
                (true, None) => ScalarValue::Null(DataType::Float64),
                (false, Some(n)) => ScalarValue::Int64(n),
                (false, None) => ScalarValue::Null(DataType::Int64),
            };
            k_vals.push(kv);
            g_vals.push(g.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            v_vals.push(v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
        }
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::from_scalars(&key_ty, &k_vals).unwrap(),
                Vector::from_scalars(&DataType::Int64, &g_vals).unwrap(),
                Vector::from_scalars(&DataType::Int64, &v_vals).unwrap(),
            ],
        )
        .unwrap();
        batches.push(batch);
    }

    let source: Arc<dyn TableSource> =
        Arc::new(MemoryTableSource::new(&name, schema.clone(), batches));
    (name, schema, source)
}

fn build_multi_table_case(
    case: &MultiTableQueryCase,
) -> (LogicalPlan, HashMap<String, Arc<dyn TableSource>>) {
    let mut catalog = HashMap::new();
    let mut forest: Vec<LogicalPlan> = Vec::with_capacity(case.tables.len());
    for (i, spec) in case.tables.iter().enumerate() {
        let (name, schema, src) = build_memory_table(i, spec);
        catalog.insert(name.clone(), src);
        forest.push(LogicalPlan::TableScan(TableScanSpec::new(name, schema)));
    }

    let mut alias_seq = 0usize;
    for step in &case.steps {
        if forest.len() < 2 {
            break;
        }
        let li = step.left_pick % forest.len();
        let left = forest.remove(li);
        let ri = step.right_pick % forest.len();
        let right = forest.remove(ri);

        let ls = left.schema();
        let rs = right.schema();
        let lf = ls.field(step.left_key_idx % ls.len());
        let rf = rs.field(step.right_key_idx % rs.len());

        let (left_on, right_on) = if lf.data_type == rf.data_type {
            (col(&lf.name), col(&rf.name))
        } else {
            // Exercise cross-type Int64 = Float64 join coercion.
            (
                cast(col(&lf.name), DataType::Float64),
                cast(col(&rf.name), DataType::Float64),
            )
        };

        let out_schema = match step.join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => ls.clone(),
            _ => ls.merge(&rs),
        };
        let mut combined = LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(step.join_type),
            condition: Some(left_on.eq(right_on)),
            schema: out_schema,
        };

        if step.wrap_filter == 1 {
            let s = combined.schema();
            if let Some(f) = s.fields.iter().find(|f| f.data_type == DataType::Int64) {
                let pred = Expr::BinaryExpr {
                    left: Box::new(Expr::BinaryExpr {
                        left: Box::new(col(&f.name)),
                        op: BinaryOp::GtEq,
                        right: Box::new(lit(0i64)),
                        data_type: DataType::Boolean,
                    }),
                    op: BinaryOp::Or,
                    right: Box::new(Expr::IsNull(Box::new(col(&f.name)))),
                    data_type: DataType::Boolean,
                };
                combined = LogicalPlan::Filter {
                    input: Box::new(combined),
                    predicate: pred,
                };
            }
        } else if step.wrap_filter == 2 {
            let s = combined.schema();
            let f = s.field(0);
            combined = LogicalPlan::Filter {
                input: Box::new(combined),
                predicate: Expr::IsNotNull(Box::new(col(&f.name))),
            };
        }

        if step.wrap_project {
            let s = combined.schema();
            // Keep at most 4 columns (preserving at least one key + payload) and alias them.
            let keep = s.len().min(4);
            let mut exprs = Vec::with_capacity(keep);
            let mut fields = Vec::with_capacity(keep);
            for i in 0..keep {
                let f = s.field(i);
                alias_seq += 1;
                let new_name = format!("p{alias_seq}");
                exprs.push(col(&f.name));
                fields.push(Field::new(new_name, f.data_type.clone(), true));
            }
            combined = LogicalPlan::Project {
                input: Box::new(combined),
                exprs,
                schema: Schema::new(fields),
            };
        }

        forest.push(combined);
    }

    let mut root = forest.pop().unwrap();
    let root_schema = root.schema();
    if case.root_agg > 0 {
        let count_expr = Expr::Aggregate {
            func: AggFunc::Count,
            args: vec![],
            order_by: vec![],
            distinct: false,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
            limit: None,
        };
        let sum_target = root_schema
            .fields
            .iter()
            .find(|f| f.data_type == DataType::Int64)
            .map(|f| f.name.clone());
        let mut aggr_exprs = vec![count_expr];
        let mut aggr_fields = vec![Field::new("cnt", DataType::Int64, false)];
        if let Some(col_name) = sum_target {
            aggr_exprs.push(Expr::Aggregate {
                func: AggFunc::Sum,
                args: vec![col(&col_name)],
                order_by: vec![],
                distinct: false,
                filter: None,
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            });
            aggr_fields.push(Field::new("sum_v", DataType::Int64, true));
        }

        let group_count = match case.root_agg {
            1 => 0,
            2 => 1.min(root_schema.len()),
            _ => 2.min(root_schema.len()),
        };
        let mut group_exprs = Vec::with_capacity(group_count);
        let mut out_fields = Vec::with_capacity(group_count + aggr_fields.len());
        for i in 0..group_count {
            let f = root_schema.field(i);
            group_exprs.push(col(&f.name));
            out_fields.push(f.clone());
        }
        out_fields.extend(aggr_fields);

        root = LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: Vec::new(),
            input: Box::new(root),
            group_exprs,
            aggr_exprs,
            schema: Schema::new(out_fields),
        };
    }

    (goose_ir::test_support::bind_test_plan(root), catalog)
}

fn verify_1w_vs_4w_parity(
    logical: &LogicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    broadcast_threshold: u64,
) -> Result<(), TestCaseError> {
    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let plan_1w = PhysicalPlanner::new(&cfg_1w, catalog)
        .plan_for_workers(logical, 1)
        .map_err(|e| TestCaseError::fail(format!("1w plan failed: {e}")))?;
    prop_assert_eq!(
        count_exchanges(&plan_1w),
        0,
        "workers=1 must never emit Exchange:\n{}",
        plan_1w.display_tree()
    );
    let (batches_1w, _) = Coordinator::execute(&plan_1w, &cfg_1w, catalog)
        .map_err(|e| TestCaseError::fail(format!("1w execute failed: {e}")))?;

    let mut cfg_4w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = broadcast_threshold;
    let plan_4w = PhysicalPlanner::new(&cfg_4w, catalog)
        .plan_for_workers(logical, 4)
        .map_err(|e| TestCaseError::fail(format!("4w plan failed: {e}")))?;
    // Coordinator::execute runs LocalStages with Layouts::new(..., reject=true) in tests,
    // so any missing exchange or LayoutRepair fails here immediately.
    let (batches_4w, _) = Coordinator::execute(&plan_4w, &cfg_4w, catalog).map_err(|e| {
        TestCaseError::fail(format!(
            "4w execute / Layouts::check failed: {e}\nplan:\n{}",
            plan_4w.display_tree()
        ))
    })?;

    let rows_1w = extract_sorted_rows(&batches_1w);
    let rows_4w = extract_sorted_rows(&batches_4w);
    prop_assert_eq!(
        rows_4w,
        rows_1w,
        "1w vs 4w multiset mismatch (broadcast_threshold={})\n1w plan:\n{}\n4w plan:\n{}",
        broadcast_threshold,
        plan_1w.display_tree(),
        plan_4w.display_tree()
    );
    Ok(())
}

fn arb_table_spec() -> impl Strategy<Value = TableSpec> {
    let kind = prop_oneof![
        1 => Just(TableDataKind::Empty),
        1 => Just(TableDataKind::AllNullKeys),
        2 => Just(TableDataKind::HighSkew),
        6 => Just(TableDataKind::Mixed),
    ];
    let key_val = prop_oneof![1 => Just(None), 4 => (-1i64..=3i64).prop_map(Some)];
    let payload_val = prop_oneof![1 => Just(None), 4 => (-2i64..=4i64).prop_map(Some)];
    (
        any::<bool>(),
        kind,
        prop::collection::vec((key_val, payload_val.clone(), payload_val), 1..=5),
    )
        .prop_map(|(float_key, kind, rows)| TableSpec {
            float_key,
            kind,
            rows,
        })
}

fn arb_join_step() -> impl Strategy<Value = JoinStep> {
    let join_type = prop::sample::select(vec![
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ]);
    (
        0usize..16,
        0usize..16,
        join_type,
        0usize..8,
        0usize..8,
        0u8..=2,
        any::<bool>(),
    )
        .prop_map(
            |(
                left_pick,
                right_pick,
                join_type,
                left_key_idx,
                right_key_idx,
                wrap_filter,
                wrap_project,
            )| {
                JoinStep {
                    left_pick,
                    right_pick,
                    join_type,
                    left_key_idx,
                    right_key_idx,
                    wrap_filter,
                    wrap_project,
                }
            },
        )
}

fn arb_multi_table_query_case() -> impl Strategy<Value = MultiTableQueryCase> {
    (2usize..=8).prop_flat_map(|n_tables| {
        (
            prop::collection::vec(arb_table_spec(), n_tables),
            prop::collection::vec(arb_join_step(), n_tables - 1),
            0u8..=3,
            prop::sample::select(vec![0u64, 128, 1024 * 1024]),
        )
            .prop_map(|(tables, steps, root_agg, broadcast_threshold)| {
                MultiTableQueryCase {
                    tables,
                    steps,
                    root_agg,
                    broadcast_threshold,
                }
            })
    })
}

fn multi_table_proptest_config() -> proptest::test_runner::Config {
    let mut cfg = config();
    cfg.cases = 64;
    cfg
}

proptest! {
    #![proptest_config(multi_table_proptest_config())]

    #[test]
    fn layout_property_random_multi_table_query_tree_preserves_layouts_and_parity(
        case in arb_multi_table_query_case()
    ) {
        let (logical, catalog) = build_multi_table_case(&case);
        verify_1w_vs_4w_parity(&logical, &catalog, case.broadcast_threshold)?;
    }
}

#[test]
fn layout_property_edge_cases_null_skew_empty_and_int64_float64_coercion_parity() {
    let join_types = [
        JoinType::Inner,
        JoinType::Left,
        JoinType::Right,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ];

    // 1. Int64 = Float64 coercion across all 6 join types (forced repartition + broadcast).
    for join_type in join_types {
        for broadcast_threshold in [0u64, 1024 * 1024] {
            let case = MultiTableQueryCase {
                tables: vec![
                    TableSpec {
                        float_key: false,
                        kind: TableDataKind::Mixed,
                        rows: vec![
                            (Some(-1), Some(0), Some(10)),
                            (Some(0), Some(1), Some(20)),
                            (Some(1), Some(1), Some(30)),
                            (Some(1), Some(2), Some(40)),
                            (None, Some(0), Some(50)),
                        ],
                    },
                    TableSpec {
                        float_key: true,
                        kind: TableDataKind::Mixed,
                        rows: vec![
                            (Some(-1), Some(0), Some(1)),
                            (Some(0), Some(1), Some(2)),
                            (Some(1), Some(1), Some(3)),
                            (Some(3), Some(2), Some(4)), /* becomes 1.5 (must NOT match Int64(1)
                                                          * or Int64(3)) */
                            (None, Some(0), Some(5)),
                        ],
                    },
                ],
                steps: vec![JoinStep {
                    left_pick: 0,
                    right_pick: 0,
                    join_type,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 0,
                    wrap_project: false,
                }],
                root_agg: 0,
                broadcast_threshold,
            };
            let (logical, catalog) = build_multi_table_case(&case);
            verify_1w_vs_4w_parity(&logical, &catalog, broadcast_threshold).unwrap();
        }
    }

    // 2. All-NULL keys and empty tables across all 6 join types + global & grouped aggregation.
    for (left_kind, right_kind) in [
        (TableDataKind::AllNullKeys, TableDataKind::AllNullKeys),
        (TableDataKind::Empty, TableDataKind::Mixed),
        (TableDataKind::Mixed, TableDataKind::Empty),
        (TableDataKind::Empty, TableDataKind::Empty),
    ] {
        for join_type in join_types {
            for root_agg in [0u8, 1, 2] {
                let case = MultiTableQueryCase {
                    tables: vec![
                        TableSpec {
                            float_key: false,
                            kind: left_kind,
                            rows: vec![(Some(1), Some(0), Some(5)), (None, Some(1), Some(7))],
                        },
                        TableSpec {
                            float_key: false,
                            kind: right_kind,
                            rows: vec![(Some(1), Some(0), Some(9)), (None, Some(1), Some(11))],
                        },
                    ],
                    steps: vec![JoinStep {
                        left_pick: 0,
                        right_pick: 0,
                        join_type,
                        left_key_idx: 0,
                        right_key_idx: 0,
                        wrap_filter: 0,
                        wrap_project: false,
                    }],
                    root_agg,
                    broadcast_threshold: 0,
                };
                let (logical, catalog) = build_multi_table_case(&case);
                verify_1w_vs_4w_parity(&logical, &catalog, 0).unwrap();
            }
        }
    }

    // 3. 6-table high-skew mixed join + filter + project + 2-key aggregate tree.
    let skew_rows: Vec<_> = (0..60)
        .map(|i| {
            let k = if i < 45 {
                Some(1)
            } else if i < 55 {
                None
            } else {
                Some(i % 4)
            };
            (k, Some(i % 3), Some(i))
        })
        .collect();
    for broadcast_threshold in [0u64, 1024 * 1024] {
        let case = MultiTableQueryCase {
            tables: vec![
                TableSpec {
                    float_key: false,
                    kind: TableDataKind::Mixed,
                    rows: skew_rows.clone(),
                },
                TableSpec {
                    float_key: true,
                    kind: TableDataKind::HighSkew,
                    rows: vec![],
                },
                TableSpec {
                    float_key: false,
                    kind: TableDataKind::HighSkew,
                    rows: vec![],
                },
                TableSpec {
                    float_key: false,
                    kind: TableDataKind::AllNullKeys,
                    rows: vec![(None, Some(1), Some(2)), (None, Some(2), Some(3))],
                },
                TableSpec {
                    float_key: false,
                    kind: TableDataKind::Mixed,
                    rows: vec![(Some(1), Some(0), Some(100)), (Some(2), Some(1), Some(200))],
                },
                TableSpec {
                    float_key: false,
                    kind: TableDataKind::Mixed,
                    rows: vec![(Some(2), Some(0), Some(9)), (None, Some(1), Some(8))],
                },
            ],
            steps: vec![
                JoinStep {
                    left_pick: 0,
                    right_pick: 0,
                    join_type: JoinType::Left,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 1,
                    wrap_project: true,
                },
                JoinStep {
                    left_pick: 0,
                    right_pick: 0,
                    join_type: JoinType::Inner,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 0,
                    wrap_project: false,
                },
                JoinStep {
                    left_pick: 1,
                    right_pick: 0,
                    join_type: JoinType::Right,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 0,
                    wrap_project: true,
                },
                JoinStep {
                    left_pick: 1,
                    right_pick: 0,
                    join_type: JoinType::LeftSemi,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 0,
                    wrap_project: false,
                },
                JoinStep {
                    left_pick: 1,
                    right_pick: 0,
                    join_type: JoinType::LeftAnti,
                    left_key_idx: 0,
                    right_key_idx: 0,
                    wrap_filter: 0,
                    wrap_project: false,
                },
            ],
            root_agg: 3,
            broadcast_threshold,
        };
        let (logical, catalog) = build_multi_table_case(&case);
        verify_1w_vs_4w_parity(&logical, &catalog, broadcast_threshold).unwrap();
    }
}

struct CatalogStats<'a>(&'a HashMap<String, Arc<dyn TableSource>>);

impl goose_ir::StatisticsProvider for CatalogStats<'_> {
    fn table_stats(&self, table_name: &str) -> Option<goose_ir::TableStatistics> {
        let src = self.0.get(table_name)?;
        Some(goose_ir::TableStatistics {
            num_rows: src.estimated_row_count(),
            total_byte_size: src.estimated_size_bytes(),
        })
    }
}

fn count_exchanges_by_kind(plan: &P) -> (usize, usize) {
    let mut broadcast = 0;
    let mut hash = 0;
    plan.visit(&mut |node| {
        if let P::Exchange { partitioning, .. } = node {
            match partitioning {
                Partitioning::Broadcast => broadcast += 1,
                Partitioning::Hash(..) => hash += 1,
                _ => {}
            }
        }
    });
    (broadcast, hash)
}

#[test]
fn layout_property_logical_join_reorder_and_physical_planner_consistency() {
    // 4-table, 6-table, and 8-table star/snowflake plans run through distributed logical
    // Optimizer::for_worker_pool -> PhysicalPlanner -> Layouts::check(reject=true) -> 4w execution,
    // verifying exact parity against un-reordered 1w execution and consistent broadcast/repartition
    // exchange selection under both threshold = 0 (forced repartition) and threshold = 1 MiB.
    for n_tables in [4usize, 6, 8] {
        let fact_rows: Vec<_> = (0..40)
            .map(|i| {
                let k = if i % 9 == 0 { None } else { Some(i % 5) };
                (k, Some(i % 3), Some(i))
            })
            .collect();
        let mut tables = vec![TableSpec {
            float_key: false,
            kind: TableDataKind::Mixed,
            rows: fact_rows,
        }];
        for t in 1..n_tables {
            let rows: Vec<_> = (0..6)
                .map(|i| {
                    let k = if i == 5 {
                        None
                    } else {
                        Some((i + t as i64) % 5)
                    };
                    (k, Some(i % 2), Some(i * 10 + t as i64))
                })
                .collect();
            tables.push(TableSpec {
                float_key: false,
                kind: TableDataKind::Mixed,
                rows,
            });
        }
        // Build a left-deep inner-join star where all dims join fact's key t0_k (column 0).
        let steps: Vec<_> = (1..n_tables)
            .map(|_| JoinStep {
                left_pick: 0,
                right_pick: 0,
                join_type: JoinType::Inner,
                left_key_idx: 0,
                right_key_idx: 0,
                wrap_filter: 0,
                wrap_project: false,
            })
            .collect();
        let case = MultiTableQueryCase {
            tables,
            steps,
            root_agg: 2,
            broadcast_threshold: 0,
        };
        let (logical, catalog) = build_multi_table_case(&case);
        let stats = CatalogStats(&catalog);

        let cfg_1w = ExecutionConfig::default()
            .with_num_drivers(1)
            .with_execution_mode(ExecutionMode::Local);
        let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
            .plan_for_workers(&logical, 1)
            .unwrap();
        assert_eq!(count_exchanges(&plan_1w), 0);
        let (batches_1w, _) = Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap();
        let expected = extract_sorted_rows(&batches_1w);

        for threshold in [0u64, 1024 * 1024] {
            let opt = goose_optimizer::Optimizer::for_worker_pool(4, threshold);
            let optimized = opt
                .optimize_with_stats(logical.clone(), Some(&stats))
                .unwrap();

            let mut cfg_4w = ExecutionConfig::default()
                .with_num_drivers(1)
                .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
            cfg_4w.broadcast_threshold_bytes = threshold;
            let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
                .plan_for_workers(&optimized, 4)
                .unwrap();
            let (bcast, _hash) = count_exchanges_by_kind(&plan_4w);
            if threshold == 0 {
                assert_eq!(
                    bcast,
                    0,
                    "n_tables={n_tables} threshold=0 must not emit Broadcast:\n{}",
                    plan_4w.display_tree()
                );
            } else {
                assert!(
                    bcast > 0,
                    "n_tables={n_tables} small dims under 1 MiB threshold should use Broadcast:\n{}",
                    plan_4w.display_tree()
                );
            }
            let (batches_4w, _) = Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap();
            let actual = extract_sorted_rows(&batches_4w);
            assert_eq!(
                actual, expected,
                "logical JoinReorder + 4w physical execution mismatch (n_tables={n_tables}, threshold={threshold})"
            );
        }
    }
}

#[test]
fn composite_key_logical_reorder_matches_physical_colocation_and_parity() {
    let make_table =
        |name: &str, prefix: &str, shift: i64| -> (String, Arc<dyn TableSource>, LogicalPlan) {
            let schema = Schema::new(vec![
                Field::new(format!("{prefix}_k1"), DataType::Int64, true),
                Field::new(format!("{prefix}_k2"), DataType::Int64, true),
                Field::new(format!("{prefix}_v"), DataType::Int64, true),
            ]);
            let mut batches = Vec::new();
            for chunk in (0..48i64).collect::<Vec<_>>().chunks(8) {
                let mut k1 = Vec::with_capacity(chunk.len());
                let mut k2 = Vec::with_capacity(chunk.len());
                let mut v = Vec::with_capacity(chunk.len());
                for &i in chunk {
                    k1.push(if i % 11 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i + shift) % 6)
                    });
                    k2.push(if i % 13 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i * 3 + shift) % 4)
                    });
                    v.push(ScalarValue::Int64(i * 10 + shift));
                }
                let batch = RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &k2).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                    ],
                )
                .unwrap();
                batches.push(batch);
            }
            let src: Arc<dyn TableSource> =
                Arc::new(MemoryTableSource::new(name, schema.clone(), batches));
            let scan = LogicalPlan::TableScan(TableScanSpec::new(name, schema));
            (name.to_owned(), src, scan)
        };

    let (n_f, s_f, fact) = make_table("fact", "f", 0);
    let (n_d1, s_d1, d1) = make_table("d1", "d1", 1);
    let (n_d2, s_d2, d2) = make_table("d2", "d2", 2);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(n_f, s_f);
    catalog.insert(n_d1, s_d1);
    catalog.insert(n_d2, s_d2);
    let stats = CatalogStats(&catalog);

    let inner = |left: LogicalPlan, right: LogicalPlan, on: Vec<(Expr, Expr)>| -> LogicalPlan {
        let schema = left.schema().merge(&right.schema());
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: goose_ir::join_condition(on, None),
            schema,
        }
    };

    // Case A: 3-way composite join (fact ⋈ d1) ⋈ d2 on (k1, k2).
    let comp_first = inner(
        fact.clone(),
        d1.clone(),
        vec![(col("f_k1"), col("d1_k1")), (col("f_k2"), col("d1_k2"))],
    );
    let three_way_comp = inner(
        comp_first.clone(),
        d2.clone(),
        vec![(col("d1_k1"), col("d2_k1")), (col("d1_k2"), col("d2_k2"))],
    );

    // Case B: composite join (fact ⋈ d1) followed by single-key join on d1_k1 = d2_k1.
    // Un-reordered, this requires 4 Hash exchanges because Hash([k1, k2]) does not align
    // with single-key d1_k1 = d2_k1. Reordering to fact ⋈ (d1 ⋈ d2) reuses Hash([d1_k1])
    // by subset alignment on the composite join, dropping Hash exchanges from 4 to 3.
    let subset_comp = goose_ir::test_support::bind_test_plan(inner(
        comp_first,
        d2,
        vec![(col("d1_k1"), col("d2_k1"))],
    ));
    let three_way_comp = goose_ir::test_support::bind_test_plan(three_way_comp);

    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let mut cfg_4w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = 0;

    // Confirm un-reordered Case B indeed incurs 4 Hash exchanges before logical reorder.
    let unoptimized_subset_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
        .plan_for_workers(&subset_comp, 4)
        .unwrap();
    assert_eq!(count_exchanges_by_kind(&unoptimized_subset_4w), (0, 4));

    for (label, logical) in [
        ("three_way_comp", three_way_comp),
        ("subset_comp", subset_comp),
    ] {
        let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
            .plan_for_workers(&logical, 1)
            .unwrap();
        assert_eq!(count_exchanges(&plan_1w), 0);
        let (batches_1w, _) = Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap();
        let expected = extract_sorted_rows(&batches_1w);

        let opt = goose_optimizer::Optimizer::for_worker_pool(4, 0);
        let optimized = opt
            .optimize_with_stats(logical.clone(), Some(&stats))
            .unwrap();

        let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
            .plan_for_workers(&optimized, 4)
            .unwrap();
        crate::distributed::verify_plan_layouts(&plan_4w, 4, &catalog)
            .unwrap_or_else(|e| panic!("{label}: verify_plan_layouts failed: {e}"));
        let (bcast, hash) = count_exchanges_by_kind(&plan_4w);
        assert_eq!(
            (bcast, hash),
            (0, 3),
            "{label}: expected 3 co-located Hash exchanges and 0 Broadcast:\n{}",
            plan_4w.display_tree()
        );

        let (batches_4w, _) = Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap();
        let actual = extract_sorted_rows(&batches_4w);
        assert_eq!(
            actual, expected,
            "{label}: logical JoinReorder + 4w physical execution parity mismatch"
        );
    }
}

#[test]
fn left_semi_anti_probe_distribution_and_multitable_reorder_parity() {
    let make_table =
        |name: &str, prefix: &str, shift: i64| -> (String, Arc<dyn TableSource>, LogicalPlan) {
            let schema = Schema::new(vec![
                Field::new(format!("{prefix}_k1"), DataType::Int64, true),
                Field::new(format!("{prefix}_k2"), DataType::Int64, true),
                Field::new(format!("{prefix}_v"), DataType::Int64, true),
            ]);
            let mut batches = Vec::new();
            for chunk in (0..48i64).collect::<Vec<_>>().chunks(8) {
                let mut k1 = Vec::with_capacity(chunk.len());
                let mut k2 = Vec::with_capacity(chunk.len());
                let mut v = Vec::with_capacity(chunk.len());
                for &i in chunk {
                    k1.push(if i % 11 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i + shift) % 7)
                    });
                    k2.push(if i % 13 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i * 3 + shift) % 5)
                    });
                    v.push(ScalarValue::Int64(i * 10 + shift));
                }
                let batch = RowVector::new(
                    Arc::new(schema.clone()),
                    vec![
                        Vector::from_scalars(&DataType::Int64, &k1).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &k2).unwrap(),
                        Vector::from_scalars(&DataType::Int64, &v).unwrap(),
                    ],
                )
                .unwrap();
                batches.push(batch);
            }
            let src: Arc<dyn TableSource> =
                Arc::new(MemoryTableSource::new(name, schema.clone(), batches));
            let scan = LogicalPlan::TableScan(TableScanSpec::new(name, schema));
            (name.to_owned(), src, scan)
        };

    let (nf, sf, fact) = make_table("fact", "f", 0);
    let (n1, s1, d1) = make_table("d1", "d1", 1);
    let (n2, s2, d2) = make_table("d2", "d2", 2);
    let (nr, sr, ext) = make_table("ext", "e", 3);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(nf, sf);
    catalog.insert(n1, s1);
    catalog.insert(n2, s2);
    catalog.insert(nr, sr);
    let stats = CatalogStats(&catalog);

    let join = |left: LogicalPlan,
                right: LogicalPlan,
                join_type: JoinType,
                lk: &str,
                rk: &str|
     -> LogicalPlan {
        let schema = match join_type {
            JoinType::LeftSemi | JoinType::LeftAnti => left.schema(),
            _ => left.schema().merge(&right.schema()),
        };
        LogicalPlan::Join {
            left: Box::new(left),
            right: Box::new(right),
            kind: goose_ir::JoinKind::Regular(join_type),
            condition: Some(col(lk).eq(col(rk))),
            schema,
        }
    };

    // Case 1 (Top-down LeftAnti target): ((fact ⋈ d1 on k1) ⋈ d2 on k2) LEFT ANTI JOIN ext on k1.
    // Un-reordered needs 6 Hash exchanges (k1 -> k2 -> k1). Reordering pulls k1 to the top of
    // the inner component, cutting Hash exchanges from 6 to 5.
    let top_down = join(
        join(
            join(fact.clone(), d1.clone(), JoinType::Inner, "f_k1", "d1_k1"),
            d2.clone(),
            JoinType::Inner,
            "f_k2",
            "d2_k2",
        ),
        ext.clone(),
        JoinType::LeftAnti,
        "f_k1",
        "e_k1",
    );

    // Case 2 (Bottom-up LeftJoin leaf): ((fact LEFT JOIN ext on k1) ⋈ d2 on k2) ⋈ d1 on k1.
    // Un-reordered breaks Hash([k1]) with d2(k2) then re-hashes to k1 (6 Hash exchanges).
    // Reordering consumes Hash([k1]) from the LeftJoin leaf with d1 first (5 Hash exchanges).
    let bottom_up = join(
        join(
            join(fact, ext, JoinType::Left, "f_k1", "e_k1"),
            d2,
            JoinType::Inner,
            "f_k2",
            "d2_k2",
        ),
        d1,
        JoinType::Inner,
        "f_k1",
        "d1_k1",
    );

    let cfg_1w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::Local);
    let mut cfg_4w = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.broadcast_threshold_bytes = 0;

    for (label, logical) in [
        (
            "top_down_anti",
            goose_ir::test_support::bind_test_plan(top_down),
        ),
        (
            "bottom_up_left",
            goose_ir::test_support::bind_test_plan(bottom_up),
        ),
    ] {
        let unopt_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
            .plan_for_workers(&logical, 4)
            .unwrap();
        assert_eq!(
            count_exchanges_by_kind(&unopt_4w),
            (0, 6),
            "{label}: un-reordered baseline should incur 6 Hash exchanges:\n{}",
            unopt_4w.display_tree()
        );

        let plan_1w = PhysicalPlanner::new(&cfg_1w, &catalog)
            .plan_for_workers(&logical, 1)
            .unwrap();
        assert_eq!(count_exchanges(&plan_1w), 0);
        let (batches_1w, _) = Coordinator::execute(&plan_1w, &cfg_1w, &catalog).unwrap();
        let expected = extract_sorted_rows(&batches_1w);

        let optimized = goose_optimizer::Optimizer::for_worker_pool(4, 0)
            .optimize_with_stats(logical.clone(), Some(&stats))
            .unwrap();
        let plan_4w = PhysicalPlanner::new(&cfg_4w, &catalog)
            .plan_for_workers(&optimized, 4)
            .unwrap();
        crate::distributed::verify_plan_layouts(&plan_4w, 4, &catalog)
            .unwrap_or_else(|e| panic!("{label}: verify_plan_layouts failed: {e}"));
        assert_eq!(
            count_exchanges_by_kind(&plan_4w),
            (0, 5),
            "{label}: distributed JoinReorder must eliminate 1 Hash exchange (6 -> 5):\n{}",
            plan_4w.display_tree()
        );

        let (batches_4w, _) = Coordinator::execute(&plan_4w, &cfg_4w, &catalog).unwrap();
        let actual = extract_sorted_rows(&batches_4w);
        assert_eq!(actual, expected, "{label}: 1w vs 4w parity mismatch");
    }
}
