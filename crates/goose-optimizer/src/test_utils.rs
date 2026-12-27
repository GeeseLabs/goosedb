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

//! Internal hooks and plan builders re-exported exclusively under the `test-utils`
//! feature for unit tests in `tests/unit.rs`. Default production builds never
//! compile this module.

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_ir::stats;
use goose_ir::transform_expr_up_infallible;

#[derive(Default)]
pub struct MockStats {
    pub rows: Vec<(&'static str, u64)>,
    pub ndvs: Vec<(&'static str, &'static str, u64)>,
    pub column: Option<(&'static str, &'static str, stats::ColumnStatistics)>,
}

impl MockStats {
    pub fn rows(rows: impl Into<Vec<(&'static str, u64)>>) -> Self {
        Self {
            rows: rows.into(),
            ..Self::default()
        }
    }

    pub fn with_ndvs(mut self, ndvs: impl Into<Vec<(&'static str, &'static str, u64)>>) -> Self {
        self.ndvs = ndvs.into();
        self
    }
}

impl StatisticsProvider for MockStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let (_, rows) = self.rows.iter().find(|(name, _)| *name == table)?;
        Some(TableStatistics {
            num_rows: Some(goose_ir::stats::Estimate::Exact {
                value: *rows,
                source: goose_ir::stats::Provenance::Catalog,
            }),
            ..TableStatistics::default()
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<stats::ColumnStatistics> {
        let (t, c, stats) = self.column.as_ref()?;
        (*t == table && *c == column).then(|| stats.clone())
    }

    fn column_distinct_count(&self, table: &str, column: &str) -> Option<u64> {
        self.ndvs
            .iter()
            .find(|(t, c, _)| *t == table && *c == column)
            .map(|(_, _, ndv)| *ndv)
    }
}

fn bind_expr(expr: Expr, schema: &Schema) -> Expr {
    transform_expr_up_infallible(expr, &mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = &e
            && !id.is_bound()
            && let Some(idx) = schema.resolve_column(*id, qualifier.as_deref(), name)
            && schema.field(idx).column_id().is_bound()
        {
            return Transformed::yes(col_ref(schema.field(idx)));
        }
        Transformed::no(e)
    })
    .data
}

pub fn scan(table: &str, names: &[&str]) -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        table,
        Schema::new(
            names
                .iter()
                .map(|n| Field::new(*n, DataType::Int64, true).with_id(next_column_id()))
                .collect(),
        ),
    ))
}

pub fn project(input: LogicalPlan, exprs: Vec<Expr>) -> LogicalPlan {
    let in_schema = input.schema();
    let exprs: Vec<Expr> = exprs
        .into_iter()
        .map(|e| bind_expr(e, &in_schema))
        .collect();
    let schema = Schema::new(
        exprs
            .iter()
            .map(|e| {
                let mut f = e.to_field(&in_schema).unwrap();
                if !f.id.is_bound() {
                    f = f.with_id(next_column_id());
                }
                f
            })
            .collect(),
    );
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema,
    }
}

pub fn project_named<S: Into<String>>(input: LogicalPlan, items: Vec<(Expr, S)>) -> LogicalPlan {
    let in_schema = input.schema();
    let mut exprs = Vec::with_capacity(items.len());
    let mut fields = Vec::with_capacity(items.len());
    for (expr, name) in items {
        let bound = bind_expr(expr, &in_schema);
        let f = bound
            .to_named_field(&in_schema, name)
            .unwrap()
            .with_id(next_column_id());
        exprs.push(bound);
        fields.push(f);
    }
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema: Schema::new(fields),
    }
}

pub fn filter(input: LogicalPlan, predicate: Expr) -> LogicalPlan {
    let predicate = bind_expr(predicate, &input.schema());
    LogicalPlan::Filter {
        input: Box::new(input),
        predicate,
    }
}

pub fn join(
    l: LogicalPlan,
    r: LogicalPlan,
    ty: JoinType,
    on: Vec<(Expr, Expr)>,
    filter: Option<Expr>,
) -> LogicalPlan {
    let ls = l.schema();
    let rs = r.schema();
    let combined = ls.merge(&rs);
    let on = on
        .into_iter()
        .map(|(le, re)| (bind_expr(le, &ls), bind_expr(re, &rs)))
        .collect();
    let filter = filter.map(|f| bind_expr(f, &combined));
    let schema = if matches!(ty, JoinType::LeftSemi | JoinType::LeftAnti) {
        ls
    } else {
        combined
    };
    LogicalPlan::Join {
        left: Box::new(l),
        right: Box::new(r),
        schema,
        kind: goose_ir::JoinKind::Regular(ty),
        condition: goose_ir::join_condition(on, filter),
    }
}

pub fn count_nodes(p: &LogicalPlan, test: fn(&LogicalPlan) -> bool) -> usize {
    usize::from(test(p))
        + p.children()
            .into_iter()
            .map(|c| count_nodes(c, test))
            .sum::<usize>()
}

pub fn inner_join(left: LogicalPlan, right: LogicalPlan, on: Vec<(Expr, Expr)>) -> LogicalPlan {
    join(left, right, JoinType::Inner, on, None)
}

pub fn bound_field(name: &str, ty: DataType) -> Field {
    Field::new(name, ty, false).with_id(next_column_id())
}

pub fn bound_scan(name: &str, fields: &[&Field], filters: Vec<Expr>) -> LogicalPlan {
    let schema = Schema::new(fields.iter().map(|field| (*field).clone()).collect());
    let mut spec = TableScanSpec::new(name, schema);
    spec.filters = filters;
    LogicalPlan::TableScan(spec)
}

pub fn assert_converges_bound(plan: &LogicalPlan) {
    let opt = crate::Optimizer::new();
    let mut changed = [false; 8];
    let checks = crate::verify::RuleChecks::for_input(plan);
    let mut memo = goose_ir::memo::PlanMemo::new();
    let (_, _, rounds, _) = opt
        .normalize_with_checks(plan.clone(), &checks, None, &mut memo, &mut |event| {
            if event.stage == crate::OptimizerStage::Main
                && let Some(flag) = changed.get_mut(event.iteration)
            {
                *flag |= event.changed;
            }
            false
        })
        .unwrap();
    assert!(
        rounds < 8 || !changed[7],
        "fixed point not reached for {plan}"
    );
    opt.optimize(plan.clone()).unwrap();
}

pub mod algebra {
    pub use crate::algebra::BoundLookup;
    pub use crate::algebra::BoundsCache;
    pub use crate::algebra::CteBlockAnalysis;
    pub use crate::algebra::IntBound;
    pub use crate::algebra::Scope;
    pub use crate::algebra::TEST_CROSS_INVALIDATE_STEPS;
    pub use crate::algebra::TEST_SAFETY_FALLBACK_NODES;
    pub use crate::algebra::bounds_test_counters;
    pub use crate::algebra::column_bounds;
    pub use crate::algebra::filter_bounds_test_counters;
    pub use crate::algebra::reset_bounds_test_counters;
}

pub mod bindings {
    pub use crate::support::bindings::ExprKey;
    pub use crate::support::bindings::TEST_SLOT_FIELDS;
    pub use crate::support::bindings::canonical;
    pub use crate::support::bindings::positional_key;
    pub use crate::support::bindings::same_physical_expr;
    pub use crate::support::bindings::single_slot;
    pub use crate::support::bindings::slot;
    pub use crate::support::bindings::split_join_condition_infallible;
    pub use crate::support::bindings::total;
}

pub mod canonicalize {
    use std::cmp::Ordering;

    use goose_ir::Expr;
    use goose_ir::IrError;
    use goose_ir::Schema;
    use goose_ir::Transformed;
    use goose_ir::properties::NumericBound;

    pub use crate::rules::Canonicalize;

    pub fn canonicalize_expr(
        expr: Expr,
        schema: &Schema,
        col_bounds: Option<&dyn Fn(usize) -> Option<NumericBound>>,
    ) -> Result<Transformed<Expr>, IrError> {
        crate::rules::canonicalize::canonicalize_expr(expr, schema, col_bounds)
    }

    pub fn cmp_expr_canonical(a: &Expr, b: &Expr, schema: &Schema) -> Ordering {
        crate::rules::canonicalize::cmp_expr_canonical(a, b, schema)
    }

    pub fn is_reorder_safe(expr: &Expr, schema: &Schema) -> bool {
        crate::rules::canonicalize::is_reorder_safe(expr, schema)
    }
}

pub mod cardinality {
    pub use goose_ir::stats::CardinalityEstimate;
    pub use goose_ir::stats::cardinality::estimate_cardinality;
    pub use goose_ir::stats::cardinality::estimate_cardinality_with_ctes;
    pub use goose_ir::stats::cardinality::key_ndv_expr_with_ctes;
    pub use goose_ir::stats::estimate_predicate_selectivity;
    pub use goose_ir::stats::extra_key_selectivity;
}

pub mod constant_folding {
    use goose_ir::Expr;
    use goose_ir::IrError;
    use goose_ir::Schema;
    use goose_ir::Transformed;

    pub use crate::rules::ConstantFolding;

    pub fn simplify(
        expr: Expr,
        schema: &Schema,
        normalize_not: bool,
    ) -> Result<Transformed<Expr>, IrError> {
        crate::rules::constant_folding::simplify(expr, schema, normalize_not)
    }
}

pub mod cte {
    use std::collections::HashMap;

    use goose_ir::CteDef;
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;

    pub use crate::rules::inline_cte::InlineCte;
    pub use crate::rules::shared_cte_filters::SharedCteFilters;
    pub fn statistics_tables(plan: &LogicalPlan) -> std::collections::BTreeSet<String> {
        plan.reachable_table_names()
    }
    pub use crate::rules::shared_cte_filters::test_counters::TEST_CTE_COLLECT_NODES;
    pub use crate::rules::shared_cte_filters::test_counters::TEST_CTE_DEDUP_COMPARISONS;
    pub use crate::rules::shared_cte_filters::test_counters::TEST_CTE_REBOUND_COLUMNS;
    pub use crate::rules::shared_cte_filters::test_counters::TEST_CTE_SITE_INTERVALS;
    pub use crate::rules::shared_cte_filters::test_counters::TEST_REPLAY_FIELDS;

    pub const MAX_CTE_PREDICATE_NODES: usize =
        crate::rules::shared_cte_filters::MAX_CTE_PREDICATE_NODES;

    pub fn contains_cte(plan: &LogicalPlan) -> bool {
        crate::rules::inline_cte::contains_cte(plan)
    }

    pub fn expr_node_count(e: &Expr) -> usize {
        crate::rules::shared_cte_filters::expr_node_count(e)
    }

    pub fn topo_sort_ctes(ctes: Vec<CteDef>) -> Vec<CteDef> {
        crate::rules::inline_cte::topo_sort_ctes(ctes)
    }

    pub fn visit_reachable(
        plan: &LogicalPlan,
        counts: &mut HashMap<u64, usize>,
        on_node: &mut impl FnMut(&LogicalPlan),
    ) {
        plan.visit_reachable(counts, on_node);
    }
}

pub mod disjunction {
    pub use crate::support::disjunction::TEST_EQUALITY_KEYS;
    pub use crate::support::disjunction::TEST_FOLD_EXPR_NODES;
    pub use crate::support::disjunction::fold_chain;
    pub use crate::support::disjunction::fold_equalities;
}

pub mod equivalence {
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::domain::ProvenDomain;

    pub use crate::algebra::Scope;
    pub use crate::rules::EquivalencePropagation;
    pub use crate::rules::equivalence::test_counters::TEST_DIRECT_CONST_INTERVALS;
    pub use crate::rules::equivalence::test_counters::TEST_ENFORCED_BRANCHES;
    pub use crate::rules::equivalence::test_counters::TEST_ENFORCED_COPY_BYTES;
    pub use crate::rules::equivalence::test_counters::TEST_ENFORCED_VISITS;
    pub use crate::rules::equivalence::test_counters::TEST_FILTER_ACC_WORK;
    pub use crate::rules::equivalence::test_counters::TEST_IMPLIES_CALLS;
    pub use crate::rules::equivalence::test_counters::TEST_KEY_INTERVALS;
    pub use crate::rules::equivalence::test_counters::TEST_KNOWN_INTERVALS;
    pub use crate::rules::equivalence::test_counters::TEST_UNION_BRANCH_CHECKS;
    pub use crate::rules::equivalence::test_counters::TEST_WIDEN_CALLS;
    pub use crate::rules::equivalence::types::DirectConsts;
    pub use crate::rules::equivalence::types::Enforced;
    pub use crate::rules::equivalence::types::EnforcedState;
    pub use crate::rules::equivalence::types::ExactDomainMap;
    pub use crate::rules::equivalence::types::ExactSlotDomain;
    pub use crate::rules::equivalence::types::ScopeLayer;
    pub use crate::rules::equivalence::types::ScopeLog;

    pub const MAX_PROP_DOMAIN_RANGES: usize = crate::rules::equivalence::MAX_PROP_DOMAIN_RANGES;

    pub fn constrained_column(e: &Expr, schema: &Schema) -> Option<usize> {
        crate::rules::equivalence::constrained_column(e, schema)
    }

    pub fn derive_direct_consts(plan: &LogicalPlan, children: Vec<DirectConsts>) -> DirectConsts {
        crate::rules::equivalence::derive_direct_consts(plan, children)
    }

    pub fn domain_to_predicates(schema: &Schema, i: usize, domain: &ProvenDomain) -> Vec<Expr> {
        crate::rules::equivalence::domain_to_predicates(schema, i, domain)
    }

    pub fn enforced(plan: &LogicalPlan, pred: &Expr, scope: &mut Scope) -> Enforced {
        crate::rules::equivalence::enforced(plan, pred, scope)
    }
}

pub mod filter_merge {
    use goose_ir::Expr;
    use goose_ir::Schema;

    pub use crate::rules::FilterMerge;

    pub fn simplify(predicate: &Expr, schema: &Schema) -> Option<Expr> {
        crate::rules::filter_merge::simplify(predicate, schema)
    }
}

pub mod intersect_inputs {
    pub use crate::rules::intersect_inputs::IntersectInputs;
}

pub mod join_reductions {
    use goose_ir::Expr;
    use goose_ir::LogicalPlan;

    pub use crate::rules::join_reductions::JoinReductions;

    pub fn reduce(input: &LogicalPlan, predicate: &Expr) -> Option<LogicalPlan> {
        crate::rules::join_reductions::reduce(input, predicate)
    }
}

pub mod join_reorder {
    use std::collections::HashMap;

    use goose_ir::ColumnId;
    use goose_ir::Expr;
    use goose_ir::IrError;
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::StatisticsProvider;
    use goose_ir::Transformed;
    use goose_ir::stats::CardinalityEstimate;
    use goose_ir::stats::Estimate;
    use goose_ir::stats::RowEstimate;

    pub use crate::rules::join_reorder::JoinReorder;
    pub use crate::rules::join_reorder::JoinTrace;
    pub use crate::rules::join_reorder::PricedSubset;
    pub use crate::rules::join_reorder::types::Candidate;
    pub use crate::rules::join_reorder::types::Context;
    pub use crate::rules::join_reorder::types::EquiEdge;
    pub use crate::rules::join_reorder::types::FactorModel;
    pub use crate::rules::join_reorder::types::FanoutEdge;
    pub use crate::rules::join_reorder::types::JoinCost;
    pub use crate::rules::join_reorder::types::JoinTree;
    pub use crate::rules::join_reorder::types::PairFactor;
    pub use crate::rules::join_reorder::types::PairPricing;
    pub use crate::rules::join_reorder::types::PairRisk;
    pub use crate::rules::join_reorder::types::PlanNodes;
    pub use crate::rules::join_reorder::types::SubsetSource;

    pub mod equivalent {
        pub use crate::rules::join_reorder::equivalent::bases;
        pub use crate::rules::join_reorder::equivalent::common_rows;
    }

    pub mod partitioned {
        pub use crate::rules::join_reorder::partitioned::HashKeys;
        pub use crate::rules::join_reorder::partitioned::HashLayout;
        pub use crate::rules::join_reorder::partitioned::Layout;
        pub use crate::rules::join_reorder::partitioned::estimated_delivery;
        pub use crate::rules::join_reorder::partitioned::search;
    }

    pub trait JoinReorderTestExt {
        fn search(
            &self,
            plan: LogicalPlan,
            stats: Option<&dyn StatisticsProvider>,
            trace: Option<&std::cell::RefCell<JoinTrace>>,
        ) -> Result<(LogicalPlan, bool), IrError>;
    }

    impl JoinReorderTestExt for JoinReorder {
        fn search(
            &self,
            plan: LogicalPlan,
            stats: Option<&dyn StatisticsProvider>,
            trace: Option<&std::cell::RefCell<JoinTrace>>,
        ) -> Result<(LogicalPlan, bool), IrError> {
            JoinReorder::search(self, plan, stats, trace)
        }
    }

    pub fn scan_components(trace: &JoinTrace) -> &[Vec<Option<String>>] {
        &trace.scan_components
    }

    pub fn bare_column_id(expr: &Expr) -> Option<ColumnId> {
        crate::support::bindings::column_id(expr)
    }

    pub fn components(n: usize, edges: Vec<EquiEdge>) -> Vec<(Vec<usize>, Vec<EquiEdge>)> {
        crate::rules::join_reorder::components(n, edges)
    }

    pub fn estimated_leaf_layout(
        plan: &LogicalPlan,
        cx: Context,
        cte_plans: &HashMap<u64, &LogicalPlan>,
        cte_ests: &HashMap<u64, RowEstimate>,
    ) -> Option<Vec<usize>> {
        crate::rules::join_reorder::estimated_leaf_layout(plan, cx, cte_plans, cte_ests)
    }

    pub fn best_connected_tree(neighbors: &[usize], rows: &[f64]) -> Option<JoinTree> {
        crate::rules::join_reorder::best_connected_tree(neighbors, rows)
    }

    pub fn greedy_tree(
        ests: &[CardinalityEstimate],
        edges: &[EquiEdge],
        trace: Option<&std::cell::RefCell<JoinTrace>>,
    ) -> Option<JoinTree> {
        crate::rules::join_reorder::greedy_tree(ests, edges, trace)
    }

    pub fn join_domain(
        plan: &LogicalPlan,
        key: &Expr,
        stats: Option<&dyn StatisticsProvider>,
        cte_plans: &HashMap<u64, &LogicalPlan>,
    ) -> Option<u64> {
        crate::rules::join_reorder::join_domain(plan, key, stats, cte_plans)
    }

    pub fn join_plan_cost(
        plan: &LogicalPlan,
        stats: Option<&dyn StatisticsProvider>,
        cte_plans: &HashMap<u64, &LogicalPlan>,
        cte_ests: &HashMap<u64, RowEstimate>,
    ) -> JoinCost {
        crate::rules::join_reorder::join_plan_cost(plan, stats, cte_plans, cte_ests)
    }

    pub fn join_step_work(probe: f64, build: f64, pairs: f64) -> f64 {
        crate::rules::join_reorder::join_step_work(probe, build, pairs)
    }

    pub fn price_subsets(
        ests: &[CardinalityEstimate],
        edges: &[EquiEdge],
        pricing: &PairPricing,
        sources: Option<&[RowEstimate]>,
    ) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
        crate::rules::join_reorder::price_subsets(ests, edges, pricing, sources)
    }

    pub fn reorder(
        plan: LogicalPlan,
        cx: Context<'_>,
        cte_plans: &HashMap<u64, &LogicalPlan>,
        cte_ests: &HashMap<u64, RowEstimate>,
        desired: &[ColumnId],
    ) -> Result<Transformed<LogicalPlan>, IrError> {
        crate::rules::join_reorder::reorder(plan, cx, cte_plans, cte_ests, desired)
    }

    pub fn select_bridges(
        best: Candidate,
        flat: f64,
        search: impl FnMut(&PlanNodes) -> Result<Option<(Candidate, f64)>, IrError>,
    ) -> Result<Option<(Candidate, f64)>, IrError> {
        crate::rules::join_reorder::select_bridges(best, flat, search)
    }

    pub fn single_key_factor(
        left: CardinalityEstimate,
        right: CardinalityEstimate,
        left_ndv: Estimate<u64>,
        right_ndv: Estimate<u64>,
        ranges_overlap: impl FnOnce() -> bool,
    ) -> Option<(f64, FactorModel)> {
        crate::rules::join_reorder::single_key_factor(
            left,
            right,
            left_ndv,
            right_ndv,
            ranges_overlap,
        )
    }

    pub fn split_reorder_condition(
        condition: Option<&Expr>,
        left: &Schema,
        right: &Schema,
    ) -> (Vec<(Expr, Expr)>, Option<Expr>) {
        crate::rules::join_reorder::split_reorder_condition(condition, left, right)
    }

    pub fn subset_estimates(
        ests: &[CardinalityEstimate],
        edges: &[EquiEdge],
    ) -> (Vec<usize>, Vec<f64>) {
        crate::rules::join_reorder::subset_estimates(ests, edges)
    }
}

pub mod membership {
    pub use crate::support::membership::commute;
    pub use crate::support::membership::place;
}

pub mod narrow_join_project {
    pub use crate::rules::narrow_join_project::NarrowJoinProject;
}

pub mod outer {
    pub use crate::support::outer::inner_below_left;
    pub use crate::support::outer::projected_join;
    pub use crate::support::outer::rejects;
    pub use crate::support::outer::rewrite;
    pub use crate::support::outer::strict;
}

pub mod predicate_pushdown {
    use goose_ir::Expr;
    use goose_ir::IrError;
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;
    use goose_ir::Transformed;

    pub use crate::rules::PredicatePushdown;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_CROSS_INSIDE_STEPS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_FACTOR_EXPR_NODES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_FACTOR_KEYS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_IMPLIED_PUSHDOWNS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_JOIN_OUTPUT_LOOKUPS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_MAPPED_PARTS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_PARTITION_KEY_NODES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_PARTITION_PROBES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_PROJECT_PROPERTY_WALKS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_PUSH_IMPLIED_CALLS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_SCAN_FILTER_PROBES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_SINGLE_RIGHT_DERIVATIONS;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_SUBSTITUTED_BYTES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_UNION_COPY_BYTES;
    pub use crate::rules::predicate_pushdown::test_counters::TEST_UNNEST_COLUMNS;
    pub use crate::rules::predicate_pushdown::types::JoinColumns;
    pub use crate::rules::predicate_pushdown::types::JoinSide;
    pub use crate::rules::predicate_pushdown::types::PartitionKeys;

    pub const MAX_PROJECTED_PREDICATE_BYTES: usize =
        crate::rules::predicate_pushdown::MAX_PROJECTED_PREDICATE_BYTES;
    pub const MAX_SUBSTITUTED_PREDICATE_NODES: usize =
        crate::rules::predicate_pushdown::MAX_SUBSTITUTED_PREDICATE_NODES;

    pub fn existing_filter_nodes(plan: &LogicalPlan) -> usize {
        crate::rules::predicate_pushdown::existing_filter_nodes(plan)
    }

    pub fn expr_is_total_for_filter(expr: &Expr, schema: &Schema) -> bool {
        crate::rules::predicate_pushdown::expr_is_total_for_filter(expr, schema)
    }

    pub fn factor_common_conjuncts(expr: Expr) -> Result<Transformed<Expr>, IrError> {
        crate::rules::predicate_pushdown::factor_common_conjuncts(expr)
    }

    pub fn is_cross_side_in_join(
        pred: &Expr,
        target: &LogicalPlan,
        target_schema: &Schema,
        analysis: &mut crate::algebra::CteBlockAnalysis,
    ) -> bool {
        crate::rules::predicate_pushdown::is_cross_side_in_join(
            pred,
            target,
            target_schema,
            analysis,
        )
    }

    pub fn normalize_predicate(
        predicate: Expr,
        schema: &Schema,
    ) -> Result<Transformed<Expr>, IrError> {
        crate::rules::predicate_pushdown::normalize_predicate(predicate, schema)
    }

    pub fn partition_filter(
        c: &Expr,
        schema: &Schema,
        child_schema: &Schema,
        partitions: &[PartitionKeys],
        child_infallible: impl FnMut() -> bool,
    ) -> bool {
        crate::rules::predicate_pushdown::partition_filter(
            c,
            schema,
            child_schema,
            partitions,
            child_infallible,
        )
    }

    pub fn predicate_bytes(predicate: &Expr) -> usize {
        crate::rules::predicate_pushdown::predicate_bytes(predicate)
    }

    pub fn push_implied(child: &mut LogicalPlan, predicate: Expr) -> Result<bool, IrError> {
        crate::rules::predicate_pushdown::push_implied(child, predicate)
    }

    pub fn respects_value_equality(e: &Expr, schema: &Schema) -> bool {
        crate::rules::predicate_pushdown::respects_value_equality(e, schema)
    }

    pub fn unnest_arg_is_safe_array(expr: &Expr, schema: &Schema) -> bool {
        crate::rules::predicate_pushdown::unnest_arg_is_safe_array(expr, schema)
    }
}

pub mod projection_pruning {
    use std::collections::HashSet;

    use goose_ir::ColumnId;
    use goose_ir::IrError;
    use goose_ir::LogicalPlan;

    pub use crate::rules::ProjectionPruning;
    pub use crate::rules::projection_pruning::test_counters::TEST_CTE_USE_VISITS;
    pub use crate::rules::projection_pruning::test_counters::TEST_PRUNE_FIELD_COMPARISONS;
    pub use crate::rules::projection_pruning::test_counters::TEST_PRUNE_VISITS;
    pub use crate::rules::projection_pruning::types::CteUses;

    pub fn collect_cte_uses<'a>(
        plan: &'a LogicalPlan,
        required: &HashSet<ColumnId>,
        uses: &mut CteUses<'a>,
    ) -> Result<(), IrError> {
        crate::rules::projection_pruning::collect_cte_uses(plan, required, uses)
    }

    pub fn prune_node(
        plan: LogicalPlan,
        required: &HashSet<ColumnId>,
        allow_drop_unused: bool,
    ) -> Result<(LogicalPlan, bool), IrError> {
        crate::rules::projection_pruning::prune_node(plan, required, allow_drop_unused)
    }
}

pub mod redundant_elim {
    use goose_ir::LogicalPlan;
    use goose_ir::Schema;

    pub use crate::rules::RedundantElimination;
    pub use crate::rules::redundant_elim::test_counters::TEST_UNION_INPUT_CHECKS;

    pub fn empty(schema: Schema) -> LogicalPlan {
        crate::rules::redundant_elim::empty(schema)
    }

    pub fn is_empty(plan: &LogicalPlan) -> bool {
        crate::rules::redundant_elim::is_empty(plan)
    }
}

pub mod subquery {
    use goose_ir::CteDef;
    use goose_ir::IrError;
    use goose_ir::LogicalPlan;

    pub use crate::rules::subquery::SubqueryDecorrelation;
    pub use crate::rules::subquery::domain::reserve_cte_ids;
    pub use crate::rules::subquery::guard_tree::UncorrelatedConjunctKind;
    pub use crate::rules::subquery::lift::SubqueryGuardPolicy;
    pub use crate::rules::subquery::lift::TEST_IDENTITY_FIELDS;
    pub use crate::rules::subquery::lift::TEST_IDENTITY_PLANS;
    pub use crate::rules::subquery::lift::TEST_IDENTITY_SCHEMAS;
    pub use crate::rules::subquery::lift::subquery_key;

    /// The guard policy of `expr` in an operator whose expressions are `siblings`.
    pub fn guard_policy(expr: &goose_ir::Expr, siblings: &[goose_ir::Expr]) -> SubqueryGuardPolicy {
        let shared = crate::rules::subquery::lift::collect_shared_scalar_agg_sources(siblings);
        SubqueryGuardPolicy::classify(expr, &shared)
    }

    pub fn eliminate_dependent_join(
        source: LogicalPlan,
        inner: LogicalPlan,
    ) -> Result<LogicalPlan, IrError> {
        let mut rewrite = crate::rules::subquery::Rewrite::default();
        let dependent =
            crate::rules::subquery::dependent::DependentJoin::new(source, &inner, &mut rewrite)?;
        Ok(dependent.eliminate(inner, &mut rewrite)?.plan)
    }

    pub fn share_outer_twice(outer: &mut LogicalPlan) -> Vec<CteDef> {
        let mut rewrite = crate::rules::subquery::Rewrite::default();
        reserve_cte_ids(outer, &mut rewrite.cte_ids);
        rewrite.share_outer(outer);
        rewrite.share_outer(outer);
        rewrite.lifted_ctes
    }
}

pub mod trace {
    use goose_ir::LogicalPlan;

    pub fn display_tree_with_facts(plan: &LogicalPlan) -> String {
        crate::trace::display_tree_with_facts(plan)
    }
}

pub mod window_topn {
    use goose_ir::ColumnId;
    use goose_ir::Expr;

    pub use crate::rules::WindowTopNPushdown;

    pub fn rank_limit(expr: &Expr, rank: ColumnId) -> Option<usize> {
        crate::rules::window_topn::rank_limit(expr, rank)
    }
}
