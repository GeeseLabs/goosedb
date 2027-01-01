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
use std::collections::HashSet;
use std::fmt::Write;

use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::Estimate;
use goose_ir::stats::JoinCostModel;
use goose_ir::stats::Provenance;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::cardinality::JoinEstimate;
use goose_ir::stats::cardinality::equi_join_key_domain;
use goose_ir::stats::cardinality::foreign_key_overlap;
use goose_ir::stats::cardinality::key_domain;
use goose_ir::stats::cardinality::key_range;
use goose_ir::stats::cardinality::price_join_uncertainty;
use goose_ir::stats::cardinality::uncertain_join;
use goose_ir::stats::estimate_join_cardinality_with_ndvs;
use goose_ir::stats::estimate_predicate_selectivity;
use goose_ir::stats::extra_key_selectivity;
use goose_ir::stats::join_step_work;

use crate::rules::join_reorder::Context;
use crate::rules::join_reorder::EquiEdge;
use crate::rules::join_reorder::ExchangeStrategy;
use crate::rules::join_reorder::FactorModel;
use crate::rules::join_reorder::FanoutEdge;
use crate::rules::join_reorder::JoinCost;
use crate::rules::join_reorder::JoinReorder;
use crate::rules::join_reorder::KeyExpansion;
use crate::rules::join_reorder::KeyLookup;
use crate::rules::join_reorder::PairFactor;
use crate::rules::join_reorder::PairPricing;
use crate::rules::join_reorder::PairRisk;
use crate::rules::join_reorder::SubsetSource;
use crate::rules::join_reorder::equivalent;
use crate::rules::join_reorder::split_reorder_condition;
use crate::support::bindings::column_id;

/// The price used for one enumerated subset, with independently supported row evidence.
#[derive(Debug, Clone)]
pub struct PricedSubset {
    /// Output column names of a single leaf, in projection order.
    pub leaf_columns: Option<Vec<String>>,
    pub component: usize,
    pub mask: usize,
    pub cost_rows: Option<f64>,
    pub point: Option<f64>,
    pub upper: Option<f64>,
    pub source: String,
}

/// Captures one search without inspecting its rendered output.
#[derive(Debug, Clone, Default)]
pub struct JoinTrace {
    pub text: String,
    pub subsets: Vec<PricedSubset>,
    /// Physical scan identities by component and leaf. Aliases are display names only.
    pub(crate) scan_components: Vec<Vec<Option<String>>>,
}

impl JoinTrace {
    pub fn append_to(&self, out: &mut String, operators: &HashMap<String, Option<usize>>) {
        out.push_str(&self.text);
        for (component, leaves) in self.scan_components.iter().enumerate() {
            let mut seen = HashSet::new();
            let repeated: HashSet<_> = leaves
                .iter()
                .flatten()
                .filter(|t| !seen.insert(*t))
                .collect();
            for (leaf, table) in leaves.iter().enumerate() {
                if let Some(Some(id)) = table
                    .as_ref()
                    .filter(|t| !repeated.contains(t))
                    .and_then(|t| operators.get(t))
                {
                    writeln!(
                        out,
                        "executed scan component={component} leaf={leaf} operator=[{id}]"
                    )
                    .unwrap();
                }
            }
        }
    }
}

pub(crate) enum SearchPath {
    Binary,
    Admission,
    Enumerate,
    Greedy,
}

impl SearchPath {
    pub(crate) fn label(&self) -> &'static str {
        match self {
            Self::Binary => "two-table",
            Self::Admission => "admission",
            Self::Enumerate => "dynamic-programming",
            Self::Greedy => "greedy",
        }
    }
}

impl SubsetSource {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Leaf => "leaf",
            Self::UniformDefaultInputs => "default:max-base-selectivity-with-default-inputs",
            Self::Uniform => "default:max-base-selectivity",
            Self::Factors => "derived:join-factors",
            Self::Mixed => "mixed:statistics-and-default",
            Self::Uncertain => JoinEstimate::RISK_SOURCE,
            Self::Disconnected => "unreachable:disconnected",
        }
    }
}

/// Input descriptor for one side of a pairwise distributed exchange cost calculation.
pub(crate) struct StepExchangeInput<'a> {
    pub rows: f64,
    pub width: usize,
    pub hash_keys: &'a [ColumnId],
    pub join_keys: &'a [ColumnId],
}

/// Shared distributed exchange byte estimator and output hash-key propagation used by
/// [`evaluate_join_plan_cost`] and hypergraph DP enumeration.
pub(crate) fn step_exchange_bytes(
    left: StepExchangeInput<'_>,
    right: StepExchangeInput<'_>,
    allow_left_broadcast: bool,
    pool: JoinReorder,
) -> (u64, Vec<ColumnId>) {
    if pool.workers <= 1 {
        return (0, Vec::new());
    }
    let l_bytes = goose_ir::stats::estimated_bytes(left.rows, left.width);
    let r_bytes = goose_ir::stats::estimated_bytes(right.rows, right.width);
    let l_aligned = !left.hash_keys.is_empty()
        && !left.join_keys.is_empty()
        && left.join_keys.iter().any(|k| left.hash_keys.contains(k));
    let r_aligned = !right.hash_keys.is_empty()
        && !right.join_keys.is_empty()
        && right.join_keys.iter().any(|k| right.hash_keys.contains(k));
    let (strategy, cost) = pool.choose_exchange(
        l_bytes,
        r_bytes,
        l_aligned,
        r_aligned,
        allow_left_broadcast,
        false,
    );
    let out_keys = match strategy {
        ExchangeStrategy::BroadcastRight => left.hash_keys.to_vec(),
        ExchangeStrategy::BroadcastLeft => right.hash_keys.to_vec(),
        ExchangeStrategy::Repartition => {
            if allow_left_broadcast {
                let mut keys = left.join_keys.to_vec();
                for k in right.join_keys {
                    if !keys.contains(k) {
                        keys.push(*k);
                    }
                }
                keys
            } else {
                left.join_keys.to_vec()
            }
        }
    };
    (cost, out_keys)
}

pub(crate) fn estimate_directional_join_rows(
    probe_rows: CardinalityEstimate,
    build_rows: CardinalityEstimate,
    kind: JoinType,
    ndvs: &[(Option<u64>, Option<u64>)],
) -> CardinalityEstimate {
    let mut rows =
        estimate_join_cardinality_with_ndvs(probe_rows, build_rows, kind, ndvs.len(), ndvs, None);
    // One measured endpoint gives an average fanout estimate, not a hard bound under skew.
    // Use the strongest such direction, retaining any more selective estimate based on complete
    // NDV pairs.
    if kind == JoinType::Inner
        && let Some(domain) = ndvs.iter().filter_map(|&(a, b)| a.xor(b)).max()
    {
        let pairs = (probe_rows.est_rows * build_rows.est_rows / domain as f64).max(1.);
        rows.est_rows = if ndvs.iter().any(|(a, b)| a.is_some() && b.is_some()) {
            rows.est_rows.min(pairs)
        } else {
            pairs
        };
    }
    rows
}

fn estimate_pair_rows(
    left: (&LogicalPlan, RowEstimate),
    right: (&LogicalPlan, RowEstimate),
    kind: JoinType,
    on: &[(Expr, Expr)],
    cx: Context<'_>,
    ctes: &HashMap<u64, &LogicalPlan>,
) -> CardinalityEstimate {
    let (left, probe_src) = left;
    let (right, build_src) = right;
    let probe_rows = probe_src.cardinality();
    let build_rows = build_src.cardinality();
    let ndvs: Vec<_> = on
        .iter()
        .map(|(a, b)| {
            (
                equi_join_key_domain(left, a, cx.stats, ctes),
                equi_join_key_domain(right, b, cx.stats, ctes),
            )
        })
        .collect();
    let mut rows = estimate_directional_join_rows(probe_rows, build_rows, kind, &ndvs);
    if kind == JoinType::Inner && !on.is_empty() && cx.stats.is_some() {
        let edges: Vec<EquiEdge> = on
            .iter()
            .map(|(l, r)| EquiEdge {
                left_leaf: 0,
                right_leaf: 1,
                left_expr: l.clone(),
                right_expr: r.clone(),
            })
            .collect();
        let pair_leaves = [left.clone(), right.clone()];
        let pair_ests = [probe_rows, build_rows];
        let pair_sources = [probe_src, build_src];
        let pricing = price_join_pairs(
            &pair_leaves,
            &pair_ests,
            &pair_sources,
            &edges,
            cx,
            ctes,
            false,
        );
        let has_measured_fanout = pricing
            .factors
            .iter()
            .any(|f| matches!(f.model, FactorModel::ManyToMany | FactorModel::Composite));
        if has_measured_fanout {
            let mut closed = Vec::new();
            let input = SubsetPricingInput {
                ests: &pair_ests,
                edges: &edges,
                pricing: &pricing,
                residuals: &[],
                check_cycles: false,
                track_priced_keys: false,
            };
            rows.est_rows = price_subset_mask_rows(0b11, &input, &mut closed).rows;
        }
    }
    rows
}

/// Unified `Context`-backed join plan cost evaluator using `PlanMemo`, `PairPricing`,
/// `JoinCostModel::estimate_step_cost`, and distributed exchange pricing.
pub(crate) fn evaluate_join_plan_cost(
    plan: &LogicalPlan,
    cx: Context<'_>,
    ctes: &HashMap<u64, &LogicalPlan>,
    estimates: &HashMap<u64, RowEstimate>,
) -> JoinCost {
    #[stacksafe::stacksafe]
    fn eval(
        plan: &LogicalPlan,
        cx: Context<'_>,
        ctes: &HashMap<u64, &LogicalPlan>,
        estimates: &HashMap<u64, RowEstimate>,
    ) -> (JoinCost, RowEstimate, Vec<ColumnId>) {
        match plan {
            LogicalPlan::Join {
                left,
                right,
                condition,
                kind: goose_ir::JoinKind::Regular(kind @ (JoinType::Inner | JoinType::Cross)),
                ..
            } => {
                let probe_schema = left.schema_ref();
                let build_schema = right.schema_ref();
                let (on, filter) =
                    split_reorder_condition(condition.as_ref(), &probe_schema, &build_schema);
                let (probe, probe_src, l_hash) = eval(left, cx, ctes, estimates);
                let (build, build_src, r_hash) = eval(right, cx, ctes, estimates);
                let (probe_rows, build_rows) = (probe.rows.est_rows, build.rows.est_rows);
                let cand =
                    estimate_pair_rows((left, probe_src), (right, build_src), *kind, &on, cx, ctes);
                let mut out_rows = cand;
                if let Some(p) = &filter {
                    out_rows.est_rows =
                        (out_rows.est_rows * estimate_predicate_selectivity(p)).max(1.);
                }
                let mut left_join_keys = Vec::with_capacity(on.len());
                let mut right_join_keys = Vec::with_capacity(on.len());
                for (l, r) in &on {
                    if let Some(id) = column_id(l)
                        && !left_join_keys.contains(&id)
                    {
                        left_join_keys.push(id);
                    }
                    if let Some(id) = column_id(r)
                        && !right_join_keys.contains(&id)
                    {
                        right_join_keys.push(id);
                    }
                }
                let probe_width = probe_schema.nominal_row_bytes();
                let build_width = build_schema.nominal_row_bytes();
                let out_width = plan.schema_ref().nominal_row_bytes();
                let (net, out_hash) = step_exchange_bytes(
                    StepExchangeInput {
                        rows: probe_rows,
                        width: probe_width,
                        hash_keys: &l_hash,
                        join_keys: &left_join_keys,
                    },
                    StepExchangeInput {
                        rows: build_rows,
                        width: build_width,
                        hash_keys: &r_hash,
                        join_keys: &right_join_keys,
                    },
                    *kind == JoinType::Inner,
                    cx.pool,
                );
                let model = JoinCostModel::default();
                let step_work = if on.is_empty() {
                    // Cross product has no hash table; charge candidate pairs plus exchange work.
                    join_step_work(probe_rows, build_rows, cand.est_rows) + model.exchange_work(net)
                } else {
                    // Charge hash-join build/probe/materialization + exchange via the unified
                    // `estimate_step_cost`, adding residual candidate checks when `filter` drops
                    // pairs produced by the equality keys.
                    model.estimate_step_cost(
                        probe_rows,
                        build_rows,
                        build_width,
                        out_rows.est_rows,
                        out_width,
                        net,
                    ) + (cand.est_rows - out_rows.est_rows).max(0.0)
                };
                let src = RowEstimate {
                    base: Estimate::Point {
                        value: out_rows.base_rows,
                        source: Provenance::UniformJoin,
                    },
                    output: Estimate::Point {
                        value: out_rows.est_rows,
                        source: Provenance::UniformJoin,
                    },
                };
                (
                    JoinCost {
                        work: probe.work + build.work + step_work,
                        rows: out_rows,
                    },
                    src,
                    out_hash,
                )
            }
            LogicalPlan::Project { input, .. } => eval(input, cx, ctes, estimates),
            LogicalPlan::Filter { input, predicate }
                if !matches!(input.as_ref(), LogicalPlan::TableScan(_)) =>
            {
                let (mut cost, mut src, hash_keys) = eval(input, cx, ctes, estimates);
                cost.rows.est_rows =
                    (cost.rows.est_rows * estimate_predicate_selectivity(predicate)).max(1.);
                src.output = Estimate::Point {
                    value: cost.rows.est_rows,
                    source: Provenance::PredicateDefault,
                };
                (cost, src, hash_keys)
            }
            _ => {
                let src = cx.estimate(plan, ctes, estimates);
                (
                    JoinCost {
                        work: 0.,
                        rows: src.cardinality(),
                    },
                    src,
                    Vec::new(),
                )
            }
        }
    }
    eval(plan, cx, ctes, estimates).0
}

impl std::fmt::Display for FactorModel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::ForeignKey => "fk-overlap",
            Self::ManyToMany => "many-to-many",
            Self::Composite => "composite-domain",
        })
    }
}

impl PairPricing {
    pub(crate) fn write_risks(&self, out: &mut String, basis: usize) {
        for risk in &self.risks {
            let (mask, e) = (risk.pair, risk.estimate);
            write!(out, "join estimate basis={basis} mask={mask} assumed_domain={} capped_floor={} floor_source={} risk={} risk_source={}", e.assumed_domain, e.capped_floor.costing_value(), e.capped_floor.source(), e.risk, JoinEstimate::RISK_SOURCE).unwrap();
            if let Some(upper) = e.upper {
                writeln!(
                    out,
                    " upper={} upper_source={}",
                    upper.costing_value(),
                    upper.source()
                )
                .unwrap();
            } else {
                out.push_str(" upper=unknown\n");
            }
        }
    }
}

/// Returns `true` when `set` contains an alternative path between `pf.left_leaf` and
/// `pf.right_leaf` that constrains both endpoints on columns distinct from the single M:N key
/// `(ki, kj)` — i.e., a true multi-key join cycle rather than a redundant equivalence triangle.
pub(crate) fn has_independent_cycle(set: u64, pf: &FanoutEdge, edges: &[EquiEdge]) -> bool {
    let mut visited = 1u64 << pf.left_leaf;
    let target = 1u64 << pf.right_leaf;
    let mut changed = true;
    while changed {
        changed = false;
        for e in edges {
            if (e.left_leaf == pf.left_leaf && e.right_leaf == pf.right_leaf)
                || (e.left_leaf == pf.right_leaf && e.right_leaf == pf.left_leaf)
            {
                continue;
            }
            if set & (1u64 << e.left_leaf) == 0 || set & (1u64 << e.right_leaf) == 0 {
                continue;
            }
            if let Some((ki, kj)) = pf.fanout_key_cols {
                // Wrapping the fanout key in a predicate or cast still depends
                // on that key. Such an edge cannot establish a second constraint.
                let uses_key = |expr: &Expr, key: ColumnId| {
                    expr.any_expr(&mut |node| column_id(node) == Some(key))
                };
                let touches_same_left = (e.left_leaf == pf.left_leaf && uses_key(&e.left_expr, ki))
                    || (e.right_leaf == pf.left_leaf && uses_key(&e.right_expr, ki));
                let touches_same_right = (e.left_leaf == pf.right_leaf
                    && uses_key(&e.left_expr, kj))
                    || (e.right_leaf == pf.right_leaf && uses_key(&e.right_expr, kj));
                if touches_same_left || touches_same_right {
                    continue;
                }
            }
            if visited & (1u64 << e.left_leaf) != 0 && visited & (1u64 << e.right_leaf) == 0 {
                visited |= 1u64 << e.right_leaf;
                changed = true;
            } else if visited & (1u64 << e.right_leaf) != 0 && visited & (1u64 << e.left_leaf) == 0
            {
                visited |= 1u64 << e.left_leaf;
                changed = true;
            }
        }
        if visited & target != 0 {
            return true;
        }
    }
    false
}

fn uniform_join_estimate(ei: CardinalityEstimate, ej: CardinalityEstimate) -> f64 {
    let uniform_sel = (ei.est_rows / ei.base_rows.max(1.)).clamp(1e-6, 1.)
        * (ej.est_rows / ej.base_rows.max(1.)).clamp(1e-6, 1.);
    (ei.base_rows.max(ej.base_rows) * uniform_sel).max(1.)
}

/// Select a single-key model from the distinct counts reported with its factor.
pub(crate) fn single_key_factor(
    ei: CardinalityEstimate,
    ej: CardinalityEstimate,
    left_ndv: Estimate<u64>,
    right_ndv: Estimate<u64>,
    ranges_overlap: impl FnOnce() -> bool,
) -> Option<(f64, FactorModel)> {
    let (a, b) = (left_ndv.costing_value(), right_ndv.costing_value());
    let uniform = uniform_join_estimate(ei, ej);
    if let Some(fk) = foreign_key_overlap(ei, ej, a, b, uniform)
        .or_else(|| foreign_key_overlap(ej, ei, b, a, uniform))
    {
        let factor = (fk / uniform).clamp(0.05, 20.0);
        return ((factor - 1.).abs() > 1e-3).then_some((factor, FactorModel::ForeignKey));
    }
    let (a, b) = (a as f64, b as f64);
    if a * 2.0 < ei.base_rows && b * 2.0 < ej.base_rows {
        // Without observed key populations and compatible ranges, the uniform
        // frequency model has too little evidence to price extreme fanout.
        const UNVERIFIED_FANOUT_CAP: f64 = 1_000.;
        let fanout = ei.base_rows.min(ej.base_rows) / a.max(b).max(1.);
        let observed = |ndv| {
            matches!(
                ndv,
                Estimate::Exact { value: 1.., .. } | Estimate::Sketch { point: 1.., .. }
            )
        };
        let factor = if fanout > UNVERIFIED_FANOUT_CAP
            && observed(left_ndv)
            && observed(right_ndv)
            && ranges_overlap()
        {
            fanout
        } else {
            fanout.min(UNVERIFIED_FANOUT_CAP)
        };
        return (factor > 1.05).then_some((factor, FactorModel::ManyToMany));
    }
    None
}

/// Price equality keys using measured factors or an explicit model of the unknown domain.
pub(crate) fn price_join_pairs(
    leaves: &[LogicalPlan],
    estimates: &[CardinalityEstimate],
    sources: &[RowEstimate],
    edges: &[EquiEdge],
    cx: Context<'_>,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    capture: bool,
) -> PairPricing {
    let stats = cx.stats;
    let domain_sizes = equivalent::domain_sizes(leaves, edges, estimates);
    let leaf_props = cx.leaf_properties(leaves, cte_plans);
    let mut risks = Vec::new();
    let mut expansions = Vec::new();
    let mut lookups = Vec::new();
    let mut pairs = std::collections::BTreeMap::<(usize, usize), Vec<(&Expr, &Expr)>>::new();
    for e in edges {
        let (i, j, l, r) = if e.left_leaf < e.right_leaf {
            (e.left_leaf, e.right_leaf, &e.left_expr, &e.right_expr)
        } else {
            (e.right_leaf, e.left_leaf, &e.right_expr, &e.left_expr)
        };
        pairs.entry((i, j)).or_default().push((l, r));
    }
    let factors = pairs
        .into_iter()
        .filter_map(|((i, j), keys)| {
            let (ei, ej) = (estimates[i], estimates[j]);
            let mut inputs = Vec::new();
            let domains = |l: &Expr, r: &Expr| {
                let lookup = |t: &str, c: &str| stats?.equi_join_distinct_estimate(t, c);
                [
                    key_domain(&leaves[i], l, cte_plans, lookup),
                    key_domain(&leaves[j], r, cte_plans, lookup),
                ]
            };
            let keys: Vec<_> = keys
                .into_iter()
                .map(|(l, r)| (l, r, domains(l, r)))
                .collect();
            let left_slots: Vec<usize> = keys
                .iter()
                .filter_map(|(l, _, _)| {
                    goose_ir::properties::column_slot(l, &leaves[i].schema_ref())
                })
                .collect();
            let right_slots: Vec<usize> = keys
                .iter()
                .filter_map(|(_, r, _)| {
                    goose_ir::properties::column_slot(r, &leaves[j].schema_ref())
                })
                .collect();
            let unique_left = leaf_props[i].unique_on(&left_slots);
            let unique_right = leaf_props[j].unique_on(&right_slots);
            let has_unique_side = unique_left || unique_right;
            let limits = [i, j].map(|leaf| sources[leaf].output.upper_bound());
            let tuple_size = ei.base_rows.min(ej.base_rows);
            // A provably unique join side (e.g. GROUP BY / DISTINCT / single-row leaf)
            // bounds per-row multiplicity to <= 1, ruling out unknown M:N fanout risk.
            let uncertainty = if has_unique_side {
                None
            } else {
                match keys.as_slice() {
                    [(l, _, evidence)] => {
                        let size = column_id(l)
                            .and_then(|key| domain_sizes.get(&(i, key)).copied())
                            .unwrap_or(tuple_size);
                        uncertain_join(ei, ej, size, *evidence, limits)
                    }
                    // Marginal caps do not give a point for the joint tuple. With an
                    // incomplete composite key, use the same prior on the tuple domain.
                    keys if keys.iter().any(|(_, _, evidence)| {
                        evidence
                            .iter()
                            .any(|n| n.and_then(Estimate::point).is_none())
                    }) =>
                    {
                        uncertain_join(ei, ej, tuple_size, [None; 2], limits)
                    }
                    _ => None,
                }
            };
            let single_key = match keys.as_slice() {
                [(_, _, [Some(a), Some(b)])] => Some((*a, *b)),
                _ => None,
            };
            if let Some((a, b)) = single_key {
                for (child, parent, child_ndv, parent_ndv) in [(i, j, a, b), (j, i, b, a)] {
                    let parent_ndv = parent_ndv.costing_value();
                    if let Some(child_ndv) = child_ndv.point()
                        && child_ndv < parent_ndv
                        && parent_ndv as f64 >= estimates[parent].base_rows * 0.95
                    {
                        lookups.push(KeyLookup {
                            child,
                            parent,
                            child_ndv,
                            parent_ndv,
                        });
                    }
                }
            }
            if let Some(estimate) = uncertainty {
                // An uncertain single-key bridge into a larger unproven-unique relation
                // expands every row of the smaller side by `far.base_rows / domain`.
                // Recording it in `expansions` ensures subsets rooted at an even larger
                // fact table still price the bridge fanout until a cycle closes it.
                if !has_unique_side && let [(_, _, evidence)] = keys.as_slice() {
                    let left_unique_ndv = evidence[0]
                        .and_then(Estimate::point)
                        .is_some_and(|a| (a as f64) * 2. >= ei.base_rows);
                    let right_unique_ndv = evidence[1]
                        .and_then(Estimate::point)
                        .is_some_and(|b| (b as f64) * 2. >= ej.base_rows);
                    if !left_unique_ndv && !right_unique_ndv {
                        let base_min = ei.base_rows.min(ej.base_rows).max(1.);
                        let cap = evidence[0]
                            .and_then(Estimate::upper_bound)
                            .zip(evidence[1].and_then(Estimate::upper_bound))
                            .map(|(l, r)| l.max(r) as f64);
                        let measured_max = evidence
                            .iter()
                            .filter_map(|e| e.and_then(Estimate::point))
                            .max()
                            .map(|n| n.max(1) as f64);
                        let domain = cap
                            .map_or(base_min, |c| base_min.min(c))
                            .max(measured_max.unwrap_or(1.))
                            .max(1.);
                        if ei.base_rows.max(ej.base_rows) > domain * 1.05 {
                            expansions.push(KeyExpansion {
                                leaves: (i, j),
                                domain,
                                priced: estimate.risk_ratio(),
                            });
                        }
                    }
                }
                // A cap below both base cardinalities indicates repeated keys
                // on both sides. Keep ordinary dimension-key uncertainty intact.
                let cycle_edge = match keys.as_slice() {
                    [(l, r, _)] if estimate.capped_floor.source() == Provenance::KeyDomain => {
                        column_id(l).zip(column_id(r)).map(|columns| FanoutEdge {
                            left_leaf: i,
                            right_leaf: j,
                            fanout_key_cols: Some(columns),
                        })
                    }
                    _ => None,
                };
                risks.push(PairRisk {
                    pair: (1u64 << i) | (1u64 << j),
                    input_base: ei.base_rows.max(ej.base_rows).max(1.),
                    estimate,
                    cycle_edge: cycle_edge
                        .filter(|edge| has_independent_cycle(u64::MAX, edge, edges)),
                });
                return None;
            }
            let unique_side_bound = || {
                if !has_unique_side {
                    return None;
                }
                let uniform = uniform_join_estimate(ei, ej);
                let bound = match (unique_left, unique_right) {
                    (true, true) => ei.est_rows.min(ej.est_rows),
                    (true, false) => ej.est_rows,
                    (false, true) => ei.est_rows,
                    (false, false) => return None,
                }
                .max(1.0);
                (bound < uniform * 0.999).then(|| {
                    (
                        (bound / uniform).clamp(0.05, 1.0),
                        FactorModel::ForeignKey,
                        None,
                    )
                })
            };
            let mut ndvs = |l: &Expr, r: &Expr, values: [Option<Estimate<u64>>; 2]| {
                let [Some(a), Some(b)] = values else {
                    return None;
                };
                if capture {
                    inputs.push((l.to_string(), r.to_string(), a, b));
                }
                Some((a, b))
            };
            let measured = if let [(l, r, values)] = keys.as_slice() {
                ndvs(l, r, *values).and_then(|(a, b)| {
                    let ranges_overlap = || {
                        let Some(stats) = stats else {
                            return false;
                        };
                        let pair = key_range(&leaves[i], l, cte_plans, stats)
                            .zip(key_range(&leaves[j], r, cte_plans, stats));
                        pair.is_some_and(|((a, b), (c, d))| {
                            a.sql_partial_cmp(&d).is_some_and(|o| o.is_le())
                                && c.sql_partial_cmp(&b).is_some_and(|o| o.is_le())
                        })
                    };
                    let (factor, model) = single_key_factor(ei, ej, a, b, ranges_overlap)?;
                    let cols = column_id(l).zip(column_id(r));
                    Some((factor, model, cols, 0))
                })
            } else {
                let mut left_keys = HashSet::new();
                let mut right_keys = HashSet::new();
                let mut pairs: Vec<(f64, f64)> = Vec::with_capacity(keys.len());
                let mut ok = true;
                for (l, r, values) in keys {
                    let (Some(lid), Some(rid), Some((a, b))) =
                        (column_id(l), column_id(r), ndvs(l, r, values))
                    else {
                        ok = false;
                        break;
                    };
                    if !left_keys.insert(lid) || !right_keys.insert(rid) {
                        ok = false;
                        break;
                    }
                    let (a, b) = (a.costing_value(), b.costing_value());
                    // A near-key often has dependent attributes. Avoid multiplying their domains.
                    if a as f64 * 2. >= ei.base_rows || b as f64 * 2. >= ej.base_rows {
                        ok = false;
                        break;
                    }
                    pairs.push((a.max(1) as f64, b.max(1) as f64));
                }
                if ok {
                    pairs.sort_by(|(al, ar), (bl, br)| br.max(*bl).total_cmp(&ar.max(*al)));
                    let single_max = pairs.first().map_or(1., |(a, b)| a.max(*b)).max(1.);
                    let (comp_domain, _, _) =
                        goose_ir::stats::composite_join_domain(&pairs, ei.base_rows, ej.base_rows);
                    let domain = comp_domain.max(single_max).max(1.);
                    let ratio = ei.base_rows.min(ej.base_rows) / domain;
                    let extra_priced = if comp_domain > single_max {
                        pairs.len().saturating_sub(1)
                    } else {
                        0
                    };
                    Some((ratio.max(0.05), FactorModel::Composite, None, extra_priced))
                } else {
                    None
                }
            };
            let priced = measured
                .filter(|(_, model, ..)| *model == FactorModel::ManyToMany)
                .map_or(1., |(factor, ..)| factor.max(1.));
            if !has_unique_side
                && let Some((a, b)) = single_key.and_then(|(a, b)| a.point().zip(b.point()))
                && (a as f64) * 2. < ei.base_rows
                && (b as f64) * 2. < ej.base_rows
            {
                expansions.push(KeyExpansion {
                    leaves: (i, j),
                    domain: a.max(b).max(1) as f64,
                    priced,
                });
            }
            let (factor, model, fanout_key_cols, composite_extra_keys) =
                measured.or_else(|| {
                    unique_side_bound().map(|(factor, model, cols)| (factor, model, cols, 0))
                })?;
            Some(PairFactor {
                pair: (1u64 << i) | (1u64 << j),
                factor,
                model,
                inputs,
                edge: FanoutEdge {
                    left_leaf: i,
                    right_leaf: j,
                    fanout_key_cols: if model == FactorModel::ManyToMany {
                        fanout_key_cols
                    } else {
                        None
                    },
                },
                composite_extra_keys,
            })
        })
        .collect();
    PairPricing {
        factors,
        risks,
        expansions,
        lookups,
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn subset_estimates(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
) -> (Vec<usize>, Vec<f64>) {
    let (neighbors, rows, _) =
        price_subsets_with_residuals(ests, edges, &PairPricing::default(), None, &[]);
    (neighbors, rows)
}

#[cfg(feature = "test-utils")]
pub(crate) fn price_subsets(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    pricing: &PairPricing,
    sources: Option<&[RowEstimate]>,
) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
    price_subsets_with_residuals(ests, edges, pricing, sources, &[])
}

pub(crate) struct SubsetPricingInput<'a> {
    pub ests: &'a [CardinalityEstimate],
    pub edges: &'a [EquiEdge],
    pub pricing: &'a PairPricing,
    pub residuals: &'a [(u64, f64)],
    pub check_cycles: bool,
    pub track_priced_keys: bool,
}

pub(crate) struct SubsetRowPrice {
    pub rows: f64,
    pub priced_keys: usize,
    pub internal: usize,
    pub extra: usize,
    pub uncertain: bool,
}

/// Extra matches from a repeated-key equality that is the only path to one of
/// its inputs within `set`. Inside a cycle it filters an existing match instead.
fn bridge_expansion(
    set: u64,
    expansion: &KeyExpansion,
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    lookups: &[KeyLookup],
) -> f64 {
    let (i, j) = expansion.leaves;
    let pair = (1u64 << i) | (1u64 << j);
    if set & pair != pair {
        return 1.;
    }
    let mut root = i;
    let mut rest = set;
    while rest != 0 {
        let leaf = rest.trailing_zeros() as usize;
        if ests[leaf].base_rows > ests[root].base_rows {
            root = leaf;
        }
        rest &= rest - 1;
    }
    let mut reached = 1u64 << root;
    loop {
        let next = edges.iter().fold(reached, |seen, e| {
            let ends = (1u64 << e.left_leaf) | (1u64 << e.right_leaf);
            if ends != pair && set & ends == ends && seen & ends != 0 {
                seen | ends
            } else {
                seen
            }
        });
        if next == reached {
            break;
        }
        reached = next;
    }
    let far = match (reached & (1 << i) != 0, reached & (1 << j) != 0) {
        (true, false) => j,
        (false, true) => i,
        _ => return 1.,
    };
    let matches = (ests[far].base_rows / expansion.domain).max(1.);
    let mut factor = (matches / expansion.priced).max(1.);
    // A filter reaching a referenced relation through this link restricts it
    // like its own filter would, so the referenced keys can likewise overlap
    // the foreign key's values far more than a uniform draw over the parent.
    let near = if far == i { j } else { i };
    let selected = (ests[far].est_rows / ests[far].base_rows.max(1.)).min(1.);
    if selected < 1. && ests[near].est_rows >= ests[near].base_rows {
        let parent = CardinalityEstimate {
            est_rows: (ests[near].base_rows * selected * matches).min(ests[near].base_rows),
            ..ests[near]
        };
        factor *= lookups
            .iter()
            .filter(|l| l.parent == near && reached & (1 << l.child) != 0)
            .filter_map(|l| {
                let child = ests[l.child];
                let uniform = child.est_rows * parent.est_rows / parent.base_rows.max(1.);
                (uniform > 0.)
                    .then(|| foreign_key_overlap(child, parent, l.child_ndv, l.parent_ndv, uniform))
                    .flatten()
                    .map(|rows| (rows / uniform).max(1.))
            })
            .fold(1., f64::max);
    }
    factor
}

pub(crate) fn price_subset_mask_rows(
    set_u64: u64,
    input: &SubsetPricingInput<'_>,
    closed_pairs: &mut Vec<u64>,
) -> SubsetRowPrice {
    let SubsetPricingInput {
        ests,
        edges,
        pricing,
        residuals,
        check_cycles,
        track_priced_keys,
    } = *input;
    let mut base = 1.0_f64;
    let mut sel = 1.0_f64;
    let mut u = set_u64;
    while u != 0 {
        let i = u.trailing_zeros() as usize;
        let est = ests[i];
        base = base.max(est.base_rows);
        sel *= (est.est_rows / est.base_rows.max(1.0)).clamp(1e-6, 1.0);
        u &= u - 1;
    }
    let leaf_count = set_u64.count_ones() as usize;
    let internal = edges
        .iter()
        .filter(|e| set_u64 & (1u64 << e.left_leaf) != 0 && set_u64 & (1u64 << e.right_leaf) != 0)
        .count();
    let extra = internal.saturating_sub(leaf_count.saturating_sub(1));
    let mut priced_keys = 0;
    let mut composite_extra_keys = 0;
    for pf in &pricing.factors {
        if set_u64 & pf.pair == pf.pair {
            if check_cycles
                && pf.factor > 1.0
                && extra > 0
                && has_independent_cycle(set_u64, &pf.edge, edges)
            {
                continue;
            }
            sel *= pf.factor;
            composite_extra_keys += pf.composite_extra_keys;
            if track_priced_keys {
                priced_keys += pf.inputs.len();
            }
        }
    }
    let mut residual_factor = 1.0_f64;
    if !residuals.is_empty() {
        let mut app: Vec<f64> = residuals
            .iter()
            .filter(|&&(rmask, _)| rmask != 0 && (set_u64 & rmask) == rmask)
            .map(|&(_, s)| s)
            .collect();
        if !app.is_empty() {
            residual_factor = goose_ir::stats::combine_conjunctive_selectivities(&mut app);
        }
    }
    for expansion in &pricing.expansions {
        sel *= bridge_expansion(set_u64, expansion, ests, edges, &pricing.lookups);
    }
    let unpriced_extra = extra.saturating_sub(composite_extra_keys);
    let point = (base * sel * extra_key_selectivity(unpriced_extra) * residual_factor).max(1.0);
    closed_pairs.clear();
    let mut constrained_inputs = 0u64;
    if check_cycles && extra > 0 {
        for risk in &pricing.risks {
            if set_u64 & risk.pair == risk.pair
                && risk
                    .cycle_edge
                    .as_ref()
                    .is_some_and(|edge| has_independent_cycle(set_u64, edge, edges))
            {
                closed_pairs.push(risk.pair);
                if risk.input_base == base {
                    constrained_inputs |= risk.pair;
                }
            }
        }
    }
    let rows = pricing
        .risks
        .iter()
        .filter(|risk| set_u64 & risk.pair == risk.pair && !closed_pairs.contains(&risk.pair))
        .fold(point, |largest, risk| {
            let basis = if check_cycles && risk.pair & constrained_inputs != 0 {
                point * (risk.input_base / base)
            } else {
                point
            };
            largest.max(price_join_uncertainty(
                basis,
                std::iter::once(risk.estimate),
            ))
        });
    SubsetRowPrice {
        rows,
        priced_keys,
        internal,
        extra,
        uncertain: rows > point,
    }
}

pub(crate) fn price_subsets_with_residuals(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    pricing: &PairPricing,
    sources: Option<&[RowEstimate]>,
    residuals: &[(u64, f64)],
) -> (Vec<usize>, Vec<f64>, Vec<SubsetSource>) {
    let size = 1usize << ests.len();
    let mut origins = if sources.is_some() {
        vec![SubsetSource::Leaf; size]
    } else {
        Vec::new()
    };
    let default_inputs =
        sources
            .unwrap_or_default()
            .iter()
            .enumerate()
            .fold(0, |mask, (i, evidence)| {
                if evidence.uses_default() {
                    mask | (1 << i)
                } else {
                    mask
                }
            });
    let mut adjacency = vec![0; ests.len()];
    for edge in edges {
        adjacency[edge.left_leaf] |= 1 << edge.right_leaf;
        adjacency[edge.right_leaf] |= 1 << edge.left_leaf;
    }
    let mut neighbors = vec![0; size];
    let mut rows = vec![0.; size];
    let mut closed_pairs = Vec::new();
    let input = SubsetPricingInput {
        ests,
        edges,
        pricing,
        residuals,
        check_cycles: true,
        track_priced_keys: sources.is_some(),
    };
    for set in 1..size {
        let leaf = set.trailing_zeros() as usize;
        let rest = set & (set - 1);
        neighbors[set] = neighbors[rest] | adjacency[leaf];
        if rest == 0 {
            rows[set] = ests[leaf].est_rows;
            continue;
        }
        let price = price_subset_mask_rows(set as u64, &input, &mut closed_pairs);
        rows[set] = price.rows;
        if sources.is_some() {
            origins[set] = if price.uncertain {
                SubsetSource::Uncertain
            } else if price.priced_keys > 0
                && (set & default_inputs != 0
                    || price.priced_keys < price.internal
                    || price.extra > 0)
            {
                SubsetSource::Mixed
            } else if price.priced_keys > 0 {
                SubsetSource::Factors
            } else if set & default_inputs != 0 {
                SubsetSource::UniformDefaultInputs
            } else {
                SubsetSource::Uniform
            };
        }
    }
    (neighbors, rows, origins)
}
