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

//! Estimates and costs for grouping an input before the operator that consumes it.
//!
//! Logical rules and physical planning ask the same questions about a join input: how many
//! rows does its scan spine hold, what fraction survives, how many distinct keys remain. The
//! walks here run over [`ReductionInput`], so both plan representations share one answer.

use std::borrow::Cow;

use crate::BinaryOp;
use crate::ColumnId;
use crate::Expr;
use crate::JoinKind;
use crate::JoinType;
use crate::LogicalPlan;
use crate::Schema;
use crate::StatisticsProvider;
use crate::TableScanSpec;
use crate::stats::Estimate;
use crate::stats::cardinality::DEFAULT_BASE_ROWS;
use crate::stats::estimate_predicate_selectivity;
use crate::stats::literal_domain;
use crate::stats::scan_cardinality;

/// The parts of an operator that decide how many rows and distinct keys leave it.
pub enum InputNode<'a, P> {
    Scan(&'a TableScanSpec),
    Values(usize),
    Filter(&'a P, &'a Expr),
    Project(&'a P, &'a [Expr], &'a Schema),
    /// Moves rows between workers without changing them.
    Exchange(&'a P),
    /// Leading output columns are the grouping keys.
    Aggregate(&'a P, &'a [Expr], &'a Schema),
    /// `None` for joins that keep each left row and only append columns.
    Join(&'a P, &'a P, Option<JoinType>),
    Union(&'a [P], &'a Schema),
    /// Any other operator over one input.
    Unary {
        input: &'a P,
        reduces: bool,
    },
    /// A source without a scan. `rows` is `None` when its size is unknown.
    Leaf {
        rows: Option<u64>,
        reduces: bool,
    },
}

/// A plan representation the shared reduction estimates can walk.
pub trait ReductionInput: Sized {
    fn node(&self) -> InputNode<'_, Self>;
    fn output_schema(&self) -> Cow<'_, Schema>;

    /// Bound references keep their identity even when a projection changes their display name.
    /// Only hand-built, unbound references need an unambiguous schema lookup.
    fn bare_column(&self, expr: &Expr) -> Option<ColumnId> {
        let Expr::Column { id, .. } = expr else {
            return None;
        };
        if id.is_bound() {
            return Some(*id);
        }
        let schema = self.output_schema();
        let id = schema
            .field(crate::properties::column_slot(expr, &schema)?)
            .column_id();
        id.is_bound().then_some(id)
    }

    /// Equality keys of a join as `(left, right)` pairs, and whether another predicate remains.
    fn equi_keys(&self) -> (Cow<'_, [(Expr, Expr)]>, bool);
}

impl ReductionInput for LogicalPlan {
    fn node(&self) -> InputNode<'_, Self> {
        match self {
            Self::TableScan(spec) => InputNode::Scan(spec),
            Self::Values { rows, .. } => InputNode::Values(rows.len()),
            Self::Filter { input, predicate } => InputNode::Filter(input, predicate),
            Self::Project {
                input,
                exprs,
                schema,
            } => InputNode::Project(input, exprs, schema),
            Self::Aggregate {
                input,
                group_exprs,
                schema,
                ..
            } => InputNode::Aggregate(input, group_exprs, schema),
            Self::Join {
                left, right, kind, ..
            } => InputNode::Join(
                left,
                right,
                match kind {
                    JoinKind::Regular(join_type) => Some(*join_type),
                    JoinKind::Asof(_) | JoinKind::MarkIn(_) => None,
                },
            ),
            Self::Union { inputs, schema } => InputNode::Union(inputs, schema),
            Self::Window {
                input,
                partition_limit,
                ..
            } => InputNode::Unary {
                input,
                reduces: partition_limit.is_some(),
            },
            Self::Unnest { input, .. }
            | Self::Sort { input, .. }
            | Self::WithCtes { body: input, .. } => InputNode::Unary {
                input,
                reduces: false,
            },
            Self::Limit { input, .. } => InputNode::Unary {
                input,
                reduces: true,
            },
            Self::CteRef { .. } => InputNode::Leaf {
                rows: None,
                reduces: true,
            },
        }
    }

    fn output_schema(&self) -> Cow<'_, Schema> {
        self.schema_ref()
    }

    fn equi_keys(&self) -> (Cow<'_, [(Expr, Expr)]>, bool) {
        let Self::Join {
            left,
            right,
            condition,
            ..
        } = self
        else {
            return (Cow::Borrowed(&[]), false);
        };
        let (on, residual) = crate::split_join_condition(
            condition.as_ref(),
            &left.schema_ref(),
            &right.schema_ref(),
        );
        (Cow::Owned(on), residual.is_some())
    }
}

/// Unfiltered rows of the scans below `plan`. With `spine_only`, the walk stops at any
/// operator that a reduction of the input could not be pushed through.
pub fn base_rows<P: ReductionInput>(
    plan: &P,
    stats: &dyn StatisticsProvider,
    spine_only: bool,
) -> Option<u64> {
    match plan.node() {
        InputNode::Scan(spec) => stats
            .table_stats(&spec.table_name)?
            .num_rows
            .map(Estimate::costing_value),
        InputNode::Values(rows) => Some(rows as u64),
        InputNode::Filter(input, _)
        | InputNode::Project(input, ..)
        | InputNode::Exchange(input)
        | InputNode::Join(input, _, Some(JoinType::Inner)) => base_rows(input, stats, spine_only),
        InputNode::Union(inputs, _) if !inputs.is_empty() => {
            inputs.iter().try_fold(0u64, |total, input| {
                Some(total.saturating_add(base_rows(input, stats, spine_only)?))
            })
        }
        _ if spine_only => None,
        InputNode::Join(_, input, Some(JoinType::RightSemi))
        | InputNode::Join(input, ..)
        | InputNode::Aggregate(input, ..)
        | InputNode::Unary { input, .. } => base_rows(input, stats, false),
        InputNode::Union(..) => Some(0),
        InputNode::Leaf { rows, .. } => rows,
    }
}

/// Whether any operator between `plan` and its scans can drop rows.
pub fn has_filter_or_reduction<P: ReductionInput>(plan: &P) -> bool {
    match plan.node() {
        InputNode::Scan(spec) => !spec.filters.is_empty() || spec.limit.is_some(),
        InputNode::Values(_) => false,
        InputNode::Leaf { reduces, .. } => reduces,
        InputNode::Project(input, ..) | InputNode::Exchange(input) => {
            has_filter_or_reduction(input)
        }
        InputNode::Unary { input, reduces } => reduces || has_filter_or_reduction(input),
        InputNode::Union(inputs, _) => inputs.iter().any(has_filter_or_reduction),
        InputNode::Filter(..) | InputNode::Aggregate(..) | InputNode::Join(..) => true,
    }
}

/// An unfiltered dimension may itself be a tree of inner equijoins after join reordering.
/// Its duplicate matches still duplicate each grouped fact row.
pub fn unfiltered_dimension<P: ReductionInput>(plan: &P) -> bool {
    match plan.node() {
        InputNode::Join(left, right, Some(JoinType::Inner)) => {
            let (on, residual) = plan.equi_keys();
            !residual
                && !on.is_empty()
                && on
                    .iter()
                    .all(|(l, r)| left.bare_column(l).is_some() && right.bare_column(r).is_some())
                && unfiltered_dimension(left)
                && unfiltered_dimension(right)
        }
        InputNode::Project(input, ..) | InputNode::Exchange(input) => unfiltered_dimension(input),
        _ => !has_filter_or_reduction(plan),
    }
}

/// Follow filters, projections and exchanges, accumulating the filters' selectivity. A
/// predicate the scan already holds is charged once.
pub fn filter_input<P: ReductionInput>(mut plan: &P) -> (&P, f64) {
    let mut factor = 1.0;
    loop {
        plan = match plan.node() {
            InputNode::Filter(input, predicate) => {
                if !matches!(input.node(), InputNode::Scan(spec) if spec.filters.contains(predicate))
                {
                    factor *= estimate_predicate_selectivity(predicate);
                }
                input
            }
            InputNode::Project(input, ..) | InputNode::Exchange(input) => input,
            _ => return (plan, factor),
        };
    }
}

/// Fraction of the rows on the scan spine of `plan` that reach its output.
pub fn selectivity<P: ReductionInput>(plan: &P, stats: &dyn StatisticsProvider) -> f64 {
    let (node, factor) = filter_input(plan);
    let fraction = match node.node() {
        InputNode::Scan(spec) => {
            let matching = stats.split_equality_rows(&spec.table_name, &spec.filters);
            let fallback = Some(DEFAULT_BASE_ROWS);
            let c = scan_cardinality(spec, &spec.filters, Some(stats), matching, fallback)
                .expect("a fallback always yields a scan cardinality")
                .cardinality();
            (c.est_rows / c.base_rows.max(1.0)).clamp(0.0, 1.0)
        }
        InputNode::Join(
            left,
            right,
            Some(JoinType::Inner | JoinType::LeftSemi | JoinType::RightSemi),
        ) => {
            let flipped = base_rows(right, stats, true).unwrap_or(0)
                > base_rows(left, stats, true).unwrap_or(0);
            let (probe, build) = if flipped {
                (right, left)
            } else {
                (left, right)
            };
            let coverage = node
                .equi_keys()
                .0
                .iter()
                .filter_map(|(l, r)| {
                    let (p, b) = if flipped { (r, l) } else { (l, r) };
                    Some(
                        key_ndv(build, build.bare_column(b)?, stats)? as f64
                            / key_ndv(probe, probe.bare_column(p)?, stats)?.max(1) as f64,
                    )
                })
                .reduce(f64::min)
                .unwrap_or(1.0);
            selectivity(probe, stats) * (selectivity(build, stats) * coverage.max(1.0)).min(1.0)
        }
        InputNode::Join(
            kept,
            _,
            None
            | Some(
                JoinType::Left
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single,
            ),
        ) => selectivity(kept, stats),
        InputNode::Union(inputs, _) => {
            let mut total = 0.0;
            let mut selected = 0.0;
            for input in inputs {
                let Some(rows) =
                    base_rows(input, stats, true).or_else(|| base_rows(input, stats, false))
                else {
                    return factor;
                };
                let rows = rows as f64;
                total += rows;
                selected += rows * selectivity(input, stats);
            }
            if total > 0.0 {
                (selected / total).clamp(0.0, 1.0)
            } else {
                1.0
            }
        }
        _ => 1.0,
    };
    factor * fraction
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Domain {
    /// Distinct values stored in the source, restricted only by literal predicates.
    Source,
    /// Also bounded by the rows that survive the filters.
    Surviving,
    /// `Surviving` for the smaller side of each join and `Source` for the scan spine, whose
    /// filters the caller applies to the combined key.
    Composite,
}

/// Distinct values of a direct output column before row filters apply.
pub fn key_ndv<P: ReductionInput>(
    plan: &P,
    id: ColumnId,
    stats: &dyn StatisticsProvider,
) -> Option<u64> {
    column_domain(plan, id, stats, Domain::Source)
}

/// Distinct values of one column of a composite key. A joined dimension contributes no more
/// values than its surviving rows.
pub fn composite_key_ndv<P: ReductionInput>(
    plan: &P,
    id: ColumnId,
    stats: &dyn StatisticsProvider,
) -> Option<u64> {
    column_domain(plan, id, stats, Domain::Composite)
}

/// Check identity on each predicate before using the scan estimator to count its literals.
/// A filter above a join can constrain different columns with the same display name.
fn literal_cap<P: ReductionInput>(plan: &P, predicate: &Expr, id: ColumnId) -> Option<u64> {
    let column = match predicate {
        Expr::BinaryExpr {
            op, left, right, ..
        } if op.is_logical() => {
            let l = literal_cap(plan, left, id);
            let r = literal_cap(plan, right, id);
            return if *op == BinaryOp::And {
                l.into_iter().chain(r).min()
            } else {
                Some(l?.saturating_add(r?))
            };
        }
        Expr::BinaryExpr { left, right, .. } if matches!(**left, Expr::Literal(_)) => right,
        Expr::BinaryExpr { left, .. } => left,
        Expr::InList { expr, .. } => expr,
        _ => return None,
    };
    match column.as_ref() {
        Expr::Column { name, .. } if plan.bare_column(column) == Some(id) => {
            literal_domain(predicate, name)
        }
        _ => None,
    }
}

fn column_domain<P: ReductionInput>(
    plan: &P,
    id: ColumnId,
    stats: &dyn StatisticsProvider,
    domain: Domain,
) -> Option<u64> {
    if !id.is_bound() {
        return None;
    }
    let surviving = || {
        let rows = base_rows(plan, stats, false)? as f64 * selectivity(plan, stats);
        (rows > 0.0).then(|| rows.ceil() as u64)
    };
    let surviving = (domain == Domain::Surviving).then(surviving).flatten();
    match plan.node() {
        InputNode::Scan(spec) => {
            let slot = spec.schema.index_of_id(id)?;
            if !spec.scan_fields.is_empty() {
                if !spec
                    .scan_fields
                    .iter()
                    .any(|sf| sf.projection == crate::ColumnProjection::Full && sf.col == slot)
                {
                    return None;
                }
            } else if spec.projection.as_ref().is_some_and(|p| !p.contains(&slot)) {
                return None;
            }
            stats
                .distinct_estimate(&spec.table_name, &spec.schema.field(slot).name)
                .map(Estimate::costing_value)
                .into_iter()
                .chain(spec.filters.iter().filter_map(|e| literal_cap(plan, e, id)))
                .chain(surviving)
                .min()
        }
        InputNode::Filter(input, predicate) => column_domain(input, id, stats, domain)
            .into_iter()
            .chain(literal_cap(input, predicate, id))
            .chain(surviving)
            .min(),
        InputNode::Project(input, exprs, schema) | InputNode::Aggregate(input, exprs, schema) => {
            let source = input.bare_column(exprs.get(schema.index_of_id(id)?)?)?;
            column_domain(input, source, stats, domain)
        }
        InputNode::Exchange(input) => column_domain(input, id, stats, domain),
        InputNode::Join(left, right, _) => {
            let (source, other) = match (
                left.output_schema().index_of_id(id),
                right.output_schema().index_of_id(id),
            ) {
                (Some(_), None) => (left, right),
                (None, Some(_)) => (right, left),
                _ => return None,
            };
            let smaller = || {
                base_rows(source, stats, false)
                    .zip(base_rows(other, stats, false))
                    .is_some_and(|(source, other)| source < other)
            };
            let domain = if domain == Domain::Composite && smaller() {
                Domain::Surviving
            } else {
                domain
            };
            column_domain(source, id, stats, domain).or_else(|| base_rows(source, stats, true))
        }
        InputNode::Union(inputs, schema) if !inputs.is_empty() => {
            let slot = schema.index_of_id(id)?;
            inputs.iter().try_fold(0u64, |total, input| {
                let schema = input.output_schema();
                let field = schema.fields.get(slot)?;
                Some(total.saturating_add(column_domain(input, field.column_id(), stats, domain)?))
            })
        }
        _ => None,
    }
}

/// Groups left after a filter keeps `rows` of `base` source rows holding `groups` keys. A key
/// with `n/d` occurrences survives with probability `1 - (1 - f)^(n/d)`.
pub fn surviving_groups(groups: f64, rows: f64, base: f64) -> f64 {
    if rows < base && groups < base {
        -groups * ((-rows / base).ln_1p() * (base / groups)).exp_m1()
    } else {
        groups
    }
}

/// Rows up to which a dimension's join table stays in the L1 cache, so probing it costs little
/// next to hashing the same row into a group table.
pub const CACHED_DIMENSION_ROWS: u64 = 1_024;

/// Operator work per byte, relative to scanning a byte.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ReductionWeights {
    pub scan: f64,
    pub probe: f64,
    pub group_input: f64,
    /// Building and retaining group state.
    pub group_state: f64,
    /// The same for keys of at most 16 bytes, which use flat integer tables.
    pub compact_group_state: f64,
    /// Slowdown of a group table that needs over half of the memory limit.
    pub spill: f64,
}

impl Default for ReductionWeights {
    /// Release-build operator measurements, as recorded by the physical cost profile.
    fn default() -> Self {
        Self {
            scan: 1.0,
            probe: 0.4,
            group_input: 0.7,
            group_state: 13.0,
            compact_group_state: 4.0,
            spill: 3.5,
        }
    }
}

/// Whether deduplicating `key_width` bytes per row before a join costs less than carrying every
/// row through the join and the final deduplication, `joined_width` bytes per row.
///
/// Set semantics keep no aggregate state, and `groups` for a composite key is an upper bound
/// because its columns usually correlate. Compare only the bytes each plan is sure to touch.
pub fn distinct_is_cheaper(rows: f64, groups: f64, key_width: usize, joined_width: usize) -> bool {
    let joined = |rows: f64| rows * joined_width as f64;
    rows * key_width as f64 + joined(groups.min(rows)) < joined(rows)
}

/// A join input that could be grouped by its join and grouping keys before the join.
#[derive(Clone, Copy, Debug)]
pub struct JoinReduction {
    pub rows: f64,
    pub groups: f64,
    /// Join output without and with the reduction.
    pub joined_rows: f64,
    pub reduced_joined_rows: f64,
    /// Bytes per row of the keys grouped before the join, the final grouping keys, and the
    /// columns the other join side supplies.
    pub key_width: usize,
    pub final_width: usize,
    pub payload_width: usize,
    /// Aggregate state carried through grouping-set expansion. Zero without grouping sets.
    pub expanded_state_width: usize,
    /// The reduced plan groups again above the join within the same stage.
    pub regroups: bool,
    /// The final grouping keys determine every join key.
    pub keeps_join_keys: bool,
    /// The other side holds at most [`CACHED_DIMENSION_ROWS`] rows.
    pub cached_dimension: bool,
    pub memory_limit: Option<usize>,
}

impl JoinReduction {
    /// Whether grouping before the join costs less than grouping only after it. Building the
    /// other side's join table is common to both plans.
    pub fn is_cheaper(&self, weights: ReductionWeights) -> bool {
        let bytes = |rows: f64, width: usize| rows.max(1.0) * width.max(8) as f64;
        // One group table reading `input` bytes into `groups` entries.
        let table = |input: f64, groups: f64, width: usize, state_width: usize| {
            let weight = if width <= 16 && self.expanded_state_width == 0 {
                weights.compact_group_state
            } else {
                weights.group_state
            };
            let state = bytes(groups, width + state_width);
            let work = weights.group_input * input + weight * state;
            match self.memory_limit {
                Some(limit) if state > limit as f64 / 2.0 => weights.spill * work,
                _ => work,
            }
        };
        let groups = self.groups.min(self.rows).max(1.0);
        let fans_out = self.joined_rows > self.rows * 1.01;
        // A table that removes under a tenth of the rows cannot pay for itself.
        if groups >= self.rows * 0.90 && !fans_out {
            return false;
        }
        let expanded = self.expanded_state_width;
        let final_groups = groups.min(self.joined_rows.max(1.0));
        let final_table =
            |rows, width| table(bytes(rows, width), final_groups, self.final_width, 0);
        let joined = |rows| weights.scan * bytes(rows, self.payload_width);
        // Probing a cache-resident micro-dimension costs negligible random memory traffic,
        // so grouping before the join must pay for itself through payload or final-key width
        // savings rather than probe savings alone.
        let probe_weight = if self.cached_dimension {
            0.0
        } else {
            weights.probe
        };
        let probed = |rows| probe_weight * bytes(rows, self.key_width);
        let direct = probed(self.rows)
            + joined(self.joined_rows)
            + final_table(self.joined_rows, self.final_width + expanded);
        let input = bytes(self.rows, self.key_width + expanded);
        let mut reduced = table(input, groups, self.key_width, expanded)
            + probed(groups)
            + joined(self.reduced_joined_rows);
        if self.regroups {
            // A rollup over reduced rows merges states once more per level.
            let width = if expanded == 0 {
                self.final_width
            } else {
                2 * (self.final_width + expanded)
            };
            reduced += final_table(self.reduced_joined_rows, width);
        }
        reduced < direct
    }
}
