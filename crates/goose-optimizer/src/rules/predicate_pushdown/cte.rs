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

//! Narrows a shared definition to the rows its consumers keep.
//!
//! Every consumer of a definition `D` filters it by some `P_i`, so `D` only has to produce
//! rows satisfying `P_1 OR ... OR P_n`. The consumers keep their own filters, which leaves
//! two ways to change a result, and both are ruled out here:
//!
//! * An expression that can fail must still see every row it saw before. [`collect`] only gathers
//!   predicates that run before any such expression on the path from the consumer, so an operator
//!   above them never observes a row the restriction removes.
//! * An error inside `D` must not disappear. A materialized `D` therefore has to be infallible. An
//!   inlinable `D` may also contain arithmetic and aggregates that can overflow, provided nothing
//!   in it rejects an input value, such as a cast or a division. An overflow among rows that no
//!   consumer reads then goes unreported, as it does when a filter moves below a sum.
//!
//! The restriction then moves through `D` as an ordinary filter.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_function::expr_is_infallible;
use goose_ir::BinaryOp;
use goose_ir::CteDef;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::IrError;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::domain::ProvenDomain;
use goose_ir::memo::CteEnv;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanId;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::next_column_id;
use goose_ir::properties::LogicalProperties;
use goose_ir::properties::SchemaSlotIndex;
use goose_ir::properties::widen_domain;
use goose_ir::split_conjunction;
use goose_ir::split_conjunction_ref;
use goose_ir::tree::map_expr_children_infallible;

use crate::algebra::CteBlockAnalysis;
use crate::algebra::join_exprs_safe;
use crate::algebra::node_is_infallible;
use crate::rules::equivalence;
use crate::rules::predicate_pushdown::NodeMemoHint;
use crate::rules::predicate_pushdown::PushArgs;
use crate::rules::predicate_pushdown::PushCtx;
use crate::rules::predicate_pushdown::push::reserve_set_copies;
use crate::rules::predicate_pushdown::push_in_scope;
use crate::rules::predicate_pushdown::safety::MAX_PROJECTED_PREDICATE_BYTES;
use crate::rules::predicate_pushdown::safety::existing_filter_nodes;
use crate::rules::predicate_pushdown::safety::expr_is_non_volatile;
use crate::rules::predicate_pushdown::safety::expr_is_total_for_filter;
use crate::rules::predicate_pushdown::safety::predicate_bytes;
use crate::rules::predicate_pushdown::safety::project_siblings_crossable;
use crate::rules::predicate_pushdown::safety::schema_has_unique_legacy_keys;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_CTE_COLLECT_NODES;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_CTE_DEDUP_COMPARISONS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_CTE_REBOUND_COLUMNS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_CTE_SITE_INTERVALS;
use crate::support::bindings::ExprKey;
use crate::support::bindings::Replay;
use crate::support::bindings::column_id;
use crate::support::bindings::count_slot_fields;
use crate::support::bindings::map_columns;
use crate::support::bindings::single_slot;
use crate::support::disjunction::column_side_predicates;

const MAX_CTE_DISJUNCTS: usize = 8;
const MAX_CTE_DOMAIN_RANGES: usize = 8;
pub(crate) const MAX_CTE_PREDICATE_NODES: usize = 128;

pub(crate) fn expr_node_count(e: &Expr) -> usize {
    let mut count = 0;
    e.any_expr(&mut |_| {
        count += 1;
        count > MAX_CTE_PREDICATE_NODES
    });
    count
}

/// A definition after its own pushdown, with the context needed to push into it again.
pub(crate) struct Definition {
    pub(crate) id: PlanId,
    pub(crate) scope: ScopeId,
    pub(crate) allow_inverse: bool,
}

struct Consumer {
    schema: Schema,
    predicate: Option<Expr>,
}
type UseMap = HashMap<u64, Vec<Consumer>>;

/// Restricts each definition of one `WithCtes` to the rows its consumers keep. Later
/// definitions go first, so a restriction reaches earlier ones through them in one pass.
pub(crate) fn restrict_definitions(
    ctes: &mut [CteDef],
    states: &mut [Definition],
    (body, body_id): (&LogicalPlan, Option<PlanId>),
    enclosing: &HashMap<u64, &LogicalPlan>,
    ctx: &mut PushCtx<'_>,
    env: &CteEnv<'_>,
) -> Result<bool, IrError> {
    let mut uses = UseMap::new();
    collect(body, body_id, vec![], ctx.memo, &mut uses);
    let mut changed = false;
    for i in (0..ctes.len()).rev() {
        let (earlier, rest) = ctes.split_at_mut(i);
        let def = &mut rest[0];
        // A definition cannot see itself, so hide its facts while it is rewritten.
        let props = ctx.scope.remove(&def.id);
        ctx.structural_scope.remove(&def.id);
        if let (Some(consumers), Some(props)) = (uses.remove(&def.id), props)
            && (props.infallible || (!def.materialized && plan_only_overflows(&def.plan)))
            && let Some(bounds) = consumer_bounds(&def.plan, consumers, &props, ctx.scope)
        {
            let mut definitions = enclosing.clone();
            definitions.extend(earlier.iter().map(|d| (d.id, &d.plan)));
            definitions.remove(&def.id);
            let env_defs = earlier
                .iter()
                .zip(&*states)
                .map(|(d, s)| (d.id, s.id, s.scope, &d.plan))
                .collect();
            let env = CteEnv::push_defs(env, env_defs);
            if let Some((plan, id)) =
                push_bounds(&def.plan, &states[i], bounds, &definitions, ctx, &env)?
            {
                def.plan = plan;
                states[i].id = id;
                changed = true;
            }
        }
        collect(&def.plan, Some(states[i].id), vec![], ctx.memo, &mut uses);
    }
    Ok(changed)
}

/// Whether numeric overflow is the only error `plan` can raise. Definitions behind a
/// reference are judged on their own.
#[stacksafe::stacksafe]
fn plan_only_overflows(plan: &LogicalPlan) -> bool {
    let all = |input: &LogicalPlan, exprs: &[&[Expr]]| {
        let source = input.schema_ref();
        let mut exprs = exprs.iter().copied().flatten();
        exprs.all(|e| expr_only_overflows(e, &source))
    };
    let node_ok = match plan {
        LogicalPlan::CteRef { .. } | LogicalPlan::WithCtes { .. } => true,
        LogicalPlan::Filter { input, predicate } => all(input, &[std::slice::from_ref(predicate)]),
        LogicalPlan::Project { input, exprs, .. } => all(input, &[exprs]),
        LogicalPlan::Aggregate {
            input,
            group_exprs,
            aggr_exprs,
            ..
        } => all(input, &[group_exprs, aggr_exprs]),
        // Only a scalar-subquery join rejects an input, when a second row matches.
        LogicalPlan::Join {
            left,
            right,
            kind: JoinKind::Regular(kind),
            condition,
            ..
        } if *kind != JoinType::Single => {
            join_exprs_safe(&left.schema_ref(), &right.schema_ref(), condition.as_ref())
        }
        _ => node_is_infallible(plan, &HashMap::new()),
    };
    node_ok && plan.children().into_iter().all(plan_only_overflows)
}

/// Whether numeric overflow is the only error `expr` can raise. A column in place of each
/// computed operand isolates the errors of the operator itself.
#[stacksafe::stacksafe]
fn expr_only_overflows(expr: &Expr, schema: &Schema) -> bool {
    if expr_is_total_for_filter(expr, schema) {
        return true;
    }
    let operator_ok = match expr {
        Expr::Aggregate { .. } => true,
        Expr::BinaryExpr {
            op: BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul,
            ..
        } => expr.data_type(schema).is_ok_and(|ty| ty.is_numeric()),
        _ => {
            let mut operands = Schema::empty();
            let operator = map_expr_children_infallible(expr.clone(), |operand| {
                if matches!(operand, Expr::Literal(_)) {
                    return Transformed::no(operand);
                }
                let ty = operand.data_type(schema).unwrap_or(DataType::Null);
                let field =
                    Field::new(operands.len().to_string(), ty, true).with_id(next_column_id());
                let column = col_ref(&field);
                operands.fields.push(field);
                Transformed::yes(column)
            });
            expr_is_infallible(&operator.data, Some(&operands))
        }
    };
    operator_ok && !expr.any_child(|operand| !expr_only_overflows(operand, schema))
}

/// Pushes `bounds` into `producer` within the node budget. Substitution through computed
/// outputs can expand a predicate, so the budget applies to the filters that result. When
/// they do not all fit, the earlier bounds win.
fn push_bounds(
    producer: &LogicalPlan,
    state: &Definition,
    mut bounds: Vec<Expr>,
    definitions: &HashMap<u64, &LogicalPlan>,
    ctx: &mut PushCtx<'_>,
    env: &CteEnv<'_>,
) -> Result<Option<(LogicalPlan, PlanId)>, IrError> {
    let mut push = |predicate: Option<Expr>| -> Result<Option<(LogicalPlan, PlanId)>, IrError> {
        let Some(predicate) = predicate else {
            return Ok(None);
        };
        let filter = LogicalPlan::Filter {
            input: Box::new(producer.clone()),
            predicate,
        };
        // Proofs are keyed by node address, and an attempt can be dropped.
        let mut analysis = CteBlockAnalysis::default();
        let out = push_in_scope(
            filter,
            definitions,
            &mut PushCtx {
                scope: ctx.scope,
                structural_scope: ctx.structural_scope,
                analysis: &mut analysis,
                stats: ctx.stats,
                memo: ctx.memo,
            },
            PushArgs {
                allow_inverse: state.allow_inverse,
                need_props: false,
                known_child_nodes: None,
                hint: NodeMemoHint::FilterInput(state.id),
                scope_id: state.scope,
                env,
            },
        )?;
        let plan = out.plan.data;
        if existing_filter_nodes(&plan) > MAX_CTE_PREDICATE_NODES {
            return Ok(None);
        }
        let id = out.out_id.unwrap_or_else(|| ctx.memo.intern(&plan));
        Ok(Some((plan, id)))
    };
    let mut pushed = push(combine_conjunction(bounds.clone()))?;
    if pushed.is_none() && bounds.len() > 1 {
        let mut kept = Vec::with_capacity(bounds.len());
        for bound in bounds.drain(..) {
            kept.push(bound);
            if let Some(next) = push(combine_conjunction(kept.clone()))? {
                pushed = Some(next);
            } else {
                kept.pop();
            }
        }
    }
    Ok(pushed.filter(|(plan, _)| plan != producer))
}

/// Records every consumer below `plan` with the predicates its rows must satisfy before any
/// other expression reads them. Joins, aggregates and other operators start over: ordinary
/// pushdown has already moved what may cross them.
#[stacksafe::stacksafe]
fn collect(
    plan: &LogicalPlan,
    id: Option<PlanId>,
    restrictions: Vec<Expr>,
    memo: &PlanMemo,
    uses: &mut UseMap,
) {
    if id.is_some_and(|id| {
        !memo
            .features_of(id)
            .intersects(PlanFeatures::HAS_CTE.union(PlanFeatures::HAS_SUBQUERY_OR_OUTER))
    }) {
        return;
    }
    #[cfg(feature = "test-utils")]
    TEST_CTE_COLLECT_NODES.with(|c| c.set(c.get() + 1));
    plan.visit_direct_subqueries(&mut |sub| collect(sub, None, vec![], memo, uses));
    let child_ids = id.map_or(&[][..], |id| memo.child_ids_of(id));
    let first_id = child_ids.first().copied();
    match plan {
        LogicalPlan::CteRef { id, schema } => uses.entry(*id).or_default().push(Consumer {
            schema: schema.clone(),
            predicate: combine_conjunction(restrictions),
        }),
        LogicalPlan::WithCtes { ctes, body } => {
            collect(body, child_ids.last().copied(), restrictions, memo, uses);
            for (i, def) in ctes.iter().enumerate() {
                collect(&def.plan, child_ids.get(i).copied(), vec![], memo, uses);
            }
        }
        LogicalPlan::Filter { input, predicate } => {
            let restrictions = filter_restrictions(input, predicate, restrictions);
            collect(input, first_id, restrictions, memo, uses);
        }
        LogicalPlan::Project {
            input,
            exprs,
            schema,
        } => {
            let source = input.schema_ref();
            let restrictions =
                if restrictions.is_empty() || !project_siblings_crossable(exprs, &source, None) {
                    vec![]
                } else {
                    project_restrictions(&restrictions, schema, exprs)
                };
            collect(input, first_id, restrictions, memo, uses);
        }
        _ => {
            for (i, child) in plan.children().into_iter().enumerate() {
                collect(child, child_ids.get(i).copied(), vec![], memo, uses);
            }
        }
    }
}

/// Conjuncts that run before the first one that can fail. Once a conjunct can fail, rows
/// rejected `above` this filter have already been evaluated by it.
fn filter_restrictions(input: &LogicalPlan, predicate: &Expr, above: Vec<Expr>) -> Vec<Expr> {
    let schema = input.schema_ref();
    let parts = split_conjunction_ref(predicate);
    let index = (parts.len() > 1).then(|| SchemaSlotIndex::new(&schema));
    // The totality check resolves operand types too. For a single-slot restriction, give
    // it just the field that the input index resolved.
    let total = |e: &Expr| {
        if !expr_is_non_volatile(e) {
            return false;
        }
        if let Some(index) = &index
            && let Some(i) = single_slot(e, |c| index.unique_slot(c))
        {
            return expr_is_infallible(e, Some(&Schema::new(vec![schema.field(i).clone()])));
        }
        expr_is_infallible(e, Some(&schema))
    };
    let safe = parts.iter().take_while(|e| total(e)).count();
    if safe < parts.len() {
        return parts[..safe].iter().copied().cloned().collect();
    }
    let mut restrictions = above;
    restrictions.extend(parts.into_iter().cloned());
    restrictions
}

fn project_restrictions(restrictions: &[Expr], schema: &Schema, exprs: &[Expr]) -> Vec<Expr> {
    let index = SchemaSlotIndex::new(schema);
    restrictions
        .iter()
        .filter_map(|p| {
            map_columns(p, |c| {
                let e = exprs.get(index.unique_slot(c)?)?;
                matches!(e, Expr::Column { .. }).then(|| e.clone())
            })
        })
        .collect()
}

/// Rewrites a consumer predicate over the producer's columns. `None` when a column does not
/// replay the producer slot it reads.
fn rebind(
    predicate: &Expr,
    consumer: &Schema,
    replay: &Replay<'_>,
    producer_infallible: bool,
) -> Option<Expr> {
    let schema = replay.producer();
    let producer_index = replay.index();
    let agrees = replay.matches(consumer);
    count_slot_fields(consumer.len());
    let consumer_index = SchemaSlotIndex::new(consumer);
    map_columns(predicate, |c| {
        #[cfg(feature = "test-utils")]
        TEST_CTE_REBOUND_COLUMNS.with(|count| count.set(count.get() + 1));
        count_slot_fields(1);
        let i = consumer_index.unique_slot(c)?;
        if !agrees(i) {
            return None;
        }
        // Rebinding must not enable a new filter below a fallible producer,
        // except when the consumer carries fresh SSA ColumnIds with identical
        // name, type, and nullability at the same positional slot.
        if !producer_infallible {
            let id = column_id(c)?;
            count_slot_fields(2);
            let exact_same_key = producer_index.unique_slot(c) == Some(i)
                && producer_index.first_by_id(id) == Some(i)
                && schema.field(i).column_id() == id;
            let cf = consumer.field(i);
            let pf = schema.field(i);
            let fresh_ssa = cf.column_id().is_bound()
                && id == cf.column_id()
                && producer_index.first_by_id(id).is_none()
                && cf.name == pf.name
                && cf.data_type == pf.data_type
                && cf.nullable == pf.nullable;
            if !exact_same_key && !fresh_ssa {
                return None;
            }
        }
        count_slot_fields(1);
        producer_index.resolved_col_ref(i)
    })
}

/// Columns bounded at every site, each with the union of its site domains.
fn common_domains(sites: Vec<Expr>, index: &SchemaSlotIndex<'_>) -> BTreeMap<usize, ProvenDomain> {
    let mut domains = sites.into_iter().map(|site| {
        let mut site_domains = BTreeMap::<usize, ProvenDomain>::new();
        for term in split_conjunction_ref(&site) {
            let Some((i, d)) = ProvenDomain::from_predicate_with_index(term, index) else {
                continue;
            };
            let d = widen_domain(d, MAX_CTE_DOMAIN_RANGES);
            site_domains
                .entry(i)
                .and_modify(|old| {
                    #[cfg(feature = "test-utils")]
                    TEST_CTE_SITE_INTERVALS.with(|c| {
                        c.set(c.get() + old.ranges().len() + d.ranges().len());
                    });
                    *old = widen_domain(old.intersect(&d), MAX_CTE_DOMAIN_RANGES);
                })
                .or_insert(d);
        }
        site_domains
    });
    let mut common = domains.next().unwrap_or_default();
    for site in domains {
        common.retain(|i, old| {
            let Some(other) = site.get(i) else {
                return false;
            };
            *old = widen_domain(old.union(other), MAX_CTE_DOMAIN_RANGES);
            true
        });
    }
    common
}

/// Predicates implied by the disjunction of all consumer filters that `plan` does not
/// already enforce, strongest first. `None` when a consumer reads unrestricted rows.
fn consumer_bounds(
    plan: &LogicalPlan,
    consumers: Vec<Consumer>,
    props: &LogicalProperties,
    scope: &mut HashMap<u64, LogicalProperties>,
) -> Option<Vec<Expr>> {
    let schema = plan.schema();
    if !props.infallible && !schema_has_unique_legacy_keys(&schema) {
        return None;
    }
    let mut unique = Vec::new();
    let mut unique_keys = Vec::new();
    let mut sites = Vec::with_capacity(consumers.len());
    let replay = Replay::new(&schema);
    for site in consumers {
        if site.schema.len() != schema.len() {
            return None;
        }
        let p = rebind(&site.predicate?, &site.schema, &replay, props.infallible)?;
        // One extra distinct predicate rules out building an OR. Domain
        // union is idempotent, so it can still consume all sites below.
        if unique.len() <= MAX_CTE_DISJUNCTS {
            let key = ExprKey::with_index(&p, replay.index())?;
            if !unique_keys.iter().any(|u| {
                #[cfg(feature = "test-utils")]
                TEST_CTE_DEDUP_COMPARISONS.with(|c| c.set(c.get() + 1));
                u == &key
            }) {
                unique_keys.push(key);
                unique.push(p.clone());
            }
        }
        sites.push(p);
    }
    let index = replay.index();
    let mut implied = |p: &Expr| {
        ProvenDomain::from_predicate_with_index(p, index)
            .is_some_and(|(i, d)| props.domain(i).is_some_and(|old| old.is_subset_of(&d)))
            || equivalence::enforced(plan, p, scope) != equivalence::Enforced::No
    };
    let mut nodes = existing_filter_nodes(plan);
    let mut keys = HashSet::new();
    let mut bounds = Vec::new();
    // Returns whether the budget has room for another bound.
    let mut add = |bound: Expr, implied: &mut dyn FnMut(&Expr) -> bool| -> bool {
        let size = usize::from(nodes != 0) + expr_node_count(&bound);
        if nodes + size <= MAX_CTE_PREDICATE_NODES
            && fits_every_copy(plan, &bound)
            && expr_is_infallible(&bound, Some(&schema))
            && !implied(&bound)
            && ExprKey::with_index(&bound, index).is_some_and(|k| keys.insert(k))
        {
            nodes += size;
            bounds.push(bound);
        }
        nodes < MAX_CTE_PREDICATE_NODES
    };
    if unique.len() == 1 {
        for term in split_conjunction(unique.pop()?) {
            if !add(term, &mut implied) {
                break;
            }
        }
        return (!bounds.is_empty()).then_some(bounds);
    }
    let mut has_budget = true;
    if unique.len() <= MAX_CTE_DISJUNCTS {
        unique.sort_by_cached_key(ToString::to_string);
        let or = unique.into_iter().reduce(Expr::or)?;
        let small = expr_node_count(&or) <= MAX_CTE_PREDICATE_NODES;
        // A large OR can still supply small per-column predicates. Avoid
        // rebuilding its entire domain just to test the oversized OR.
        if !small || !implied(&or) {
            has_budget = !small || add(or.clone(), &mut implied);
            let columns = column_side_predicates(
                &or,
                &schema,
                props.infallible,
                MAX_CTE_PREDICATE_NODES * MAX_CTE_DISJUNCTS,
            );
            has_budget = has_budget && columns.into_iter().all(|b| add(b, &mut implied));
        }
    }
    if has_budget && props.infallible {
        for (i, domain) in common_domains(sites, index) {
            count_slot_fields(1);
            let Some(col) = index.resolved_col_ref(i) else {
                continue;
            };
            if !equivalence::domain_bounds(col, &domain)
                .into_iter()
                .all(|b| add(b, &mut implied))
            {
                break;
            }
        }
    }
    (!bounds.is_empty()).then_some(bounds)
}

/// Whether set operations below `plan` can each take a copy of `predicate`.
fn fits_every_copy(plan: &LogicalPlan, predicate: &Expr) -> bool {
    let mut copies = MAX_PROJECTED_PREDICATE_BYTES / predicate_bytes(predicate);
    reserve_set_copies(plan, &mut copies).is_ok()
}
