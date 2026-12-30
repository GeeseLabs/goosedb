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
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_ref;
use goose_ir::combine_conjunction;
use goose_ir::properties::NumericBound;
use goose_ir::properties::expr_numeric_bound;
use goose_ir::properties::expr_supports_numeric_bound;
use goose_ir::split_conjunction_ref;
use goose_ir::stats::CardinalityEstimate;
use goose_ir::stats::RowEstimate;
use goose_ir::stats::estimate_predicate_selectivity;

use crate::rules::join_reorder::Candidate;
use crate::rules::join_reorder::Context;
use crate::rules::join_reorder::EquiEdge;
use crate::rules::join_reorder::JoinCostModel;
use crate::rules::join_reorder::JoinTrace;
use crate::rules::join_reorder::JoinTree;
use crate::rules::join_reorder::PlanNodes;
use crate::rules::join_reorder::PricedSubset;
use crate::rules::join_reorder::SubsetSource;
use crate::rules::join_reorder::cost::SearchPath;
use crate::rules::join_reorder::cost::join_plan_cost;
use crate::rules::join_reorder::cost::price_join_pairs;
use crate::rules::join_reorder::cost::price_subsets_with_residuals;
use crate::rules::join_reorder::equivalent;
use crate::rules::join_reorder::estimated_leaf_layout;
use crate::rules::join_reorder::graph::Bridge;
use crate::rules::join_reorder::graph::JoinRegion;
use crate::rules::join_reorder::graph::VisitedLeaves;
use crate::rules::join_reorder::graph::abandon;
use crate::rules::join_reorder::graph::components;
use crate::rules::join_reorder::graph::covered_by;
use crate::rules::join_reorder::graph::graft_optimized_leaves;
use crate::rules::join_reorder::graph::same_join_structure_root;
use crate::rules::join_reorder::graph::select_bridges;
use crate::rules::join_reorder::graph::single_owner_leaf;
use crate::rules::join_reorder::idp;
use crate::rules::join_reorder::partitioned;
use crate::rules::join_reorder::reorder;
use crate::support::bindings::column_id;

pub(crate) fn reorder_component(
    orig_plan: LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
    visited: &mut VisitedLeaves,
) -> Result<Transformed<LogicalPlan>, goose_ir::IrError> {
    let mut search = |opaque: &PlanNodes| {
        region_candidate(
            &orig_plan, cx, cte_plans, cte_ests, desired, opaque, visited,
        )
    };
    let Some(mut best) = search(&PlanNodes::new())? else {
        return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
    };
    if best.guard_cost {
        let work = |p: &LogicalPlan| join_plan_cost(p, cx.stats, cte_plans, cte_ests).work;
        let flat = work(&best.plan);
        let flat_delays = best.delayed.clone();
        let Some((selected, candidate)) = select_bridges(best, flat, |nodes| {
            cx.report(|out| writeln!(out, "opaque bridge baseline nodes={}", nodes.len()).unwrap());
            Ok(search(nodes)?.map(|trial| {
                let cost = work(&trial.plan);
                (trial, cost)
            }))
        })?
        else {
            cx.report(|out| writeln!(out, "join retained reason=missing bridge baseline").unwrap());
            return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
        };
        best = selected;
        let original = if visited.values().any(Option::is_some) {
            work(&graft_optimized_leaves(&orig_plan, visited)?)
        } else {
            work(&orig_plan)
        };
        // Do not move a residual across a product to save a fraction of one cache line.
        let accepted = original - candidate >= 1.;
        cx.report(|out| {
            if !flat_delays.is_empty() {
                let winner = if best.delayed == flat_delays {
                    "flattened"
                } else {
                    "opaque"
                };
                writeln!(
                    out,
                    "bridge work flattened={flat} selected={candidate} preferred={winner}"
                )
                .unwrap();
            }
            writeln!(
                out,
                "join work original={original} candidate={candidate} accepted={accepted}"
            )
            .unwrap()
        });
        if !accepted {
            return abandon(orig_plan, cx, cte_plans, cte_ests, visited);
        }
    }
    if same_join_structure_root(&best.plan, &orig_plan, visited) {
        if !visited.values().any(Option::is_some) {
            return Ok(Transformed::no(orig_plan));
        }
        let grafted = graft_optimized_leaves(&orig_plan, visited)?;
        return Ok(Transformed {
            transformed: grafted != orig_plan,
            data: grafted,
        });
    }
    Ok(Transformed {
        transformed: best.plan != orig_plan,
        data: best.plan,
    })
}

fn region_candidate(
    orig_plan: &LogicalPlan,
    cx: Context,
    cte_plans: &HashMap<u64, &LogicalPlan>,
    cte_ests: &HashMap<u64, RowEstimate>,
    desired: &[ColumnId],
    opaque: &PlanNodes,
    optimized: &mut VisitedLeaves,
) -> Result<Option<Candidate>, goose_ir::IrError> {
    let stats = cx.stats;
    let reject = |reason: &str| {
        cx.report(|out| writeln!(out, "join path=abandoned reason={reason}").unwrap());
        Ok(None)
    };
    let orig_schema = orig_plan.schema();
    let mut region = JoinRegion::default();
    let root_remap = region
        .collect(orig_plan, opaque)
        .expect("root is an inner or cross join");
    let JoinRegion {
        leaves: leaf_refs,
        on: raw_on,
        filters: raw_filter_refs,
        aliases,
    } = region;
    let root = std::ptr::from_ref(orig_plan);
    if cx.admission
        && (!(3..=12).contains(&leaf_refs.len())
            || leaf_refs.iter().any(|p| admission_leaf(p).is_none()))
    {
        return reject("admission constraints");
    }
    let mut filters = Vec::new();
    let mut final_filter = None;
    let mut bridges = Vec::new();
    let mut owners = HashMap::new();
    let groups = {
        // Require pairwise-disjoint bound leaf ColumnIds so references never collide.
        for (i, leaf) in leaf_refs.iter().enumerate() {
            for field in &leaf.schema_ref().fields {
                let id = field.column_id();
                if !id.is_bound() || owners.insert(id, i).is_some() {
                    return reject("ambiguous column ownership");
                }
            }
        }
        // Flattening erases projection scopes. A name introduced on one side
        // must never redirect a sibling output or a residual on the other side.
        let mut seen = HashSet::new();
        for key in aliases {
            if owners.contains_key(&key) || !seen.insert(key) {
                return reject("ambiguous projection alias");
            }
        }
        if !root_remap.is_empty() {
            seen.clear();
            for field in &orig_schema.fields {
                let key = field.column_id();
                if !key.is_bound() {
                    return reject("ambiguous output mapping");
                }
                let source = root_remap.get(&key).and_then(column_id).unwrap_or(key);
                if !seen.insert(key) || !owners.contains_key(&source) {
                    return reject("ambiguous output mapping");
                }
            }
        }
        // Preflight every key and required residual before any domain lookup.
        // Even one lookup may scan an entire in-memory column.
        let mut edges = Vec::with_capacity(raw_on.len());
        for (left_expr, right_expr) in raw_on {
            let pair = single_owner_leaf(&left_expr, &owners)
                .zip(single_owner_leaf(&right_expr, &owners))
                .filter(|(l, r)| l != r);
            let Some((left_leaf, right_leaf)) = pair else {
                return reject("key ownership");
            };
            if [(left_leaf, &left_expr), (right_leaf, &right_expr)]
                .into_iter()
                .any(|(owner, e)| {
                    !e.is_deterministic_scalar()
                        || (!e.is_infallible()
                            && !expr_supports_numeric_bound(
                                e,
                                &leaf_refs[owner].schema_ref(),
                                false,
                            ))
                })
            {
                return reject("fallible join expression");
            }
            edges.push(EquiEdge {
                left_leaf,
                right_leaf,
                left_expr,
                right_expr,
            });
        }
        // A protected input can contain the region's only equality.
        // Price the remaining singleton components in the retry.
        if edges.is_empty() && opaque.is_empty() {
            return reject("disconnected equijoin graph");
        }
        // A residual can span leaves. Resolve each slot against its own input,
        // never against facts implied by another edge or residual.
        let schema = std::cell::LazyCell::new(|| {
            Schema::new(
                leaf_refs
                    .iter()
                    .flat_map(|p| p.schema_ref().fields.clone())
                    .collect(),
            )
        });
        let supported_filter = |expr: &Expr| {
            if !expr.is_deterministic_scalar() {
                return false;
            }
            if expr.is_infallible() {
                return true;
            }
            let Expr::BinaryExpr {
                left, op, right, ..
            } = expr
            else {
                return false;
            };
            op.is_comparison()
                && left.get_type().is_integer()
                && left.get_type() == right.get_type()
                && [left, right]
                    .into_iter()
                    .all(|e| expr_supports_numeric_bound(e, &schema, false))
        };
        let mut residuals = Vec::new();
        let mut connectivity = std::cell::LazyCell::new(|| {
            let mut eq = crate::algebra::EquivClasses::new();
            for i in 0..leaf_refs.len() {
                eq.add(i);
            }
            eq
        });
        let mut through = 0;
        for residual in raw_filter_refs {
            let part_refs = split_conjunction_ref(&residual.predicate);
            if !part_refs.iter().copied().all(supported_filter) {
                if residual.node == root {
                    final_filter = Some(residual.predicate);
                    continue;
                }
                return reject("fallible join expression");
            }
            let parts: Vec<Expr> = part_refs.into_iter().cloned().collect();
            if residual.node != root {
                // Postorder edges from earlier siblings are disjoint. This prefix
                // includes the current join's edges but no ancestor equalities.
                for edge in &edges[through..residual.edge_count] {
                    connectivity.union(edge.left_leaf, edge.right_leaf);
                }
                through = residual.edge_count;
                for part in &parts {
                    let mut refs = HashSet::new();
                    part.referenced_column_ids(&mut refs);
                    let mut groups = refs
                        .iter()
                        .filter_map(|key| owners.get(key).map(|&i| connectivity.find(i)));
                    if let Some(first) = groups.next()
                        && groups.any(|g| g != first)
                    {
                        bridges.push(Bridge {
                            node: residual.node,
                            refs,
                            subtree_leaves: residual.subtree_leaves.clone(),
                        });
                    }
                }
            }
            residuals.push((residual, parts));
        }
        let groups = components(leaf_refs.len(), edges);
        if cx.admission && groups.len() > 1 {
            return reject("disconnected equijoin graph");
        }
        if groups.len() == 1 && final_filter.is_some() {
            return reject("fallible join expression");
        }

        // Only structurally eligible regions can reach the statistics provider.
        let bounds = crate::algebra::BoundLookup::new(stats, cte_plans);
        let safe = |expr: &Expr, owner: usize| {
            let leaf = leaf_refs[owner];
            expr.is_deterministic_scalar()
                && (expr.is_infallible()
                    || matches!(
                        expr_numeric_bound(expr, &leaf.schema_ref(), false, &|slot| bounds
                            .column(leaf, slot)),
                        Some(NumericBound::Integer(..))
                    ))
        };
        for (indices, edges) in &groups {
            if edges.iter().any(|edge| {
                !safe(&edge.left_expr, indices[edge.left_leaf])
                    || !safe(&edge.right_expr, indices[edge.right_leaf])
            }) {
                return reject("fallible join expression");
            }
        }
        let safe_filter = |expr: &Expr| {
            if !expr.is_deterministic_scalar() {
                return false;
            }
            if expr.is_infallible() {
                return true;
            }
            let Expr::BinaryExpr { left, right, .. } = expr else {
                return false;
            };
            [left, right].into_iter().all(|e| {
                matches!(
                    expr_numeric_bound(e, &schema, false, &|i| {
                        let key = schema.field(i).column_id();
                        let leaf = leaf_refs[*owners.get(&key)?];
                        bounds.column(leaf, leaf.schema_ref().index_of_id(key)?)
                    }),
                    Some(NumericBound::Integer(..))
                )
            })
        };
        for (residual, parts) in residuals {
            if parts.iter().all(safe_filter) {
                filters.extend(parts);
            } else if residual.node == root && groups.len() > 1 {
                // Preserve short circuiting and evaluate on exactly the original matches.
                final_filter = Some(residual.predicate);
            } else {
                return reject("fallible join expression");
            }
        }
        groups
    };
    let component_count = groups.len();
    let disconnected = component_count > 1;
    let target: Vec<_> = desired
        .iter()
        .filter(|_| !disconnected)
        .map(|key| root_remap.get(key).and_then(column_id).unwrap_or(*key))
        .collect();
    let guard_cost = disconnected || !bridges.is_empty();
    let mut leaf_nodes = PlanNodes::new();
    let mut plans = Vec::with_capacity(groups.len());
    for (indices, edges) in groups {
        let leaves = indices
            .iter()
            .map(|&i| {
                let leaf = leaf_refs[i];
                let node = std::ptr::from_ref(leaf);
                // Both a protected subtree and an independently retried
                // child can include leaves from an earlier search.
                if !opaque.is_empty() || optimized.contains_key(&node) {
                    return graft_optimized_leaves(leaf, optimized);
                }
                let child = reorder(leaf.clone(), cx, cte_plans, cte_ests, &[])?;
                optimized.insert(node, child.transformed.then(|| child.data.clone()));
                Ok::<_, goose_ir::IrError>(child.data)
            })
            .collect::<Result<Vec<_>, _>>()?;
        // Map component-internal residual non-equi predicates to local leaf bitmasks
        // so subset costing accounts for cross-table non-equi selectivity without
        // disabling equivalent equality-basis enumeration.
        let mut comp_owners = HashMap::new();
        for (local_i, &orig_i) in indices.iter().enumerate() {
            for field in &leaf_refs[orig_i].schema_ref().fields {
                let id = field.column_id();
                if id.is_bound() {
                    comp_owners.insert(id, local_i);
                }
            }
        }
        let mut comp_residuals: Vec<(u64, f64)> = Vec::new();
        for f in &filters {
            let mut ids = HashSet::new();
            f.referenced_column_ids(&mut ids);
            if ids.is_empty() {
                continue;
            }
            let mut mask = 0u64;
            let mut all_local = true;
            for id in ids {
                if let Some(&local_i) = comp_owners.get(&id) {
                    if local_i < 64 {
                        mask |= 1u64 << local_i;
                    } else {
                        all_local = false;
                        break;
                    }
                } else {
                    all_local = false;
                    break;
                }
            }
            if all_local && mask.count_ones() >= 2 {
                comp_residuals.push((mask, estimate_predicate_selectivity(f)));
            }
        }
        let (tree, edges) = if leaves.len() == 1 {
            (JoinTree::Leaf(0), edges)
        } else if let Some(result) = search_connected(
            ConnectedSearchInput {
                leaves: &leaves,
                residuals: &comp_residuals,
                allow_equivalents: true,
                cx,
                cte_plans,
                cte_ests,
                desired: &target,
            },
            edges,
        ) {
            result
        } else {
            return reject("no legal tree");
        };
        let mut available = leaves
            .into_iter()
            .map(|plan| {
                let leaf = Box::new(plan);
                if !bridges.is_empty() {
                    leaf_nodes.insert(std::ptr::from_ref(leaf.as_ref()));
                }
                Some(leaf)
            })
            .collect::<Vec<_>>();
        let plan = tree.build(&mut available, &edges, &mut filters).0;
        let rows = if disconnected {
            cx.estimate(&plan, cte_plans, cte_ests)
                .cardinality()
                .est_rows
        } else {
            0.0
        };
        plans.push((rows, plan));
    }
    if disconnected {
        plans.sort_by(|a, b| a.0.total_cmp(&b.0));
    }
    let mut plan = *plans
        .into_iter()
        .map(|(_, p)| p)
        .reduce(|left, right| join_inputs(left, right, Vec::new(), &mut filters))
        .unwrap();
    if !filters.is_empty() {
        return reject("unplaced residual");
    }
    if let Some(predicate) = final_filter {
        if !covered_by(&predicate, &plan.schema_ref()) {
            return reject("unplaced residual");
        }
        plan = LogicalPlan::Filter {
            input: Box::new(plan),
            predicate,
        };
    }
    let mut delayed = Vec::new();
    let mut unknown = PlanNodes::new();
    for bridge in &bridges {
        match bridge.delayed(&plan, &leaf_nodes, &owners, stats, cte_plans) {
            Ok(false) => continue,
            Ok(true) => {}
            Err(reason) => {
                cx.report(|out| writeln!(out, "join candidate rejected reason={reason}").unwrap());
                unknown.insert(bridge.node);
            }
        }
        // Conjuncts of a single node are contiguous in collection order.
        if delayed.last() != Some(&bridge.node) {
            delayed.push(bridge.node);
        }
    }
    if disconnected {
        cx.report(|out| writeln!(out, "join path=cross components={component_count}").unwrap());
    }
    let plan = if root_remap.is_empty() && plan.schema() == orig_schema {
        plan
    } else {
        let exprs = orig_schema
            .fields
            .iter()
            .map(|f| {
                root_remap
                    .get(&f.column_id())
                    .cloned()
                    .unwrap_or_else(|| col_ref(f))
            })
            .collect();
        LogicalPlan::Project {
            input: Box::new(plan),
            exprs,
            schema: orig_schema,
        }
    };
    Ok(Some(Candidate {
        plan,
        guard_cost,
        delayed,
        unknown,
    }))
}

struct ConnectedSearchInput<'a, 'c, 'p> {
    leaves: &'a [LogicalPlan],
    residuals: &'a [(u64, f64)],
    allow_equivalents: bool,
    cx: Context<'c>,
    cte_plans: &'a HashMap<u64, &'p LogicalPlan>,
    cte_ests: &'a HashMap<u64, RowEstimate>,
    desired: &'a [ColumnId],
}

fn search_connected(
    input: ConnectedSearchInput<'_, '_, '_>,
    mut edges: Vec<EquiEdge>,
) -> Option<(JoinTree, Vec<EquiEdge>)> {
    let ConnectedSearchInput {
        leaves,
        residuals,
        allow_equivalents,
        cx,
        cte_plans,
        cte_ests,
        desired,
    } = input;
    let stats = cx.stats;
    let sources: Vec<_> = leaves
        .iter()
        .map(|leaf| cx.estimate(leaf, cte_plans, cte_ests))
        .collect();
    let ests: Vec<_> = sources.iter().map(|e| e.cardinality()).collect();
    let path = match leaves.len() {
        2 => SearchPath::Binary,
        _ if cx.admission => SearchPath::Admission,
        3..=12 => SearchPath::Enumerate,
        _ => SearchPath::Greedy,
    };
    if let Some(trace) = cx.trace {
        let mut trace = trace.borrow_mut();
        let component = trace.scan_components.len();
        trace.scan_components.push(
            leaves
                .iter()
                .map(|p| scan_leaf(p).map(|(_, table)| table.to_owned()))
                .collect(),
        );
        writeln!(
            trace.text,
            "join component={component} path={} leaves={}",
            path.label(),
            leaves.len()
        )
        .unwrap();
    }
    cx.report(|out| {
        for (i, ((leaf, est), evidence)) in leaves.iter().zip(&ests).zip(&sources).enumerate() {
            let table = admission_leaf(leaf).unwrap_or("<subplan>");
            writeln!(
                out,
                "leaf id={i} table={table} base={} rows={} base_evidence={} rows_evidence={}",
                est.base_rows, est.est_rows, evidence.base, evidence.output
            )
            .unwrap();
        }
        for edge in &edges {
            writeln!(
                out,
                "edge left={} right={} keys={}={}",
                edge.left_leaf, edge.right_leaf, edge.left_expr, edge.right_expr
            )
            .unwrap();
        }
    });
    let price_pairs = |edges: &[EquiEdge]| {
        price_join_pairs(
            leaves,
            &ests,
            &sources,
            edges,
            stats,
            cte_plans,
            cx.trace.is_some(),
        )
    };
    let tree = match path {
        SearchPath::Binary => {
            // The two orientations share the same output distribution. Only
            // materialize its evidence if the caller asks for a trace.
            cx.report(|out| price_pairs(&edges).write_risks(out, 0));
            // Output work cancels. Keep the right build on ties without
            // requesting key statistics to estimate the shared result.
            let work = |build: usize, probe: usize| {
                JoinCostModel::default().estimate_hash_join_cost(
                    ests[build].est_rows,
                    leaves[build].schema_ref().nominal_row_bytes(),
                    ests[probe].est_rows,
                    0.,
                    0,
                )
            };
            // Equal fallback counts provide no cardinality evidence for a swap.
            let unmeasured_tie =
                ests[0].est_rows == ests[1].est_rows && sources.iter().all(|e| e.uses_default());
            let (probe, build) = if !unmeasured_tie && work(0, 1) < work(1, 0) {
                (1, 0)
            } else {
                (0, 1)
            };
            Some(JoinTree::join(JoinTree::Leaf(probe), JoinTree::Leaf(build)))
        }
        SearchPath::Admission => {
            if allow_equivalents {
                equivalent::prepare_bases(leaves, &mut edges, Some(&ests));
            }
            admission_tree(leaves, &ests, &edges)
        }
        SearchPath::Enumerate => {
            let alternatives = if allow_equivalents {
                equivalent::bases(leaves, &mut edges)
            } else {
                Vec::new()
            };
            let mut evidence = cx.trace.map(|_| Vec::new());
            let mut graphs: Vec<_> = std::iter::once(std::mem::take(&mut edges))
                .chain(alternatives)
                .enumerate()
                .map(|(i, basis)| {
                    let pricing = price_pairs(&basis);
                    cx.report(|out| {
                        pricing.write_risks(out, i);
                        for factor in &pricing.factors {
                            write!(
                                out,
                                "factor basis={i} mask={} multiplier={} model={}",
                                factor.pair, factor.factor, factor.model
                            )
                            .unwrap();
                            for (left, right, a, b) in &factor.inputs {
                                write!(out, " keys={left}={right} ndv_left={a} ndv_right={b}")
                                    .unwrap();
                            }
                            out.push('\n');
                        }
                    });
                    let (neighbors, rows, origin) = price_subsets_with_residuals(
                        &ests,
                        &basis,
                        &pricing,
                        cx.trace.map(|_| sources.as_slice()),
                        residuals,
                    );
                    if let Some(evidence) = &mut evidence {
                        evidence.push(origin);
                    }
                    (basis, neighbors, rows)
                })
                .collect();
            // Subsets shared by equivalent bases must carry the same fanout estimate.
            // This also prices the smaller dimension-first join output before its exchange.
            let mut picked = cx
                .trace
                .map(|_| vec![SubsetSource::Disconnected; 1 << leaves.len()]);
            let mut select = |basis: usize, set: usize| {
                if let (Some(chosen), Some(origins)) = (&mut picked, &evidence) {
                    chosen[set] = origins[basis][set];
                }
            };
            let rows = if graphs.len() == 1 {
                if cx.trace.is_some() {
                    for set in 1..graphs[0].2.len() {
                        if equivalent::reachable(set, &graphs[0].1) {
                            select(0, set);
                        }
                    }
                }
                std::mem::take(&mut graphs[0].2)
            } else {
                equivalent::common_rows(&graphs, select)
            };
            if let (Some(trace), Some(picked)) = (cx.trace, picked) {
                let mut trace = trace.borrow_mut();
                let component = trace.scan_components.len() - 1;
                for (mask, (&price, origin)) in rows.iter().zip(picked).enumerate().skip(1) {
                    let (cost_rows, point, upper, source) = if mask.is_power_of_two() {
                        let evidence = sources[mask.trailing_zeros() as usize].output;
                        (
                            Some(price),
                            evidence.point(),
                            evidence.certificate().map(|c| c.0),
                            evidence.to_string(),
                        )
                    } else {
                        let cost = (!matches!(origin, SubsetSource::Disconnected)).then_some(price);
                        let point = cost.filter(|_| !matches!(origin, SubsetSource::Uncertain));
                        (cost, point, None, origin.label().to_owned())
                    };
                    let display = cost_rows.map_or_else(
                        || "n/a".to_owned(),
                        |n| {
                            let rounded = n.round();
                            if !mask.is_power_of_two()
                                && (n - rounded).abs() <= f64::EPSILON * n.abs() * 2.0
                            {
                                rounded.to_string()
                            } else {
                                n.to_string()
                            }
                        },
                    );
                    writeln!(
                        trace.text,
                        "subset mask={mask} rows={display} source={source}"
                    )
                    .unwrap();
                    let leaf_columns = mask.is_power_of_two().then(|| {
                        leaves[mask.trailing_zeros() as usize]
                            .schema()
                            .fields
                            .iter()
                            .map(|field| field.name.clone())
                            .collect()
                    });
                    trace.subsets.push(PricedSubset {
                        leaf_columns,
                        component,
                        mask,
                        cost_rows,
                        point,
                        upper,
                        source,
                    });
                }
            }
            let layouts = (cx.pool.workers > 1 && (3..=12).contains(&leaves.len()))
                .then(|| {
                    let leaf_hints: Vec<_> = leaves
                        .iter()
                        .map(|leaf| estimated_leaf_layout(leaf, cx, cte_plans, cte_ests))
                        .collect();
                    let root_target: Option<Vec<(usize, usize)>> = (!desired.is_empty())
                        .then(|| {
                            desired
                                .iter()
                                .map(|&key| {
                                    leaves.iter().enumerate().find_map(|(i, leaf)| {
                                        Some((i, leaf.schema_ref().index_of_id(key)?))
                                    })
                                })
                                .collect()
                        })
                        .flatten();
                    graphs
                        .iter()
                        .map(|(basis, _, _)| {
                            partitioned::Layout::new_with_hints(
                                leaves,
                                basis,
                                &rows,
                                cx.pool,
                                &leaf_hints,
                                root_target.as_deref(),
                            )
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .flatten();
            if layouts.is_some() {
                cx.report(|out| {
                    writeln!(
                        out,
                        "join layout-aware workers={} leaves={}",
                        cx.pool.workers,
                        leaves.len()
                    )
                    .unwrap()
                });
            }
            let widths = partitioned::subset_widths(leaves);
            let mut best = None;
            for (i, (basis, neighbors, _)) in graphs.into_iter().enumerate() {
                // Price every equivalent basis in the same unified JoinCostModel units.
                let candidate = match &layouts {
                    Some(layouts) if leaves.len() <= 8 => partitioned::search::<4>(
                        &neighbors,
                        &rows,
                        Some(&widths),
                        Some(&layouts[i]),
                    ),
                    Some(layouts) => partitioned::search::<2>(
                        &neighbors,
                        &rows,
                        Some(&widths),
                        Some(&layouts[i]),
                    ),
                    None => partitioned::search::<1>(&neighbors, &rows, Some(&widths), None),
                };
                cx.report(|out| {
                    if let Some((tree, cost)) = &candidate {
                        writeln!(out, "candidate basis={i} tree={tree} cost={cost}").unwrap();
                    }
                });
                if let Some((tree, cost)) =
                    candidate.filter(|(_, cost)| best.as_ref().is_none_or(|(_, old)| cost < old))
                {
                    best = Some((tree, cost));
                    edges = basis;
                }
            }
            best.map(|(tree, _)| tree)
        }
        SearchPath::Greedy => {
            idp::idp_tree(leaves, &ests, &sources, &edges, residuals, cx, cte_plans)
        }
    };
    let tree = tree?;
    cx.report(|out| writeln!(out, "chosen tree={tree}").unwrap());
    Some((tree, edges))
}

impl std::fmt::Display for JoinTree {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Leaf(n) => write!(f, "{n}"),
            Self::Join(l, r) => write!(f, "({l},{r})"),
        }
    }
}

impl JoinTree {
    pub(crate) fn join(l: Self, r: Self) -> Self {
        Self::Join(Box::new(l), Box::new(r))
    }

    fn build(
        self,
        leaves: &mut [Option<Box<LogicalPlan>>],
        edges: &[EquiEdge],
        filters: &mut Vec<Expr>,
    ) -> (Box<LogicalPlan>, HashSet<usize>) {
        let (l, r) = match self {
            Self::Leaf(i) => return (leaves[i].take().unwrap(), HashSet::from([i])),
            Self::Join(l, r) => (l, r),
        };
        let (left, mut left_group) = l.build(leaves, edges, filters);
        let (right, right_group) = r.build(leaves, edges, filters);
        let mut on = Vec::new();
        for e in edges {
            if left_group.contains(&e.left_leaf) && right_group.contains(&e.right_leaf) {
                on.push((e.left_expr.clone(), e.right_expr.clone()));
            } else if left_group.contains(&e.right_leaf) && right_group.contains(&e.left_leaf) {
                on.push((e.right_expr.clone(), e.left_expr.clone()));
            }
        }
        left_group.extend(right_group);
        (join_inputs(left, right, on, filters), left_group)
    }
}

fn join_inputs(
    left: Box<LogicalPlan>,
    right: Box<LogicalPlan>,
    on: Vec<(Expr, Expr)>,
    filters: &mut Vec<Expr>,
) -> Box<LogicalPlan> {
    let schema = left.schema().merge(&right.schema_ref());
    let (ready, remaining) = std::mem::take(filters)
        .into_iter()
        .partition(|f| covered_by(f, &schema));
    *filters = remaining;
    if on.is_empty() {
        let join = LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Cross),
            condition: None,
            schema,
        };
        Box::new(match combine_conjunction(ready) {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(join),
                predicate,
            },
            None => join,
        })
    } else {
        // Match `PredicatePushdown` and `ProjectionPruning`: keep two-sided `OR`
        // disjunctions in a `Filter` above `Inner` joins so disjunction narrowing can
        // rewrite them, and place non-`OR` residuals directly in `Join.condition` so
        // `JoinReorder` and `PredicatePushdown` never ping-pong and blocked outer-join
        // `ON`-predicate safety guards stay intact.
        let (or_filters, join_filters): (Vec<_>, Vec<_>) = ready.into_iter().partition(|f| {
            matches!(
                f,
                Expr::BinaryExpr {
                    op: goose_ir::BinaryOp::Or,
                    ..
                }
            )
        });
        let join = LogicalPlan::Join {
            left,
            right,
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: goose_ir::join_condition(on, combine_conjunction(join_filters)),
            schema,
        };
        Box::new(match combine_conjunction(or_filters) {
            Some(predicate) => LogicalPlan::Filter {
                input: Box::new(join),
                predicate,
            },
            None => join,
        })
    }
}

#[cfg(feature = "test-utils")]
pub(crate) fn best_connected_tree(neighbors: &[usize], rows: &[f64]) -> Option<JoinTree> {
    partitioned::search::<1>(neighbors, rows, None, None).map(|(tree, _)| tree)
}

/// Enumerate oriented connected bipartitions in deterministic submask order.
pub(crate) fn connected_splits(
    set: usize,
    neighbors: &[usize],
) -> impl Iterator<Item = (usize, usize)> + '_ {
    std::iter::successors(Some((set - 1) & set), move |&left| {
        (left != 0).then(|| (left - 1) & set)
    })
    .filter_map(move |left| {
        let right = set ^ left;
        (neighbors[left] & right != 0).then_some((left, right))
    })
}

pub(crate) fn admission_leaf(input: &LogicalPlan) -> Option<&str> {
    scan_leaf(input).map(|(name, _)| name)
}

fn scan_leaf(mut input: &LogicalPlan) -> Option<(&str, &str)> {
    loop {
        match input {
            LogicalPlan::Filter { input: child, .. }
            | LogicalPlan::Project { input: child, .. } => input = child,
            LogicalPlan::TableScan(s) => {
                let alias = s
                    .schema
                    .fields
                    .first()
                    .and_then(|f| f.qualifier.as_deref())
                    .unwrap_or(&s.table_name);
                return Some((alias, &s.table_name));
            }
            _ => return None,
        }
    }
}

pub(crate) fn admission_tree(
    leaves: &[LogicalPlan],
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
) -> Option<JoinTree> {
    // Visit the smallest connected input pairs first. No subset table or
    // competing execution candidates are constructed during pool admission.
    let mut forest: Vec<_> = (0..ests.len())
        .map(|i| (1usize << i, JoinTree::Leaf(i)))
        .collect();
    let names = leaves
        .iter()
        .map(admission_leaf)
        .collect::<Option<Vec<_>>>()?;
    let pair = |e: &EquiEdge| {
        let (l, r) = (names[e.left_leaf], names[e.right_leaf]);
        (l.min(r), l.max(r))
    };
    let mut order: Vec<_> = edges.iter().collect();
    order.sort_by(|a, b| {
        let volume = |e: &EquiEdge| ests[e.left_leaf].est_rows + ests[e.right_leaf].est_rows;
        volume(a)
            .total_cmp(&volume(b))
            .then_with(|| pair(a).cmp(&pair(b)))
    });
    for edge in order {
        let index = |leaf| {
            forest
                .iter()
                .position(|(mask, _)| mask & (1usize << leaf) != 0)
                .unwrap()
        };
        let (a, b) = (index(edge.left_leaf), index(edge.right_leaf));
        if a != b {
            let (rm, r) = forest.swap_remove(a.max(b));
            let (lm, l) = forest.swap_remove(a.min(b));
            forest.push((lm | rm, JoinTree::join(l, r)));
        }
    }
    forest.pop().map(|(_, tree)| tree)
}

pub(crate) fn greedy_tree(
    ests: &[CardinalityEstimate],
    edges: &[EquiEdge],
    trace: Option<&std::cell::RefCell<JoinTrace>>,
) -> Option<JoinTree> {
    let n = ests.len();
    // Seed left-deep chain with largest estimated relation (probe side), breaking ties by base_rows
    let root = (0..n)
        .max_by(|&a, &b| {
            ests[a]
                .est_rows
                .total_cmp(&ests[b].est_rows)
                .then_with(|| ests[a].base_rows.total_cmp(&ests[b].base_rows))
                .then_with(|| b.cmp(&a))
        })
        .unwrap();

    let mut in_tree = vec![false; n];
    in_tree[root] = true;
    let mut order = Vec::with_capacity(n);
    order.push(root);

    for _ in 1..n {
        let mut best: Option<(f64, f64, usize)> = None;
        for cand in 0..n {
            if in_tree[cand] {
                continue;
            }
            let connected = edges.iter().any(|e| {
                (e.left_leaf == cand && in_tree[e.right_leaf])
                    || (e.right_leaf == cand && in_tree[e.left_leaf])
            });
            if !connected {
                continue;
            }
            let sel = (ests[cand].est_rows / ests[cand].base_rows.max(1.0)).clamp(1e-4, 1.0);
            let key = (sel, ests[cand].est_rows, cand);
            let better = match best {
                None => true,
                Some(cur) => {
                    key.0 < cur.0 - 1e-9
                        || ((key.0 - cur.0).abs() <= 1e-9
                            && (key.1 < cur.1 - 1e-6
                                || ((key.1 - cur.1).abs() <= 1e-6 && key.2 < cur.2)))
                }
            };
            if better {
                best = Some(key);
            }
        }
        let (selectivity, rows, next_leaf) = best?;
        if let Some(out) = trace {
            writeln!(
                out.borrow_mut().text,
                "greedy step={} chosen={next_leaf} selectivity={selectivity} rows={rows}",
                order.len()
            )
            .unwrap();
        }
        in_tree[next_leaf] = true;
        order.push(next_leaf);
    }
    order.into_iter().map(JoinTree::Leaf).reduce(JoinTree::join)
}
