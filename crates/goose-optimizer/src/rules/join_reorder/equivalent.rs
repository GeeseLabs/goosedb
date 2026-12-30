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

//! Equivalent predicate bases for small, ordinary inner-join components.
use std::collections::BTreeSet;
use std::collections::HashMap;

use goose_ir::ColumnId;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::col_ref;
use goose_ir::stats::CardinalityEstimate;

use crate::algebra::EquivClasses;
use crate::rules::join_reorder::EquiEdge;
use crate::rules::join_reorder::admission_leaf;

type Slot = (usize, usize);

fn classes(schemas: &[Schema], edges: &[EquiEdge]) -> Vec<(Vec<Slot>, BTreeSet<usize>)> {
    let mut eq = EquivClasses::new();
    for (i, edge) in edges.iter().enumerate() {
        let left = &schemas[edge.left_leaf];
        let right = &schemas[edge.right_leaf];
        let (Some(a), Some(b)) = (
            goose_ir::properties::column_slot(&edge.left_expr, left),
            goose_ir::properties::column_slot(&edge.right_expr, right),
        ) else {
            continue;
        };
        let dt = &left.field(a).data_type;
        if dt != &right.field(b).data_type
            || *dt == goose_ir::DataType::Null
            || !goose_ir::properties::is_substitutable_eq_type(dt)
        {
            continue;
        }
        eq.union_edge((edge.left_leaf, a), (edge.right_leaf, b), i);
    }
    eq.into_classes()
}

pub(crate) fn domain_sizes(
    leaves: &[LogicalPlan],
    edges: &[EquiEdge],
    estimates: &[CardinalityEstimate],
) -> HashMap<(usize, ColumnId), f64> {
    let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
    let mut sizes = HashMap::new();
    for (members, _) in classes(&schemas, edges) {
        let smallest = members
            .iter()
            .map(|&(i, _)| estimates[i].base_rows)
            .fold(f64::INFINITY, f64::min);
        for (i, slot) in members {
            let id = schemas[i].field(slot).column_id();
            if id.is_bound() {
                sizes.insert((i, id), smallest);
            }
        }
    }
    sizes
}

/// A connected tree of ordinary equalities imposes exactly the same constraint
/// as its clique, including rejection of NULLs. Vary its center for costing;
/// never add a third predicate to a three-column equality chain.
pub fn bases(leaves: &[LogicalPlan], edges: &mut Vec<EquiEdge>) -> Vec<Vec<EquiEdge>> {
    prepare_bases(leaves, edges, None)
}
pub(crate) fn prepare_bases(
    leaves: &[LogicalPlan],
    edges: &mut Vec<EquiEdge>,
    admission: Option<&[CardinalityEstimate]>,
) -> Vec<Vec<EquiEdge>> {
    const MAX_BASES: usize = 8;
    if !(3..=8).contains(&leaves.len()) || !(2..=24).contains(&edges.len()) {
        return Vec::new();
    }
    let schemas: Vec<_> = leaves.iter().map(LogicalPlan::schema).collect();
    let mut used = BTreeSet::new();
    let mut domains = Vec::new();
    let classes = classes(&schemas, edges);
    if classes.iter().map(|(_, edges)| edges.len()).sum::<usize>() != edges.len() {
        return Vec::new();
    }
    for (members, originals) in classes {
        // Two keys on one leaf can imply a row-level filter within that leaf.
        // This rule only varies predicates between separate inputs.
        if members.len() < 3 || members.windows(2).any(|w| w[0].0 == w[1].0) {
            continue;
        }
        let star = |(center, col): Slot| {
            members
                .iter()
                .filter(|&&(leaf, _)| leaf != center)
                .map(|&(leaf, other)| EquiEdge {
                    left_leaf: center,
                    right_leaf: leaf,
                    left_expr: col_ref(schemas[center].field(col)),
                    right_expr: col_ref(schemas[leaf].field(other)),
                })
                .collect::<Vec<_>>()
        };
        let basis: Vec<_> = if let Some(ests) = admission {
            let center = members
                .iter()
                .min_by(|a, b| {
                    ests[a.0]
                        .est_rows
                        .total_cmp(&ests[b.0].est_rows)
                        .then_with(|| {
                            admission_leaf(&leaves[a.0]).cmp(&admission_leaf(&leaves[b.0]))
                        })
                })
                .unwrap();
            star(*center)
        } else if originals.len() == members.len() - 1 {
            originals.iter().map(|&i| edges[i].clone()).collect()
        } else {
            // The user supplied a redundant cycle. Keep a spanning tree.
            star(members[0])
        };
        let choices = members
            .iter()
            .filter(|_| admission.is_none())
            .filter(|&&(leaf, _)| {
                !basis
                    .iter()
                    .all(|e| e.left_leaf == leaf || e.right_leaf == leaf)
            })
            .copied()
            .map(star)
            .collect::<Vec<_>>();
        used.extend(originals);
        domains.push(std::iter::once(basis).chain(choices).collect::<Vec<_>>());
    }
    if domains.is_empty() {
        return Vec::new();
    }
    let fixed: Vec<_> = edges
        .iter()
        .enumerate()
        .filter(|(i, _)| !used.contains(i))
        .map(|(_, e)| e.clone())
        .collect();
    let build = |choices: &[usize]| {
        let mut result = fixed.clone();
        for (domain, &choice) in domains.iter().zip(choices) {
            result.extend_from_slice(&domain[choice]);
        }
        result
    };
    // Breadth first keeps the existing single-domain alternatives ahead of
    // combinations. Increasing domain indices give each assignment one path.
    let mut assignments = vec![(vec![0; domains.len()], 0)];
    let mut parent = 0;
    'search: while parent < assignments.len() {
        for (i, domain) in domains.iter().enumerate().skip(assignments[parent].1) {
            for choice in 1..domain.len() {
                let mut selected = assignments[parent].0.clone();
                selected[i] = choice;
                assignments.push((selected, i + 1));
                if assignments.len() == MAX_BASES + 1 {
                    break 'search;
                }
            }
        }
        parent += 1;
    }
    *edges = build(&assignments[0].0);
    assignments.iter().skip(1).map(|(v, _)| build(v)).collect()
}

pub(crate) fn reachable(set: usize, neighbors: &[usize]) -> bool {
    let mut reached = 1 << set.trailing_zeros();
    loop {
        let next = reached | (neighbors[reached] & set);
        if next == reached {
            break;
        }
        reached = next;
    }
    reached == set
}

pub fn common_rows(
    graphs: &[(Vec<EquiEdge>, Vec<usize>, Vec<f64>)],
    mut chosen: impl FnMut(usize, usize),
) -> Vec<f64> {
    let mut common = vec![0_f64; graphs[0].2.len()];
    for (basis, (_, neighbors, rows)) in graphs.iter().enumerate() {
        for set in 1..rows.len() {
            if rows[set] > common[set] && reachable(set, neighbors) {
                common[set] = rows[set];
                chosen(basis, set);
            }
        }
    }
    common
}
