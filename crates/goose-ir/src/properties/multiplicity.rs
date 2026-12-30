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

//! Upper and lower row counts and candidate keys proven by relational multiplicity.
use std::borrow::Cow;
use std::collections::BTreeSet;
use std::collections::HashMap;

use crate::BinaryOp;
use crate::Expr;
use crate::JoinType;
use crate::Schema;
use crate::properties::LogicalProperties as Facts;
use crate::properties::MAX_FUNCTIONAL_DEPS;
use crate::properties::bounds::non_null_domain;
use crate::properties::bounds::nullable_domain;
use crate::properties::bounds::union_domains;
use crate::properties::equal_key_slots;
use crate::properties::equal_slots;
use crate::properties::is_substitutable_eq_type;

fn product(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(0), _) | (_, Some(0)) => Some(0),
        (Some(a), Some(b)) => a.checked_mul(b),
        _ => None,
    }
}

fn tighter(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        _ => a.or(b),
    }
}

fn append_side(out: &mut Facts, side: &Facts, offset: usize, side_width: usize, nullable: bool) {
    out.functional_deps
        .append_shifted(&side.functional_deps, offset, nullable, |s| {
            side.is_non_null(s)
        });
    if nullable {
        // Non-null equivalences survive on a NULL-padded side as IS NOT DISTINCT FROM FDs:
        // matched rows agree on non-null values and padded rows agree on (NULL, NULL).
        for class in &side.equivalences {
            if class.len() > 1 && out.functional_deps.len() < MAX_FUNCTIONAL_DEPS {
                for idx in 0..class.len() {
                    let from = offset + class[idx];
                    let to = offset + class[(idx + 1) % class.len()];
                    out.functional_deps.insert(vec![from], vec![to]);
                }
            }
        }
        // A non-empty candidate unique key with at least one proven non-null column also
        // determines every column of the NULL-padded side.
        if side_width > 0 {
            let all_side: Vec<usize> = (offset..offset + side_width).collect();
            for key in side.unique_keys.iter() {
                if out.functional_deps.len() >= MAX_FUNCTIONAL_DEPS {
                    break;
                }
                if !key.is_empty() && key.iter().any(|&s| side.is_non_null(s)) {
                    let det = key.iter().map(|&s| offset + s).collect();
                    out.functional_deps.insert(det, all_side.clone());
                }
            }
        }
        for (&i, d) in &side.domains {
            out.record_domain(offset + i, nullable_domain(d));
        }
    } else {
        out.non_null
            .extend(side.non_null.iter().map(|i| offset + i));
        out.domains
            .extend(side.domains.iter().map(|(i, d)| (offset + i, d.clone())));
        out.constants
            .extend(side.constants.iter().map(|(i, v)| (offset + i, v.clone())));
        out.equivalences.extend(
            side.equivalences
                .iter()
                .map(|c| c.iter().map(|i| offset + i).collect()),
        );
    }
}

fn null_safe_key_slots(residual: Option<&Expr>, ls: &Schema, rs: &Schema) -> Vec<(usize, usize)> {
    let Some(expr) = residual else {
        return Vec::new();
    };
    crate::split_conjunction_ref(expr)
        .into_iter()
        .filter_map(|term| {
            let Expr::BinaryExpr {
                left,
                op: BinaryOp::IsNotDistinctFrom,
                right,
                ..
            } = term
            else {
                return None;
            };
            equal_slots(left, right, ls, rs).or_else(|| equal_slots(right, left, ls, rs))
        })
        .collect()
}

fn semi(
    mut out: Facts,
    other: &Facts,
    schema: &Schema,
    keys: impl Iterator<Item = (usize, usize)>,
    null_safe_keys: impl Iterator<Item = (usize, usize)>,
) -> Facts {
    out.min_rows = 0;
    out.ordering.clear();
    if other.is_contradictory() {
        out.max_rows = Some(0);
    }
    for (a, b) in keys {
        let dt = &schema.field(a).data_type;
        let mut d = non_null_domain(dt);
        if is_substitutable_eq_type(dt)
            && let Some(other) = other.domain(b)
        {
            d = d.intersect(other);
        }
        out.tighten_domain(a, d);
    }
    for (a, b) in null_safe_keys {
        let dt = &schema.field(a).data_type;
        if is_substitutable_eq_type(dt) {
            out.tighten_domain(a, other.domain_or_all(b, dt));
        }
    }
    out.propagate_equivalences();
    out
}

/// Joining on a unique key can copy a row at most once. A coercion may
/// collapse distinct input keys, so only equal-type direct key pairs count.
pub(crate) fn join(
    kind: JoinType,
    on: &[(Expr, Expr)],
    residual: Option<&Expr>,
    (ls, rs): (&Schema, &Schema),
    schema: &Schema,
    l: Cow<'_, Facts>,
    r: Cow<'_, Facts>,
) -> Facts {
    match kind {
        JoinType::LeftSemi => {
            return semi(
                l.into_owned(),
                &r,
                ls,
                equal_key_slots(on, &[], ls, rs),
                null_safe_key_slots(residual, ls, rs).into_iter(),
            );
        }
        JoinType::RightSemi => {
            return semi(
                r.into_owned(),
                &l,
                rs,
                equal_key_slots(on, &[], ls, rs).map(|(a, b)| (b, a)),
                null_safe_key_slots(residual, ls, rs)
                    .into_iter()
                    .map(|(a, b)| (b, a)),
            );
        }
        JoinType::LeftAnti | JoinType::LeftMark | JoinType::LeftMarkIn => {
            let mut out = l.into_owned();
            out.ordering.clear();
            if kind == JoinType::LeftAnti {
                out.min_rows = 0;
            }
            return out;
        }
        JoinType::Single => {
            let mut l = l.into_owned();
            l.ordering.clear();
            // A correlated probe may miss even on a nonempty build. Only expose payload
            // slots present in the output schema, excluding hidden correlation keys.
            let nullable = r.min_rows == 0 || !on.is_empty() || residual.is_some();
            for (i, field) in schema.fields.iter().skip(ls.len()).enumerate() {
                let d = r.domain_or_all(i, &field.data_type);
                l.record_domain(ls.len() + i, if nullable { nullable_domain(&d) } else { d });
            }
            if residual.is_none() && schema.len() > ls.len() {
                let lk: Vec<_> = equal_key_slots(on, &[], ls, rs).map(|(a, _)| a).collect();
                if lk.len() == on.len() {
                    l.functional_deps
                        .insert(lk, (ls.len()..schema.len()).collect());
                }
            }
            return l;
        }
        JoinType::Full => {
            let mut out = Facts {
                min_rows: l.min_rows.max(r.min_rows),
                ..Facts::default()
            };
            append_side(&mut out, &l, 0, ls.len(), true);
            append_side(&mut out, &r, ls.len(), rs.len(), true);
            return out;
        }
        _ => {}
    }
    let (lk, rk): (Vec<_>, Vec<_>) = equal_key_slots(on, &[], ls, rs).unzip();
    let one_left = l.unique_on(&lk);
    let one_right = r.unique_on(&rk);
    let mut max_rows = product(
        l.max_rows
            .map(|n| if kind == JoinType::Right { n.max(1) } else { n }),
        r.max_rows
            .map(|n| if kind == JoinType::Left { n.max(1) } else { n }),
    );
    let mut keys = Vec::new();
    if one_right && kind != JoinType::Right {
        max_rows = tighter(max_rows, l.max_rows);
        keys.extend(l.candidate_keys().map(<[usize]>::to_vec));
    }
    if one_left && kind != JoinType::Left {
        max_rows = tighter(max_rows, r.max_rows);
        keys.extend(
            r.candidate_keys()
                .map(|key| key.iter().map(|i| i + ls.len()).collect()),
        );
    }
    if matches!(kind, JoinType::Inner | JoinType::Cross) && !one_left && !one_right {
        for a in l.candidate_keys() {
            for b in r.candidate_keys() {
                keys.push(
                    a.iter()
                        .copied()
                        .chain(b.iter().map(|i| i + ls.len()))
                        .collect(),
                );
            }
        }
    }
    let min_rows = match kind {
        JoinType::Left => l.min_rows,
        JoinType::Right => r.min_rows,
        _ if on.is_empty() && residual.is_none() => l.min_rows.saturating_mul(r.min_rows),
        _ => 0,
    };
    let mut result = Facts {
        min_rows,
        max_rows,
        ..Facts::default()
    };
    append_side(&mut result, &l, 0, ls.len(), kind == JoinType::Right);
    append_side(&mut result, &r, ls.len(), rs.len(), kind == JoinType::Left);
    match kind {
        JoinType::Inner | JoinType::Cross => {
            if one_right && !rs.is_empty() {
                result
                    .functional_deps
                    .insert(lk.clone(), (ls.len()..ls.len() + rs.len()).collect());
            }
            if one_left && !ls.is_empty() {
                result.functional_deps.insert(
                    rk.iter().map(|&i| ls.len() + i).collect(),
                    (0..ls.len()).collect(),
                );
            }
            for (a, b) in lk.into_iter().zip(rk) {
                result.add_equivalence(a, ls.len() + b, &ls.field(a).data_type);
            }
            if let Some(pred) = residual {
                result.apply_filter_predicate(pred, &ls.merge(rs));
            } else {
                result.propagate_equivalences();
            }
        }
        JoinType::Left
            if one_right && lk.len() == on.len() && residual.is_none() && !rs.is_empty() =>
        {
            result
                .functional_deps
                .insert(lk, (ls.len()..ls.len() + rs.len()).collect());
        }
        JoinType::Right
            if one_left && rk.len() == on.len() && residual.is_none() && !ls.is_empty() =>
        {
            result.functional_deps.insert(
                rk.iter().map(|&i| ls.len() + i).collect(),
                (0..ls.len()).collect(),
            );
        }
        _ => {}
    }
    result.set_candidate_keys(keys);
    let inner = matches!(kind, JoinType::Inner | JoinType::Cross);
    let keep = |side: Cow<'_, Facts>, preserved: bool| match side {
        _ if !preserved => Default::default(),
        Cow::Owned(p) => p.enforced,
        Cow::Borrowed(p) => p.enforced.clone(),
    };
    result.join_enforced(
        keep(l, inner || kind == JoinType::Left),
        keep(r, inner || kind == JoinType::Right),
        ls.len(),
    );
    result
}

fn determinant_separates_branches(det: &[usize], live: &[&Facts], schema: &Schema) -> bool {
    if det.is_empty() {
        return false;
    }
    for i in 0..live.len() {
        for j in (i + 1)..live.len() {
            let disjoint = det.iter().any(|&slot| {
                let dt = &schema.field(slot).data_type;
                let di = live[i].domain_or_all(slot, dt);
                let dj = live[j].domain_or_all(slot, dt);
                di.intersect(&dj).is_empty()
            });
            if !disjoint {
                return false;
            }
        }
    }
    true
}

pub(crate) fn union(inputs: &[Cow<'_, Facts>], schema: &Schema) -> Facts {
    let mut min_rows = inputs.first().map_or(0, |p| p.min_rows);
    let mut max_rows = inputs.first().map_or(Some(0), |p| p.max_rows);
    for input in inputs.iter().skip(1) {
        min_rows = min_rows.saturating_add(input.min_rows);
        max_rows = max_rows
            .zip(input.max_rows)
            .and_then(|(a, b)| a.checked_add(b));
    }
    let mut out = Facts {
        min_rows,
        max_rows,
        ..Facts::default()
    };
    let live: Vec<&Facts> = inputs
        .iter()
        .map(Cow::as_ref)
        .filter(|p| !p.is_contradictory())
        .collect();
    for (i, f) in schema.fields.iter().enumerate() {
        let dt = &f.data_type;
        let domain = union_domains(dt, live.iter().map(|p| p.domain_or_all(i, dt)));
        out.record_domain(i, domain);
    }
    match live.as_slice() {
        [] => {}
        [only] => {
            out.equivalences = only.equivalences.clone();
            out.functional_deps = only.functional_deps.clone();
        }
        branches => {
            // Preserve equalities that hold across every live branch via O(B * W) partition
            // refinement instead of pairwise O(W^3) probing.
            let mut classes: Vec<Vec<usize>> = branches[0]
                .equivalences
                .iter()
                .filter_map(|class| {
                    let filtered: Vec<usize> = class
                        .iter()
                        .copied()
                        .filter(|&slot| {
                            slot < schema.len()
                                && is_substitutable_eq_type(&schema.field(slot).data_type)
                        })
                        .collect();
                    (filtered.len() >= 2).then_some(filtered)
                })
                .collect();
            if !classes.is_empty() {
                let mut branch_class = vec![usize::MAX; schema.len()];
                for other in &branches[1..] {
                    if other.equivalences.is_empty() {
                        classes.clear();
                        break;
                    }
                    for (cid, class) in other.equivalences.iter().enumerate() {
                        for &slot in class {
                            if slot < schema.len() {
                                branch_class[slot] = cid;
                            }
                        }
                    }
                    let mut groups: HashMap<(usize, usize), Vec<usize>> = HashMap::new();
                    for (prev_cid, class) in classes.iter().enumerate() {
                        for &slot in class {
                            let other_cid = branch_class[slot];
                            if other_cid != usize::MAX {
                                groups.entry((prev_cid, other_cid)).or_default().push(slot);
                            }
                        }
                    }
                    for class in &other.equivalences {
                        for &slot in class {
                            if slot < schema.len() {
                                branch_class[slot] = usize::MAX;
                            }
                        }
                    }
                    classes = groups.into_values().filter(|c| c.len() >= 2).collect();
                    if classes.is_empty() {
                        break;
                    }
                }
            }
            if !classes.is_empty() {
                classes.sort_unstable_by_key(|c| c[0]);
                for class in &classes {
                    for &slot in class {
                        out.tighten_domain(slot, non_null_domain(&schema.field(slot).data_type));
                    }
                }
                out.equivalences = classes;
                out.propagate_equivalences();
            }
            // Arbitrary FDs are NOT closed under UNION ALL unless every pair of live branches
            // has strictly disjoint domains on at least one determinant slot.
            let mut candidates: Vec<Vec<usize>> = branches[0]
                .functional_deps
                .iter()
                .map(|fd| fd.determinant.clone())
                .chain(branches[0].unique_keys.iter().map(<[usize]>::to_vec))
                .chain(branches[0].constants.keys().map(|&slot| vec![slot]))
                .collect();
            candidates.sort_unstable();
            candidates.dedup();
            for det in &candidates {
                if out.functional_deps.len() >= MAX_FUNCTIONAL_DEPS {
                    break;
                }
                if !determinant_separates_branches(det, branches, schema) {
                    continue;
                }
                let mut common: BTreeSet<usize> =
                    branches[0].fd_closure_with_width(det, schema.len());
                for branch in &branches[1..] {
                    let other = branch.fd_closure_with_width(det, schema.len());
                    common.retain(|slot| other.contains(slot));
                    if common.len() <= det.len() {
                        break;
                    }
                }
                for &d in det {
                    common.remove(&d);
                }
                if !common.is_empty() {
                    out.functional_deps
                        .insert(det.clone(), common.into_iter().collect());
                }
            }
        }
    }
    out
}
