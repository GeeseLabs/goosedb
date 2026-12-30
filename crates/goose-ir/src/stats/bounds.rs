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

use std::collections::BTreeMap;

use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::Expr;
use crate::Schema;
use crate::domain::ProvenDomain;
use crate::properties::MAX_DOMAIN_RANGES;
use crate::properties::widen_domain;
use crate::split_conjunction_ref;

#[stacksafe]
fn arms<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    if let Expr::BinaryExpr {
        left,
        op: BinaryOp::Or,
        right,
        ..
    } = expr
    {
        arms(left, out);
        arms(right, out);
    } else {
        out.push(expr);
    }
}

pub fn disjunction_arms(expr: &Expr) -> Vec<&Expr> {
    let mut out = Vec::new();
    arms(expr, &mut out);
    out
}

/// Inclusive per-column bounds implied by all arms of a disjunction or an IN list.
pub fn scan_bounds(expr: &Expr, schema: &Schema) -> Vec<Expr> {
    if !matches!(
        expr,
        Expr::BinaryExpr {
            op: BinaryOp::Or,
            ..
        } | Expr::InList { negated: false, .. }
    ) {
        return Vec::new();
    }
    let mut common: Option<BTreeMap<usize, ProvenDomain>> = None;
    for arm in disjunction_arms(expr) {
        let mut ranges = BTreeMap::<usize, ProvenDomain>::new();
        for term in split_conjunction_ref(arm) {
            // Keep inclusive scan hints at the original literal, even for strict cuts.
            let adjusted;
            let pred = match term {
                Expr::BinaryExpr {
                    left,
                    op: op @ (BinaryOp::Gt | BinaryOp::Lt),
                    right,
                    data_type,
                } => {
                    adjusted = Expr::BinaryExpr {
                        left: left.clone(),
                        op: if *op == BinaryOp::Gt {
                            BinaryOp::GtEq
                        } else {
                            BinaryOp::LtEq
                        },
                        right: right.clone(),
                        data_type: data_type.clone(),
                    };
                    &adjusted
                }
                _ => term,
            };
            if let Some((i, d)) = ProvenDomain::from_predicate(pred, schema) {
                let d = widen_domain(d, MAX_DOMAIN_RANGES);
                ranges
                    .entry(i)
                    .and_modify(|a| *a = widen_domain(a.intersect(&d), MAX_DOMAIN_RANGES))
                    .or_insert(d);
            }
        }
        if let Some(shared) = &mut common {
            shared.retain(|key, a| {
                let Some(b) = ranges.get(key) else {
                    return false;
                };
                *a = widen_domain(a.union(b), MAX_DOMAIN_RANGES);
                true
            });
        } else {
            common = Some(ranges);
        }
    }
    let mut out = Vec::new();
    for (idx, domain) in common.unwrap_or_default() {
        let (Some(first), Some(last)) = (domain.ranges().first(), domain.ranges().last()) else {
            continue;
        };
        if domain.may_be_null() {
            continue;
        }
        let all = ProvenDomain::all(domain.data_type().clone());
        let Some(col) = crate::properties::resolved_col_ref(schema, idx) else {
            continue;
        };
        if let Some(v) = first.start().value()
            && first.start() != all.ranges()[0].start()
        {
            out.push(col.clone().gte(Expr::Literal(v.clone())));
        }
        if !domain.may_be_nan()
            && let Some(v) = last.end().value()
            && last.end() != all.ranges()[0].end()
        {
            out.push(col.lte(Expr::Literal(v.clone())));
        }
    }
    out
}
