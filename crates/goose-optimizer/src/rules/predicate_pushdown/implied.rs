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

use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::Expr;
use goose_ir::IrError;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::memo::CteEnv;
use goose_ir::memo::FastMap;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::split_conjunction_ref;

use crate::algebra::CteBlockAnalysis;
use crate::rules::equivalence;
use crate::rules::equivalence::Enforced;
use crate::rules::predicate_pushdown::JoinColumns;
use crate::rules::predicate_pushdown::JoinSide;
use crate::rules::predicate_pushdown::NodeMemoHint;
use crate::rules::predicate_pushdown::PushArgs;
use crate::rules::predicate_pushdown::PushCtx;
use crate::rules::predicate_pushdown::push_in_scope;
use crate::rules::predicate_pushdown::safety::normalize_predicate;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_IMPLIED_PUSHDOWNS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_JOIN_OUTPUT_LOOKUPS;
#[cfg(feature = "test-utils")]
use crate::rules::predicate_pushdown::test_counters::TEST_PUSH_IMPLIED_CALLS;
use crate::support::bindings::slot;

// Normalize the implied filter through the child before testing for change.
// Existing scan predicates and stacked filters deduplicate after alias substitution.
pub(crate) fn push_implied(child: &mut LogicalPlan, predicate: Expr) -> Result<bool, IrError> {
    #[cfg(feature = "test-utils")]
    TEST_PUSH_IMPLIED_CALLS.with(|c| c.set(c.get() + 1));
    push_implied_in(child, predicate, None, None)
}

pub(crate) fn push_implied_in(
    child: &mut LogicalPlan,
    predicate: Expr,
    outer_analysis: Option<&mut CteBlockAnalysis>,
    scope: Option<&mut HashMap<u64, LogicalProperties>>,
) -> Result<bool, IrError> {
    let mut empty_scope;
    let scope = match scope {
        Some(s) => s,
        None => {
            empty_scope = HashMap::new();
            &mut empty_scope
        }
    };
    // Look for the form that ordinary pushdown stores, including through wrappers.
    let predicate = normalize_predicate(predicate, &child.schema_ref())?.data;
    if Enforced::all(
        split_conjunction_ref(&predicate)
            .into_iter()
            .map(|part| equivalence::enforced(child, part, scope)),
    ) != Enforced::No
    {
        return Ok(false);
    }
    #[cfg(feature = "test-utils")]
    TEST_IMPLIED_PUSHDOWNS.with(|c| c.set(c.get() + 1));
    let filter = LogicalPlan::Filter {
        input: Box::new(child.clone()),
        predicate,
    };
    let mut memo = PlanMemo::new();
    let root_id = memo.intern(&filter);
    let mut analysis = CteBlockAnalysis::analyze_with_memo(&filter, root_id, &mut memo);
    let mut root_scope = HashMap::new();
    let mut structural_scope = HashMap::new();
    let empty_env = CteEnv::empty();
    let mut ctx = PushCtx {
        scope: &mut root_scope,
        structural_scope: &mut structural_scope,
        analysis: &mut analysis,
        stats: None,
        memo: &mut memo,
    };
    let out = push_in_scope(
        filter,
        &HashMap::new(),
        &mut ctx,
        PushArgs {
            allow_inverse: false,
            need_props: false,
            known_child_nodes: None,
            hint: NodeMemoHint::Exact(root_id),
            scope_id: ScopeId::EMPTY,
            env: &empty_env,
        },
    )?;
    if out.plan.data == *child {
        return Ok(false);
    }
    if let Some(outer) = outer_analysis {
        outer.forget_subtree(child);
    }
    *child = out.plan.data;
    Ok(true)
}

impl<'a> JoinColumns<'a> {
    // ON sees both inputs. WHERE can only use positions forwarded by the join.
    pub fn new(
        left: &LogicalPlan,
        right: &LogicalPlan,
        output: Option<(&'a Schema, JoinType)>,
    ) -> Self {
        Self::from_schemas(
            Cow::Owned(left.schema()),
            Cow::Owned(right.schema()),
            output,
        )
    }

    pub fn from_schemas(
        left_schema: Cow<'a, Schema>,
        right_schema: Cow<'a, Schema>,
        output: Option<(&'a Schema, JoinType)>,
    ) -> Self {
        let total_len = left_schema.len() + right_schema.len();
        let output = output.map(|(schema, kind)| {
            let width = match kind {
                JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftMarkIn
                | JoinType::Single => left_schema.len(),
                JoinType::RightSemi => 0,
                _ => total_len,
            };
            (schema, width)
        });
        let fast_ids = (|| -> Option<FastMap<ColumnId, usize>> {
            let mut map = FastMap::with_capacity_and_hasher(total_len, Default::default());
            for (i, f) in left_schema.fields.iter().enumerate() {
                let id = f.column_id();
                if !id.is_bound() || map.insert(id, i).is_some() {
                    return None;
                }
            }
            let left_len = left_schema.len();
            for (j, f) in right_schema.fields.iter().enumerate() {
                let id = f.column_id();
                if !id.is_bound() || map.insert(id, left_len + j).is_some() {
                    return None;
                }
            }
            if let Some((schema, width)) = output {
                if schema.len() < width {
                    return None;
                }
                let mut seen_out = goose_ir::memo::FastSet::with_capacity_and_hasher(
                    schema.len(),
                    Default::default(),
                );
                for (i, f) in schema.fields.iter().enumerate() {
                    let id = f.column_id();
                    if !id.is_bound() || !seen_out.insert(id) {
                        return None;
                    }
                    if i < width {
                        let expected = if i < left_len {
                            &left_schema.fields[i]
                        } else {
                            &right_schema.fields[i - left_len]
                        };
                        if f.id != expected.id || f.data_type != expected.data_type {
                            return None;
                        }
                    }
                }
            }
            Some(map)
        })();
        Self {
            left_schema,
            right_schema,
            merged: OnceCell::new(),
            fast_ids,
            output,
        }
    }

    pub(crate) fn left_len(&self) -> usize {
        self.left_schema.len()
    }

    pub(crate) fn merged_schema(&self) -> &Schema {
        self.merged
            .get_or_init(|| self.left_schema.merge(&self.right_schema))
    }

    pub fn side(&self, expr: &Expr) -> JoinSide {
        let left_len = self.left_schema.len();
        let mut saw_left = false;
        let mut saw_right = false;
        let mut unresolved = false;
        expr.any_expr(&mut |e| {
            let Expr::Column { id, .. } = e else {
                return false;
            };
            if id.is_bound()
                && let Some(fast) = &self.fast_ids
            {
                if let Some((_, width)) = self.output {
                    #[cfg(feature = "test-utils")]
                    TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(c.get() + 1));
                    match fast.get(id).copied() {
                        Some(i) if i < width => {
                            if i < left_len {
                                saw_left = true;
                            } else {
                                saw_right = true;
                            }
                        }
                        _ => unresolved = true,
                    }
                } else {
                    match fast.get(id).copied() {
                        Some(i) if i < left_len => saw_left = true,
                        Some(_) => saw_right = true,
                        None => unresolved = true,
                    }
                }
                return unresolved;
            }
            let merged_schema = self.merged_schema();
            let merged = slot(e, merged_schema);
            if let Some((schema, width)) = self.output {
                #[cfg(feature = "test-utils")]
                TEST_JOIN_OUTPUT_LOOKUPS.with(|c| c.set(c.get() + 1));
                if slot(e, schema).is_none_or(|i| {
                    i >= width
                        || merged != Some(i)
                        || schema.field(i).data_type != merged_schema.field(i).data_type
                }) {
                    unresolved = true;
                    return true;
                }
            }
            match merged {
                Some(i) if i < left_len => {
                    if slot(e, &self.left_schema) == Some(i) {
                        saw_left = true;
                    } else {
                        unresolved = true;
                    }
                }
                Some(i) => {
                    if slot(e, &self.right_schema) == Some(i - left_len) {
                        saw_right = true;
                    } else {
                        unresolved = true;
                    }
                }
                None => unresolved = true,
            }
            unresolved
        });
        if unresolved {
            return JoinSide::Unresolved;
        }
        match (saw_left, saw_right) {
            (true, false) => JoinSide::Left,
            (false, true) => JoinSide::Right,
            (true, true) => JoinSide::Both,
            (false, false) => JoinSide::Neither,
        }
    }
    pub(crate) fn equijoin(&self, expr: &Expr) -> Option<(Expr, Expr)> {
        let Expr::BinaryExpr {
            left,
            op: BinaryOp::Eq,
            right,
            ..
        } = expr
        else {
            return None;
        };
        let (l, r) = match (self.side(left), self.side(right)) {
            (JoinSide::Left, JoinSide::Right) => (left, right),
            (JoinSide::Right, JoinSide::Left) => (right, left),
            _ => return None,
        };
        Some(((**l).clone(), (**r).clone()))
    }
}

pub(crate) fn legacy_join_side(
    expr: &Expr,
    left_keys: &HashSet<ColumnId>,
    right_keys: &HashSet<ColumnId>,
) -> JoinSide {
    let mut refs = HashSet::new();
    expr.referenced_column_ids(&mut refs);
    match (!refs.is_disjoint(left_keys), !refs.is_disjoint(right_keys)) {
        (true, false) if refs.is_subset(left_keys) => JoinSide::Left,
        (false, true) if refs.is_subset(right_keys) => JoinSide::Right,
        (true, true) => JoinSide::Both,
        _ => JoinSide::Neither,
    }
}
