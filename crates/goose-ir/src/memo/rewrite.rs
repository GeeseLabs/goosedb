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

//! Scoped bottom-up memoized plan rewriter.

use stacksafe::stacksafe;

use crate::IrError;
use crate::LogicalPlan;
use crate::Transformed;
use crate::memo::CteEnv;
use crate::memo::PlanFeatures;
use crate::memo::PlanId;
use crate::memo::PlanMemo;
use crate::memo::ScopeId;

struct LazyRewrite<'a, F> {
    pass_tag: Option<(u8, bool)>,
    required_features: PlanFeatures,
    rewrite: &'a mut F,
}

impl<F> LazyRewrite<'_, F>
where
    F: FnMut(
        LogicalPlan,
        PlanId,
        &[PlanId],
        &mut PlanMemo,
        ScopeId,
        &CteEnv<'_>,
    ) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), IrError>,
{
    #[stacksafe]
    fn visit(
        &mut self,
        memo: &mut PlanMemo,
        node: &mut LogicalPlan,
        orig_id: PlanId,
        scope: ScopeId,
        env: &CteEnv<'_>,
    ) -> Result<(bool, PlanId, bool), IrError> {
        if !self.required_features.is_empty()
            && !memo.entries[orig_id.0 as usize]
                .features
                .intersects(self.required_features)
        {
            return Ok((false, orig_id, true));
        }
        if let Some((tag, stats_dep)) = self.pass_tag
            && memo.is_subtree_fixed_kind(orig_id, scope, tag, stats_dep)
        {
            memo.record_subtree_skip();
            return Ok((false, orig_id, true));
        }

        let orig_children = memo.entries[orig_id.0 as usize].children.clone();
        let orig_slice = orig_children.as_slice();
        let mut any_child_changed = false;
        let mut all_children_fixed = true;
        let mut child_buf = [PlanId(0); 2];
        let mut child_vec: Vec<PlanId> = Vec::new();
        let mut idx = 0usize;
        if let LogicalPlan::WithCtes { ctes, body } = node {
            let mut cur_scope = scope;
            child_vec.reserve(ctes.len() + 1);
            let mut def_meta: Vec<(u64, PlanId, ScopeId)> = Vec::with_capacity(ctes.len());
            for (i, &c_orig) in orig_slice.iter().enumerate().take(ctes.len()) {
                let (prev, rest) = ctes.split_at_mut(i);
                let cte = &mut rest[0];
                let def_scope = memo.mask_scope(cur_scope, cte.id);
                let (c_changed, c_id, c_fixed) = if prev.is_empty() {
                    self.visit(memo, &mut cte.plan, c_orig, def_scope, env)?
                } else {
                    let prev_defs: Vec<_> = prev
                        .iter()
                        .zip(&def_meta)
                        .map(|(d, &(id, pid, sid))| (id, pid, sid, &d.plan))
                        .collect();
                    let child_env = CteEnv::push_defs(env, prev_defs);
                    self.visit(memo, &mut cte.plan, c_orig, def_scope, &child_env)?
                };
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                cur_scope = memo.extend_scope(cur_scope, cte.id, c_id, def_scope);
                def_meta.push((cte.id, c_id, def_scope));
                child_vec.push(c_id);
            }
            let all_defs: Vec<_> = ctes
                .iter()
                .zip(&def_meta)
                .map(|(d, &(id, pid, sid))| (id, pid, sid, &d.plan))
                .collect();
            let body_env = CteEnv::push_defs(env, all_defs);
            let b_orig = orig_slice[ctes.len()];
            let (b_changed, b_id, b_fixed) =
                self.visit(memo, body.as_mut(), b_orig, cur_scope, &body_env)?;
            any_child_changed |= b_changed;
            all_children_fixed &= b_fixed;
            child_vec.push(b_id);
            idx = child_vec.len();
        } else {
            node.try_for_each_child_mut(|child| {
                let c_orig = orig_slice[idx];
                let (c_changed, c_id, c_fixed) = self.visit(memo, child, c_orig, scope, env)?;
                any_child_changed |= c_changed;
                all_children_fixed &= c_fixed;
                if idx < 2 {
                    child_buf[idx] = c_id;
                } else {
                    if idx == 2 {
                        child_vec.extend_from_slice(&child_buf);
                    }
                    child_vec.push(c_id);
                }
                idx += 1;
                Ok::<_, IrError>(())
            })?;
        }
        let child_ids: &[PlanId] = if !child_vec.is_empty() {
            &child_vec
        } else {
            &child_buf[..idx]
        };

        let pre_id = if any_child_changed {
            memo.intern_with_children(node, child_ids)
        } else {
            orig_id
        };
        if any_child_changed
            && let Some((tag, stats_dep)) = self.pass_tag
            && memo.is_subtree_fixed_kind(pre_id, scope, tag, stats_dep)
        {
            memo.record_subtree_skip();
            return Ok((true, pre_id, true));
        }

        let taken = node.take();
        let (res, known_id) = (self.rewrite)(taken, pre_id, child_ids, memo, scope, env)?;
        *node = res.data;
        if !res.transformed {
            if all_children_fixed && let Some((tag, stats_dep)) = self.pass_tag {
                memo.mark_subtree_fixed_kind(pre_id, scope, tag, stats_dep);
            }
            Ok((any_child_changed, pre_id, all_children_fixed))
        } else {
            let out_id = known_id.unwrap_or_else(|| memo.intern(node));
            let out_fixed = self.pass_tag.is_some_and(|(tag, stats_dep)| {
                memo.is_subtree_fixed_kind(out_id, scope, tag, stats_dep)
            });
            Ok((true, out_id, out_fixed))
        }
    }
}

impl PlanMemo {
    /// Scoped bottom-up plan rewrite with optional O(1) subtree feature pruning and optional
    /// caller-supplied output [`PlanId`] to avoid re-interning unchanged child subtrees on rewrite.
    ///
    /// When `required_features` is non-empty, any subtree whose cached [`PlanFeatures`] does not
    /// intersect `required_features` is skipped immediately in O(1).
    pub fn rewrite_lazy_with_id_opt<F>(
        &mut self,
        mut plan: LogicalPlan,
        root_id: PlanId,
        scope: ScopeId,
        pass_tag: Option<(u8, bool)>,
        required_features: PlanFeatures,
        rewrite: &mut F,
    ) -> Result<(Transformed<LogicalPlan>, PlanId), IrError>
    where
        F: FnMut(
            LogicalPlan,
            PlanId,
            &[PlanId],
            &mut PlanMemo,
            ScopeId,
            &CteEnv<'_>,
        ) -> Result<(Transformed<LogicalPlan>, Option<PlanId>), IrError>,
    {
        let empty_env = CteEnv::empty();
        let mut driver = LazyRewrite {
            pass_tag,
            required_features,
            rewrite,
        };
        let (changed, out_id, _) = driver.visit(self, &mut plan, root_id, scope, &empty_env)?;
        Ok((
            Transformed {
                data: plan,
                transformed: changed,
            },
            out_id,
        ))
    }
}
