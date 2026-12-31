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

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GroupingSet;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::Transformed;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_ir::next_column_id;

use crate::binder::SqlBinder;
use crate::binder::expr::NamedExpr;
use crate::binder::expr::SelectAliases;
use crate::binder::expr::object_name_str;
use crate::binder::scope::BindScope;
use crate::error::SqlError;
use crate::syntax::ast::Expr as SqlExpr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::GroupByExpr;

type GroupingPlan = (Vec<GroupingSet>, Vec<Vec<ScalarValue>>, Option<Field>);

const MAX_SETS: usize = 4096;
type Sets = Vec<Vec<usize>>;

struct ExtendedGrouping {
    sets: Sets,
    id_col: ColumnId,
    id_name: String,
}

pub(crate) struct Grouping {
    pub exprs: Vec<Expr>,
    expr_indices: HashMap<Expr, usize>,
    // None denotes an ordinary GROUP BY without grouping-set expansion.
    extended: Option<ExtendedGrouping>,
}

impl Grouping {
    pub(crate) fn simple(exprs: Vec<Expr>) -> Self {
        let mut expr_indices = HashMap::with_capacity(exprs.len());
        for (idx, expr) in exprs.iter().enumerate() {
            expr_indices.entry(expr.clone()).or_insert(idx);
        }
        Self {
            exprs,
            expr_indices,
            extended: None,
        }
    }

    pub(crate) fn is_extended(&self) -> bool {
        self.extended.is_some()
    }
}

fn checked_count(count: usize) -> exn::Result<(), SqlError> {
    if count > MAX_SETS {
        exn::bail!(SqlError::invalid_sql(format!(
            "GROUP BY exceeds the limit of {MAX_SETS} grouping sets"
        )));
    }
    Ok(())
}
fn product(left: Sets, right: Sets, num_exprs: usize) -> exn::Result<Sets, SqlError> {
    checked_count(left.len().saturating_mul(right.len()))?;
    if left.len() == 1 && left[0].is_empty() {
        return Ok(right);
    }
    if right.len() == 1 && right[0].is_empty() {
        return Ok(left);
    }
    let mut out = Vec::with_capacity(left.len() * right.len());
    let mut seen = vec![0u32; num_exprs];
    let mut epoch = 0u32;
    for head in left {
        for tail in &right {
            epoch += 1;
            let mut keys = Vec::with_capacity(head.len() + tail.len());
            for &key in &head {
                if seen[key] != epoch {
                    seen[key] = epoch;
                    keys.push(key);
                }
            }
            for &key in tail {
                if seen[key] != epoch {
                    seen[key] = epoch;
                    keys.push(key);
                }
            }
            out.push(keys);
        }
    }
    Ok(out)
}

struct SetBuilder<'a, 'b> {
    binder: &'a SqlBinder<'b>,
    scope: &'a BindScope,
    projections: &'a [NamedExpr],
    aliases: &'a SelectAliases,
    exprs: Vec<Expr>,
    expr_indices: HashMap<Expr, usize>,
    extended: bool,
}
impl SetBuilder<'_, '_> {
    fn list(&mut self, items: &[SqlExpr]) -> exn::Result<Sets, SqlError> {
        let mut sets = vec![vec![]];
        let mut singleton_seen: Option<HashSet<usize>> = Some(HashSet::new());
        for e in items {
            let rhs = self
                .element(e)
                .map_err(|err| SqlError::at_span(err, e.span))?;
            if sets.len() == 1
                && rhs.len() == 1
                && let Some(seen) = singleton_seen.as_mut()
            {
                for key in rhs.into_iter().next().unwrap() {
                    if seen.insert(key) {
                        sets[0].push(key);
                    }
                }
            } else {
                singleton_seen = None;
                sets = product(sets, rhs, self.exprs.len())?;
            }
        }
        Ok(sets)
    }
    fn levels(&mut self, items: &[Vec<SqlExpr>], cube: bool) -> exn::Result<Sets, SqlError> {
        self.extended = true;
        if cube && items.len() > MAX_SETS.ilog2() as usize {
            exn::bail!(SqlError::invalid_sql(
                "CUBE exceeds the limit of 4096 grouping sets"
            ));
        }
        checked_count(items.len() + 1)?;
        let mut levels = Vec::with_capacity(items.len());
        for cols in items {
            let mut choices = self.list(cols)?;
            if choices.len() != 1 {
                exn::bail!(SqlError::invalid_sql(
                    "Nested alternatives inside a ROLLUP or CUBE element are not supported"
                ));
            }
            levels.push(choices.pop().unwrap());
        }
        if cube {
            let num_exprs = self.exprs.len();
            let mut sets = vec![vec![]];
            for group in levels {
                let mut with = product(sets.clone(), vec![group], num_exprs)?;
                with.extend(sets);
                sets = with;
            }
            return Ok(sets);
        }
        let mut sets = Vec::with_capacity(levels.len() + 1);
        sets.push(Vec::new());
        let mut cumulative = Vec::new();
        let mut seen = vec![false; self.exprs.len()];
        for group in levels {
            for key in group {
                if !seen[key] {
                    seen[key] = true;
                    cumulative.push(key);
                }
            }
            sets.push(cumulative.clone());
        }
        sets.reverse();
        Ok(sets)
    }
    fn element(&mut self, e: &SqlExpr) -> exn::Result<Sets, SqlError> {
        match &e.kind {
            ExprKind::GroupingSets(alternatives) => {
                self.extended = true;
                let mut out = vec![];
                for alternative in alternatives {
                    let sets = self.list(alternative)?;
                    checked_count(out.len() + sets.len())?;
                    out.extend(sets);
                }
                return Ok(out);
            }
            ExprKind::Rollup(levels) => return self.levels(levels, false),
            ExprKind::Cube(levels) => return self.levels(levels, true),
            ExprKind::Tuple(elements) => {
                if elements.is_empty() {
                    self.extended = true;
                }
                return self.list(elements);
            }
            ExprKind::Nested(inner) => return self.element(inner),
            // The grammar represents nested ROLLUP/CUBE inside GROUPING SETS as function calls.
            ExprKind::Function(f)
                if matches!(f.name.0.as_slice(), [part] if Some(part).is_some_and(|name|
                    name.quote_style.is_none()
                        && (name.value.eq_ignore_ascii_case("ROLLUP")
                            || name.value.eq_ignore_ascii_case("CUBE")))) =>
            {
                if f.over.is_some()
                    || f.filter.is_some()
                    || f.null_treatment.is_some()
                    || !f.within_group.is_empty()
                {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set modifier"));
                }
                let FunctionArguments::List(list) = &f.args else {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set arguments"));
                };
                if list.duplicate_treatment.is_some() || !list.clauses.is_empty() {
                    exn::bail!(SqlError::invalid_sql("Invalid grouping-set arguments"));
                }
                let levels = list
                    .args
                    .iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(SqlExpr {
                            kind: ExprKind::Tuple(xs),
                            ..
                        })) => Ok(xs.clone()),
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(x)) => Ok(vec![x.clone()]),
                        _ => Err(exn::Exn::new(SqlError::invalid_sql(
                            "Invalid grouping-set argument",
                        ))),
                    })
                    .collect::<exn::Result<Vec<_>, SqlError>>()?;
                return self.levels(
                    &levels,
                    object_name_str(&f.name).eq_ignore_ascii_case("CUBE"),
                );
            }
            _ => {}
        }
        let ordinal = match &e.kind {
            ExprKind::Value(v) => match &v.value {
                crate::syntax::ast::Value::Number(n) if n.bytes().all(|b| b.is_ascii_digit()) => {
                    Some(n)
                }
                _ => None,
            },
            _ => None,
        };
        let expr = if let Some(n) = ordinal {
            let p = n
                .parse::<usize>()
                .ok()
                .and_then(|n| n.checked_sub(1))
                .and_then(|i| self.projections.get(i))
                .ok_or_else(|| {
                    SqlError::invalid_sql("GROUP BY ordinal is outside the SELECT list")
                })?;
            p.expr.clone()
        } else {
            self.binder
                .bind_expr_with_aliases(e, self.scope, self.aliases)?
        };
        if self.binder.specials.borrow().contains_unnest(&expr) {
            exn::bail!(SqlError::invalid_sql("UNNEST is not allowed in GROUP BY"));
        }
        if self.binder.contains_grouping(&expr)
            || self.binder.contains_aggregate(&expr)
            || self.binder.contains_window(&expr)
        {
            exn::bail!(SqlError::invalid_sql(
                "GROUP BY cannot contain GROUPING, aggregate or window functions"
            ));
        }
        let index = if let Some(&i) = self.expr_indices.get(&expr) {
            i
        } else {
            let i = self.exprs.len();
            self.exprs.push(expr.clone());
            self.expr_indices.insert(expr, i);
            i
        };
        Ok(vec![vec![index]])
    }
}

impl Grouping {
    pub(crate) fn bind(
        binder: &mut SqlBinder,
        group_by: &GroupByExpr,
        scope: &BindScope,
        input: &Schema,
        projections: &[NamedExpr],
        aliases: &SelectAliases,
    ) -> exn::Result<Self, SqlError> {
        let GroupByExpr::Expressions(items) = group_by else {
            let mut exprs = Vec::new();
            let mut expr_indices = HashMap::new();
            for expr in projections.iter().map(|p| &p.expr) {
                if !binder.contains_aggregate(expr)
                    && !binder.contains_window(expr)
                    && !binder.contains_grouping(expr)
                    && !expr_indices.contains_key(expr)
                {
                    let idx = exprs.len();
                    exprs.push(expr.clone());
                    expr_indices.insert(expr.clone(), idx);
                }
            }
            return Ok(Self {
                exprs,
                expr_indices,
                extended: None,
            });
        };
        let mut builder = SetBuilder {
            binder,
            scope,
            projections,
            aliases,
            exprs: vec![],
            expr_indices: HashMap::new(),
            extended: false,
        };
        let mut sets = builder.list(items)?;
        let SetBuilder {
            exprs,
            expr_indices,
            extended,
            ..
        } = builder;
        if !extended {
            return Ok(Self {
                exprs,
                expr_indices,
                extended: None,
            });
        }
        for set in &mut sets {
            set.sort_unstable();
            set.dedup();
        }
        let mut fresh = |base| loop {
            let n = binder.next_unique_col(base);
            if input.index_of(&n).is_none() {
                break n;
            }
        };
        Ok(Self {
            exprs,
            expr_indices,
            extended: Some(ExtendedGrouping {
                sets,
                id_col: next_column_id(),
                id_name: fresh("grouping_set_id"),
            }),
        })
    }

    pub(crate) fn plan_sets(&self, schema: &Schema) -> exn::Result<GroupingPlan, SqlError> {
        let Some(ext) = &self.extended else {
            return Ok((Vec::new(), Vec::new(), None));
        };
        let nulls = self
            .exprs
            .iter()
            .map(|e| {
                Ok(ScalarValue::Null(
                    e.data_type(schema).map_err(SqlError::from)?,
                ))
            })
            .collect::<exn::Result<Vec<_>, SqlError>>()?;
        let mut defaults = Vec::new();
        let mut grouping_sets = Vec::with_capacity(ext.sets.len());
        for (index, set) in ext.sets.iter().enumerate() {
            let id_val = index as i64;
            let mut keys = set.clone();
            keys.sort_unstable();
            keys.dedup();
            if keys.is_empty() {
                let mut key = nulls.clone();
                key.push(ScalarValue::Int64(id_val));
                defaults.push(key);
            }
            grouping_sets.push(GroupingSet { id: id_val, keys });
        }
        let set_id_field = Field::new(&ext.id_name, DataType::Int64, false).with_id(ext.id_col);
        Ok((grouping_sets, defaults, Some(set_id_field)))
    }

    fn mask(&self, args: &[Expr], group_ids: &[ColumnId]) -> exn::Result<Expr, SqlError> {
        if self.exprs.is_empty() && !self.is_extended() {
            exn::bail!(SqlError::invalid_sql("GROUPING requires GROUP BY"));
        }
        let ids = args
            .iter()
            .map(|a| {
                self.expr_indices.get(a).copied().ok_or_else(|| {
                    exn::Exn::new(SqlError::invalid_sql(format!(
                        "GROUPING argument {a} is not a grouping expression"
                    )))
                })
            })
            .collect::<exn::Result<Vec<_>, SqlError>>()?;
        let Some(ext) = &self.extended else {
            return Ok(lit(0_i64));
        };
        let masks: Vec<_> = ext
            .sets
            .iter()
            .map(|set| {
                ids.iter().fold(0_i64, |mask, i| {
                    (mask << 1) | i64::from(set.binary_search(i).is_err())
                })
            })
            .collect();
        let default = *masks
            .last()
            .ok_or_else(|| SqlError::invalid_sql("No grouping sets"))?;
        let when_then = masks
            .iter()
            .enumerate()
            .filter(|(_, mask)| **mask != default)
            .map(|(i, mask)| (lit(i as i64), lit(*mask)))
            .collect::<Vec<_>>();
        if when_then.is_empty() {
            return Ok(lit(default));
        }
        let agg_set_id = group_ids
            .get(self.exprs.len())
            .copied()
            .unwrap_or(ext.id_col);
        Ok(Expr::Case {
            operand: Some(Box::new(col_with_id(
                agg_set_id,
                None,
                &ext.id_name,
                DataType::Int64,
            ))),
            when_then,
            else_expr: Some(Box::new(lit(default))),
            data_type: DataType::Int64,
        })
    }

    pub(crate) fn resolve(
        &self,
        expr: Expr,
        group_ids: &[ColumnId],
        specials: &mut crate::binder::expr::SelectSpecials,
        resolved_windows: &mut std::collections::HashSet<ColumnId>,
    ) -> exn::Result<Expr, SqlError> {
        if let Expr::Column { id, .. } = &expr {
            if let Some(args) = specials.groupings.get(id).cloned() {
                return self.mask(&args, group_ids);
            }
            if specials.windows.contains_key(id) && resolved_windows.insert(*id) {
                specials.try_map_window_exprs(*id, |specials, child| {
                    self.resolve(child, group_ids, specials, resolved_windows)
                })?;
                return Ok(expr);
            }
        }
        if let Some(&i) = self.expr_indices.get(&expr) {
            let gid = group_ids
                .get(i)
                .copied()
                .filter(|id| id.is_bound())
                .ok_or_else(|| {
                    SqlError::internal(format!("Grouping key {i} is missing a bound ColumnId"))
                })?;
            return Ok(col_with_id(
                gid,
                None,
                self.exprs[i].output_name(),
                self.exprs[i].get_type(),
            ));
        }
        Ok(
            goose_ir::try_map_expr_children::<exn::Exn<SqlError>, _>(expr, |child| {
                Ok(Transformed::yes(self.resolve(
                    child,
                    group_ids,
                    specials,
                    resolved_windows,
                )?))
            })?
            .data,
        )
    }
}
