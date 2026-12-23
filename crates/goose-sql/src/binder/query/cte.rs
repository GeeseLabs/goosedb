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

use std::cell::OnceCell;
use std::collections::HashSet;
use std::rc::Rc;

use goose_ir::CteDef;
use goose_ir::LogicalPlan;
use goose_ir::Schema;

use super::allocate_cte_id;
use crate::binder::SqlBinder;
use crate::binder::declared_name;
use crate::binder::scan::rename_table_columns;
use crate::binder::scope::IdentRef;
use crate::error::SqlError;
use crate::syntax::ast;

struct Definition {
    name: String,
    syntax: ast::Cte,
    bound: OnceCell<Vec<CteDef>>,
}

/// A definition sees earlier siblings and the outer columns visible at its declaration.
#[derive(Clone)]
pub(in crate::binder) struct CteScope {
    definitions: Rc<Vec<Definition>>,
    visible: usize,
    outer_depth: usize,
    /// Under RECURSIVE, `definitions[visible]` is in scope while it is being bound.
    recursive: bool,
    /// What a self-reference reads. Absent outside the recursive term.
    pub(super) working_table: Option<(u64, Schema)>,
}

impl CteScope {
    /// Resolves a reference to the definition being bound (`offset` 0) or to a later sibling.
    fn resolve_unfinished(&self, offset: usize) -> exn::Result<(String, u64, Schema), SqlError> {
        let name = &self.definitions[self.visible + offset].name;
        if offset > 0 {
            exn::bail!(SqlError::invalid_sql(format!(
                "CTE '{name}' is referenced before its definition; mutual recursion is not supported"
            )));
        }
        match &self.working_table {
            Some((id, schema)) => Ok((name.clone(), *id, schema.clone())),
            None => exn::bail!(SqlError::invalid_sql(format!(
                "Recursive CTE '{name}' must have the form 'non-recursive term UNION [ALL] \
                 recursive term' and may only reference itself in the recursive term"
            ))),
        }
    }
}

impl SqlBinder<'_> {
    pub(super) fn bind_with(
        &mut self,
        query: &ast::Query,
        with: &ast::With,
        sites: super::OutputSites<'_>,
    ) -> exn::Result<LogicalPlan, SqlError> {
        let ctes = &with.cte_tables;
        let mut names = HashSet::new();
        let mut defs = Vec::with_capacity(ctes.len());
        for cte in ctes {
            let name = declared_name(&cte.alias.name);
            if !names.insert(name.clone()) {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Duplicate CTE name '{name}'"
                )));
            }
            defs.push(Definition {
                name,
                syntax: cte.clone(),
                bound: OnceCell::new(),
            });
        }
        self.ctes.push(CteScope {
            definitions: Rc::new(defs),
            visible: ctes.len(),
            outer_depth: self.outer_scopes.len(),
            recursive: with.recursive,
            working_table: None,
        });
        let body = self.bind_query_body(query, sites);
        let scope = self.ctes.pop().expect("active WITH scope");
        let mut body = body?;
        // Only this frame owns its definitions once its consumers have finished binding.
        let defs = Rc::try_unwrap(scope.definitions)
            .unwrap_or_else(|_| unreachable!("WITH frame escaped binding"));
        let mut ctes: Vec<_> = defs
            .into_iter()
            .filter_map(|d| d.bound.into_inner())
            .flatten()
            .collect();
        if ctes.is_empty() {
            return Ok(body);
        }
        if let LogicalPlan::WithCtes {
            ctes: inner,
            body: input,
        } = &mut body
        {
            ctes.append(inner);
            body = input.take();
        }
        Ok(LogicalPlan::WithCtes {
            ctes,
            body: Box::new(body),
        })
    }

    pub(in crate::binder) fn bound_ctes(&self) -> Vec<CteDef> {
        self.ctes
            .iter()
            .flat_map(|scope| scope.definitions[..scope.visible].iter())
            .filter_map(|def| def.bound.get())
            .flatten()
            .cloned()
            .collect()
    }

    #[stacksafe::stacksafe]
    pub(in crate::binder) fn resolve_cte(
        &self,
        name: IdentRef<'_>,
    ) -> exn::Result<Option<(String, u64, Schema)>, SqlError> {
        for (depth, scope) in self.ctes.iter().enumerate().rev() {
            let mut matches = scope.definitions[..scope.visible]
                .iter()
                .enumerate()
                .filter(|(_, def)| name.matches(&def.name));
            let Some((index, def)) = matches.next() else {
                if scope.recursive
                    && let Some(offset) = scope.definitions[scope.visible..]
                        .iter()
                        .position(|def| name.matches(&def.name))
                {
                    return scope.resolve_unfinished(offset).map(Some);
                }
                continue;
            };
            if matches.next().is_some() {
                exn::bail!(SqlError::invalid_sql(format!(
                    "Ambiguous CTE name '{}'",
                    name.value
                )));
            }
            if def.bound.get().is_none() {
                let mut child = self.child_binder();
                child.ctes.truncate(depth + 1);
                child.ctes[depth].visible = index;
                child.outer_scopes.truncate(scope.outer_depth);
                let mut definitions = Vec::new();
                let fixpoint = if scope.recursive {
                    child.bind_recursive_cte(&def.name, &def.syntax)?
                } else {
                    None
                };
                if let Some(definition) = fixpoint {
                    definitions.push(definition);
                } else {
                    let mut plan = child.bind_query(&def.syntax.query)?;
                    if let LogicalPlan::WithCtes { ctes, body } = &mut plan {
                        definitions.append(ctes);
                        plan = body.take();
                    }
                    let plan = rename_table_columns(plan, &def.syntax.alias.columns)?;
                    definitions.push(CteDef {
                        materialized: def.syntax.materialized == Some(true),
                        id: allocate_cte_id(),
                        plan,
                    });
                }
                def.bound
                    .set(definitions)
                    .expect("bound once per declaration");
            }
            let bound = def.bound.get().unwrap().last().unwrap();
            return Ok(Some((def.name.clone(), bound.id, bound.plan.schema())));
        }
        Ok(None)
    }
}
