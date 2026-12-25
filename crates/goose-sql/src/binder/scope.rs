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

use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::next_column_id;

use super::expr::NamedExpr;
use crate::error::SqlError;
use crate::syntax::ast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct IdentRef<'a> {
    pub(super) value: &'a str,
    pub(super) quoted: bool,
}

impl<'a> IdentRef<'a> {
    pub(super) fn matches(self, stored: &str) -> bool {
        if self.quoted {
            self.value == stored
        } else {
            self.value.eq_ignore_ascii_case(stored)
        }
    }
}

impl<'a> From<&'a ast::Ident> for IdentRef<'a> {
    fn from(ident: &'a ast::Ident) -> Self {
        Self {
            value: &ident.value,
            quoted: ident.quote_style.is_some(),
        }
    }
}

pub(super) fn ident_parts(name: &ast::ObjectName) -> Vec<IdentRef<'_>> {
    name.0.iter().map(IdentRef::from).collect()
}

/// SQL relation lookup tries the original spelling first, then folds only unquoted parts.
pub(super) fn relation_candidates<'a>(
    exact: &'a str,
    folded: &'a str,
) -> impl Iterator<Item = &'a str> {
    std::iter::once(exact).chain((exact != folded).then_some(folded))
}

pub(super) fn fold_unquoted_parts(name: &ast::ObjectName) -> String {
    ident_parts(name)
        .into_iter()
        .map(|part| {
            if part.quoted {
                part.value.to_owned()
            } else {
                part.value.to_ascii_lowercase()
            }
        })
        .collect::<Vec<_>>()
        .join(".")
}

#[derive(Debug, Clone)]
pub(super) struct ScopeCol {
    pub(super) id: ColumnId,
    pub(super) qualified_only: bool,
    pub(super) hidden: bool,
    pub(super) qualifier_parts: Vec<String>,
    pub(super) qualifier_suffixes: bool,
    pub(super) orig_name: String,
    pub(super) ir_name: String,
    pub(super) data_type: DataType,
    pub(super) nullable: bool,
}

impl ScopeCol {
    pub(super) fn matches_qualifier(&self, qualifier: &[IdentRef<'_>]) -> bool {
        let stored = &self.qualifier_parts;
        qualifier.len() <= stored.len()
            && (qualifier.len() == stored.len() || self.qualifier_suffixes)
            && qualifier
                .iter()
                .rev()
                .zip(stored.iter().rev())
                .all(|(supplied, stored)| supplied.matches(stored))
    }

    pub(super) fn qualifier(&self) -> Option<String> {
        (!self.qualifier_parts.is_empty()).then(|| self.qualifier_parts.join("."))
    }
}

#[derive(Debug)]
pub(super) enum ResolveError {
    NotFound(String),
    Ambiguous(String),
}

impl ResolveError {
    pub(super) fn into_sql_error(self) -> SqlError {
        match self {
            Self::NotFound(m) => SqlError::invalid_sql(m),
            Self::Ambiguous(m) => SqlError::ambiguous_column(m),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct BindScope {
    pub(super) cols: Vec<ScopeCol>,
}

impl BindScope {
    pub(super) fn from_schema(qualifier: Option<String>, schema: &Schema) -> Self {
        Self::from_scan_schema(qualifier, schema, schema.len())
    }

    pub(super) fn from_scan_schema(
        qualifier: Option<String>,
        schema: &Schema,
        visible_len: usize,
    ) -> Self {
        let qualifier_parts: Vec<_> = qualifier.into_iter().collect();
        let cols = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| ScopeCol {
                id: f.column_id(),
                qualified_only: false,
                hidden: i >= visible_len,
                qualifier_parts: qualifier_parts.clone(),
                qualifier_suffixes: false,
                orig_name: f.name.clone(),
                ir_name: f.name.clone(),
                data_type: f.data_type.clone(),
                nullable: f.nullable,
            })
            .collect();
        Self { cols }
    }

    pub(super) fn resolve(
        &self,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
    ) -> Result<ScopeCol, ResolveError> {
        let matches: Vec<&ScopeCol> = self
            .cols
            .iter()
            .filter(|c| {
                let name_ok = name.matches(&c.orig_name);
                match qualifier {
                    Some(q) => name_ok && c.matches_qualifier(q),
                    None => name_ok && !c.qualified_only,
                }
            })
            .collect();

        if matches.is_empty() {
            let full = match qualifier {
                Some(q) => format!(
                    "{}.{}",
                    q.iter()
                        .map(|part| part.value)
                        .collect::<Vec<_>>()
                        .join("."),
                    name.value
                ),
                None => name.value.to_owned(),
            };
            let visible = self.cols.iter().filter(|c| !c.hidden).collect::<Vec<_>>();
            let label = |col: &ScopeCol| match col.qualifier().as_deref() {
                Some(q) if q.contains('/') || q.len() > 48 => {
                    let duplicates = visible
                        .iter()
                        .filter(|c| c.orig_name.eq_ignore_ascii_case(&col.orig_name))
                        .count();
                    if duplicates == 1 {
                        col.orig_name.clone()
                    } else {
                        let clean = q.split(['?', '#']).next().unwrap_or(q);
                        let last = clean.rsplit('/').next().unwrap_or(clean);
                        format!("{last}.{}", col.orig_name)
                    }
                }
                Some(q) => format!("{q}.{}", col.orig_name),
                None => col.orig_name.clone(),
            };
            let avail = visible.iter().map(|c| label(c)).collect::<Vec<_>>();
            let best = visible
                .iter()
                .filter(|c| qualifier.is_none_or(|q| c.matches_qualifier(q)))
                .filter_map(|c| {
                    name_distance(name.value, &c.orig_name).map(|score| (score, label(c)))
                })
                .min();
            let hint =
                best.map_or_else(String::new, |(_, name)| format!(". Did you mean '{name}'?"));
            return Err(ResolveError::NotFound(format!(
                "Column '{full}' not found in scope [{}]{hint}",
                avail.join(", ")
            )));
        }
        if matches.len() > 1 {
            return Err(ResolveError::Ambiguous(format!(
                "Ambiguous column reference '{}'",
                name.value
            )));
        }
        Ok(matches[0].clone())
    }

    pub(super) fn schema(&self) -> Schema {
        Schema::new(
            self.cols
                .iter()
                .map(|c| {
                    Field::new(c.ir_name.clone(), c.data_type.clone(), c.nullable).with_id(c.id)
                })
                .collect(),
        )
    }
}

pub fn suggest_name<'a>(
    target: &str,
    candidates: impl IntoIterator<Item = &'a str>,
) -> Option<&'a str> {
    candidates
        .into_iter()
        .filter_map(|candidate| {
            if target == candidate || candidate.contains(['/', '\\', ':']) {
                return None;
            }
            if let Some(score) = name_distance(target, candidate) {
                return Some((false, score, candidate));
            }
            let suffix = if target.contains('.') {
                candidate.split_once('.')?.1
            } else {
                candidate.rsplit_once('.')?.1
            };
            let score = if target.eq_ignore_ascii_case(suffix) {
                0
            } else {
                name_distance(target, suffix)?
            };
            Some((true, score, candidate))
        })
        .min()
        .map(|(_, _, candidate)| candidate)
}

pub(super) fn name_distance(left: &str, right: &str) -> Option<usize> {
    // Column suggestions are an error-path aid. Limit work for unusually long identifiers.
    if left.len() > 128 || right.len() > 128 {
        return None;
    }
    let left_len = left.chars().count();
    let right_len = right.chars().count();
    let limit = if left_len < 5 { 1 } else { 2 };
    if left_len.abs_diff(right_len) > limit {
        return None;
    }
    let score = goose_parser::edit_distance(left, right);
    (score > 0 && score <= limit).then_some(score)
}

/// Stamps unique [`ColumnId`]s onto a projection's output fields, preserving input IDs on
/// non-duplicated unaliased bare column pass-throughs so identity projections remain recognizable.
pub(super) fn assign_project_ids(projs: &[NamedExpr], fields: &mut [Field]) {
    let mut seen = HashSet::new();
    for (proj, field) in projs.iter().zip(fields.iter_mut()) {
        if !proj.aliased
            && let Expr::Column { id, .. } = &proj.expr
            && id.is_bound()
            && seen.insert(*id)
        {
            field.id = *id;
            continue;
        }
        let fresh = next_column_id();
        seen.insert(fresh);
        field.id = fresh;
    }
}

pub(super) fn build_output_scope(
    out_schema: &Schema,
    out_projs: &[NamedExpr],
    from_scope: &BindScope,
) -> BindScope {
    let mut cols = Vec::with_capacity(out_schema.len());
    for (idx, field) in out_schema.fields.iter().enumerate() {
        let mut qualifier_parts = Vec::new();
        let mut qualifier_suffixes = false;
        if let Some(proj) = out_projs.get(idx)
            && !proj.aliased
            && let Expr::Column { id, name, .. } = &proj.expr
        {
            let src = if id.is_bound() {
                from_scope.cols.iter().find(|c| c.id == *id)
            } else {
                from_scope.cols.iter().find(|c| c.ir_name == *name)
            };
            if let Some(src) = src {
                qualifier_parts = src.qualifier_parts.clone();
                qualifier_suffixes = src.qualifier_suffixes;
            }
        }
        cols.push(ScopeCol {
            id: field.column_id(),
            qualified_only: false,
            hidden: false,
            qualifier_parts,
            qualifier_suffixes,
            orig_name: field.name.clone(),
            ir_name: field.name.clone(),
            data_type: field.data_type.clone(),
            nullable: field.nullable,
        });
    }
    BindScope { cols }
}
