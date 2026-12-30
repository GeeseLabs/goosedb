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
use std::cell::RefCell;
use std::collections::HashMap;
use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::Schema;
use goose_ir::next_column_id;

use crate::binder::expr::NamedExpr;
use crate::error::SqlError;
use crate::syntax::ast;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IdentRef<'a> {
    pub(crate) value: &'a str,
    pub(crate) quoted: bool,
}

impl<'a> IdentRef<'a> {
    pub(crate) fn matches(self, stored: &str) -> bool {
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

pub(crate) fn ident_parts(name: &ast::ObjectName) -> Vec<IdentRef<'_>> {
    name.0.iter().map(IdentRef::from).collect()
}

/// SQL relation lookup tries the original spelling first, then folds only unquoted parts.
pub(crate) fn relation_candidates<'a>(
    exact: &'a str,
    folded: &'a str,
) -> impl Iterator<Item = &'a str> {
    std::iter::once(exact).chain((exact != folded).then_some(folded))
}

pub(crate) fn exact_relation_name(name: &ast::ObjectName) -> String {
    if let [single] = name.0.as_slice()
        && single.value.contains(['/', '\\', ':'])
    {
        return single.value.clone();
    }
    goose_ir::RelationRef::format_parts(name.0.iter().map(|part| part.value.as_str()))
}

pub(crate) fn fold_unquoted_parts(name: &ast::ObjectName) -> String {
    if let [single] = name.0.as_slice()
        && single.value.contains(['/', '\\', ':'])
    {
        return if single.quote_style.is_some() {
            single.value.clone()
        } else {
            single.value.to_ascii_lowercase()
        };
    }
    let parts: Vec<String> = ident_parts(name)
        .into_iter()
        .map(|part| {
            if part.quoted {
                part.value.to_owned()
            } else {
                part.value.to_ascii_lowercase()
            }
        })
        .collect();
    goose_ir::RelationRef::format_parts(parts.iter().map(String::as_str))
}

#[derive(Debug, Clone)]
pub(crate) struct ScopeCol {
    pub(crate) id: ColumnId,
    pub(crate) qualified_only: bool,
    pub(crate) hidden: bool,
    pub(crate) qualifier_parts: Vec<String>,
    pub(crate) qualifier_suffixes: bool,
    pub(crate) orig_name: String,
    pub(crate) ir_name: String,
    pub(crate) data_type: DataType,
    pub(crate) nullable: bool,
}

impl ScopeCol {
    pub(crate) fn matches_qualifier(&self, qualifier: &[IdentRef<'_>]) -> bool {
        let stored = &self.qualifier_parts;
        qualifier.len() <= stored.len()
            && (qualifier.len() == stored.len() || self.qualifier_suffixes)
            && qualifier
                .iter()
                .rev()
                .zip(stored.iter().rev())
                .all(|(supplied, stored)| supplied.matches(stored))
    }

    pub(crate) fn qualifier(&self) -> Option<String> {
        (!self.qualifier_parts.is_empty()).then(|| self.qualifier_parts.join("."))
    }
}

#[derive(Debug)]
pub(crate) enum ResolveError {
    NotFound(String),
    Ambiguous(String),
}

impl ResolveError {
    pub(crate) fn into_sql_error(self) -> SqlError {
        match self {
            Self::NotFound(m) => SqlError::column_not_found(m),
            Self::Ambiguous(m) => SqlError::ambiguous_column(m),
        }
    }
}

const INDEX_THRESHOLD: usize = 16;

#[derive(Debug, Default)]
struct NameIndex {
    len: usize,
    first_id: Option<ColumnId>,
    last_id: Option<ColumnId>,
    by_lower_name: HashMap<String, Vec<usize>>,
}

impl NameIndex {
    fn build(cols: &[ScopeCol]) -> Self {
        let mut by_lower_name: HashMap<String, Vec<usize>> = HashMap::with_capacity(cols.len());
        for (i, col) in cols.iter().enumerate() {
            by_lower_name
                .entry(col.orig_name.to_ascii_lowercase())
                .or_default()
                .push(i);
        }
        Self {
            len: cols.len(),
            first_id: cols.first().map(|c| c.id),
            last_id: cols.last().map(|c| c.id),
            by_lower_name,
        }
    }

    fn is_valid(&self, cols: &[ScopeCol]) -> bool {
        self.len == cols.len()
            && self.first_id == cols.first().map(|c| c.id)
            && self.last_id == cols.last().map(|c| c.id)
    }
}

#[derive(Debug, Default)]
enum ScopeIndexCache {
    #[default]
    Empty,
    SeenOnce,
    Built(NameIndex),
}

#[derive(Debug, Default)]
pub(crate) struct BindScope {
    pub(crate) cols: Vec<ScopeCol>,
    index: RefCell<ScopeIndexCache>,
}

impl Clone for BindScope {
    fn clone(&self) -> Self {
        Self {
            cols: self.cols.clone(),
            index: RefCell::new(ScopeIndexCache::Empty),
        }
    }
}

impl BindScope {
    pub(crate) fn new(cols: Vec<ScopeCol>) -> Self {
        Self {
            cols,
            index: RefCell::new(ScopeIndexCache::Empty),
        }
    }
    pub(crate) fn qualify_relation(&mut self, parts: &[IdentRef<'_>], folded: bool) {
        if parts.len() < 2 {
            return;
        }
        let qualifiers = parts
            .iter()
            .map(|part| {
                if folded && !part.quoted {
                    part.value.to_ascii_lowercase()
                } else {
                    part.value.to_owned()
                }
            })
            .collect::<Vec<_>>();
        for col in &mut self.cols {
            col.qualifier_parts.clone_from(&qualifiers);
            col.qualifier_suffixes = true;
        }
    }

    pub(crate) fn from_schema(qualifier: Option<String>, schema: &Schema) -> Self {
        Self::from_scan_schema(qualifier, schema, schema.len())
    }

    pub(crate) fn from_scan_schema(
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
        Self::new(cols)
    }

    pub(crate) fn resolve(
        &self,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
    ) -> Result<ScopeCol, ResolveError> {
        let matches_col = |c: &ScopeCol| {
            let name_ok = name.matches(&c.orig_name);
            match qualifier {
                Some(q) => name_ok && c.matches_qualifier(q),
                None => name_ok && !c.qualified_only,
            }
        };
        let matches: Vec<&ScopeCol> = if self.cols.len() < INDEX_THRESHOLD {
            self.cols.iter().filter(|c| matches_col(c)).collect()
        } else {
            let mut cache = self.index.borrow_mut();
            match &mut *cache {
                ScopeIndexCache::Empty => {
                    *cache = ScopeIndexCache::SeenOnce;
                    drop(cache);
                    self.cols.iter().filter(|c| matches_col(c)).collect()
                }
                ScopeIndexCache::SeenOnce => {
                    let built = NameIndex::build(&self.cols);
                    *cache = ScopeIndexCache::Built(built);
                    let ScopeIndexCache::Built(idx) = &*cache else {
                        unreachable!()
                    };
                    let key: Cow<'_, str> = if name.value.bytes().any(|b| b.is_ascii_uppercase()) {
                        Cow::Owned(name.value.to_ascii_lowercase())
                    } else {
                        Cow::Borrowed(name.value)
                    };
                    idx.by_lower_name
                        .get(key.as_ref())
                        .into_iter()
                        .flatten()
                        .map(|&i| &self.cols[i])
                        .filter(|c| matches_col(c))
                        .collect()
                }
                ScopeIndexCache::Built(idx) => {
                    if !idx.is_valid(&self.cols) {
                        *idx = NameIndex::build(&self.cols);
                    }
                    let key: Cow<'_, str> = if name.value.bytes().any(|b| b.is_ascii_uppercase()) {
                        Cow::Owned(name.value.to_ascii_lowercase())
                    } else {
                        Cow::Borrowed(name.value)
                    };
                    idx.by_lower_name
                        .get(key.as_ref())
                        .into_iter()
                        .flatten()
                        .map(|&i| &self.cols[i])
                        .filter(|c| matches_col(c))
                        .collect()
                }
            }
        };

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
            let candidates: Vec<(&ScopeCol, String)> = visible
                .iter()
                .filter(|c| qualifier.is_none_or(|q| c.matches_qualifier(q)))
                .map(|c| (*c, label(c)))
                .collect();
            let hint = goose_parser::suggest_similar(
                name.value,
                candidates.iter().map(|(c, _)| c.orig_name.as_str()),
            )
            .and_then(|matched| {
                candidates
                    .iter()
                    .filter(|(c, _)| c.orig_name == matched)
                    .map(|(_, lbl)| lbl.as_str())
                    .min()
            })
            .map_or_else(String::new, |suggestion| {
                format!(". Did you mean '{suggestion}'?")
            });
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

    pub(crate) fn schema(&self) -> Schema {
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

/// Stamps unique [`ColumnId`]s onto a projection's output fields, preserving input IDs on
/// non-duplicated unaliased bare column pass-throughs so identity projections remain recognizable.
pub(crate) fn assign_project_ids(projs: &[NamedExpr], fields: &mut [Field]) {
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

pub(crate) fn build_output_scope(
    out_schema: &Schema,
    out_projs: &[NamedExpr],
    from_scope: &BindScope,
) -> BindScope {
    let use_index = from_scope.cols.len() >= INDEX_THRESHOLD && out_schema.len() >= INDEX_THRESHOLD;
    let by_id: Option<HashMap<ColumnId, usize>> = use_index.then(|| {
        let mut map = HashMap::with_capacity(from_scope.cols.len());
        for (i, c) in from_scope.cols.iter().enumerate() {
            if c.id.is_bound() {
                map.entry(c.id).or_insert(i);
            }
        }
        map
    });
    let mut by_ir_name: Option<HashMap<&str, usize>> = None;
    let mut cols = Vec::with_capacity(out_schema.len());
    for (idx, field) in out_schema.fields.iter().enumerate() {
        let mut qualifier_parts = Vec::new();
        let mut qualifier_suffixes = false;
        if let Some(proj) = out_projs.get(idx)
            && !proj.aliased
            && let Expr::Column { id, name, .. } = &proj.expr
        {
            let src = if id.is_bound() {
                if let Some(map) = &by_id {
                    map.get(id).map(|&i| &from_scope.cols[i])
                } else {
                    from_scope.cols.iter().find(|c| c.id == *id)
                }
            } else if use_index {
                let map = by_ir_name.get_or_insert_with(|| {
                    let mut map = HashMap::with_capacity(from_scope.cols.len());
                    for (i, c) in from_scope.cols.iter().enumerate() {
                        map.entry(c.ir_name.as_str()).or_insert(i);
                    }
                    map
                });
                map.get(name.as_str()).map(|&i| &from_scope.cols[i])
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
    BindScope::new(cols)
}
