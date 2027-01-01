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

use std::time::UNIX_EPOCH;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::UntypedExpr;

use crate::binder::SqlBinder;
use crate::binder::expr::SelectAliases;
use crate::binder::scope::BindScope;
use crate::binder::scope::IdentRef;
use crate::binder::scope::ResolveError;
use crate::binder::scope::ScopeCol;
use crate::error::SqlError;
use crate::syntax::ast;
use crate::syntax::ast::Query;

enum ResolvedName<'a> {
    Column(ScopeCol, usize),
    Alias(&'a Expr),
}

fn lookup_alias<'a>(
    aliases: &'a SelectAliases,
    name: IdentRef<'_>,
) -> exn::Result<Option<&'a Expr>, SqlError> {
    let mut matches = aliases.iter().filter(|(alias, _)| name.matches(alias));
    if let Some((_, expr)) = matches.next() {
        if matches.next().is_some() {
            exn::bail!(SqlError::ambiguous_column(format!(
                "Ambiguous SELECT alias '{}'",
                name.value
            )));
        }
        return Ok(Some(expr));
    }
    Ok(None)
}

impl SqlBinder<'_> {
    fn find_name<'a>(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
        aliases: &'a SelectAliases,
    ) -> exn::Result<Option<ResolvedName<'a>>, SqlError> {
        for (depth, level) in std::iter::once(scope)
            .chain(self.outer_scopes.iter().rev())
            .enumerate()
        {
            match level.resolve(qualifier, name) {
                Ok(col) => return Ok(Some(ResolvedName::Column(col, depth))),
                Err(ResolveError::Ambiguous(e)) => exn::bail!(SqlError::ambiguous_column(e)),
                Err(ResolveError::NotFound(_))
                    if qualifier
                        .is_some_and(|q| level.cols.iter().any(|c| c.matches_qualifier(q))) =>
                {
                    break;
                }
                Err(ResolveError::NotFound(_)) => {}
            }
            // In post-projection clauses (HAVING / QUALIFY), local SELECT aliases shadow outer
            // correlated columns while still deferring to local FROM columns.
            if depth == 0
                && qualifier.is_none()
                && aliases.shadow_outer()
                && let Some(expr) = lookup_alias(aliases, name)?
            {
                return Ok(Some(ResolvedName::Alias(expr)));
            }
        }
        // In pre-projection clauses (WHERE / lateral SELECT aliases), outer correlated columns
        // take precedence over local SELECT aliases.
        if qualifier.is_none()
            && !aliases.shadow_outer()
            && let Some(expr) = lookup_alias(aliases, name)?
        {
            return Ok(Some(ResolvedName::Alias(expr)));
        }
        Ok(None)
    }

    pub(crate) fn try_resolve_name_untyped(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
        aliases: &SelectAliases,
    ) -> exn::Result<Option<UntypedExpr>, SqlError> {
        Ok(self
            .find_name(scope, qualifier, name, aliases)?
            .map(|found| match found {
                ResolvedName::Column(col, depth) => scope_column_expr(col, depth),
                ResolvedName::Alias(expr) => UntypedExpr::Typed(expr.clone()),
            }))
    }

    pub(crate) fn resolve_name_untyped(
        &self,
        scope: &BindScope,
        qualifier: Option<&[IdentRef<'_>]>,
        name: IdentRef<'_>,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        self.try_resolve_name_untyped(scope, qualifier, name, aliases)?
            .ok_or_else(|| {
                exn::Exn::new(scope.resolve(qualifier, name).unwrap_err().into_sql_error())
            })
    }

    pub(crate) fn lower_compound_identifier(
        &self,
        parts: &[ast::Ident],
        scope: &BindScope,
        aliases: &SelectAliases,
    ) -> exn::Result<UntypedExpr, SqlError> {
        if parts.len() < 2 {
            exn::bail!(SqlError::invalid_sql("Expected a compound identifier"));
        }
        let identifiers = parts.iter().map(IdentRef::from).collect::<Vec<_>>();
        let (name, qualifier) = identifiers.split_last().expect("compound identifier");
        if let Some(expr) = self.try_resolve_name_untyped(scope, Some(qualifier), *name, aliases)? {
            return Ok(expr);
        }
        for count in (0..=3.min(parts.len() - 1)).rev() {
            let prefix = (count > 0).then_some(&identifiers[..count]);
            if let Some(ResolvedName::Column(col, _)) =
                self.find_name(scope, prefix, identifiers[count], &SelectAliases::new())?
                && count + 1 < parts.len()
            {
                if col.data_type == DataType::Variant {
                    exn::bail!(SqlError::invalid_sql(format!(
                        "Dot access on VARIANT column '{}' is not supported; use subscript syntax (e.g. {}['field']) or JSON_EXTRACT",
                        col.orig_name, col.orig_name
                    )));
                }
                exn::bail!(SqlError::invalid_sql(format!(
                    "Dot field access on column '{}' (type {}) is not supported",
                    col.orig_name, col.data_type
                )));
            }
        }
        self.resolve_name_untyped(scope, Some(qualifier), *name, aliases)
    }

    pub(crate) fn statement_time_micros(&self) -> exn::Result<i64, SqlError> {
        if let Some(value) = self.statement_time.get() {
            return Ok(value);
        }
        let now = self
            .explicit_statement_time
            .unwrap_or_else(|| self.provider.statement_time());
        let micros = match now.duration_since(UNIX_EPOCH) {
            Ok(duration) => duration.as_micros() as i128,
            Err(before) => -(before.duration().as_nanos().div_ceil(1_000) as i128),
        };
        let value = i64::try_from(micros)
            .map_err(|_| SqlError::overflow("Current UTC timestamp is out of range"))?;
        self.statement_time.set(Some(value));
        Ok(value)
    }

    pub(crate) fn bind_expression_query(
        &self,
        query: &Query,
        scope: &BindScope,
        one_column: bool,
    ) -> exn::Result<Box<LogicalPlan>, SqlError> {
        let mut child = self.child_binder();
        child.outer_scopes.push(scope.clone());
        let plan = child.bind_query(query)?;
        if one_column && plan.schema().len() != 1 {
            exn::bail!(SqlError::invalid_sql(
                "Subquery requires exactly one output column"
            ));
        }
        Ok(Box::new(plan))
    }
}

fn scope_column_expr(col: ScopeCol, depth: usize) -> UntypedExpr {
    if depth == 0 {
        UntypedExpr::Column {
            id: col.id,
            qualifier: None,
            name: col.ir_name,
        }
    } else {
        UntypedExpr::OuterColumn {
            id: col.id,
            qualifier: col.qualifier(),
            name: col.ir_name,
            data_type: col.data_type,
            nullable: col.nullable,
            depth,
        }
    }
}
