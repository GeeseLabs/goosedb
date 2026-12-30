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

//! Collect relation dependencies before binding. No catalog, credentials or file access.

use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::SqlError;
use crate::binder::declared_name;
use crate::binder::scope::IdentRef;
use crate::binder::scope::relation_candidates;
use crate::syntax::ast::CatalogCommand;
use crate::syntax::ast::ContextTarget;
use crate::syntax::ast::CopySource;
use crate::syntax::ast::CreateSource;
use crate::syntax::ast::Distinct;
use crate::syntax::ast::Exploratory;
use crate::syntax::ast::Expr;
use crate::syntax::ast::ExprKind;
use crate::syntax::ast::FunctionArg;
use crate::syntax::ast::FunctionArgExpr;
use crate::syntax::ast::FunctionArgumentClause;
use crate::syntax::ast::FunctionArguments;
use crate::syntax::ast::GroupByExpr;
use crate::syntax::ast::Ident;
use crate::syntax::ast::InTarget;
use crate::syntax::ast::JoinConstraint;
use crate::syntax::ast::JoinOperator;
use crate::syntax::ast::ObjectName;
use crate::syntax::ast::OrderBy;
use crate::syntax::ast::OrderByExpr;
use crate::syntax::ast::PivotValueSource;
use crate::syntax::ast::Query;
use crate::syntax::ast::QueryModifiers;
use crate::syntax::ast::ScopeClause;
use crate::syntax::ast::ScopeGroupBy;
use crate::syntax::ast::SelectItem;
use crate::syntax::ast::SetExpr;
use crate::syntax::ast::ShowStatement;
use crate::syntax::ast::Statement;
use crate::syntax::ast::Subscript;
use crate::syntax::ast::TableFactor;
use crate::syntax::ast::TableWithJoins;
use crate::syntax::ast::WindowFrameBound;
use crate::syntax::ast::WindowType;

/// Inputs for rewriting a SQL statement before sending it to a remote coordinator.
pub struct RemoteRewriteContext<'a> {
    /// Default catalog or `catalog.namespace` (for example `"raw"` or `"raw.sales"`).
    pub default_db: Option<&'a str>,
    /// Catalog names declared in the client workspace.
    pub known_catalogs: &'a BTreeSet<String>,
    /// Local session tables that shadow the default catalog.
    pub session_tables: &'a BTreeSet<String>,
    /// Deferred remote workspace views mapped to their already-prepared SQL bodies.
    pub remote_views: &'a BTreeMap<String, String>,
}

/// Result of client-side SQL preparation for remote execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreparedRemoteSql {
    pub sql: String,
    /// True when `default_db` was absorbed into the rewritten SQL (or not needed),
    /// so the client does not need to send `workspace.defaults.catalog` on the wire.
    pub default_db_applied: bool,
}

/// Identifier components remain separate so quoted names cannot introduce
/// a catalog qualifier. Paths and table functions require local resolution.
pub enum StatementSource {
    Table(Vec<String>),
    Catalog(Option<String>),
    Local,
}

#[derive(Default)]
pub struct StatementSources {
    pub sources: Vec<StatementSource>,
    pub read_only: bool,
    dynamic_pivot: bool,
}

struct RewriteState<'a> {
    ctx: &'a RemoteRewriteContext<'a>,
    edits: Vec<(usize, usize, String)>,
    default_db_applied: bool,
}

struct SourceCollector<'a> {
    sources: Vec<StatementSource>,
    ctes: Vec<String>,
    dynamic_pivot: bool,
    has_relation: &'a dyn Fn(&str) -> bool,
    rewrite: Option<RewriteState<'a>>,
}

/// Resolve CTE scopes without looking up any schemas, including in subqueries.
pub fn statement_sources(sql: &str) -> exn::Result<StatementSources, SqlError> {
    let statement = crate::syntax::parse(sql)?;
    Ok(collect_sources(&statement, &|_| false))
}

/// Expand deferred remote workspace views and qualify unqualified references using `default_db`
/// so standard remote queries do not require `workspace:override` on the coordinator.
pub fn prepare_remote_sql(
    sql: &str,
    ctx: &RemoteRewriteContext<'_>,
) -> exn::Result<PreparedRemoteSql, SqlError> {
    let statement = crate::syntax::parse(sql)?;
    let mut collector = SourceCollector {
        sources: Vec::new(),
        ctes: Vec::new(),
        dynamic_pivot: false,
        has_relation: &|_| false,
        rewrite: Some(RewriteState {
            ctx,
            edits: Vec::new(),
            default_db_applied: true,
        }),
    };
    collector.statement(&statement, sql);
    let rw = collector.rewrite.expect("rewrite state installed");
    if rw.edits.is_empty() {
        return Ok(PreparedRemoteSql {
            sql: sql.to_owned(),
            default_db_applied: rw.default_db_applied,
        });
    }
    let mut edits = rw.edits;
    edits.sort_by_key(|edit| std::cmp::Reverse(edit.0));
    let mut out = sql.to_owned();
    for (start, end, replacement) in edits {
        out.replace_range(start..end, &replacement);
    }
    Ok(PreparedRemoteSql {
        sql: out,
        default_db_applied: rw.default_db_applied,
    })
}

fn quote_sql_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn quote_dotted_ident(dotted: &str) -> String {
    dotted
        .split('.')
        .map(quote_sql_ident)
        .collect::<Vec<_>>()
        .join(".")
}

/// Byte offset just past the last token of a parsed statement. Text appended
/// here precedes trailing semicolons and cannot fall inside a trailing comment.
fn statement_end(sql: &str) -> usize {
    goose_parser::lex(sql)
        .ok()
        .and_then(|tokens| {
            tokens
                .iter()
                .rev()
                .find(|token| token.kind != goose_parser::Kind::Trivia && token.text != ";")
                .map(|token| token.span.end)
        })
        .unwrap_or(sql.len())
}

impl StatementSources {
    /// Resolve unqualified query dependencies against declared names, without a schema lookup.
    pub fn for_view(sql: &str, has_relation: impl Fn(&str) -> bool) -> exn::Result<Self, SqlError> {
        let statement = crate::syntax::parse(sql)?;
        match &statement {
            Statement::Query(_) | Statement::Exploratory(_) => {}
            Statement::Sample(_) => {
                exn::bail!(SqlError::invalid_sql("Workspace views cannot use CALL"))
            }
            _ => exn::bail!(SqlError::invalid_sql(
                "Workspace views require a single read-only query"
            )),
        }
        let result = collect_sources(&statement, &has_relation);
        if result.dynamic_pivot {
            exn::bail!(SqlError::invalid_sql(
                "Workspace views require a literal PIVOT value list"
            ));
        }
        Ok(result)
    }
}

pub(crate) fn validate_view_query(
    query: &Query,
    temporary: bool,
    allow_local_sources: bool,
) -> exn::Result<(), SqlError> {
    let mut collector = SourceCollector {
        sources: Vec::new(),
        ctes: Vec::new(),
        dynamic_pivot: false,
        has_relation: &|_| false,
        rewrite: None,
    };
    collector.query(query);
    if collector
        .sources
        .iter()
        .any(|s| matches!(s, StatementSource::Local))
    {
        if !temporary {
            exn::bail!(SqlError::invalid_sql(
                "CREATE VIEW cannot access local paths or table functions"
            ));
        }
        if !allow_local_sources {
            exn::bail!(SqlError::new(
                goose_ir::ErrorCode::AccessDenied,
                "CREATE TEMP VIEW cannot access local paths or table functions when local access is restricted"
            ));
        }
    }
    Ok(())
}

fn collect_sources(statement: &Statement, has_relation: &dyn Fn(&str) -> bool) -> StatementSources {
    let mut sources = SourceCollector {
        sources: Vec::new(),
        ctes: Vec::new(),
        dynamic_pivot: false,
        has_relation,
        rewrite: None,
    };
    let read_only = sources.statement(statement, "");
    StatementSources {
        sources: sources.sources,
        dynamic_pivot: sources.dynamic_pivot,
        read_only,
    }
}

impl SourceCollector<'_> {
    fn statement(&mut self, statement: &Statement, raw_sql: &str) -> bool {
        let inner = match statement {
            Statement::Explain { statement, .. } => statement.as_ref(),
            other => other,
        };
        let mut read_only = true;
        match inner {
            Statement::Query(q) => self.query(q),
            Statement::Describe(name) => self.table(name),
            Statement::Show(show) => match show {
                ShowStatement::Catalogs | ShowStatement::Settings => {}
                ShowStatement::Properties(name) => self.table(name),
                ShowStatement::Schemas {
                    catalog: Some(name),
                }
                | ShowStatement::Tables {
                    catalog: Some(name),
                    ..
                }
                | ShowStatement::Views {
                    catalog: Some(name),
                    ..
                } => {
                    self.sources
                        .push(StatementSource::Catalog(Some(declared_name(name))));
                }
                ShowStatement::Schemas { catalog: None } => {
                    self.sources.push(StatementSource::Catalog(None));
                    if let Some(rw) = &mut self.rewrite
                        && let Some(default_db) = rw.ctx.default_db
                    {
                        let default_cat = default_db.split('.').next().unwrap_or(default_db);
                        let pos = statement_end(raw_sql);
                        rw.edits.push((
                            pos,
                            pos,
                            format!(" FROM {}", quote_sql_ident(default_cat)),
                        ));
                    }
                }
                ShowStatement::Tables { catalog: None, .. }
                | ShowStatement::Views { catalog: None, .. } => {
                    self.sources.push(StatementSource::Catalog(None));
                    if let Some(rw) = &mut self.rewrite
                        && let Some(default_db) = rw.ctx.default_db
                    {
                        let pos = statement_end(raw_sql);
                        rw.edits.push((
                            pos,
                            pos,
                            format!(" FROM {}", quote_dotted_ident(default_db)),
                        ));
                    }
                }
            },
            Statement::Catalog(cmd) => match cmd.as_ref() {
                CatalogCommand::RegisterTable { name, .. }
                | CatalogCommand::Optimize {
                    target: Some(ContextTarget::Name(name)),
                    ..
                } => {
                    read_only = false;
                    self.table_parts(name, false, false);
                }
                CatalogCommand::Optimize { target: None, .. } => {
                    read_only = false;
                    if let Some(rw) = &mut self.rewrite {
                        rw.default_db_applied = false;
                    }
                }
                CatalogCommand::Set { .. } => {}
                CatalogCommand::Use { .. }
                | CatalogCommand::Optimize {
                    target: Some(_), ..
                } => {
                    read_only = false;
                }
            },
            Statement::Exploratory(p) => {
                self.query(p.0.input());
                match &p.0 {
                    Exploratory::Summary(_) => (),
                    Exploratory::Pivot {
                        on,
                        values,
                        aggregate,
                        groups,
                        ..
                    } => {
                        self.dynamic_pivot |= values.is_none();
                        self.expr(on);
                        for v in values.iter().flatten() {
                            self.expr(&v.expr);
                        }
                        self.expr(aggregate);
                        for g in groups.iter().flatten() {
                            self.expr(g);
                        }
                    }
                    Exploratory::Unpivot { columns, .. } => {
                        for c in columns {
                            self.expr(&c.expr);
                        }
                    }
                }
                if let Some(m) = &p.1 {
                    self.modifiers(m);
                }
            }
            other => {
                read_only = false;
                match other {
                    Statement::Copy(c) => {
                        // File paths belong to the client, even when the table is remote.
                        self.sources.push(StatementSource::Local);
                        match &c.source {
                            CopySource::Query(q) => self.query(q),
                            CopySource::Table(t) => self.table(t),
                        }
                    }
                    Statement::CopyFrom(c) => {
                        self.sources.push(StatementSource::Local);
                        self.table(&c.name);
                    }
                    Statement::CreateView(v) => {
                        if v.temporary {
                            self.sources.push(StatementSource::Local);
                        } else {
                            self.table(&v.name);
                        }
                        self.query(&v.query);
                    }
                    Statement::DropView {
                        name, temporary, ..
                    } => {
                        if *temporary {
                            self.sources.push(StatementSource::Local);
                        } else {
                            self.table(name);
                        }
                    }
                    Statement::Create(c) => {
                        for key in &c.order_by {
                            self.expr(&key.expr);
                        }
                        if c.temporary {
                            self.sources.push(StatementSource::Local);
                        } else {
                            self.table(&c.table_name);
                        }
                        match &c.source {
                            CreateSource::Query(q, _) => self.query(q),
                            CreateSource::Clone { source, version } => {
                                self.table(source);
                                if let Some(v) = version {
                                    self.expr(v.expr());
                                }
                            }
                            CreateSource::Columns(_) => {}
                        }
                    }
                    Statement::Insert { table, source, .. } => {
                        self.table(table);
                        self.query(source);
                    }
                    Statement::Delete {
                        table, selection, ..
                    } => {
                        self.table(table);
                        if let Some(pred) = selection {
                            self.expr(pred);
                        }
                    }
                    Statement::Update {
                        table,
                        assignments,
                        from,
                        selection,
                        ..
                    } => {
                        self.table(table);
                        for twj in from {
                            self.join(twj);
                        }
                        for assign in assignments {
                            self.expr(&assign.value);
                        }
                        if let Some(pred) = selection {
                            self.expr(pred);
                        }
                    }
                    Statement::Merge {
                        table,
                        source,
                        on,
                        clauses,
                        ..
                    } => {
                        self.table(table);
                        self.join(source);
                        self.expr(on);
                        for clause in clauses {
                            if let Some(cond) = &clause.condition {
                                self.expr(cond);
                            }
                            match &clause.action {
                                crate::syntax::ast::MergeAction::Update(assignments) => {
                                    for assign in assignments {
                                        self.expr(&assign.value);
                                    }
                                }
                                crate::syntax::ast::MergeAction::Insert { values, .. } => {
                                    for val in values {
                                        self.expr(val);
                                    }
                                }
                                crate::syntax::ast::MergeAction::Delete => {}
                            }
                        }
                    }
                    Statement::Drop {
                        names,
                        temporary: false,
                        ..
                    } => {
                        for t in names {
                            self.table(t);
                        }
                    }
                    // A new table name is relative to the table it replaces.
                    Statement::AlterTable(alter) => self.table(&alter.table),
                    Statement::CreateSchema { name, .. } | Statement::DropSchema { name, .. } => {
                        self.schema(name);
                    }
                    _ => (),
                }
            }
        }
        read_only
    }

    /// Without a catalog, the schema belongs to the default one.
    fn schema(&mut self, name: &ObjectName) {
        let catalog = match name.0.as_slice() {
            [catalog, _, ..] => Some(declared_name(catalog)),
            _ => None,
        };
        if catalog.is_none()
            && let [schema] = name.0.as_slice()
            && let Some(rw) = &mut self.rewrite
            && let Some(default_db) = rw.ctx.default_db
        {
            let default_cat = default_db.split('.').next().unwrap_or(default_db);
            match schema.span {
                Some(span) => rw.edits.push((
                    span.start,
                    span.start,
                    format!("{}.", quote_sql_ident(default_cat)),
                )),
                None => rw.default_db_applied = false,
            }
        }
        self.sources.push(StatementSource::Catalog(catalog));
    }

    fn table(&mut self, name: &ObjectName) {
        self.table_parts(&name.0, false, false);
    }

    fn table_parts(&mut self, parts: &[Ident], allow_view_expand: bool, has_alias: bool) {
        if let [id] = parts {
            if id.quote_style == Some('\'') {
                self.sources.push(StatementSource::Local);
                return;
            }
            if self
                .ctes
                .iter()
                .rev()
                .any(|n| IdentRef::from(id).matches(n))
            {
                return;
            }
            let folded = declared_name(id);
            let resolved = relation_candidates(&id.value, &folded)
                .find(|candidate| (self.has_relation)(candidate))
                .unwrap_or(&folded);
            self.sources
                .push(StatementSource::Table(vec![resolved.to_owned()]));
            if let Some(rw) = &mut self.rewrite {
                if id.value.contains(['/', '\\', ':'])
                    || rw.ctx.session_tables.contains(&id.value)
                    || rw.ctx.session_tables.contains(&folded)
                {
                    return;
                }
                if allow_view_expand
                    && let Some(view_sql) = relation_candidates(&id.value, &folded)
                        .find_map(|candidate| rw.ctx.remote_views.get(candidate))
                {
                    let view_body = view_sql.trim().trim_end_matches(';').trim();
                    if let Some(span) = id.span {
                        let replacement = if has_alias {
                            format!("({view_body})")
                        } else {
                            format!("({view_body}) AS {}", quote_sql_ident(&folded))
                        };
                        rw.edits.push((span.start, span.end, replacement));
                    } else {
                        rw.default_db_applied = false;
                    }
                    return;
                }
                if let Some(default_db) = rw.ctx.default_db {
                    if let Some(span) = id.span {
                        rw.edits.push((
                            span.start,
                            span.start,
                            format!("{}.", quote_dotted_ident(default_db)),
                        ));
                    } else {
                        rw.default_db_applied = false;
                    }
                }
            }
            return;
        }
        self.sources.push(StatementSource::Table(
            parts.iter().map(declared_name).collect(),
        ));
        if let [first, _] = parts
            && let Some(rw) = &mut self.rewrite
            && let Some(default_db) = rw.ctx.default_db
        {
            let first_name = declared_name(first);
            if !first_name.eq_ignore_ascii_case("information_schema")
                && !first_name.eq_ignore_ascii_case("system")
                && !first_name.eq_ignore_ascii_case("pg_catalog")
                && first_name != "sample"
                && !rw.ctx.known_catalogs.contains(&first_name)
            {
                let default_cat = default_db.split('.').next().unwrap_or(default_db);
                if let Some(span) = first.span {
                    rw.edits.push((
                        span.start,
                        span.start,
                        format!("{}.", quote_sql_ident(default_cat)),
                    ));
                } else {
                    rw.default_db_applied = false;
                }
            }
        }
    }

    #[stacksafe::stacksafe]
    fn query(&mut self, q: &Query) {
        let depth = self.ctes.len();
        if let Some(with) = &q.with {
            if with.recursive {
                for cte in &with.cte_tables {
                    self.ctes.push(declared_name(&cte.alias.name));
                }
                for cte in &with.cte_tables {
                    self.query(&cte.query);
                }
            } else {
                for cte in &with.cte_tables {
                    self.query(&cte.query);
                    self.ctes.push(declared_name(&cte.alias.name));
                }
            }
        }
        self.set(&q.body);
        self.modifiers(&q.modifiers);
        self.ctes.truncate(depth);
    }

    fn modifiers(&mut self, m: &QueryModifiers) {
        if let Some(OrderBy::Expressions(order)) = &m.order_by {
            self.order(order);
        }
        if let Some(l) = &m.limit_clause {
            self.optional(&l.limit);
            self.optional(&l.offset);
        }
    }

    #[stacksafe::stacksafe]
    fn set(&mut self, body: &SetExpr) {
        let s = match body {
            SetExpr::Select(s) => s,
            SetExpr::Query(q) => return self.query(q),
            SetExpr::SetOperation { left, right, .. } => {
                self.set(left);
                return self.set(right);
            }
            SetExpr::Values(rows) => return self.rows(rows),
            SetExpr::ScopePipeline { source, clauses } => {
                self.set(source);
                for clause in clauses {
                    self.scope_clause(clause);
                }
                return;
            }
        };
        for t in &s.from {
            self.join(t);
        }
        self.select_items(&s.projection);
        if let Some(Distinct::On(exprs)) = &s.distinct {
            self.exprs(exprs);
        }
        if let GroupByExpr::Expressions(exprs) = &s.group_by {
            self.exprs(exprs);
        }
        for e in [&s.selection, &s.having, &s.qualify] {
            self.optional(e);
        }
        for w in &s.named_window {
            self.window(&w.1);
        }
    }

    fn select_items(&mut self, items: &[SelectItem]) {
        for item in items {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.expr(e)
                }
                SelectItem::Wildcard(w) | SelectItem::QualifiedWildcard(_, w) => {
                    for rep in &w.opt_replace {
                        self.expr(&rep.expr);
                    }
                }
            }
        }
    }

    fn scope_clause(&mut self, clause: &ScopeClause) {
        match clause {
            ScopeClause::Select {
                distinct,
                projection,
                ..
            } => {
                self.select_items(projection);
                if let Some(Distinct::On(exprs)) = distinct {
                    self.exprs(exprs);
                }
            }
            ScopeClause::Where { predicate, .. } => self.expr(predicate),
            ScopeClause::Join { join, .. } => {
                self.factor(&join.relation);
                match &join.join_operator {
                    JoinOperator::Cross => {}
                    JoinOperator::Regular {
                        constraint: JoinConstraint::On(e),
                        ..
                    } => self.expr(e),
                    JoinOperator::Regular { .. } => {}
                    JoinOperator::AsOf {
                        match_condition,
                        on,
                        ..
                    } => {
                        self.optional(match_condition);
                        self.optional(on);
                    }
                }
            }
            ScopeClause::Aggregate {
                group_by,
                within_group,
                aggregates,
                ..
            } => {
                match group_by {
                    ScopeGroupBy::None | ScopeGroupBy::All => {}
                    ScopeGroupBy::Items(items) => {
                        for item in items {
                            self.expr(&item.expr);
                        }
                    }
                    ScopeGroupBy::LegacyExprs(exprs) => self.exprs(exprs),
                }
                self.order(within_group);
                self.select_items(aggregates);
            }
            ScopeClause::Window {
                partition_by,
                within_group,
                windows,
                ..
            } => {
                self.exprs(partition_by);
                self.order(within_group);
                self.select_items(windows);
            }
            ScopeClause::Distinct { .. } | ScopeClause::Summarize { .. } => {}
            ScopeClause::DistinctOn { keys, by, .. } => {
                self.exprs(keys);
                self.order(by);
            }
            ScopeClause::OrderBy { order_by, .. } => {
                if let OrderBy::Expressions(order) = order_by {
                    self.order(order);
                }
            }
            ScopeClause::Limit {
                limit_clause,
                fetch,
                ..
            } => {
                if let Some(l) = limit_clause {
                    self.optional(&l.limit);
                    self.optional(&l.offset);
                }
                if let Some(f) = fetch {
                    self.optional(&f.quantity);
                }
            }
            ScopeClause::Sample { sample, .. } => self.expr(&sample.quantity.value),
            ScopeClause::SetOp { right, .. } => self.query(right),
        }
    }

    fn join(&mut self, t: &TableWithJoins) {
        self.factor(&t.relation);
        for j in &t.joins {
            self.factor(&j.relation);
            match &j.join_operator {
                JoinOperator::Cross => {}
                JoinOperator::Regular {
                    constraint: JoinConstraint::On(e),
                    ..
                } => self.expr(e),
                JoinOperator::Regular { .. } => {}
                JoinOperator::AsOf {
                    match_condition,
                    on,
                    ..
                } => {
                    self.optional(match_condition);
                    self.optional(on);
                }
            }
        }
    }

    #[stacksafe::stacksafe]
    fn factor(&mut self, t: &TableFactor) {
        match t {
            TableFactor::Table {
                name,
                alias,
                args,
                version,
                sample,
                ..
            } => {
                if let Some(args) = args {
                    let is_generator = matches!(
                        name.0.as_slice(),
                        [id] if matches!(declared_name(id).as_str(), "range" | "generate_series")
                    );
                    if !is_generator {
                        self.sources.push(StatementSource::Local);
                    }
                    self.args(args);
                } else {
                    self.table_parts(&name.0, true, alias.is_some());
                }
                if let Some(v) = version {
                    self.expr(v.expr());
                }
                if let Some(s) = sample {
                    self.expr(&s.quantity.value);
                }
            }
            TableFactor::Derived {
                subquery, sample, ..
            } => {
                self.query(subquery);
                if let Some(s) = sample {
                    self.expr(&s.quantity.value);
                }
            }
            TableFactor::NestedJoin {
                table_with_joins, ..
            } => self.join(table_with_joins),
            TableFactor::Unnest { array_exprs, .. } => self.exprs(array_exprs),
            TableFactor::Flatten { args, .. } => self.exprs(args),
            TableFactor::Pivot {
                table,
                aggregate_functions,
                value_column,
                value_source,
                ..
            } => {
                self.factor(table);
                for f in aggregate_functions {
                    self.expr(&f.expr);
                }
                self.expr(value_column);
                self.dynamic_pivot |= !matches!(value_source, PivotValueSource::List(_));
                match value_source {
                    PivotValueSource::List(list) => {
                        for v in list {
                            self.expr(&v.expr);
                        }
                    }
                    PivotValueSource::Any(order) => self.order(order),
                    PivotValueSource::Subquery(q) => self.query(q),
                }
            }
            TableFactor::Unpivot {
                table,
                value,
                columns,
                ..
            } => {
                self.factor(table);
                self.expr(value);
                for col in columns {
                    self.expr(&col.expr);
                }
            }
        }
    }

    fn window(&mut self, w: &WindowType) {
        if let WindowType::WindowSpec(w) = w {
            self.exprs(&w.partition_by);
            self.order(&w.order_by);
            if let Some(frame) = &w.window_frame {
                for bound in std::iter::once(&frame.start_bound).chain(&frame.end_bound) {
                    if let WindowFrameBound::Preceding(e) | WindowFrameBound::Following(e) = bound {
                        self.boxed(e);
                    }
                }
            }
        }
    }

    fn args(&mut self, args: &[FunctionArg]) {
        for arg in args {
            let (FunctionArg::Named { arg, .. } | FunctionArg::Unnamed(arg)) = arg;
            if let FunctionArgExpr::Expr(e) = arg {
                self.expr(e);
            }
        }
    }

    fn order(&mut self, order: &[OrderByExpr]) {
        for e in order {
            self.expr(&e.expr);
        }
    }

    fn rows(&mut self, rows: &[Vec<Expr>]) {
        for row in rows {
            self.exprs(row);
        }
    }

    fn exprs(&mut self, exprs: &[Expr]) {
        for e in exprs {
            self.expr(e);
        }
    }

    fn optional(&mut self, e: &Option<Expr>) {
        if let Some(e) = e {
            self.expr(e);
        }
    }

    fn boxed(&mut self, e: &Option<Box<Expr>>) {
        if let Some(e) = e {
            self.expr(e);
        }
    }

    #[stacksafe::stacksafe]
    fn expr(&mut self, e: &Expr) {
        match &e.kind {
            ExprKind::Identifier(_)
            | ExprKind::CompoundIdentifier(_)
            | ExprKind::Value(_)
            | ExprKind::TypedString(_) => (),
            ExprKind::Nested(e)
            | ExprKind::IsNotNull(e)
            | ExprKind::IsNull(e)
            | ExprKind::UnaryOp { expr: e, .. }
            | ExprKind::Cast { expr: e, .. }
            | ExprKind::Extract { expr: e, .. }
            | ExprKind::Floor { expr: e, .. }
            | ExprKind::Ceil { expr: e, .. } => self.expr(e),
            ExprKind::Tuple(v) | ExprKind::Array(v) => self.exprs(v),
            ExprKind::Map(entries) => {
                for (k, v) in entries {
                    self.expr(k);
                    self.expr(v);
                }
            }
            ExprKind::Subquery(q) | ExprKind::Exists { subquery: q, .. } => self.query(q),
            ExprKind::Between {
                expr, low, high, ..
            } => {
                for e in [expr, low, high] {
                    self.expr(e);
                }
            }
            ExprKind::In { expr, target, .. } => {
                self.expr(expr);
                match target {
                    InTarget::List(v) => self.exprs(v),
                    InTarget::QuantifiedArray(_, arr) => self.expr(arr),
                    InTarget::Subquery(q) | InTarget::Quantified(_, q) => self.query(q),
                }
            }
            ExprKind::IsDistinctFrom(l, r)
            | ExprKind::IsNotDistinctFrom(l, r)
            | ExprKind::BinaryOp {
                left: l, right: r, ..
            }
            | ExprKind::AtTimeZone {
                timestamp: l,
                time_zone: r,
            }
            | ExprKind::Position { expr: l, r#in: r } => {
                self.expr(l);
                self.expr(r);
            }
            ExprKind::Like {
                expr,
                pattern,
                escape_char,
                ..
            }
            | ExprKind::ILike {
                expr,
                pattern,
                escape_char,
                ..
            } => {
                self.expr(expr);
                self.expr(pattern);
                self.boxed(escape_char);
            }
            ExprKind::CompoundFieldAccess { root, access_chain } => {
                self.expr(root);
                for a in access_chain {
                    match a {
                        Subscript::Index { index: e } => self.expr(e),
                        Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        } => {
                            for e in [lower_bound, upper_bound, stride] {
                                self.boxed(e);
                            }
                        }
                    }
                }
            }
            ExprKind::Case {
                operand,
                conditions,
                else_result,
            } => {
                self.boxed(operand);
                for c in conditions {
                    self.expr(&c.condition);
                    self.expr(&c.result);
                }
                self.boxed(else_result);
            }
            ExprKind::Interval(i) => self.expr(&i.value),
            ExprKind::Trim {
                expr, characters, ..
            } => {
                self.expr(expr);
                self.boxed(characters);
            }
            ExprKind::Substring {
                expr,
                substring_from,
                substring_for,
            } => {
                self.expr(expr);
                self.boxed(substring_from);
                self.boxed(substring_for);
            }
            ExprKind::Function(f) => {
                if let FunctionArguments::List(list) = &f.args {
                    self.args(&list.args);
                    for clause in &list.clauses {
                        match clause {
                            FunctionArgumentClause::OrderBy(order) => self.order(order),
                            FunctionArgumentClause::Limit(expr) => self.expr(expr),
                            FunctionArgumentClause::NullTreatment(_) => {}
                        }
                    }
                }
                self.order(&f.within_group);
                self.boxed(&f.filter);
                if let Some(w) = &f.over {
                    self.window(w);
                }
            }
            ExprKind::GroupingSets(v) | ExprKind::Cube(v) | ExprKind::Rollup(v) => self.rows(v),
        }
    }
}
