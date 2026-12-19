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
use super::declared_name;
use super::guardrails::is_read_only_query;
use super::scope::IdentRef;
use super::scope::relation_candidates;
use crate::SqlError;
use crate::syntax::ast::*;
use crate::syntax::catalog::CatalogStatement;
use crate::syntax::catalog::ContextTarget;
use crate::syntax::ddl::CopySource;
use crate::syntax::ddl::CreateSource;
use crate::syntax::exploratory::Exploratory;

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

struct SourceCollector<'a> {
    sources: Vec<StatementSource>,
    ctes: Vec<String>,
    dynamic_pivot: bool,
    has_relation: &'a dyn Fn(&str) -> bool,
}

/// Resolve CTE scopes without looking up any schemas, including in subqueries.
pub fn statement_sources(sql: &str) -> exn::Result<StatementSources, SqlError> {
    let statement = crate::syntax::parser::parse(sql)?;
    Ok(collect_sources(&statement, &|_| false))
}

impl StatementSources {
    /// Resolve unqualified query dependencies against declared names, without a schema lookup.
    pub fn for_view(sql: &str, has_relation: impl Fn(&str) -> bool) -> exn::Result<Self, SqlError> {
        let statement = crate::syntax::parser::parse(sql)?;
        let query = match &statement {
            Statement::Query(q) => is_read_only_query(q),
            Statement::Sample(_) => {
                exn::bail!(SqlError::invalid_sql("Workspace views cannot use CALL"))
            }
            Statement::Exploratory(p) => is_read_only_query(p.0.input()),
            _ => false,
        };
        if !query {
            exn::bail!(SqlError::invalid_sql(
                "Workspace views require a single read-only query"
            ));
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

pub(super) fn validate_view_query(query: &Query) -> exn::Result<(), SqlError> {
    if !is_read_only_query(query) {
        exn::bail!(SqlError::invalid_sql(
            "CREATE VIEW requires a single read-only query"
        ));
    }
    let mut collector = SourceCollector {
        sources: Vec::new(),
        ctes: Vec::new(),
        dynamic_pivot: false,
        has_relation: &|_| false,
    };
    collector.query(query);
    if collector
        .sources
        .iter()
        .any(|s| matches!(s, StatementSource::Local))
    {
        exn::bail!(SqlError::invalid_sql(
            "CREATE VIEW cannot access local paths or table functions"
        ));
    }
    Ok(())
}

fn collect_sources(statement: &Statement, has_relation: &dyn Fn(&str) -> bool) -> StatementSources {
    let mut sources = SourceCollector {
        sources: Vec::new(),
        ctes: Vec::new(),
        dynamic_pivot: false,
        has_relation,
    };
    let inner = match statement {
        Statement::Explain { statement, .. } => statement.as_ref(),
        other => other,
    };
    let mut read_only = true;
    match inner {
        Statement::Query(q) => sources.query(q),
        Statement::Describe(name) => sources.table(name),
        Statement::ShowViews | Statement::ShowTables => {
            sources.sources.push(StatementSource::Catalog(None))
        }
        Statement::Catalog(cmd) => match cmd.as_ref() {
            CatalogStatement::ShowSchemas {
                database: Some(name),
            }
            | CatalogStatement::ShowViewsFrom { database: name, .. }
            | CatalogStatement::ShowTablesFrom { database: name, .. } => {
                sources
                    .sources
                    .push(StatementSource::Catalog(Some(declared_name(name))));
            }
            CatalogStatement::ShowSchemas { database: None } => {
                sources.sources.push(StatementSource::Catalog(None))
            }
            CatalogStatement::RegisterTable { name, .. }
            | CatalogStatement::Optimize {
                target: Some(ContextTarget::Name(name)),
                ..
            } => {
                read_only = false;
                sources.sources.push(StatementSource::Table(
                    name.iter().map(declared_name).collect(),
                ));
            }
            _ => read_only = false,
        },
        Statement::Exploratory(p) => {
            sources.query(p.0.input());
            match &p.0 {
                Exploratory::Summary(_) => (),
                Exploratory::Pivot {
                    on,
                    values,
                    aggregate,
                    groups,
                    ..
                } => {
                    sources.dynamic_pivot |= values.is_none();
                    sources.expr(on);
                    for v in values.iter().flatten() {
                        sources.expr(&v.expr);
                    }
                    sources.expr(aggregate);
                    for g in groups.iter().flatten() {
                        sources.expr(g);
                    }
                }
                Exploratory::Unpivot { columns, .. } => {
                    for c in columns {
                        sources.expr(&c.expr);
                    }
                }
            }
            if let Some(m) = &p.1 {
                sources.modifiers(m);
            }
        }
        other => {
            read_only = false;
            match other {
                Statement::Copy(c) => {
                    // File paths belong to the client, even when the table is remote.
                    sources.sources.push(StatementSource::Local);
                    match &c.source {
                        CopySource::Query(q) => sources.query(q),
                        CopySource::Table(t) => sources.table(t),
                    }
                }
                Statement::CopyFrom(c) => {
                    sources.sources.push(StatementSource::Local);
                    sources.table(&c.name);
                }
                Statement::CreateView(v) => {
                    if v.temporary {
                        sources.sources.push(StatementSource::Local);
                    } else {
                        sources.table(&v.name);
                    }
                    sources.query(&v.query);
                }
                Statement::DropView {
                    name, temporary, ..
                } => {
                    if *temporary {
                        sources.sources.push(StatementSource::Local);
                    } else {
                        sources.table(name);
                    }
                }
                Statement::Create(c) => {
                    for key in &c.order_by {
                        sources.expr(&key.expr);
                    }
                    if c.temporary {
                        sources.sources.push(StatementSource::Local);
                    } else {
                        sources.table(&c.table_name);
                    }
                    if let CreateSource::Query(q, _) = &c.source {
                        sources.query(q);
                    }
                }
                Statement::Insert { table, source, .. } => {
                    sources.table(table);
                    sources.query(source);
                }
                Statement::Drop {
                    names,
                    temporary: false,
                    ..
                } => {
                    for t in names {
                        sources.table(t);
                    }
                }
                _ => (),
            }
        }
    }
    StatementSources {
        sources: sources.sources,
        dynamic_pivot: sources.dynamic_pivot,
        read_only,
    }
}

impl SourceCollector<'_> {
    fn table(&mut self, name: &ObjectName) {
        if let [id] = name.0.as_slice() {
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
            return;
        }
        self.sources.push(StatementSource::Table(
            name.0.iter().map(declared_name).collect(),
        ));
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
        if let Some(OrderBy {
            kind: OrderByKind::Expressions(order),
        }) = &m.order_by
        {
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
        };
        for t in &s.from {
            self.join(t);
        }
        for item in &s.projection {
            match item {
                SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                    self.expr(e)
                }
                SelectItem::Wildcard(w) | SelectItem::QualifiedWildcard(_, w) => {
                    if let Some(r) = &w.opt_replace {
                        for item in &r.items {
                            self.expr(&item.expr);
                        }
                    }
                }
            }
        }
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
    fn join(&mut self, t: &TableWithJoins) {
        use JoinOperator::*;
        self.factor(&t.relation);
        for j in &t.joins {
            self.factor(&j.relation);
            let c = match &j.join_operator {
                Join(c) | Inner(c) | Left(c) | LeftOuter(c) | LeftSemi(c) | LeftAnti(c)
                | Right(c) | RightOuter(c) | FullOuter(c) | CrossJoin(c) | Semi(c) | Anti(c) => c,
                AsOf {
                    match_condition,
                    constraint,
                } => {
                    self.expr(match_condition);
                    constraint
                }
            };
            if let JoinConstraint::On(e) = c {
                self.expr(e);
            }
        }
    }
    #[stacksafe::stacksafe]
    fn factor(&mut self, t: &TableFactor) {
        match t {
            TableFactor::Table {
                name,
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
                    self.args(&args.args);
                } else {
                    self.table(name);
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
                self.exprs(value_column);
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
        use ExprKind::*;
        match &e.kind {
            Identifier(_) | CompoundIdentifier(_) | Value(_) | TypedString(_) => (),
            Nested(e)
            | IsNotNull(e)
            | IsNull(e)
            | UnaryOp { expr: e, .. }
            | Cast { expr: e, .. }
            | Extract { expr: e, .. }
            | Floor { expr: e, .. }
            | Ceil { expr: e, .. } => self.expr(e),
            Tuple(v) | Array(v) => self.exprs(v),
            Subquery(q) | Exists { subquery: q, .. } => self.query(q),
            Between {
                expr, low, high, ..
            } => {
                for e in [expr, low, high] {
                    self.expr(e);
                }
            }
            In { expr, target, .. } => {
                self.expr(expr);
                match target {
                    InTarget::List(v) => self.exprs(v),
                    InTarget::Subquery(q) | InTarget::Quantified(_, q) => self.query(q),
                }
            }
            IsDistinctFrom(l, r)
            | IsNotDistinctFrom(l, r)
            | BinaryOp {
                left: l, right: r, ..
            }
            | Position { expr: l, r#in: r } => {
                self.expr(l);
                self.expr(r);
            }
            Like {
                expr,
                pattern,
                escape_char,
                ..
            }
            | ILike {
                expr,
                pattern,
                escape_char,
                ..
            } => {
                self.expr(expr);
                self.expr(pattern);
                self.boxed(escape_char);
            }
            CompoundFieldAccess { root, access_chain } => {
                self.expr(root);
                for a in access_chain {
                    match a {
                        AccessExpr::Dot(e)
                        | AccessExpr::Subscript(Subscript::Index { index: e }) => self.expr(e),
                        AccessExpr::Subscript(Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        }) => {
                            for e in [lower_bound, upper_bound, stride] {
                                self.boxed(e);
                            }
                        }
                    }
                }
            }
            Case {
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
            Interval(i) => self.expr(&i.value),
            Trim {
                expr,
                trim_what,
                trim_characters,
                ..
            } => {
                self.expr(expr);
                self.boxed(trim_what);
                if let Some(v) = trim_characters {
                    self.exprs(v);
                }
            }
            Substring {
                expr,
                substring_from,
                substring_for,
            } => {
                self.expr(expr);
                self.boxed(substring_from);
                self.boxed(substring_for);
            }
            Function(f) => {
                if let FunctionArguments::List(list) = &f.args {
                    self.args(&list.args);
                    for FunctionArgumentClause::OrderBy(order) in &list.clauses {
                        self.order(order);
                    }
                }
                self.order(&f.within_group);
                self.boxed(&f.filter);
                if let Some(w) = &f.over {
                    self.window(w);
                }
            }
            GroupingSets(v) | Cube(v) | Rollup(v) => self.rows(v),
        }
    }
}
