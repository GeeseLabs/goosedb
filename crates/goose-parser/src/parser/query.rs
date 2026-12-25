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

use nom::Parser;
use nom_rule::rule;

use super::Result;
use super::expr;
use super::expression;
use super::ident;
use super::input::Grammar;
use super::input::Parsed;
use super::input::SyntaxError;
use super::input::clause_list;
use super::input::comma1;
use super::input::enclosed_list;
use super::input::match_text;
use super::input::production;
use super::input::spanned;
use super::input::token_if;
use super::name;
use super::relation::alias_intro;
use super::relation::joined;
use super::relation::table_alias;
use crate::ast::Cte;
use crate::ast::Distinct;
use crate::ast::Expr;
use crate::ast::ExprKind;
use crate::ast::FetchClause;
use crate::ast::GroupByExpr;
use crate::ast::Ident;
use crate::ast::IdentWithAlias;
use crate::ast::LimitClause;
use crate::ast::NamedWindowDefinition;
use crate::ast::OrderBy;
use crate::ast::OrderByExpr;
use crate::ast::OrderByOptions;
use crate::ast::OrderBySort;
use crate::ast::Query;
use crate::ast::QueryModifiers;
use crate::ast::ReplaceSelectElement;
use crate::ast::Select;
use crate::ast::SelectItem;
use crate::ast::SetExpr;
use crate::ast::SetOperator;
use crate::ast::SetQuantifier;
use crate::ast::TableWithJoins;
use crate::ast::WildcardAdditionalOptions;
use crate::ast::With;
use crate::lexer::Kind;

pub(super) fn expressions(i: Grammar<'_>) -> Parsed<'_, Vec<Expr>> {
    comma1(expr, true)(i)
}
fn relations(i: Grammar<'_>) -> Parsed<'_, Vec<TableWithJoins>> {
    comma1(joined, true)(i)
}
#[stacksafe::stacksafe]
fn cte(i: Grammar<'_>) -> Parsed<'_, Cte> {
    let (rest, (alias, _, hint, _, q, _)) = rule! {
        #table_alias ~ ^"AS" ~ ("NOT"? ~ "MATERIALIZED")? ~ ^"(" ~ ^#query ~ ^")" : "common table expression"
    }
    .parse(i)?;
    Ok((
        rest,
        Cte {
            materialized: hint.map(|(not, _)| not.is_none()),
            alias,
            query: Box::new(q),
        },
    ))
}

pub(super) fn with_clause(i: Grammar<'_>) -> Parsed<'_, With> {
    let tables = comma1(cte, true);
    rule! { "WITH" ~ "RECURSIVE"? ~ ^#tables }
        .map(|(_, recursive, cte_tables)| With {
            recursive: recursive.is_some(),
            cte_tables,
        })
        .parse(i)
}

/// An unquoted `ALL` key in GROUP BY or ORDER BY selects every SELECT output.
/// A quoted `"all"` names a column instead.
fn is_all_keyword(expr: &Expr) -> bool {
    matches!(&expr.kind, ExprKind::Identifier(id)
        if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("ALL"))
}

/// Rejects an `ALL` key listed next to other keys, pointing at the `ALL`.
fn mixed_all<'k>(
    i: Grammar<'_>,
    mut keys: impl Iterator<Item = &'k Expr>,
    message: &'static str,
) -> nom::Err<SyntaxError> {
    let error = match keys
        .find(|key| is_all_keyword(key))
        .and_then(|key| key.span)
    {
        Some(span) => SyntaxError::at_span(span, message),
        None => SyntaxError::message(i, message),
    };
    nom::Err::Failure(error)
}

fn ordering(i: Grammar<'_>) -> Parsed<'_, OrderBy> {
    let (rest, (_, _, mut terms)) = rule! {"ORDER" ~ ^"BY" ~ ^#clause_list(order)}.parse(i)?;
    let all = terms
        .iter()
        .filter(|term| is_all_keyword(&term.expr))
        .count();
    let order_by = match (all, terms.len()) {
        (0, _) => OrderBy::Expressions(terms),
        (1, 1) => OrderBy::All(terms.pop().unwrap().options),
        _ => {
            return Err(mixed_all(
                i,
                terms.iter().map(|term| &term.expr),
                "ORDER BY ALL cannot be combined with other sort keys",
            ));
        }
    };
    Ok((rest, order_by))
}

fn fetch_clause(i: Grammar<'_>) -> Parsed<'_, FetchClause> {
    let quantity = rule! { !("ROW" | "ROWS" | "PERCENT") ~ #expr }.map(|(_, e)| e);
    let ties = rule! {"WITH" ~ ^"TIES"}.map(|_| true);
    let only = rule! {"ONLY"}.map(|_| false);
    rule! {
        "FETCH" ~ ^("FIRST" | "NEXT") ~ #quantity? ~ "PERCENT"?
        ~ ^("ROWS" | "ROW") ~ ^(#ties | #only)
    }
    .map(|(_, _, quantity, percent, _, with_ties)| FetchClause {
        quantity,
        percent: percent.is_some(),
        with_ties,
    })
    .parse(i)
}

fn limits(i: Grammar<'_>) -> Parsed<'_, Option<LimitClause>> {
    let skip = || rule! {"OFFSET" ~ ^#expr ~ ("ROW" | "ROWS")?}.map(|(_, n, _)| n);
    let all = rule! {"ALL" ~ #skip()?}.map(|(_, offset)| (None, offset));
    let comma = rule! {"," ~ ^#expr}.map(|(_, count)| count);
    let offset = skip().map(|v| (false, v));
    let comma = comma.map(|v| (true, v));
    let numbered = rule! {#expr ~ (#comma | #offset)?}.map(|(n, t)| match t {
        Some((true, count)) => (Some(count), Some(n)),
        Some((false, offset)) => (Some(n), Some(offset)),
        None => (Some(n), None),
    });
    let limited = rule! {"LIMIT" ~ ^(#all | #numbered)}.map(|(_, v)| v);
    let unlimited = rule! {"ALL"}.map(|_| None);
    let count = expr.map(Some);
    let cap = rule! {"LIMIT" ~ ^(#unlimited | #count)}.map(|(_, v)| v);
    let skipped = rule! {#skip() ~ #cap?}.map(|(offset, limit)| (limit.flatten(), Some(offset)));
    rule! {(#limited | #skipped)?}
        .map(|v| {
            v.and_then(|(limit, offset)| {
                (limit.is_some() || offset.is_some()).then_some(LimitClause { limit, offset })
            })
        })
        .parse(i)
}
pub(super) fn modifiers(i: Grammar<'_>) -> Parsed<'_, QueryModifiers> {
    rule! { #ordering? ~ #limits ~ #fetch_clause? }
        .map(|(order_by, limit_clause, fetch)| QueryModifiers {
            order_by,
            limit_clause,
            fetch,
        })
        .parse(i)
}

pub(super) fn query(i: Grammar<'_>) -> Parsed<'_, Query> {
    production(|p| {
        p.nested(|p| {
            let (with, body) = p.accept(rule! { #with_clause? ~ #query_body : "query" })?;
            Ok(with_scope(with, body))
        })
    })
    .parse(i)
}

pub(super) fn query_body(i: Grammar<'_>) -> Parsed<'_, Query> {
    let body = set_expr;
    rule! { #body ~ #modifiers }
        .map(|(body, modifiers)| Query {
            with: None,
            body: Box::new(body),
            modifiers,
        })
        .parse(i)
}

/// Preserve the inner scope when a full input query declares its own CTEs.
pub(super) fn with_scope(outer: Option<With>, mut query: Query) -> Query {
    let Some(outer) = outer else { return query };
    if query.with.is_some() {
        query = Query {
            with: None,
            body: Box::new(SetExpr::Query(Box::new(query))),
            modifiers: QueryModifiers::default(),
        };
    }
    query.with = Some(outer);
    query
}

/// Relation input to prefix PIVOT, UNPIVOT and SUMMARIZE has an implicit wildcard.
/// Its caller owns ORDER/LIMIT and decides whether they describe the input or output.
pub(super) fn relation_query(i: Grammar<'_>) -> Parsed<'_, Query> {
    let mut select = production(|p| {
        p.nested(|p| {
            let from = p.accept(relations)?;
            p.select_clauses(None, vec![SelectItem::Wildcard(Default::default())], from)
        })
    });
    let (rest, select) = select.parse(i)?;
    let (rest, body) = set_tail(rest, SetExpr::Select(Box::new(select)))?;
    Ok((
        rest,
        Query {
            with: None,
            body: Box::new(body),
            modifiers: QueryModifiers::default(),
        },
    ))
}

fn distinct(i: Grammar<'_>) -> Parsed<'_, Distinct> {
    let on = rule! {"ON" ~ ^"(" ~ ^#expressions ~ ^")"}.map(|(_, _, v, _)| v);
    let unique = rule! {"DISTINCT" ~ #on?}.map(|(_, v)| v.map_or(Distinct::Rows, Distinct::On));
    let all = rule! {"ALL"}.map(|_| Distinct::All);
    rule! { #unique | #all }.parse(i)
}

fn group_by(i: Grammar<'_>) -> Parsed<'_, GroupByExpr> {
    let (rest, (_, _, keys)) = rule! {"GROUP" ~ ^"BY" ~ ^#clause_list(group_key)}.parse(i)?;
    let group = match (
        keys.iter().filter(|key| is_all_keyword(key)).count(),
        keys.len(),
    ) {
        (0, _) => GroupByExpr::Expressions(keys),
        (1, 1) => GroupByExpr::All,
        _ => {
            return Err(mixed_all(
                i,
                keys.iter(),
                "GROUP BY ALL cannot be combined with other grouping keys",
            ));
        }
    };
    Ok((rest, group))
}

fn window_clause(i: Grammar<'_>) -> Parsed<'_, Vec<NamedWindowDefinition>> {
    let window = expression::window;
    let def =
        rule! {#ident ~ ^"AS" ~ ^#window}.map(|(name, _, spec)| NamedWindowDefinition(name, spec));
    let defs = comma1(def, true);
    rule! {"WINDOW" ~ ^#defs}.map(|(_, defs)| defs).parse(i)
}

fn qualify(i: Grammar<'_>) -> Parsed<'_, Expr> {
    rule! {"QUALIFY" ~ ^#expr}.map(|(_, e)| e).parse(i)
}

fn quantifier(i: Grammar<'_>) -> Parsed<'_, SetQuantifier> {
    rule! {("ALL" | "DISTINCT")? ~ ("BY" ~ ^"NAME")?}
        .map(|(q, n)| SetQuantifier {
            all: q.is_some_and(|t| t.word("ALL")),
            by_name: n.is_some(),
        })
        .parse(i)
}

fn set_node(
    left: SetExpr,
    (op, set_quantifier, right): (SetOperator, SetQuantifier, SetExpr),
) -> SetExpr {
    SetExpr::SetOperation {
        left: Box::new(left),
        op,
        set_quantifier,
        right: Box::new(right),
    }
}

fn intersection(i: Grammar<'_>) -> Parsed<'_, (SetOperator, SetQuantifier, SetExpr)> {
    rule! {"INTERSECT" ~ #quantifier ~ ^#set_atom}
        .map(|(_, q, r)| (SetOperator::Intersect, q, r))
        .parse(i)
}

fn union_or_except(i: Grammar<'_>) -> Parsed<'_, (SetOperator, SetQuantifier, SetExpr)> {
    rule! {("UNION" | "EXCEPT") ~ #quantifier ~ ^#set_atom ~ #intersection*}
        .map(|(op, q, r, tail)| {
            let op = if op.word("UNION") {
                SetOperator::Union
            } else {
                SetOperator::Except
            };
            (op, q, tail.into_iter().fold(r, set_node))
        })
        .parse(i)
}

pub(super) fn set_tail(i: Grammar<'_>, left: SetExpr) -> Parsed<'_, SetExpr> {
    let (rest, (a, b)) = rule! {#intersection* ~ #union_or_except*}.parse(i)?;
    Ok((rest, a.into_iter().chain(b).fold(left, set_node)))
}

fn set_expr(i: Grammar<'_>) -> Parsed<'_, SetExpr> {
    let (rest, left) = set_atom(i)?;
    set_tail(rest, left)
}

fn select_head(
    i: Grammar<'_>,
) -> Parsed<'_, (Option<Distinct>, Vec<SelectItem>, Vec<TableWithJoins>)> {
    let project = || rule! {"SELECT" ~ #distinct? ~ ^#clause_list(item)}.map(|(_, d, p)| (d, p));
    let from = || rule! {"FROM" ~ ^#relations}.map(|(_, f)| f);
    let select = rule! {#project() ~ #from()?}.map(|((d, p), f)| (d, p, f.unwrap_or_default()));
    let implicit = rule! {#distinct?}.map(|d| (d, Vec::new()));
    let first = rule! {#from() ~ (#project() | #implicit)}
        .map(|(from, (distinct, projection))| (distinct, projection, from));
    rule! {#select | #first}.parse(i)
}

#[stacksafe::stacksafe]
fn set_atom(i: Grammar<'_>) -> Parsed<'_, SetExpr> {
    let row = || rule! {"(" ~ ^#expressions ~ ^")"}.map(|(_, r, _)| r);
    let values = rule! {"VALUES" ~ ^#comma1(row(),true)}.map(|(_, rs)| SetExpr::Values(rs));
    let group = rule! {"(" ~ ^#query ~ ^")"}.map(|(_, q, _)| SetExpr::Query(Box::new(q)));
    let select = production(|p| {
        let (d, proj, from) = p.accept(select_head)?;
        p.select_clauses(d, proj, from)
            .map(|s| SetExpr::Select(Box::new(s)))
    });
    rule! {#select | #values | #group}.parse(i)
}

pub(super) fn item(i: Grammar<'_>) -> Parsed<'_, SelectItem> {
    let star = spanned(rule! {"*" ~ #wildcard_options}).map(|((_, mut o), span)| {
        o.span = Some(span);
        SelectItem::Wildcard(o)
    });
    let qualified =
        spanned(rule! {#name ~ "." ~ "*" ~ #wildcard_options}).map(|((n, _, _, mut o), span)| {
            o.span = Some(span);
            SelectItem::QualifiedWildcard(n, o)
        });
    let pattern = token_if(|t| t.kind == Kind::String, "Expected column name pattern");
    let columns = spanned(rule! {"COLUMNS" ~ "(" ~ #pattern ~ ")" ~ #wildcard_options}).map(
        |((_, _, pattern, _, mut o), span)| {
            o.span = Some(span);
            o.columns_pattern = Some(pattern.value());
            SelectItem::Wildcard(o)
        },
    );
    let quoted = || {
        token_if(
            |t| t.kind == Kind::String && t.text.starts_with('\''),
            "Expected quoted alias",
        )
        .map(|t| Ident {
            value: t.value(),
            quote_style: Some('\''),
            span: Some(t.span),
        })
    };
    let ordinary = rule! {#alias_intro ~ ^(#quoted() | #ident)}.map(|(_, a)| a);
    let term = rule! {#expr ~ (#ordinary | #quoted())?}.map(|(expr, a)| match a {
        Some(alias) => SelectItem::ExprWithAlias { expr, alias },
        None => SelectItem::UnnamedExpr(expr),
    });
    rule! {#star | #qualified | #columns | #term}.parse(i)
}

fn wildcard_options(i: Grammar<'_>) -> Parsed<'_, WildcardAdditionalOptions> {
    let pattern = token_if(|t| t.kind == Kind::String, "Expected ILIKE pattern");
    let ilike = rule! {"ILIKE" ~ ^#pattern}.map(|(_, t)| t.value());
    let many = rule! {"(" ~ ^#comma1(name,true) ~ ^")"}.map(|(_, ns, _)| ns);
    let one = name.map(|n| vec![n]);
    let exclude = rule! {"EXCLUDE" ~ ^(#many | #one)}.map(|(_, v)| v);
    let extra = rule! {"," ~ ^#ident}.map(|(_, n)| n);
    let except =
        rule! {"EXCEPT" ~ "(" ~ !("SELECT"|"VALUES"|"WITH"|"("|"FROM") ~ ^#ident ~ #extra* ~ ^")"}
            .map(|(_, _, _, first, additional, _)| {
                std::iter::once(first).chain(additional).collect()
            });
    let element = rule! {#expr ~ "AS"? ~ ^#ident}
        .map(|(expr, _, column_name)| ReplaceSelectElement { expr, column_name });
    let replace =
        rule! {"REPLACE" ~ ^"(" ~ ^#comma1(element,true) ~ ^")"}.map(|(_, _, items, _)| items);
    let pair = || {
        rule! {#ident ~ ^"AS" ~ ^#ident}.map(|(ident, _, alias)| IdentWithAlias { ident, alias })
    };
    let names = rule! {"(" ~ ^#comma1(pair(),true) ~ ^")"}.map(|(_, v, _)| v);
    let single = pair().map(|p| vec![p]);
    let rename = rule! {"RENAME" ~ ^(#names | #single)}.map(|(_, v)| v);
    rule! {#ilike? ~ #exclude? ~ #except? ~ #replace? ~ #rename?}
        .map(
            |(opt_ilike, opt_exclude, opt_except, opt_replace, opt_rename)| {
                WildcardAdditionalOptions {
                    span: None,
                    columns_pattern: None,
                    opt_ilike,
                    opt_exclude: opt_exclude.unwrap_or_default(),
                    opt_except: opt_except.unwrap_or_default(),
                    opt_replace: opt_replace.unwrap_or_default(),
                    opt_rename: opt_rename.unwrap_or_default(),
                }
            },
        )
        .parse(i)
}

fn group_key(i: Grammar<'_>) -> Parsed<'_, Expr> {
    let empty = rule! {"(" ~ ")"}.map(|_| ExprKind::Tuple(vec![]).into());
    let sets = rule! {"GROUPING" ~ "SETS"}.map(|_| ExprKind::GroupingSets as fn(_) -> _);
    let rollup = rule! {"ROLLUP"}.map(|_| ExprKind::Rollup as fn(_) -> _);
    let cube = rule! {"CUBE"}.map(|_| ExprKind::Cube as fn(_) -> _);
    let tuple = enclosed_list("(", ")", expr, true);
    let singleton = expr.map(|e| vec![e]);
    let group = rule! {#tuple | #singleton};
    let grouping = rule! {(#sets | #rollup | #cube) ~ ^"(" ~ ^#comma1(group,true) ~ ^")"}
        .map(|(op, _, v, _)| Expr::from(op(v)));
    rule! {#empty | #grouping | #expr}.parse(i)
}

pub(super) fn order(i: Grammar<'_>) -> Parsed<'_, OrderByExpr> {
    rule! {#expr ~ #order_options}
        .map(|(expr, options)| OrderByExpr { expr, options })
        .parse(i)
}
fn order_options(i: Grammar<'_>) -> Parsed<'_, OrderByOptions> {
    let sort = rule! {"ASC"|"DESC"}.map(|t| {
        if t.word("ASC") {
            OrderBySort::Asc
        } else {
            OrderBySort::Desc
        }
    });
    let nulls = rule! {"NULLS" ~ ^("FIRST"|"LAST")}.map(|(_, t)| t.word("FIRST"));
    rule! {#sort? ~ #nulls?}
        .map(|(sort, nulls_first)| OrderByOptions { sort, nulls_first })
        .parse(i)
}

impl Grammar<'_> {
    fn select_clauses(
        &mut self,
        distinct: Option<Distinct>,
        projection: Vec<SelectItem>,
        from: Vec<TableWithJoins>,
    ) -> Result<Select> {
        let filter = rule! { "WHERE" ~ ^#expr }.map(|(_, e)| e);
        let having = rule! { "HAVING" ~ ^#expr }.map(|(_, e)| e);
        let (selection, groups, having) =
            self.accept(rule! { #filter? ~ #group_by? ~ #having? })?;
        let qualify_first =
            rule! { #qualify ~ #window_clause? }.map(|(q, w)| (w.unwrap_or_default(), Some(q)));
        let window_first =
            rule! { #window_clause? ~ #qualify? }.map(|(w, q)| (w.unwrap_or_default(), q));
        let (named_window, qualify) = self.accept(rule! { #qualify_first | #window_first })?;
        Ok(Select {
            projection,
            from,
            selection,
            group_by: groups.unwrap_or_else(|| GroupByExpr::Expressions(vec![])),
            having,
            distinct,
            qualify,
            named_window,
        })
    }
}
