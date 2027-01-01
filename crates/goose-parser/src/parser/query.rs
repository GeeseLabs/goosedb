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

use crate::SourceSpan;
use crate::ast::Cte;
use crate::ast::Distinct;
use crate::ast::Expr;
use crate::ast::ExprKind;
use crate::ast::FetchClause;
use crate::ast::GroupByExpr;
use crate::ast::GroupByItem;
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
use crate::ast::ScopeClause;
use crate::ast::ScopeGroupBy;
use crate::ast::Select;
use crate::ast::SelectItem;
use crate::ast::SetExpr;
use crate::ast::SetOperator;
use crate::ast::SetQuantifier;
use crate::ast::TableSample;
use crate::ast::TableSampleMethod;
use crate::ast::TableSampleQuantity;
use crate::ast::TableSampleUnit;
use crate::ast::TableWithJoins;
use crate::ast::WildcardAdditionalOptions;
use crate::ast::With;
use crate::lexer::Kind;
use crate::parser::Result;
use crate::parser::expr;
use crate::parser::expression;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::SyntaxError;
use crate::parser::input::clause_list;
use crate::parser::input::comma1;
use crate::parser::input::enclosed_list;
use crate::parser::input::match_text;
use crate::parser::input::production;
use crate::parser::input::spanned;
use crate::parser::input::token_if;
use crate::parser::name;
use crate::parser::relation::alias_intro;
use crate::parser::relation::asof;
use crate::parser::relation::join_with_bare_cross;
use crate::parser::relation::joined;
use crate::parser::relation::scope_joined;
use crate::parser::relation::table_alias;
use crate::parser::relation::table_sample;

pub(crate) fn expressions(i: Grammar<'_>) -> Parsed<'_, Vec<Expr>> {
    comma1(expr, true)(i)
}
fn relations(i: Grammar<'_>) -> Parsed<'_, Vec<TableWithJoins>> {
    comma1(joined, true)(i)
}
fn scope_relations(i: Grammar<'_>) -> Parsed<'_, Vec<TableWithJoins>> {
    comma1(scope_joined, true)(i)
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

pub(crate) fn with_clause(i: Grammar<'_>) -> Parsed<'_, With> {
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

fn limit_or_offset(i: Grammar<'_>) -> Parsed<'_, LimitClause> {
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
    rule! {#limited | #skipped}
        .map(|(limit, offset)| LimitClause { limit, offset })
        .parse(i)
}

fn limits(i: Grammar<'_>) -> Parsed<'_, Option<LimitClause>> {
    rule! {#limit_or_offset?}
        .map(|v| v.filter(|clause| clause.limit.is_some() || clause.offset.is_some()))
        .parse(i)
}
pub(crate) fn modifiers(i: Grammar<'_>) -> Parsed<'_, QueryModifiers> {
    rule! { #ordering? ~ #limits ~ #fetch_clause? }
        .map(|(order_by, limit_clause, fetch)| QueryModifiers {
            order_by,
            limit_clause,
            fetch,
        })
        .parse(i)
}

pub(crate) fn query(i: Grammar<'_>) -> Parsed<'_, Query> {
    production(|p| {
        p.nested(|p| {
            let (with, body) = p.accept(rule! { #with_clause? ~ #query_body : "query" })?;
            Ok(with_scope(with, body))
        })
    })
    .parse(i)
}

#[stacksafe::stacksafe]
pub(crate) fn query_body(i: Grammar<'_>) -> Parsed<'_, Query> {
    if i.at("SELECT") {
        return select_query(i);
    }
    if i.at("FROM") {
        return from_pipeline(i);
    }
    if i.at("VALUES") || i.at("(") {
        return values_or_group_pipeline(i);
    }
    rule! { "SELECT" | "FROM" | "VALUES" | "(" }
        .parse(i)
        .map(|_| unreachable!())
}

#[inline(never)]
fn select_query(i: Grammar<'_>) -> Parsed<'_, Query> {
    let (rest, (body, modifiers)) = rule! { #set_expr ~ #modifiers }.parse(i)?;
    check_unexpected_pipe_delimiter(rest)?;
    Ok((
        rest,
        Query {
            with: None,
            body: Box::new(body),
            modifiers,
        },
    ))
}

fn check_unexpected_pipe_delimiter(
    i: Grammar<'_>,
) -> std::result::Result<(), nom::Err<SyntaxError>> {
    if let (Some(bar), Some(gt)) = (i.tokens.get(i.pos), i.tokens.get(i.pos + 1))
        && bar.text == "|"
        && gt.text == ">"
        && bar.span.end == gt.span.start
    {
        return Err(nom::Err::Failure(SyntaxError::at_span(
            SourceSpan {
                start: bar.span.start,
                end: gt.span.end,
            },
            "Unexpected '|>'; chain pipeline clauses directly without '|>' (for example: FROM tbl WHERE ... AGGREGATE ...)",
        )));
    }
    Ok(())
}

#[inline(never)]
#[stacksafe::stacksafe]
fn from_pipeline(i: Grammar<'_>) -> Parsed<'_, Query> {
    let (mut rest, (_, from)) = rule! { "FROM" ~ ^#scope_relations }.parse(i)?;

    // Optional leading SELECT, bare ALL, or bare DISTINCT (not DISTINCT ON).
    let mut has_select = false;
    let mut select_span = None;
    let mut select_distinct = None;
    let mut projection = Vec::new();
    if rest.at("SELECT") {
        let (r, ((_, d, p), span)) =
            spanned(rule! { "SELECT" ~ #distinct? ~ ^#clause_list(item) }).parse(rest)?;
        rest = r;
        has_select = true;
        select_span = Some(span);
        select_distinct = d;
        projection = p;
    } else if rest.at("ALL") {
        let (r, _) = match_text("ALL")(rest)?;
        rest = r;
        select_distinct = Some(Distinct::All);
    } else if rest.at("DISTINCT") && !rest.tokens.get(rest.pos + 1).is_some_and(|t| t.word("ON")) {
        let (r, (_, span)) = spanned(match_text("DISTINCT"))(rest)?;
        rest = r;
        select_distinct = Some(Distinct::Rows);
        select_span = Some(span);
    }

    // Optional leading WHERE.
    let mut selection: Option<(Expr, SourceSpan)> = None;
    if rest.at("WHERE") {
        let (r, ((_, pred), span)) = spanned(rule! { "WHERE" ~ ^#expr }).parse(rest)?;
        rest = r;
        selection = Some((pred, span));
    }

    // Optional leading GROUP BY: check deterministically whether it feeds a pipeline stage
    // (WITHIN / AGGREGATE / pipeline WINDOW) or stands alone / feeds SQL clauses.
    let mut trailing_group_stage: Option<ScopeClause> = None;
    let mut pending_group_by: Option<(ScopeGroupBy, SourceSpan)> = None;
    if rest.at("GROUP") {
        let gb_start_pos = rest.pos;
        let gb_start_byte = rest.peek().map_or(0, |t| t.span.start);
        let (after_gb, gb) = scope_group_by(rest)?;
        if after_gb.at("WITHIN")
            || after_gb.at("AGGREGATE")
            || (after_gb.at("WINDOW") && !is_sql_named_window_ahead(after_gb))
        {
            let (after_stage, stage) =
                finish_scope_group_by(gb_start_pos, gb_start_byte, after_gb, gb)?;
            rest = after_stage;
            trailing_group_stage = Some(stage);
        } else {
            let span = SourceSpan {
                start: gb_start_byte,
                end: if after_gb.pos > gb_start_pos {
                    after_gb.tokens[after_gb.pos - 1].span.end
                } else {
                    gb_start_byte
                },
            };
            rest = after_gb;
            pending_group_by = Some((gb, span));
        }
    }

    // SQL-only trailing clauses (only when not already in a pipeline GROUP BY stage).
    let mut having = None;
    let mut named_window = Vec::new();
    let mut qualify_expr = None;
    if trailing_group_stage.is_none() {
        if rest.at("HAVING") {
            let (r, (_, e)) = rule! { "HAVING" ~ ^#expr }.parse(rest)?;
            rest = r;
            having = Some(e);
        }
        for _ in 0..2 {
            if rest.at("QUALIFY") && qualify_expr.is_none() {
                let (r, q) = qualify(rest)?;
                rest = r;
                qualify_expr = Some(q);
            } else if is_sql_named_window_ahead(rest) && named_window.is_empty() {
                let (r, w) = window_clause(rest)?;
                rest = r;
                named_window = w;
            }
        }
    }

    let has_group_alias = pending_group_by.as_ref().is_some_and(|(gb, _)| {
        matches!(gb, ScopeGroupBy::Items(items) if items.iter().any(|it| it.alias.is_some()))
    });
    let has_sql_only_clause = having.is_some()
        || qualify_expr.is_some()
        || !named_window.is_empty()
        || (!has_select && matches!(select_distinct, Some(Distinct::All)));

    // Legacy FROM-first SQL SELECT is selected strictly by clause structure:
    // SQL-only clauses (`HAVING`, `QUALIFY`, named `WINDOW`, bare `ALL`), or
    // `FROM ... SELECT ... [WHERE ...] GROUP BY ...` without a pipeline stage or GROUP BY alias.
    if has_sql_only_clause || (has_select && pending_group_by.is_some() && !has_group_alias) {
        if has_group_alias
            && let Some((ScopeGroupBy::Items(items), _)) = &pending_group_by
            && let Some(item) = items.iter().find(|it| it.alias.is_some())
        {
            let span = item
                .alias
                .as_ref()
                .and_then(|id| id.span)
                .or(item.expr.span);
            let err = match span {
                Some(span) => SyntaxError::at_span(
                    span,
                    "GROUP BY alias is not supported with HAVING, QUALIFY, or named WINDOW",
                ),
                None => rest
                    .error("GROUP BY alias is not supported with HAVING, QUALIFY, or named WINDOW"),
            };
            return Err(nom::Err::Failure(err));
        }
        let group_by = match pending_group_by {
            Some((ScopeGroupBy::All, _)) => GroupByExpr::All,
            Some((ScopeGroupBy::Items(items), _)) => {
                GroupByExpr::Expressions(items.into_iter().map(|it| it.expr).collect())
            }
            Some((ScopeGroupBy::None, _)) | None => GroupByExpr::Expressions(Vec::new()),
        };
        let select = Select {
            projection,
            from,
            selection: selection.map(|(pred, _)| pred),
            distinct: select_distinct,
            group_by,
            having,
            qualify: qualify_expr,
            named_window,
        };
        return finish_scope_source(rest, SetExpr::Select(Box::new(select)));
    }

    let mut initial_clauses = Vec::new();
    if has_select {
        initial_clauses.push(ScopeClause::Select {
            distinct: select_distinct,
            projection,
            span: select_span.expect("SELECT span"),
        });
    } else if matches!(select_distinct, Some(Distinct::Rows)) {
        initial_clauses.push(ScopeClause::Distinct {
            span: select_span.expect("DISTINCT span"),
        });
    }
    if let Some((predicate, span)) = selection {
        initial_clauses.push(ScopeClause::Where { predicate, span });
    }
    if let Some((group_by, span)) = pending_group_by {
        initial_clauses.push(ScopeClause::Aggregate {
            group_by,
            within_group: Vec::new(),
            aggregates: Vec::new(),
            span,
        });
    }
    if let Some(stage) = trailing_group_stage {
        initial_clauses.push(stage);
    }

    let source = SetExpr::Select(Box::new(Select {
        projection: Vec::new(),
        from,
        selection: None,
        distinct: None,
        group_by: GroupByExpr::Expressions(Vec::new()),
        having: None,
        qualify: None,
        named_window: Vec::new(),
    }));
    finish_scope_source_with_prefix(rest, source, initial_clauses)
}

#[inline(never)]
#[stacksafe::stacksafe]
fn values_or_group_pipeline(i: Grammar<'_>) -> Parsed<'_, Query> {
    let row = || rule! {"(" ~ ^#expressions ~ ^")"}.map(|(_, r, _)| r);
    let values = rule! {"VALUES" ~ ^#comma1(row(),true)}.map(|(_, rs)| SetExpr::Values(rs));
    let group = rule! {"(" ~ ^#query ~ ^")"}.map(|(_, q, _)| SetExpr::Query(Box::new(q)));
    let (rest, atom) = rule! { #values | #group }.parse(i)?;
    finish_scope_source(rest, atom)
}

#[inline(never)]
fn finish_scope_source(i: Grammar<'_>, source: SetExpr) -> Parsed<'_, Query> {
    finish_scope_source_with_prefix(i, source, Vec::new())
}

#[inline(never)]
fn finish_scope_source_with_prefix(
    i: Grammar<'_>,
    source: SetExpr,
    mut initial_clauses: Vec<ScopeClause>,
) -> Parsed<'_, Query> {
    if initial_clauses.is_empty() && (i.at("UNION") || i.at("INTERSECT") || i.at("EXCEPT")) {
        let (after_set, combined) = set_tail(i, source)?;
        if let Ok((after_mods, mods)) = modifiers(after_set)
            && !starts_scope_clause(after_mods)
        {
            return Ok((
                after_mods,
                Query {
                    with: None,
                    body: Box::new(combined),
                    modifiers: mods,
                },
            ));
        }
        let (rest, clauses) = rule! { #scope_clause* }.parse(after_set)?;
        check_unexpected_pipe_delimiter(rest)?;
        if clauses.is_empty() {
            return Ok((
                rest,
                Query {
                    with: None,
                    body: Box::new(combined),
                    modifiers: QueryModifiers::default(),
                },
            ));
        }
        return Ok((
            rest,
            Query {
                with: None,
                body: Box::new(SetExpr::ScopePipeline {
                    source: Box::new(combined),
                    clauses,
                }),
                modifiers: QueryModifiers::default(),
            },
        ));
    }
    let (rest, tail_clauses) = rule! { #scope_clause* }.parse(i)?;
    check_unexpected_pipe_delimiter(rest)?;
    initial_clauses.extend(tail_clauses);
    if initial_clauses.is_empty() {
        return Ok((
            rest,
            Query {
                with: None,
                body: Box::new(source),
                modifiers: QueryModifiers::default(),
            },
        ));
    }
    Ok((
        rest,
        Query {
            with: None,
            body: Box::new(SetExpr::ScopePipeline {
                source: Box::new(source),
                clauses: initial_clauses,
            }),
            modifiers: QueryModifiers::default(),
        },
    ))
}

fn is_sql_named_window_ahead(i: Grammar<'_>) -> bool {
    i.tokens.get(i.pos).is_some_and(|t| t.word("WINDOW"))
        && i.tokens.get(i.pos + 1).is_some_and(|t| t.is_identifier())
        && i.tokens.get(i.pos + 2).is_some_and(|t| t.word("AS"))
        && i.tokens.get(i.pos + 3).is_some_and(|t| t.text == "(")
}

pub(crate) fn starts_scope_clause(i: Grammar<'_>) -> bool {
    if i.at("WINDOW") {
        return !is_sql_named_window_ahead(i);
    }
    if i.at("SAMPLE") {
        return is_scope_sample_ahead(i);
    }
    i.peek().is_some_and(|t| {
        t.kind == Kind::Word
            && crate::keywords::has_flag(t.text, crate::keywords::SCOPE_CLAUSE_START)
    })
}

fn scope_sample(i: Grammar<'_>) -> Parsed<'_, TableSample> {
    let unit = rule! {"PERCENT" | "ROWS"}.map(|t| {
        if t.word("ROWS") {
            TableSampleUnit::Rows
        } else {
            TableSampleUnit::Percent
        }
    });
    let literal = expression::literal;
    let seed = rule! {("REPEATABLE" | "SEED") ~ ^"(" ~ ^#literal ~ ^")"}.map(|(_, _, v, _)| v);
    let short =
        rule! {"SAMPLE" ~ #expr ~ #unit ~ #seed?}.map(|(_, value, unit, seed)| TableSample {
            name: Some(TableSampleMethod::Bernoulli),
            quantity: TableSampleQuantity {
                value,
                unit: Some(unit),
            },
            seed,
        });
    rule! {#table_sample | #short}.parse(i)
}

pub(crate) fn is_scope_sample_ahead(i: Grammar<'_>) -> bool {
    scope_sample(i).is_ok()
}

fn scope_group_item(i: Grammar<'_>) -> Parsed<'_, GroupByItem> {
    let empty = rule! {"(" ~ ")"}.map(|_| GroupByItem {
        expr: ExprKind::Tuple(vec![]).into(),
        alias: None,
    });
    let sets = rule! {"GROUPING" ~ "SETS"}.map(|_| ExprKind::GroupingSets as fn(_) -> _);
    let rollup = rule! {"ROLLUP"}.map(|_| ExprKind::Rollup as fn(_) -> _);
    let cube = rule! {"CUBE"}.map(|_| ExprKind::Cube as fn(_) -> _);
    let tuple = enclosed_list("(", ")", expr, true);
    let singleton = expr.map(|e| vec![e]);
    let group = rule! {#tuple | #singleton};
    let grouping =
        rule! {(#sets | #rollup | #cube) ~ ^"(" ~ ^#comma1(group,true) ~ ^")" ~ ("AS" ~ ^#ident)?}
            .map(|(op, _, v, _, alias)| GroupByItem {
                expr: Expr::from(op(v)),
                alias: alias.map(|(_, id)| id),
            });
    let aliased = rule! { #expr ~ ("AS" ~ ^#ident)? }.map(|(expr, alias)| GroupByItem {
        expr,
        alias: alias.map(|(_, id)| id),
    });
    rule! { #empty | #grouping | #aliased }.parse(i)
}

fn scope_group_by(i: Grammar<'_>) -> Parsed<'_, ScopeGroupBy> {
    let (rest, (_, _, items)) =
        rule! { "GROUP" ~ ^"BY" ~ ^#clause_list(scope_group_item) }.parse(i)?;
    let all_count = items
        .iter()
        .filter(|item| {
            !item.is_extended_grouping() && item.alias.is_none() && is_all_keyword(&item.expr)
        })
        .count();
    if all_count > 0 {
        if all_count == 1 && items.len() == 1 {
            return Ok((rest, ScopeGroupBy::All));
        }
        return Err(mixed_all(
            i,
            items.iter().map(|item| &item.expr),
            "GROUP BY ALL cannot be combined with other grouping keys",
        ));
    }
    let has_extended = items.iter().any(GroupByItem::is_extended_grouping);
    if has_extended && let Some(item) = items.iter().find(|item| item.alias.is_some()) {
        let span = item
            .alias
            .as_ref()
            .and_then(|id| id.span)
            .or(item.expr.span);
        let err = match span {
            Some(span) => SyntaxError::at_span(
                span,
                "GROUP BY alias is not supported with ROLLUP, CUBE, or GROUPING SETS",
            ),
            None => SyntaxError::message(
                i,
                "GROUP BY alias is not supported with ROLLUP, CUBE, or GROUPING SETS",
            ),
        };
        return Err(nom::Err::Failure(err));
    }
    Ok((rest, ScopeGroupBy::Items(items)))
}

fn within_group_order_by(i: Grammar<'_>) -> Parsed<'_, Vec<OrderByExpr>> {
    rule! { "WITHIN" ~ ^"GROUP" ~ ^"ORDER" ~ ^"BY" ~ ^#clause_list(order) }
        .map(|(_, _, _, _, keys)| keys)
        .parse(i)
}

fn finish_scope_group_by<'a>(
    start_pos: usize,
    start_span_pos: usize,
    rest: Grammar<'a>,
    group_by: ScopeGroupBy,
) -> Parsed<'a, ScopeClause> {
    let make_span = |end_grammar: Grammar<'_>| SourceSpan {
        start: start_span_pos,
        end: if end_grammar.pos > start_pos {
            end_grammar.tokens[end_grammar.pos - 1].span.end
        } else {
            start_span_pos
        },
    };
    let (rest, within_group) = if rest.at("WITHIN") {
        let (r, wg) = within_group_order_by(rest)?;
        (r, Some(wg))
    } else {
        (rest, None)
    };
    if rest.at("AGGREGATE") {
        let (rest, (_, aggregates)) = rule! { "AGGREGATE" ~ ^#clause_list(item) }.parse(rest)?;
        return Ok((
            rest,
            ScopeClause::Aggregate {
                group_by,
                within_group: within_group.unwrap_or_default(),
                aggregates,
                span: make_span(rest),
            },
        ));
    }
    if rest.at("WINDOW") && !is_sql_named_window_ahead(rest) {
        if group_by.has_extended_grouping() {
            return Err(nom::Err::Failure(rest.error(
                "ROLLUP, CUBE, and GROUPING SETS cannot be combined with WINDOW",
            )));
        }
        let partition_by = match group_by {
            ScopeGroupBy::None => Vec::new(),
            ScopeGroupBy::All => {
                return Err(nom::Err::Failure(
                    rest.error("GROUP BY ALL cannot be combined with WINDOW"),
                ));
            }
            ScopeGroupBy::Items(items) => {
                let mut exprs = Vec::with_capacity(items.len());
                for item in items {
                    if let Some(alias) = item.alias {
                        let err = match alias.span {
                            Some(span) => SyntaxError::at_span(
                                span,
                                "GROUP BY alias is not allowed before WINDOW",
                            ),
                            None => rest.error("GROUP BY alias is not allowed before WINDOW"),
                        };
                        return Err(nom::Err::Failure(err));
                    }
                    exprs.push(item.expr);
                }
                exprs
            }
        };
        let (rest, (_, windows)) = rule! { "WINDOW" ~ ^#clause_list(item) }.parse(rest)?;
        return Ok((
            rest,
            ScopeClause::Window {
                partition_by,
                within_group: within_group.unwrap_or_default(),
                windows,
                span: make_span(rest),
            },
        ));
    }
    if within_group.is_some() {
        return Err(nom::Err::Failure(rest.error(
            "WITHIN GROUP ORDER BY must be followed by AGGREGATE or WINDOW",
        )));
    }
    Ok((
        rest,
        ScopeClause::Aggregate {
            group_by,
            within_group: Vec::new(),
            aggregates: Vec::new(),
            span: make_span(rest),
        },
    ))
}

#[inline(never)]
fn scope_group_agg_or_window(i: Grammar<'_>) -> Parsed<'_, ScopeClause> {
    let start_span_pos = i.peek().map_or(0, |t| t.span.start);
    let make_span = |rest: Grammar<'_>| SourceSpan {
        start: start_span_pos,
        end: if rest.pos > i.pos {
            rest.tokens[rest.pos - 1].span.end
        } else {
            start_span_pos
        },
    };

    if i.at("AGGREGATE") {
        let (rest, (_, aggregates)) = rule! { "AGGREGATE" ~ ^#clause_list(item) }.parse(i)?;
        return Ok((
            rest,
            ScopeClause::Aggregate {
                group_by: ScopeGroupBy::None,
                within_group: Vec::new(),
                aggregates,
                span: make_span(rest),
            },
        ));
    }
    if i.at("WINDOW") && !is_sql_named_window_ahead(i) {
        let (rest, (_, windows)) = rule! { "WINDOW" ~ ^#clause_list(item) }.parse(i)?;
        return Ok((
            rest,
            ScopeClause::Window {
                partition_by: Vec::new(),
                within_group: Vec::new(),
                windows,
                span: make_span(rest),
            },
        ));
    }
    if i.at("WITHIN") {
        let (rest, within_group) = within_group_order_by(i)?;
        if rest.at("AGGREGATE") {
            let (rest, (_, aggregates)) =
                rule! { "AGGREGATE" ~ ^#clause_list(item) }.parse(rest)?;
            return Ok((
                rest,
                ScopeClause::Aggregate {
                    group_by: ScopeGroupBy::None,
                    within_group,
                    aggregates,
                    span: make_span(rest),
                },
            ));
        }
        if rest.at("WINDOW") && !is_sql_named_window_ahead(rest) {
            let (rest, (_, windows)) = rule! { "WINDOW" ~ ^#clause_list(item) }.parse(rest)?;
            return Ok((
                rest,
                ScopeClause::Window {
                    partition_by: Vec::new(),
                    within_group,
                    windows,
                    span: make_span(rest),
                },
            ));
        }
        return Err(nom::Err::Failure(rest.error(
            "WITHIN GROUP ORDER BY must be followed by AGGREGATE or WINDOW",
        )));
    }
    if !i.at("GROUP") {
        return Err(nom::Err::Error(
            i.error("Expected GROUP BY, AGGREGATE, or WINDOW"),
        ));
    }
    let (rest, group_by) = scope_group_by(i)?;
    finish_scope_group_by(i.pos, start_span_pos, rest, group_by)
}

#[inline(never)]
fn scope_distinct(i: Grammar<'_>) -> Parsed<'_, ScopeClause> {
    let distinct_on = spanned(rule! {
        "DISTINCT" ~ "ON" ~ ^#comma1(expr, false) ~ ("BY" ~ ^#clause_list(order))?
    })
    .map(|((_, _, mut keys, by), span)| {
        if keys.len() == 1 {
            match &mut keys[0].kind {
                ExprKind::Tuple(ks) if !ks.is_empty() => {
                    let unwrapped = std::mem::take(ks);
                    keys = unwrapped;
                }
                ExprKind::Nested(inner) => {
                    let unwrapped =
                        std::mem::replace(inner.as_mut(), ExprKind::Tuple(vec![]).into());
                    keys = vec![unwrapped];
                }
                _ => {}
            }
        }
        ScopeClause::DistinctOn {
            keys,
            by: by.map(|(_, ord)| ord).unwrap_or_default(),
            span,
        }
    });
    let plain_distinct =
        spanned(rule! { "DISTINCT" }).map(|(_, span)| ScopeClause::Distinct { span });
    rule! { #distinct_on | #plain_distinct }.parse(i)
}

#[inline(never)]
fn scope_set_op(i: Grammar<'_>) -> Parsed<'_, ScopeClause> {
    let set_op = rule! { "UNION" | "INTERSECT" | "EXCEPT" }.map(|t| {
        if t.word("UNION") {
            SetOperator::Union
        } else if t.word("INTERSECT") {
            SetOperator::Intersect
        } else {
            SetOperator::Except
        }
    });
    let paren = rule! { "(" ~ ^#query ~ ^")" }.map(|(_, q, _)| q);
    let unparen = rule! { #set_atom ~ #intersection* }.map(|(first, tail)| {
        let body = tail.into_iter().fold(first, set_node);
        Query {
            with: None,
            body: Box::new(body),
            modifiers: QueryModifiers::default(),
        }
    });
    spanned(rule! { #set_op ~ #quantifier ~ ^(#paren | #unparen) })
        .map(|((op, quantifier, right), span)| ScopeClause::SetOp {
            op,
            quantifier,
            right: Box::new(right),
            span,
        })
        .parse(i)
}

#[inline(never)]
fn scope_clause(i: Grammar<'_>) -> Parsed<'_, ScopeClause> {
    let where_clause = spanned(rule! { "WHERE" ~ ^#expr })
        .map(|((_, predicate), span)| ScopeClause::Where { predicate, span });
    let select_clause = spanned(rule! { "SELECT" ~ #distinct? ~ ^#clause_list(item) }).map(
        |((_, distinct, projection), span)| ScopeClause::Select {
            distinct,
            projection,
            span,
        },
    );
    let join_clause = spanned(rule! { #asof | #join_with_bare_cross })
        .map(|(join, span)| ScopeClause::Join { join, span });
    let order_clause =
        spanned(ordering).map(|(order_by, span)| ScopeClause::OrderBy { order_by, span });
    let limit_clause = spanned(limit_or_offset).map(|(lc, span)| ScopeClause::Limit {
        limit_clause: Some(lc),
        fetch: None,
        span,
    });
    let fetch_stage = spanned(fetch_clause).map(|(fc, span)| ScopeClause::Limit {
        limit_clause: None,
        fetch: Some(fc),
        span,
    });
    let sample_clause =
        spanned(scope_sample).map(|(sample, span)| ScopeClause::Sample { sample, span });
    let summarize_clause =
        spanned(rule! { "SUMMARIZE" }).map(|(_, span)| ScopeClause::Summarize { span });

    rule! {
        #where_clause
        | #select_clause
        | #scope_group_agg_or_window
        | #scope_distinct
        | #order_clause
        | #limit_clause
        | #fetch_stage
        | #sample_clause
        | #join_clause
        | #scope_set_op
        | #summarize_clause
    }
    .parse(i)
}

/// Preserve the inner scope when a full input query declares its own CTEs.
pub(crate) fn with_scope(outer: Option<With>, mut query: Query) -> Query {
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
pub(crate) fn relation_query(i: Grammar<'_>) -> Parsed<'_, Query> {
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

pub(crate) fn set_tail(i: Grammar<'_>, left: SetExpr) -> Parsed<'_, SetExpr> {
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

pub(crate) fn item(i: Grammar<'_>) -> Parsed<'_, SelectItem> {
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

pub(crate) fn order(i: Grammar<'_>) -> Parsed<'_, OrderByExpr> {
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
