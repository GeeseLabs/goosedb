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

use super::NameRole;
use super::expr;
use super::expression;
use super::ident;
use super::input::Grammar;
use super::input::Parsed;
use super::input::comma1;
use super::input::enclosed_list;
use super::input::match_text;
use super::input::production;
use super::input::token_if;
use super::name;
use super::name_token;
use super::pratt::Precedence;
use super::query::expressions;
use super::query::modifiers;
use super::query::order;
use super::query::query;
use super::query::set_tail;
use super::query_start;
use crate::ast::ExprWithAlias;
use crate::ast::Ident;
use crate::ast::Join;
use crate::ast::JoinConstraint;
use crate::ast::JoinKind;
use crate::ast::JoinOperator;
use crate::ast::NullInclusion;
use crate::ast::PivotValueSource;
use crate::ast::Query;
use crate::ast::SetExpr;
use crate::ast::TableAlias;
use crate::ast::TableFactor;
use crate::ast::TableSample;
use crate::ast::TableSampleMethod;
use crate::ast::TableSampleQuantity;
use crate::ast::TableSampleUnit;
use crate::ast::TableVersion;
use crate::ast::TableWithJoins;
use crate::lexer::Kind;

fn alias_columns(i: Grammar<'_>) -> Parsed<'_, Vec<Ident>> {
    rule! {"(" ~ ^#comma1(ident,true) ~ ^")"}
        .map(|(_, v, _)| v)
        .parse(i)
}
pub(super) fn table_alias(i: Grammar<'_>) -> Parsed<'_, TableAlias> {
    rule! {#ident ~ #alias_columns?}
        .map(|(name, cols)| TableAlias {
            name,
            columns: cols.unwrap_or_default(),
        })
        .parse(i)
}
fn implicit(i: Grammar<'_>) -> Parsed<'_, ()> {
    if i.at("SAMPLE") && super::query::is_scope_sample_ahead(i) {
        return Err(nom::Err::Error(i.error("Expected alias")));
    }
    nom::combinator::peek(name_token(NameRole::ImplicitAlias))
        .map(drop)
        .parse(i)
}
fn opt_alias(i: Grammar<'_>) -> Parsed<'_, Option<TableAlias>> {
    rule! {(#alias_intro ~ ^#table_alias)?}
        .map(|v| v.map(|(_, a)| a))
        .parse(i)
}
pub(super) fn alias_intro(i: Grammar<'_>) -> Parsed<'_, ()> {
    let explicit = rule! {"AS"}.map(|_| ());
    rule! {#explicit | #implicit}.parse(i)
}

#[inline(never)]
fn unnest(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let ord = rule! {"WITH" ~ ^"ORDINALITY"};
    rule! {"UNNEST" ~ ^"(" ~ ^#expressions ~ ^")" ~ #ord? ~ #opt_alias}
        .map(|(_, _, array_exprs, _, ord, alias)| TableFactor::Unnest {
            alias,
            array_exprs,
            with_ordinality: ord.is_some(),
        })
        .parse(i)
}
#[inline(never)]
fn flatten(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let args = enclosed_list("(", ")", expr, true);
    rule! {"FLATTEN" ~ #args ~ #opt_alias}
        .map(|(_, args, alias)| TableFactor::Flatten {
            lateral: false,
            args,
            alias,
        })
        .parse(i)
}
#[inline(never)]
fn lateral_relation(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let group = group_relation;
    rule! {"LATERAL" ~ ^(#group | #unnest | #flatten)}
        .map(|(_, mut r)| {
            match &mut r {
                TableFactor::Derived { lateral, .. } | TableFactor::Flatten { lateral, .. } => {
                    *lateral = true;
                }
                _ => {}
            }
            r
        })
        .parse(i)
}
pub(super) fn table_version(i: Grammar<'_>) -> Parsed<'_, TableVersion> {
    let version_keyword = || rule! {"VERSION" | "SYSTEM_VERSION"};
    let timestamp_keyword = || rule! {"TIMESTAMP" | "SYSTEM_TIME"};
    let for_version = rule! {"FOR" ~ #version_keyword() ~ ^"AS" ~ ^"OF" ~ ^#expr}
        .map(|(_, _, _, _, expr)| TableVersion::Version(Box::new(expr)));
    let for_timestamp = rule! {"FOR" ~ #timestamp_keyword() ~ ^"AS" ~ ^"OF" ~ ^#expr}
        .map(|(_, _, _, _, expr)| TableVersion::Timestamp(Box::new(expr)));
    let for_branch = rule! {"FOR" ~ "BRANCH" ~ ^"AS" ~ ^"OF" ~ ^#expr}
        .map(|(_, _, _, _, expr)| TableVersion::Branch(Box::new(expr)));
    let for_tag = rule! {"FOR" ~ "TAG" ~ ^"AS" ~ ^"OF" ~ ^#expr}
        .map(|(_, _, _, _, expr)| TableVersion::Tag(Box::new(expr)));
    let bare_version = rule! {#version_keyword() ~ "AS" ~ "OF" ~ ^#expr}
        .map(|(_, _, _, expr)| TableVersion::Version(Box::new(expr)));
    let bare_timestamp = rule! {#timestamp_keyword() ~ "AS" ~ "OF" ~ ^#expr}
        .map(|(_, _, _, expr)| TableVersion::Timestamp(Box::new(expr)));
    let bare_branch = rule! {"BRANCH" ~ "AS" ~ "OF" ~ ^#expr}
        .map(|(_, _, _, expr)| TableVersion::Branch(Box::new(expr)));
    let bare_tag = rule! {"TAG" ~ "AS" ~ "OF" ~ ^#expr}
        .map(|(_, _, _, expr)| TableVersion::Tag(Box::new(expr)));
    let at_version = rule! {#version_keyword() ~ ("=>" | "=") ~ ^#expr}
        .map(|(_, _, expr)| TableVersion::Version(Box::new(expr)));
    let at_timestamp = rule! {#timestamp_keyword() ~ ("=>" | "=") ~ ^#expr}
        .map(|(_, _, expr)| TableVersion::Timestamp(Box::new(expr)));
    let at_branch = rule! {"BRANCH" ~ ("=>" | "=") ~ ^#expr}
        .map(|(_, _, expr)| TableVersion::Branch(Box::new(expr)));
    let at_tag =
        rule! {"TAG" ~ ("=>" | "=") ~ ^#expr}.map(|(_, _, expr)| TableVersion::Tag(Box::new(expr)));
    let at_clause =
        rule! {"AT" ~ "(" ~ (#at_version | #at_timestamp | #at_branch | #at_tag) ~ ^")"}
            .map(|(_, _, v, _)| v);
    rule! {
        #at_clause
        | #for_version
        | #for_timestamp
        | #for_branch
        | #for_tag
        | #bare_version
        | #bare_timestamp
        | #bare_branch
        | #bare_tag
    }
    .parse(i)
}

fn named_relation(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let path = token_if(
        |t| t.kind == Kind::String && t.text.starts_with('\''),
        "Expected a quoted path",
    )
    .map(|t| Ident::with_quote('\'', t.value()).into());
    let args = enclosed_list("(", ")", expression::function_argument, true);
    rule! {(#path | #name) ~ #args? ~ #table_version? ~ #opt_alias}
        .map(|(name, args, version, alias)| TableFactor::Table {
            name,
            args,
            version,
            alias,
            sample: None,
        })
        .parse(i)
}
fn primary_relation(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    // Parentheses can enclose a query, a grouped join or a parenthesized set operand.
    if let Some(tok) = i.tokens.get(i.pos) {
        if tok.word("LATERAL") {
            return lateral_relation(i);
        }
        if tok.text == "(" {
            return group_relation(i);
        }
        if tok.word("UNNEST") {
            return unnest(i);
        }
        if tok.word("FLATTEN") && i.tokens.get(i.pos + 1).is_some_and(|n| n.text == "(") {
            return flatten(i);
        }
    }
    named_relation(i)
}
pub(super) fn table_sample(i: Grammar<'_>) -> Parsed<'_, TableSample> {
    let method = rule! {"BERNOULLI"|"ROW"|"SYSTEM"|"BLOCK"}.map(|t| {
        if t.word("ROW") || t.word("BERNOULLI") {
            TableSampleMethod::Bernoulli
        } else {
            TableSampleMethod::System
        }
    });
    let unit = rule! {"PERCENT"|"ROWS"}.map(|t| {
        if t.word("ROWS") {
            TableSampleUnit::Rows
        } else {
            TableSampleUnit::Percent
        }
    });
    let literal = expression::literal;
    let seed = rule! {("REPEATABLE"|"SEED") ~ ^"(" ~ ^#literal ~ ^")"}.map(|(_, _, v, _)| v);
    rule! {"TABLESAMPLE" ~ #method? ~ ^"(" ~ ^#expr ~ #unit? ~ ^")" ~ #seed?}
        .map(|(_, name, _, value, unit, _, seed)| TableSample {
            name,
            quantity: TableSampleQuantity { value, unit },
            seed,
        })
        .parse(i)
}

fn aliased_expr(i: Grammar<'_>) -> Parsed<'_, ExprWithAlias> {
    let alias = rule! {#alias_intro ~ ^#ident}.map(|(_, a)| a);
    rule! {#expr ~ #alias?}
        .map(|(expr, alias)| ExprWithAlias { expr, alias })
        .parse(i)
}

type RelationSuffix = Box<dyn FnOnce(TableFactor) -> TableFactor>;
fn pivot_suffix(i: Grammar<'_>) -> Parsed<'_, RelationSuffix> {
    let order = rule! {"ORDER" ~ ^"BY" ~ ^#comma1(order,true)}.map(|(_, _, v)| v);
    let any = rule! {"ANY" ~ #order?}.map(|(_, o)| PivotValueSource::Any(o.unwrap_or_default()));
    let sub = rule! {&#query_start ~ ^#query}.map(|(_, q)| PivotValueSource::Subquery(Box::new(q)));
    let list = comma1(aliased_expr, true).map(PivotValueSource::List);
    let key = production(|p| p.subexpr(Precedence::Comparison));
    let values = rule! {"IN" ~ ^"(" ~ ^(#any | #sub | #list) ~ ^")"}.map(|(_, _, v, _)| v);
    let (rest, (_, _, aggregate_functions, _, value, value_source, _, alias)) = rule! {
        "PIVOT" ~ ^"(" ~ ^#comma1(aliased_expr,true) ~ ^"FOR" ~ ^#key ~ ^#values ~ ^")" ~ #opt_alias
    }
    .parse(i)?;
    Ok((
        rest,
        Box::new(move |table| TableFactor::Pivot {
            table: Box::new(table),
            aggregate_functions,
            value_column: Box::new(value),
            value_source,
            alias,
        }),
    ))
}
fn unpivot_suffix(i: Grammar<'_>) -> Parsed<'_, RelationSuffix> {
    let nulls = rule! {("INCLUDE"|"EXCLUDE") ~ ^"NULLS"}.map(|(t, _)| {
        if t.word("INCLUDE") {
            NullInclusion::IncludeNulls
        } else {
            NullInclusion::ExcludeNulls
        }
    });
    let list = rule! {"IN" ~ ^"(" ~ ^#comma1(aliased_expr,true) ~ ^")"}.map(|(_, _, cols, _)| cols);
    let (rest, (_, null_inclusion, _, value, _, name, columns, _, alias)) = rule! {
        "UNPIVOT" ~ #nulls? ~ ^"(" ~ ^#expr ~ ^"FOR" ~ ^#ident ~ ^#list ~ ^")" ~ #opt_alias
    }
    .parse(i)?;
    Ok((
        rest,
        Box::new(move |table| TableFactor::Unpivot {
            table: Box::new(table),
            value,
            name,
            columns,
            null_inclusion,
            alias,
        }),
    ))
}
// Check before trying the relation alternatives, including a named leaf at
// the bottom of a deeply nested query.
#[stacksafe::stacksafe]
fn relation(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let (rest, mut table) = primary_relation(i)?;
    let sample_start = rest;
    let (mut rest, spec) = rule! {#table_sample?}.parse(rest)?;
    if let Some(spec) = spec {
        let (alias, sample) = match &mut table {
            TableFactor::Table { alias, sample, .. }
            | TableFactor::Derived { alias, sample, .. } => (alias, sample),
            _ => {
                return Err(nom::Err::Failure(
                    sample_start.error("Expected a table or a subquery before TABLESAMPLE"),
                ));
            }
        };
        if alias.is_none() {
            (rest, *alias) = opt_alias(rest)?;
        }
        *sample = Some(Box::new(spec));
    }
    let (rest, ops) = rule! {(#pivot_suffix | #unpivot_suffix)*}.parse(rest)?;
    Ok((rest, ops.into_iter().fold(table, |table, op| op(table))))
}

pub(super) fn asof(i: Grammar<'_>) -> Parsed<'_, Join> {
    let left = || rule! {"LEFT" ~ "OUTER"?}.map(|_| true);
    let inner = rule! {"INNER"}.map(|_| false);
    let pre = rule! {#left() ~ "ASOF"}.map(|_| Some(true));
    let post = rule! {"ASOF" ~ (#left() | #inner)?}.map(|(_, side)| side);
    let cond = rule! {"MATCH_CONDITION" ~ ^"(" ~ ^#expr ~ ^")"}.map(|(_, _, v, _)| v);
    let on = rule! {"ON" ~ ^#expr}.map(|(_, v)| v);
    let (rest, (side, _, relation, match_condition, on)) =
        rule! {(#pre | #post) ~ ^"JOIN" ~ ^#relation ~ #cond? ~ #on?}.parse(i)?;
    if match_condition.is_none() && on.is_none() {
        return Err(nom::Err::Failure(
            rest.error("ASOF requires a match condition"),
        ));
    }
    let left = side.unwrap_or(match_condition.is_some());
    Ok((
        rest,
        Join {
            relation,
            join_operator: JoinOperator::AsOf {
                left,
                match_condition,
                on,
            },
        },
    ))
}
fn join(i: Grammar<'_>) -> Parsed<'_, Join> {
    join_impl(i, false)
}

pub(super) fn join_with_bare_cross(i: Grammar<'_>) -> Parsed<'_, Join> {
    join_impl(i, true)
}

fn join_impl(i: Grammar<'_>, allow_bare_cross: bool) -> Parsed<'_, Join> {
    let left = rule! {"LEFT" ~ ("SEMI"|"ANTI"|"OUTER")?}.map(|(_, mode)| {
        (
            Some(match mode {
                Some(t) if t.word("SEMI") => JoinKind::LeftSemi,
                Some(t) if t.word("ANTI") => JoinKind::LeftAnti,
                _ => JoinKind::LeftOuter,
            }),
            false,
        )
    });
    let right = rule! {"RIGHT" ~ "OUTER"?}.map(|_| (Some(JoinKind::RightOuter), false));
    let full = rule! {"FULL" ~ "OUTER"?}.map(|_| (Some(JoinKind::FullOuter), false));
    let simple = rule! {"INNER"|"CROSS"|"SEMI"|"ANTI"}.map(|t| {
        if t.word("CROSS") {
            (None, false)
        } else if t.word("INNER") {
            (Some(JoinKind::Inner), false)
        } else if t.word("SEMI") {
            (Some(JoinKind::LeftSemi), false)
        } else {
            (Some(JoinKind::LeftAnti), false)
        }
    });
    let plain = rule! {&"JOIN"}.map(|_| (Some(JoinKind::Inner), true));
    let kind = rule! {#left | #right | #full | #simple | #plain};
    let on = rule! {"ON" ~ ^#expr}.map(|(_, v)| JoinConstraint::On(v));
    let using = rule! {"USING" ~ ^"(" ~ ^#comma1(name,true) ~ ^")"}
        .map(|(_, _, v, _)| JoinConstraint::Using(v));
    let (rest, (natural, (kind, is_plain), _, relation)) =
        rule! {"NATURAL"? ~ #kind ~ ^"JOIN" ~ ^#relation}.parse(i)?;
    let (rest, constraint) = if natural.is_some() {
        (rest, Some(JoinConstraint::Natural))
    } else {
        rule! {(#on | #using)?}.parse(rest)?
    };
    let join_operator = match (kind, constraint) {
        (None, None) => JoinOperator::Cross,
        (None, Some(_)) => {
            return Err(nom::Err::Failure(
                rest.error("CROSS JOIN does not accept NATURAL, ON or USING"),
            ));
        }
        (Some(kind), Some(constraint)) => JoinOperator::Regular { kind, constraint },
        (Some(_), None) if allow_bare_cross && is_plain => JoinOperator::Cross,
        (Some(_), None) => {
            return Err(nom::Err::Failure(rest.error("JOIN requires ON or USING")));
        }
    };
    Ok((
        rest,
        Join {
            relation,
            join_operator,
        },
    ))
}
pub(super) fn single(i: Grammar<'_>) -> Parsed<'_, TableWithJoins> {
    rule! {#relation}
        .map(|relation| TableWithJoins {
            relation,
            joins: Vec::new(),
        })
        .parse(i)
}

pub(super) fn joined(i: Grammar<'_>) -> Parsed<'_, TableWithJoins> {
    rule! {#relation ~ (#asof | #join)*}
        .map(|(relation, joins)| TableWithJoins { relation, joins })
        .parse(i)
}

pub(super) fn scope_joined(i: Grammar<'_>) -> Parsed<'_, TableWithJoins> {
    rule! {#relation ~ (#asof | #join_with_bare_cross)*}
        .map(|(relation, joins)| TableWithJoins { relation, joins })
        .parse(i)
}

// One derived-table level spans several large parser frames; check the stack
// within it as well as at the query boundary.
#[stacksafe::stacksafe]
fn group_relation(i: Grammar<'_>) -> Parsed<'_, TableFactor> {
    let nested = production(|p| p.nested(|p| p.accept(joined)));
    let select = rule! {&#query_start ~ ^#query}.map(|(_, q)| TableWithJoins {
        relation: derived(q),
        joins: vec![],
    });
    let (rest, (_, mut table)) = rule! {"(" ~ ^(#select | #nested)}.parse(i)?;
    let set_op = rule! {"INTERSECT"|"UNION"|"EXCEPT"};
    let (rest, has_tail) = rule! {(&#set_op)?}.parse(rest)?;
    let rest = if has_tail.is_some() {
        let TableWithJoins {
            relation:
                TableFactor::Derived {
                    subquery,
                    alias: None,
                    sample: None,
                    lateral: false,
                },
            joins,
        } = table
        else {
            return Err(nom::Err::Failure(
                rest.error("Expected a query before the set operator"),
            ));
        };
        if !joins.is_empty() {
            return Err(nom::Err::Failure(
                rest.error("Expected a query before the set operator"),
            ));
        }
        let (rest, body) = set_tail(rest, SetExpr::Query(subquery))?;
        let (rest, modifiers) = modifiers(rest)?;
        table = TableWithJoins {
            relation: derived(Query {
                with: None,
                body: Box::new(body),
                modifiers,
            }),
            joins,
        };
        rest
    } else {
        rest
    };
    let (rest, (_, alias)) = rule! {^")" ~ #opt_alias}.parse(rest)?;
    if table.joins.is_empty()
        && let TableFactor::Derived { alias: inner, .. } = &mut table.relation
        && (inner.is_none() || alias.is_none())
    {
        if alias.is_some() {
            *inner = alias;
        }
        return Ok((rest, table.relation));
    }
    Ok((
        rest,
        TableFactor::NestedJoin {
            table_with_joins: Box::new(table),
            alias,
        },
    ))
}

fn derived(query: Query) -> TableFactor {
    TableFactor::Derived {
        lateral: false,
        subquery: Box::new(query),
        alias: None,
        sample: None,
    }
}
