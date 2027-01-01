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

use crate::ast::CaseWhen;
use crate::ast::CastKind;
use crate::ast::DataType;
use crate::ast::DateTimeField;
use crate::ast::DuplicateTreatment;
use crate::ast::Expr;
use crate::ast::ExprKind;
use crate::ast::Function;
use crate::ast::FunctionArg;
use crate::ast::FunctionArgExpr;
use crate::ast::FunctionArgOperator;
use crate::ast::FunctionArgumentClause;
use crate::ast::FunctionArgumentList;
use crate::ast::FunctionArguments;
use crate::ast::Interval;
use crate::ast::NullTreatment;
use crate::ast::OrderByExpr;
use crate::ast::Subscript;
use crate::ast::TrimWhereField;
use crate::ast::TypedString;
use crate::ast::UnaryOperator;
use crate::ast::Value;
use crate::ast::ValueWithSpan;
use crate::ast::WindowFrame;
use crate::ast::WindowFrameBound;
use crate::ast::WindowFrameUnits;
use crate::ast::WindowSpec;
use crate::ast::WindowType;
use crate::lexer::Kind;
use crate::lexer::Token;
use crate::lexer::strip_underscores;
use crate::parser::NameRole;
use crate::parser::expr;
use crate::parser::ident;
use crate::parser::input::Grammar;
use crate::parser::input::Parsed;
use crate::parser::input::comma1;
use crate::parser::input::enclosed_list;
use crate::parser::input::match_text;
use crate::parser::input::production;
use crate::parser::input::token_if;
use crate::parser::input::token_map;
use crate::parser::name;
use crate::parser::name_token;
use crate::parser::pratt;
use crate::parser::pratt::Precedence;
use crate::parser::query;

fn case_expr(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let arm = rule! { "WHEN" ~ ^#expr ~ ^"THEN" ~ ^#expr }
        .map(|(_, condition, _, result)| CaseWhen { condition, result });
    let otherwise = rule! { "ELSE" ~ ^#expr }.map(|(_, e)| Box::new(e));
    rule! { "CASE" ~ #expr? ~ ^(#arm+) ~ #otherwise? ~ ^"END" : "CASE" }
        .map(|(_, operand, conditions, else_result, _)| ExprKind::Case {
            operand: operand.map(Box::new),
            conditions,
            else_result,
        })
        .parse(i)
}

fn cast_expr(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    rule! { ("CAST" | "TRY_CAST") ~ ^"(" ~ ^#expr ~ ^"AS" ~ ^#ty ~ ^")" : "cast" }
        .map(|(op, _, expr, _, data_type, _)| ExprKind::Cast {
            kind: if op.word("CAST") {
                CastKind::Cast
            } else {
                CastKind::TryCast
            },
            expr: Box::new(expr),
            data_type,
        })
        .parse(i)
}

fn temporal_literal(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let text = token_if(
        |t| {
            matches!(
                t.kind,
                Kind::String | Kind::NationalString | Kind::EscapedString
            )
        },
        "Expected a temporal string literal",
    );
    let string = rule! {&#text ~ #literal}.map(|(_, v)| v);
    // DATE(expr) and TIMESTAMP(expr) also have ordinary function-call syntax.
    // A type prefix only commits this branch when a string literal follows.
    let candidate = production(|p| p.accept(ty));
    rule! { #candidate ~ #string }
        .map(|(data_type, value)| ExprKind::TypedString(TypedString { data_type, value }))
        .parse(i)
}

fn boxed(i: Grammar<'_>) -> Parsed<'_, Box<Expr>> {
    expr.map(Box::new).parse(i)
}
fn orders(i: Grammar<'_>) -> Parsed<'_, Vec<OrderByExpr>> {
    let order = query::order;
    rule! {"ORDER" ~ ^"BY" ~ ^#comma1(order,true)}
        .map(|(_, _, v)| v)
        .parse(i)
}

fn unary(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let query = query::query;
    let exists = rule! {"EXISTS" ~ ^"(" ~ ^#query ~ ^")"}.map(|(_, _, q, _)| ExprKind::Exists {
        subquery: Box::new(q),
        negated: false,
    });
    let math =
        rule! {("~"|"-"|"+") ~ ^#production(|p|p.subexpr(Precedence::Prefix))}.map(|(t, v)| {
            ExprKind::UnaryOp {
                op: match t.text {
                    "~" => UnaryOperator::BitwiseNot,
                    "-" => UnaryOperator::Minus,
                    _ => UnaryOperator::Plus,
                },
                expr: Box::new(v),
            }
        });
    rule! {#exists | #math}.parse(i)
}
fn parenthesized(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let inner = production(|p| {
        if pratt::starts_with_query(*p) {
            Ok(ExprKind::Subquery(Box::new(p.accept(query::query)?)))
        } else {
            let mut v = p.accept(comma1(expr, true))?;
            Ok(if v.len() == 1 {
                ExprKind::Nested(Box::new(v.pop().unwrap()))
            } else {
                ExprKind::Tuple(v)
            })
        }
    });
    rule! {"(" ~ ^#inner ~ ^")"}.map(|(_, v, _)| v).parse(i)
}
fn special_function(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let needle = production(|p| p.subexpr(Precedence::Predicate));
    let position = rule! {"POSITION" ~ "(" ~ ^#needle ~ ^"IN" ~ ^#boxed ~ ^")"}.map(
        |(_, _, needle, _, haystack, _)| ExprKind::Position {
            expr: Box::new(needle),
            r#in: haystack,
        },
    );
    let unit = rule! {"TO" ~ ^#date_field}.map(|(_, v)| v);
    let round =
        rule! {("FLOOR"|"CEIL") ~ "(" ~ ^#boxed ~ #unit? ~ ^")"}.map(|(t, _, expr, field, _)| {
            if t.word("FLOOR") {
                ExprKind::Floor { expr, field }
            } else {
                ExprKind::Ceil { expr, field }
            }
        });
    let extract = rule! {"EXTRACT" ~ "(" ~ ^#date_field ~ ^(","|"FROM") ~ ^#boxed ~ ^")"}
        .map(|(_, _, field, _, expr, _)| ExprKind::Extract { field, expr });
    let from = rule! {(","|"FROM") ~ ^#boxed}.map(|(_, v)| v);
    let len = rule! {(","|"FOR") ~ ^#boxed}.map(|(_, v)| v);
    let substring = rule! {("SUBSTRING"|"SUBSTR") ~ "(" ~ ^#boxed ~ #from? ~ #len? ~ ^")"}.map(
        |(_, _, expr, substring_from, substring_for, _)| ExprKind::Substring {
            expr,
            substring_from,
            substring_for,
        },
    );
    rule! {#position | #round | #extract | #substring | #trim_function}.parse(i)
}
fn trim_function(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    enum PlainTail {
        From(Box<Expr>),
        Comma(Box<Expr>),
    }
    let side = rule! {"BOTH"|"LEADING"|"TRAILING"}.map(|t| {
        if t.word("BOTH") {
            TrimWhereField::Both
        } else if t.word("LEADING") {
            TrimWhereField::Leading
        } else {
            TrimWhereField::Trailing
        }
    });
    let from = || rule! {"FROM" ~ ^#boxed}.map(|(_, v)| v);
    let sided_from = from().map(|expr| (None, expr));
    let sided_expr = rule! {#boxed ~ #from()?}.map(|(first, target)| match target {
        Some(expr) => (Some(first), expr),
        None => (None, first),
    });
    let sided = rule! {#side ~ ^(#sided_from | #sided_expr)}
        .map(|(trim_where, (characters, expr))| (Some(trim_where), characters, expr));
    let plain_from = from().map(|expr| (None, None, expr));
    let plain_from_tail = from().map(PlainTail::From);
    let plain_comma_tail = rule! {"," ~ ^#boxed}.map(|(_, chars)| PlainTail::Comma(chars));
    let plain_tail = rule! {#plain_from_tail | #plain_comma_tail};
    let plain_expr = rule! {#boxed ~ #plain_tail?}.map(|(first, tail)| match tail {
        Some(PlainTail::From(expr)) => (None, Some(first), expr),
        Some(PlainTail::Comma(chars)) => (None, Some(chars), first),
        None => (None, None, first),
    });
    let plain = rule! {#plain_from | #plain_expr};
    rule! {"TRIM" ~ "(" ~ ^(#sided | #plain) ~ ^")"}
        .map(|(_, _, (trim_where, characters, expr), _)| ExprKind::Trim {
            expr,
            trim_where,
            characters,
        })
        .parse(i)
}
fn interval(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let unit = rule! {
        &("YEAR" | "MONTH" | "WEEK" | "DAY" | "HOUR" | "MINUTE" | "SECOND" | "QUARTER"
          | "MILLISECOND" | "MICROSECOND" | "MILLISECONDS" | "MICROSECONDS") ~ #date_field
    }
    .map(|(_, v)| v);
    rule! {"INTERVAL" ~ ^#production(|p|p.subexpr(Precedence::Prefix)) ~ #unit?}
        .map(|(_, v, leading_field)| {
            ExprKind::Interval(Interval {
                value: Box::new(v),
                leading_field,
            })
        })
        .parse(i)
}

fn function_arguments(i: Grammar<'_>) -> Parsed<'_, FunctionArguments> {
    let duplicate = rule! {"DISTINCT"|"ALL"}.map(|t| {
        if t.word("ALL") {
            DuplicateTreatment::All
        } else {
            DuplicateTreatment::Distinct
        }
    });
    let clause = {
        let order = orders.map(FunctionArgumentClause::OrderBy);
        let limit = rule! {"LIMIT" ~ ^#expr}.map(|(_, e)| FunctionArgumentClause::Limit(e));
        let nulls = rule! {("IGNORE"|"RESPECT") ~ ^"NULLS"}.map(|(t, _)| {
            FunctionArgumentClause::NullTreatment(if t.word("IGNORE") {
                NullTreatment::IgnoreNulls
            } else {
                NullTreatment::RespectNulls
            })
        });
        rule! {#order | #limit | #nulls}
    };
    let args = rule! {!")" ~ ^#comma1(function_argument,true) ~ (#clause*)}.map(|(_, v, c)| (v, c));
    rule! {"(" ~ #duplicate? ~ #args? ~ ^")"}
        .map(|(_, duplicate_treatment, args, _)| {
            let (args, clauses) = args.unwrap_or_default();
            FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment,
                args,
                clauses,
            })
        })
        .parse(i)
}
pub(crate) fn function_argument(i: Grammar<'_>) -> Parsed<'_, FunctionArg> {
    let wildcard = rule! {"*"}.map(|_| FunctionArg::Unnamed(FunctionArgExpr::Wildcard));
    let named = rule! {#ident ~ ("=>"|":=") ~ ^#expr}.map(|(name, op, v)| FunctionArg::Named {
        name,
        operator: if op.text == "=>" {
            FunctionArgOperator::RightArrow
        } else {
            FunctionArgOperator::Assignment
        },
        arg: FunctionArgExpr::Expr(v),
    });
    let ordinary = expr.map(|v| FunctionArg::Unnamed(FunctionArgExpr::Expr(v)));
    rule! {#wildcard | #named | #ordinary}.parse(i)
}
fn named_expression(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let allowed = name_token(NameRole::Expression);
    let (rest, (_, names)) = rule! {&#allowed ~ #name}.parse(i)?;
    let names = names.0;
    let within = rule! {"WITHIN" ~ ^"GROUP" ~ ^"(" ~ ^#orders ~ ^")"}.map(|(_, _, _, o, _)| o);
    let filter = rule! {"FILTER" ~ ^"(" ~ ^"WHERE" ~ ^#boxed ~ ^")"}.map(|(_, _, _, v, _)| v);
    let nulls = rule! {("IGNORE"|"RESPECT") ~ ^"NULLS"}.map(|(t, _)| {
        if t.word("IGNORE") {
            NullTreatment::IgnoreNulls
        } else {
            NullTreatment::RespectNulls
        }
    });
    let over = rule! {"OVER" ~ ^#window}.map(|(_, v)| v);
    let (rest, call) =
        rule! {(#function_arguments ~ #within? ~ #filter? ~ #nulls? ~ #over?)?}.parse(rest)?;
    if let Some((args, within, filter, null_treatment, over)) = call {
        return Ok((
            rest,
            ExprKind::Function(Box::new(Function {
                name: names.into(),
                args,
                within_group: within.unwrap_or_default(),
                filter,
                null_treatment,
                over,
            })),
        ));
    }
    let value = match names.as_slice() {
        [id] if id.quote_style.is_none()
            && [
                "CURRENT_DATE",
                "CURRENT_TIMESTAMP",
                "USER",
                "CURRENT_USER",
                "CURRENT_TIME",
                "CURRENT_ROLE",
                "CURRENT_CATALOG",
                "SESSION_USER",
                "CURRENT_SCHEMA",
            ]
            .iter()
            .any(|n| id.value.eq_ignore_ascii_case(n)) =>
        {
            ExprKind::Function(Box::new(Function {
                name: names.into(),
                args: FunctionArguments::None,
                within_group: vec![],
                filter: None,
                null_treatment: None,
                over: None,
            }))
        }
        [_] => ExprKind::Identifier(names.into_iter().next().unwrap()),
        _ => ExprKind::CompoundIdentifier(names),
    };
    Ok((rest, value))
}
/// Predict the word-led production from its first token. The selected parser still
/// consumes the complete production, so its source spans and cut points are unchanged.
macro_rules! word_choice {
    ($i:expr, $t:expr; $( $($word:literal)|+ => $parser:expr, )+ _ => $fallback:expr) => {
        $(if $($t.word($word))||+ { ($parser).parse($i) } else)+ { ($fallback).parse($i) }
    };
}

fn map_literal(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let entry = rule! { #expr ~ ^":" ~ ^#expr }.map(|(k, _, v)| (k, v));
    enclosed_list("{", "}", entry, true)
        .map(ExprKind::Map)
        .parse(i)
}

#[stacksafe::stacksafe]
pub(crate) fn prefix(i: Grammar<'_>) -> Parsed<'_, ExprKind> {
    let Some(t) = i.peek() else {
        return Err(nom::Err::Error(i.error("Expected an expression")));
    };
    let array = || {
        rule! { "ARRAY"? ~ #enclosed_list("[", "]", expr, true) }.map(|(_, v)| ExprKind::Array(v))
    };
    let value = || literal.map(ExprKind::Value);
    let mut special = rule! { #special_function | #named_expression };
    let mut temporal = rule! { #temporal_literal | #named_expression };
    let mut hex = rule! { #value() | #named_expression };
    let mut named_array = rule! { #array() | #named_expression };
    let result = match t.kind {
        Kind::Word => word_choice! {i, t;
            "CASE" => case_expr,
            "CAST" | "TRY_CAST" => cast_expr,
            "INTERVAL" => interval,
            "DATE" | "TIME" | "TIMESTAMP" | "TIMESTAMPTZ" => temporal,
            "EXISTS" => unary,
            "POSITION" | "FLOOR" | "CEIL" | "EXTRACT" | "SUBSTRING" | "SUBSTR" | "TRIM" => special,
            "X" => hex,
            "ARRAY" => named_array,
            "TRUE" | "FALSE" | "NULL" => value(),
            _ => named_expression
        },
        Kind::Identifier => named_expression(i),
        Kind::Symbol => match t.text {
            "(" => parenthesized(i),
            "[" => array().parse(i),
            "{" => map_literal(i),
            "-" | "+" | "~" => unary(i),
            _ => value().parse(i),
        },
        _ => value().parse(i),
    };
    result.map_err(|e| match e {
        nom::Err::Error(_) => nom::Err::Error(i.error("Expected an expression")),
        other => other,
    })
}

pub(crate) fn window(i: Grammar<'_>) -> Parsed<'_, WindowType> {
    let named = ident.map(WindowType::NamedWindow);
    let base = rule! {!("PARTITION"|"ORDER"|"ROWS"|"RANGE"|"GROUPS"|")") ~ #ident}.map(|(_, v)| v);
    let partition = rule! {"PARTITION" ~ ^"BY" ~ ^#comma1(expr,true)}.map(|(_, _, v)| v);
    let spec = rule! {"(" ~ #base? ~ #partition? ~ #orders? ~ #window_frame? ~ ^")"}.map(
        |(_, window_name, p, o, window_frame, _)| {
            WindowType::WindowSpec(WindowSpec {
                window_name,
                partition_by: p.unwrap_or_default(),
                order_by: o.unwrap_or_default(),
                window_frame,
            })
        },
    );
    rule! {#spec | #named}.parse(i)
}
fn window_frame(i: Grammar<'_>) -> Parsed<'_, WindowFrame> {
    let units = rule! {"ROWS"|"RANGE"|"GROUPS"}.map(|t| {
        if t.word("ROWS") {
            WindowFrameUnits::Rows
        } else if t.word("RANGE") {
            WindowFrameUnits::Range
        } else {
            WindowFrameUnits::Groups
        }
    });
    let both = rule! {"BETWEEN" ~ ^#bound ~ ^"AND" ~ ^#bound}.map(|(_, a, _, b)| (a, Some(b)));
    let one = bound.map(|a| (a, None));
    rule! {#units ~ ^(#both | #one)}
        .map(|(units, (start_bound, end_bound))| WindowFrame {
            units,
            start_bound,
            end_bound,
        })
        .parse(i)
}
fn bound(i: Grammar<'_>) -> Parsed<'_, WindowFrameBound> {
    let current = rule! {"CURRENT" ~ ^"ROW"}.map(|_| WindowFrameBound::CurrentRow);
    let unbounded = rule! {"UNBOUNDED"}.map(|_| None);
    let n = boxed.map(Some);
    let by = rule! {(#unbounded | #n) ~ ^("PRECEDING"|"FOLLOWING")}.map(|(n, t)| {
        if t.word("PRECEDING") {
            WindowFrameBound::Preceding(n)
        } else {
            WindowFrameBound::Following(n)
        }
    });
    rule! {#current | #by}.parse(i)
}

pub(crate) fn subscript(i: Grammar<'_>) -> Parsed<'_, Subscript> {
    let bound = || rule! {!(":"|"]") ~ #boxed}.map(|(_, e)| e);
    let upper = || rule! {":" ~ #bound()?}.map(|(_, e)| e);
    let (rest, (lower, range)) = rule! {#bound()? ~ (#upper() ~ #upper()? )?}.parse(i)?;
    let value = match (lower, range) {
        (lower_bound, Some((upper_bound, stride))) => Subscript::Slice {
            lower_bound,
            upper_bound,
            stride: stride.flatten(),
        },
        (Some(index), None) => Subscript::Index { index: *index },
        (None, None) => return Err(nom::Err::Failure(i.error("Expected an index"))),
    };
    let (rest, _) = rule! {^"]"}.parse(rest)?;
    Ok((rest, value))
}

fn date_field(i: Grammar<'_>) -> Parsed<'_, DateTimeField> {
    let (rest, id) = ident(i)?;
    let field = match id.value.to_ascii_uppercase().as_str() {
        "YEAR" => DateTimeField::Year,
        "MONTH" => DateTimeField::Month,
        "DAY" => DateTimeField::Day,
        "WEEK" => DateTimeField::Week,
        "HOUR" => DateTimeField::Hour,
        "MINUTE" => DateTimeField::Minute,
        "SECOND" => DateTimeField::Second,
        "QUARTER" => DateTimeField::Quarter,
        "ISOWEEK" => DateTimeField::IsoWeek,
        "DOY" | "DAYOFYEAR" => DateTimeField::Doy,
        "DOW" | "DAYOFWEEK" => DateTimeField::Dow,
        "ISODOW" => DateTimeField::Isodow,
        "MILLISECOND" | "MILLISECONDS" => DateTimeField::Millisecond,
        "MICROSECOND" | "MICROSECONDS" => DateTimeField::Microsecond,
        "EPOCH" => DateTimeField::Epoch,
        _ => return Err(nom::Err::Error(i.error("Expected a date or time field"))),
    };
    Ok((rest, field))
}

fn binary_to_decimal(bits: &str) -> String {
    let mut value: u128 = 0;
    let mut overflow = false;
    for b in bits.bytes() {
        if b == b'_' {
            continue;
        }
        let bit = u128::from(b - b'0');
        match value.checked_shl(1).and_then(|v| v.checked_add(bit)) {
            Some(next) => value = next,
            None => {
                overflow = true;
                break;
            }
        }
    }
    if !overflow {
        return value.to_string();
    }
    let mut digits: Vec<u8> = vec![0];
    for b in bits.bytes() {
        if b == b'_' {
            continue;
        }
        let mut carry = b - b'0';
        for d in &mut digits {
            let cur = (*d) * 2 + carry;
            *d = cur % 10;
            carry = cur / 10;
        }
        if carry != 0 {
            digits.push(carry);
        }
    }
    while digits.len() > 1 && *digits.last().unwrap() == 0 {
        digits.pop();
    }
    digits
        .into_iter()
        .rev()
        .map(|d| char::from(b'0' + d))
        .collect()
}

pub(crate) fn literal(i: Grammar<'_>) -> Parsed<'_, ValueWithSpan> {
    let string = token_if(
        |t| t.kind == Kind::String && t.text.starts_with('\''),
        "Expected a string",
    );
    let hex = nom::combinator::verify(rule! {"X" ~ #string}, |(x, s): &(Token, Token)| {
        x.span.end == s.span.start
    })
    .map(|(x, s)| ValueWithSpan {
        value: Value::HexStringLiteral(s.value()),
        span: Some(x.span),
    });
    let scalar = token_map(
        |t| {
            Some(match t.kind {
                Kind::Hex => Value::HexStringLiteral(strip_underscores(&t.text[2..])),
                Kind::Binary => Value::Number(binary_to_decimal(&t.text[2..])),
                Kind::NationalString | Kind::EscapedString => Value::String(t.value()),
                Kind::Parameter => Value::Placeholder(t.text.to_owned()),
                Kind::Symbol if t.text == "?" => Value::Placeholder(t.text.to_owned()),
                Kind::String if t.text.starts_with('$') || t.text.starts_with('\'') => {
                    Value::String(t.value())
                }
                Kind::Number => Value::Number(t.value()),
                Kind::Word if t.word("NULL") => Value::Null,
                Kind::Word if t.word("TRUE") || t.word("FALSE") => Value::Boolean(t.word("TRUE")),
                _ => return None,
            })
            .map(|value| ValueWithSpan {
                value,
                span: Some(t.span),
            })
        },
        "Expected a literal",
    );
    rule! {#hex | #scalar}.parse(i)
}

pub(crate) fn ty(i: Grammar<'_>) -> Parsed<'_, DataType> {
    let (rest, id) = ident(i)?;
    let mut name = id.value.to_ascii_uppercase();
    let (rest, second) = match name.as_str() {
        "DOUBLE" => rule! {"PRECISION"?}.parse(rest)?,
        "CHARACTER" => rule! {"VARYING"?}.parse(rest)?,
        _ => (rest, None),
    };
    if let Some(second) = second {
        name.push(' ');
        name.push_str(&second.text.to_ascii_uppercase());
    }
    let integer = || {
        token_map(
            |t| (t.kind == Kind::Number).then(|| t.value().parse::<u64>().ok())?,
            "Expected unsigned integer",
        )
    };
    let signed = token_map(
        |t| (t.kind == Kind::Number).then(|| t.value().parse::<i64>().ok().filter(|n| *n >= 0))?,
        "Invalid scale",
    );
    let scale =
        rule! {"," ~ "-"? ~ ^#signed}.map(|(_, minus, n)| if minus.is_some() { -n } else { n });
    let params = rule! {"(" ~ ^#integer() ~ #scale? ~ ^")"}.map(|(_, p, s, _)| (Some(p), s));
    let (rest, (parameters, unsigned)) = rule! {#params? ~ "UNSIGNED"?}.parse(rest)?;
    let (precision, scale) = parameters.unwrap_or_default();
    let unsigned = unsigned.is_some();
    let decimal = matches!(name.as_str(), "DECIMAL" | "DEC" | "NUMERIC");
    let integer = matches!(
        name.as_str(),
        "TINYINT" | "SMALLINT" | "INT" | "INTEGER" | "BIGINT"
    );
    let single_precision = matches!(
        name.as_str(),
        "TIMESTAMP"
            | "TIMESTAMPTZ"
            | "TIME"
            | "CHAR"
            | "CHARACTER"
            | "VARCHAR"
            | "CHARACTER VARYING"
            | "FLOAT"
            | "BINARY"
            | "VARBINARY"
    );
    if (precision.is_some() && !(decimal || integer || single_precision))
        || (scale.is_some() && !decimal)
    {
        return Err(nom::Err::Failure(rest.error("Invalid type parameters")));
    }

    if unsigned && !integer {
        return Err(nom::Err::Failure(
            rest.error("UNSIGNED requires an integer type"),
        ));
    }
    let zone = rule! {("WITH"|"WITHOUT") ~ ^"TIME" ~ ^"ZONE"}.map(|(w, _, _)| w.word("WITH"));
    let enabled = nom::combinator::cond(
        matches!(name.as_str(), "TIME" | "TIMESTAMP"),
        nom::combinator::opt(zone),
    );
    let (rest, time_zone) = enabled.map(Option::flatten).parse(rest)?;
    Ok((
        rest,
        DataType {
            name,
            precision,
            scale,
            unsigned,
            time_zone,
            span: rest.span_from(i.pos),
        },
    ))
}
