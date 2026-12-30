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

//! Pratt expression parser. A left-associative operator consumes a right operand
//! with strictly higher precedence. Parentheses start a fresh expression.

use nom::Parser;
use nom_rule::rule;

use crate::ast::BinaryOperator;
use crate::ast::CastKind;
use crate::ast::Expr;
use crate::ast::ExprKind;
use crate::ast::InTarget;
use crate::ast::UnaryOperator;
use crate::parser::Result;
use crate::parser::expr;
use crate::parser::expression;
use crate::parser::input::Grammar;
use crate::parser::input::comma1;
use crate::parser::input::match_text;
use crate::parser::input::production;
use crate::parser::query;

#[derive(Copy, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Precedence {
    Root,
    Or,
    And,
    Is,
    Equality,
    Comparison,
    Predicate,
    Other,
    BitOr,
    BitXor,
    BitAnd,
    Sum,
    Product,
    Prefix,
    AtTimeZone,
    Postfix,
}

enum Operator {
    Binary(BinaryOperator),
    Is,
    Between(bool),
    In(bool),
    Like { negated: bool, insensitive: bool },
    AtTimeZone,
    Access,
    Cast,
}

fn operator(i: Grammar<'_>) -> Option<(Precedence, Operator, usize)> {
    let t = i.peek()?;
    let negated = t.word("NOT");
    let op = if negated {
        *i.tokens.get(i.pos + 1)?
    } else {
        t
    };
    let len = 1 + usize::from(negated);
    if op.word("BETWEEN") {
        return Some((Precedence::Predicate, Operator::Between(negated), len));
    }
    if op.word("IN") {
        return Some((Precedence::Predicate, Operator::In(negated), len));
    }
    if op.word("LIKE") || op.word("ILIKE") {
        return Some((
            Precedence::Predicate,
            Operator::Like {
                negated,
                insensitive: op.word("ILIKE"),
            },
            len,
        ));
    }
    if negated {
        return None;
    }
    if op.word("IS") {
        return Some((Precedence::Is, Operator::Is, 1));
    }
    if op.word("AT")
        && i.tokens.get(i.pos + 1).is_some_and(|t| t.word("TIME"))
        && i.tokens.get(i.pos + 2).is_some_and(|t| t.word("ZONE"))
    {
        return Some((Precedence::AtTimeZone, Operator::AtTimeZone, 3));
    }
    match op.text {
        "[" => Some((Precedence::Postfix, Operator::Access, 0)),
        "::" => Some((Precedence::Postfix, Operator::Cast, 1)),
        text => binary(text).map(|(p, op)| (p, Operator::Binary(op), 1)),
    }
}

impl Grammar<'_> {
    pub(crate) fn expr(&mut self) -> Result<Expr> {
        self.subexpr(Precedence::Root)
    }

    pub(crate) fn subexpr(&mut self, floor: Precedence) -> Result<Expr> {
        self.expr_until(floor, false)
    }

    /// At the top level of a prefix PIVOT key, IN introduces the output domain.
    /// Nested expressions (parentheses, function arguments, CASE arms) own their IN.
    pub(crate) fn pivot_key(&mut self) -> Result<Expr> {
        self.expr_until(Precedence::Root, true)
    }

    fn expr_until(&mut self, floor: Precedence, pivot_key: bool) -> Result<Expr> {
        self.nested(|p| {
            let start = p.pos;
            let mut left: Expr = if p.eat("NOT") {
                let mut operand = p.expr_until(Precedence::And, pivot_key)?;
                // Fold NOT EXISTS only after tighter operators have bound.
                if let ExprKind::Exists { negated, .. } = &mut operand.kind {
                    *negated = !*negated;
                    operand
                } else {
                    ExprKind::UnaryOp {
                        op: UnaryOperator::Not,
                        expr: Box::new(operand),
                    }
                    .into()
                }
            } else {
                p.accept(expression::prefix)?.into()
            };
            loop {
                left.span = Some(p.span_from(start));
                let Some((binding, op, len)) = operator(*p).filter(|(b, _, _)| *b > floor) else {
                    if p.at("->>") {
                        return Err(p.error(
                            "Unsupported ->> operator. Use CAST(JSON_EXTRACT(col, '$.key') AS VARCHAR)",
                        ));
                    }
                    if p.at("->") {
                        return Err(
                            p.error("Unsupported -> operator. Use json_extract(col, '$.key')")
                        );
                    }
                    if p.at("//") {
                        return Err(p.error(
                            "Unsupported operator '//'. Use a DIV b for integer division",
                        ));
                    }
                    return Ok(left);
                };
                if pivot_key && matches!(op, Operator::In(false)) {
                    return Ok(left);
                }
                p.pos += len;
                left = p.apply_operator(left, binding, op, pivot_key)?.into();
            }
        })
    }

    fn apply_operator(
        &mut self,
        left: Expr,
        binding: Precedence,
        op: Operator,
        pivot_key: bool,
    ) -> Result<ExprKind> {
        let left = Box::new(left);
        Ok(match op {
            Operator::Binary(op)
                if matches!(
                    op,
                    BinaryOperator::Eq
                        | BinaryOperator::NotEq
                        | BinaryOperator::Lt
                        | BinaryOperator::LtEq
                        | BinaryOperator::Gt
                        | BinaryOperator::GtEq
                ) && self
                    .peek()
                    .is_some_and(|t| t.word("ANY") || t.word("SOME") || t.word("ALL"))
                    && self.tokens.get(self.pos + 1).is_some_and(|t| t.text == "(") =>
            {
                let all = self.peek().is_some_and(|t| t.word("ALL"));
                let mut inner = *self;
                inner.pos += 2;
                let is_subquery = starts_with_query(inner);
                self.pos += 1;
                let target = if is_subquery {
                    let query = query::query;
                    let (_, rhs, _) = self.accept(rule! {"(" ~ ^#query ~ ^")"})?;
                    InTarget::Quantified(op, Box::new(rhs))
                } else {
                    let (_, rhs, _) = self.accept(rule! {"(" ~ ^#expr ~ ^")"})?;
                    InTarget::QuantifiedArray(op, Box::new(rhs))
                };
                ExprKind::In {
                    expr: left,
                    target,
                    negated: all,
                }
            }
            Operator::Binary(op) => ExprKind::BinaryOp {
                left,
                op,
                right: Box::new(self.expr_until(binding, pivot_key)?),
            },
            Operator::Cast => ExprKind::Cast {
                kind: CastKind::DoubleColon,
                expr: left,
                data_type: self.accept(expression::ty)?,
            },
            Operator::AtTimeZone => ExprKind::AtTimeZone {
                timestamp: left,
                time_zone: Box::new(self.expr_until(binding, pivot_key)?),
            },
            Operator::Access => {
                let subscript = expression::subscript;
                let index = rule! {"[" ~ ^#subscript}.map(|(_, v)| v);
                let access_chain = self.accept(rule! {#index+})?;
                ExprKind::CompoundFieldAccess {
                    root: left,
                    access_chain,
                }
            }
            Operator::Is => {
                let right = production(|p| p.expr_until(binding, pivot_key).map(Box::new));
                let distinct = rule! {"DISTINCT" ~ ^"FROM" ~ ^#right}.map(|(_, _, e)| Some(e));
                let null = rule! {"NULL"}.map(|_| None);
                let (not, rhs) = self.accept(rule! {"NOT"? ~ ^(#null | #distinct)})?;
                match (not.is_some(), rhs) {
                    (false, None) => ExprKind::IsNull(left),
                    (true, None) => ExprKind::IsNotNull(left),
                    (false, Some(right)) => ExprKind::IsDistinctFrom(left, right),
                    (true, Some(right)) => ExprKind::IsNotDistinctFrom(left, right),
                }
            }
            Operator::Between(negated) => {
                let term = |p: &mut Self| p.expr_until(binding, pivot_key).map(Box::new);
                let (low, _, high) =
                    self.accept(rule! {#production(term) ~ ^"AND" ~ ^#production(term)})?;
                ExprKind::Between {
                    expr: left,
                    low,
                    high,
                    negated,
                }
            }
            Operator::In(negated) => {
                let target = production(|p| {
                    if starts_with_query(*p) {
                        Ok(InTarget::Subquery(Box::new(p.accept(query::query)?)))
                    } else {
                        p.accept(comma1(expr, true)).map(InTarget::List)
                    }
                });
                let (_, target, _) = self.accept(rule! {"(" ~ ^#target ~ ^")"})?;
                ExprKind::In {
                    expr: left,
                    target,
                    negated,
                }
            }
            Operator::Like {
                negated,
                insensitive,
            } => {
                let pattern = Box::new(self.expr_until(binding, pivot_key)?);
                let escape = production(|p| p.expr_until(binding, pivot_key).map(Box::new));
                let escape_char = self.accept(rule! {("ESCAPE" ~ ^#escape)?})?.map(|(_, v)| v);
                if insensitive {
                    ExprKind::ILike {
                        negated,
                        expr: left,
                        pattern,
                        escape_char,
                    }
                } else {
                    ExprKind::Like {
                        negated,
                        expr: left,
                        pattern,
                        escape_char,
                    }
                }
            }
        })
    }
}

fn binary(t: &str) -> Option<(Precedence, BinaryOperator)> {
    Some(match t {
        _ if t.eq_ignore_ascii_case("OR") => (Precedence::Or, BinaryOperator::Or),
        _ if t.eq_ignore_ascii_case("AND") => (Precedence::And, BinaryOperator::And),
        "=" => (Precedence::Equality, BinaryOperator::Eq),
        "<>" | "!=" => (Precedence::Equality, BinaryOperator::NotEq),
        "<" => (Precedence::Comparison, BinaryOperator::Lt),
        "<=" => (Precedence::Comparison, BinaryOperator::LtEq),
        ">" => (Precedence::Comparison, BinaryOperator::Gt),
        ">=" => (Precedence::Comparison, BinaryOperator::GtEq),
        "~" => (Precedence::Other, BinaryOperator::PGRegexMatch),
        "~*" => (Precedence::Other, BinaryOperator::PGRegexIMatch),
        "!~" => (Precedence::Other, BinaryOperator::PGRegexNotMatch),
        "!~*" => (Precedence::Other, BinaryOperator::PGRegexNotIMatch),
        "||" => (Precedence::Other, BinaryOperator::StringConcat),
        "|" => (Precedence::BitOr, BinaryOperator::BitwiseOr),
        "^" | "#" => (Precedence::BitXor, BinaryOperator::BitwiseXor),
        "&" => (Precedence::BitAnd, BinaryOperator::BitwiseAnd),
        "<<" => (Precedence::BitXor, BinaryOperator::PGBitwiseShiftLeft),
        ">>" => (Precedence::BitXor, BinaryOperator::PGBitwiseShiftRight),
        "+" => (Precedence::Sum, BinaryOperator::Plus),
        "-" => (Precedence::Sum, BinaryOperator::Minus),
        "*" => (Precedence::Product, BinaryOperator::Multiply),
        "/" => (Precedence::Product, BinaryOperator::Divide),
        _ if t.eq_ignore_ascii_case("DIV") => (Precedence::Product, BinaryOperator::IntegerDivide),
        "%" => (Precedence::Product, BinaryOperator::Modulo),
        _ => return None,
    })
}

pub(crate) fn starts_with_query(input: Grammar<'_>) -> bool {
    let mut pos = input.pos;
    let mut opens = 0usize;
    while input.tokens.get(pos).is_some_and(|t| t.text == "(") {
        opens += 1;
        pos += 1;
    }
    if !input
        .tokens
        .get(pos)
        .is_some_and(|t| t.word("SELECT") || t.word("WITH") || t.word("VALUES") || t.word("FROM"))
    {
        return false;
    }
    if opens == 0 {
        return true;
    }
    let mut depth = opens;
    let mut remaining_opens = opens;
    while let Some(tok) = input.tokens.get(pos) {
        if tok.text == "(" {
            depth += 1;
        } else if tok.text == ")" {
            depth -= 1;
            if depth < remaining_opens {
                let mut suffix = input;
                suffix.pos = pos + 1;
                let valid_query_suffix = input.tokens.get(pos + 1).is_some_and(|t| {
                    t.text == ")"
                        || t.word("HAVING")
                        || t.word("QUALIFY")
                        || t.word("EXTEND")
                        || t.word("SET")
                        || t.word("DROP")
                        || t.word("RENAME")
                        || t.word("PIVOT")
                        || t.word("UNPIVOT")
                        || query::starts_scope_clause(suffix)
                });
                if !valid_query_suffix {
                    return false;
                }
                remaining_opens = depth;
                if remaining_opens == 0 {
                    return true;
                }
            }
        }
        pos += 1;
    }
    false
}
