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

use crate::ParseError;
use crate::SourceSpan;
use crate::ast::CatalogCommand;
use crate::ast::DataType;
use crate::ast::Expr;
use crate::ast::Ident;
use crate::ast::ObjectName;
use crate::ast::Statement;
use crate::lexer::Kind;
use crate::lexer::Token;

mod alter;
mod catalog;
mod exploratory;
mod expression;
mod input;
mod pratt;
mod query;
mod relation;
mod statement;
mod storage;

use input::Grammar;
use input::Parsed;
use input::SyntaxError;
use input::complete;
use input::match_text;
use input::production;
use input::token_if;

type ParseResult<T> = exn::Result<T, ParseError>;
type Result<T> = std::result::Result<T, SyntaxError>;

// Bound recursive syntax (subqueries, parentheses and prefix operators). Flat
// lists and left-associative operators are consumed in loops.
const MAX_NESTING: usize = 128;

pub fn parse_spanned(sql: &str) -> ParseResult<(Statement, SourceSpan)> {
    let tokens = crate::lexer::grammar_tokens(sql)?;
    input::complete_spanned(sql, &tokens, statement::statement)
}

pub fn parse(sql: &str) -> ParseResult<Statement> {
    parse_spanned(sql).map(|(stmt, _)| stmt)
}

pub fn parse_data_type(sql: &str) -> ParseResult<DataType> {
    let tokens = crate::lexer::grammar_tokens(sql)?;
    complete(sql, &tokens, expression::ty)
}

pub fn catalog_command(sql: &str) -> ParseResult<Option<CatalogCommand>> {
    let tokens = crate::lexer::grammar_tokens(sql)?;
    input::optional_complete(sql, &tokens, catalog::command)
}

impl<'a> Grammar<'a> {
    fn span_from(&self, start: usize) -> SourceSpan {
        SourceSpan {
            start: self.tokens[start].span.start,
            end: self.tokens[self.pos - 1].span.end,
        }
    }
    fn peek(&self) -> Option<Token<'a>> {
        self.tokens.get(self.pos).copied()
    }
    fn at(&self, text: &str) -> bool {
        self.peek().is_some_and(|t| {
            if t.kind == Kind::Word {
                t.word(text)
            } else {
                t.text == text
            }
        })
    }
    fn eat(&mut self, text: &str) -> bool {
        if self.at(text) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn error(&self, message: &'static str) -> SyntaxError {
        SyntaxError::message(*self, message)
    }
    #[stacksafe::stacksafe]
    fn nested<T>(&mut self, parse: impl FnOnce(&mut Self) -> Result<T>) -> Result<T> {
        if self.depth >= MAX_NESTING {
            return Err(SyntaxError::fatal(*self, "SQL nesting limit exceeded"));
        }
        self.depth += 1;
        let result = parse(self);
        self.depth -= 1;
        result
    }
}

#[derive(Clone, Copy)]
enum NameRole {
    Expression,
    ImplicitAlias,
}

fn name_token<'a>(role: NameRole) -> impl Fn(Grammar<'a>) -> Parsed<'a, Token<'a>> {
    let flag = match role {
        NameRole::Expression => crate::keywords::EXPR_RESERVED,
        NameRole::ImplicitAlias => crate::keywords::ALIAS_RESERVED,
    };
    token_if(
        move |t| match t.kind {
            Kind::Word => !crate::keywords::has_flag(t.text, flag),
            Kind::Identifier => true,
            _ => false,
        },
        "Expected identifier",
    )
}

fn word(i: Grammar<'_>) -> Parsed<'_, Token<'_>> {
    token_if(|t| t.kind == Kind::Word, "Expected an unquoted name")(i)
}
fn query_start(i: Grammar<'_>) -> Parsed<'_, Token<'_>> {
    rule! { "SELECT" | "WITH" | "VALUES" | "FROM" }.parse(i)
}

fn expr(i: Grammar<'_>) -> Parsed<'_, Expr> {
    production(Grammar::expr)(i)
}
fn ident(i: Grammar<'_>) -> Parsed<'_, Ident> {
    token_if(Token::is_identifier, "Expected identifier")
        .map(|t| Ident {
            value: t.value(),
            quote_style: (t.kind == Kind::Identifier).then(|| t.text.chars().next().unwrap()),
            span: Some(t.span),
        })
        .parse(i)
}
fn name(i: Grammar<'_>) -> Parsed<'_, ObjectName> {
    let more = rule! {"." ~ #ident}.map(|(_, id)| id);
    rule! {#ident ~ #more*}
        .map(|(first, tail)| ObjectName(std::iter::once(first).chain(tail).collect()))
        .parse(i)
}
