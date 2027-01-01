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

use nom::Err;
use nom::Input;
use nom::Needed;
use nom::Parser;
use nom::error::ContextError;
use nom::error::ErrorKind;
use nom::error::ParseError as NomParseError;

use crate::ParseError;
use crate::SourceSpan;
use crate::diagnostic;
use crate::keywords;
use crate::lexer::Kind;
use crate::lexer::Token;
use crate::parser::ParseResult;
use crate::parser::Result;

/// A copy is a checkpoint on the same borrowed token stream. Each production
/// returns its remaining input, including when parsing a subrange of a script.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Grammar<'a> {
    pub(crate) tokens: &'a [Token<'a>],
    pub(crate) pos: usize,
    pub(crate) depth: usize,
    end: usize,
    diagnostics: bool,
}

pub(crate) type Parsed<'a, T> = nom::IResult<Grammar<'a>, T, SyntaxError>;

impl<'a> Input for Grammar<'a> {
    type Item = Token<'a>;
    type Iter = std::iter::Copied<std::slice::Iter<'a, Token<'a>>>;
    type IterIndices = std::iter::Enumerate<Self::Iter>;

    fn input_len(&self) -> usize {
        self.tokens.len() - self.pos
    }
    fn take(&self, count: usize) -> Self {
        let end = self
            .tokens
            .get(self.pos + count)
            .map_or(self.end, |t| t.span.start);
        Self {
            tokens: &self.tokens[..self.pos + count],
            end,
            ..*self
        }
    }
    fn take_from(&self, count: usize) -> Self {
        Self {
            pos: self.pos + count,
            ..*self
        }
    }
    fn take_split(&self, count: usize) -> (Self, Self) {
        (self.take_from(count), self.take(count))
    }
    fn position<P: Fn(Self::Item) -> bool>(&self, predicate: P) -> Option<usize> {
        self.iter_elements().position(predicate)
    }
    fn iter_elements(&self) -> Self::Iter {
        self.tokens[self.pos..].iter().copied()
    }
    fn iter_indices(&self) -> Self::IterIndices {
        self.iter_elements().enumerate()
    }
    fn slice_index(&self, count: usize) -> std::result::Result<usize, Needed> {
        if count <= self.input_len() {
            Ok(count)
        } else {
            Err(Needed::new(count - self.input_len()))
        }
    }
}

#[derive(Debug, Default)]
struct Diagnostic {
    expected: Vec<&'static str>,
    message: Option<&'static str>,
    context: Vec<&'static str>,
}

#[derive(Debug)]
pub(crate) struct SyntaxError {
    span: SourceSpan,
    detail: Option<Box<Diagnostic>>,
    /// A resource limit, not a mismatch: no alternative production may recover from it.
    fatal: bool,
}

impl SyntaxError {
    pub(crate) fn at_span(span: SourceSpan, message: &'static str) -> Self {
        Self {
            span,
            detail: Some(Box::new(Diagnostic {
                message: Some(message),
                ..Default::default()
            })),
            fatal: false,
        }
    }
    fn new(i: Grammar<'_>) -> Self {
        let span = i.peek().map_or(
            SourceSpan {
                start: i.end,
                end: i.end,
            },
            |t| t.span,
        );
        Self {
            span,
            detail: i.diagnostics.then(Box::default),
            fatal: false,
        }
    }
    pub(crate) fn fatal(i: Grammar<'_>, message: &'static str) -> Self {
        Self {
            fatal: true,
            ..Self::message(i, message)
        }
    }
    pub(crate) fn message(i: Grammar<'_>, message: &'static str) -> Self {
        let mut e = Self::new(i);
        if let Some(detail) = e.detail.as_mut() {
            detail.message = Some(message);
        }
        e
    }
    pub(crate) fn at_start(&self, i: Grammar<'_>) -> bool {
        self.span.start == i.peek().map_or(i.end, |token| token.span.start)
    }
    fn into_error(self, sql: &str) -> ParseError {
        let detail = self.detail.unwrap_or_default();
        let mut message = match detail.message {
            Some(msg) => msg.to_owned(),
            None if detail.expected.is_empty() => "Unexpected token".into(),
            None => format!("Expected {}", detail.expected.join(" or ")),
        };
        // Recursive productions repeat their context once per nesting level.
        let mut context = Vec::new();
        for ctx in detail.context {
            if !context.contains(&ctx) {
                context.push(ctx);
            }
        }
        if !context.is_empty() {
            message.push_str(&format!(" while parsing {}", context.join(" in ")));
        }
        let mut error =
            ParseError::invalid_sql(format!("SQL parse error: {message}")).at(sql, self.span);
        let allow_typo_suggestion = detail
            .message
            .is_none_or(|msg| msg.starts_with("Expected "));
        if allow_typo_suggestion
            && let Some(offending) = sql.get(self.span.start..self.span.end)
            && offending.len() >= 2
            && offending
                .bytes()
                .all(|b| b.is_ascii_alphabetic() || b == b'_')
        {
            let expected_words = detail.expected.iter().copied().filter(|cand| {
                cand.len() >= 2 && cand.bytes().all(|b| b.is_ascii_alphabetic() || b == b'_')
            });
            let suggestion = diagnostic::suggest_similar(offending, expected_words).or_else(|| {
                diagnostic::suggest_similar(offending, keywords::suggestable_keywords())
            });
            if let Some(keyword) = suggestion {
                error
                    .message
                    .push_str(&format!("; did you mean '{keyword}'?"));
            }
        }
        error
    }
}

impl NomParseError<Grammar<'_>> for SyntaxError {
    fn from_error_kind(i: Grammar<'_>, _: ErrorKind) -> Self {
        Self::new(i)
    }
    fn append(_: Grammar<'_>, _: ErrorKind, other: Self) -> Self {
        other
    }
    fn or(mut self, other: Self) -> Self {
        if self.fatal != other.fatal {
            return if self.fatal { self } else { other };
        }
        match self.span.start.cmp(&other.span.start) {
            std::cmp::Ordering::Less => other,
            std::cmp::Ordering::Greater => self,
            std::cmp::Ordering::Equal => {
                if let (Some(here), Some(next)) = (&mut self.detail, other.detail) {
                    for token in next.expected {
                        if !here.expected.contains(&token) {
                            here.expected.push(token);
                        }
                    }
                    here.message = here.message.or(next.message);
                }
                self
            }
        }
    }
}

impl ContextError<Grammar<'_>> for SyntaxError {
    fn add_context(_: Grammar<'_>, ctx: &'static str, mut error: Self) -> Self {
        if let Some(detail) = error.detail.as_mut() {
            detail.context.push(ctx);
        }
        error
    }
}

pub(crate) fn match_text<'a>(word: &'static str) -> impl Fn(Grammar<'a>) -> Parsed<'a, Token<'a>> {
    move |i| match i.peek() {
        Some(t) if i.at(word) => Ok((i.take_from(1), t)),
        _ => {
            let mut error = SyntaxError::new(i);
            if let Some(detail) = error.detail.as_mut() {
                detail.expected.push(word);
            }
            Err(Err::Error(error))
        }
    }
}

/// A lexical terminal. Failing to recognize it leaves the input untouched.
pub(crate) fn token_if<'a>(
    test: impl Fn(Token<'a>) -> bool,
    expected: &'static str,
) -> impl Fn(Grammar<'a>) -> Parsed<'a, Token<'a>> {
    token_map(move |t| test(t).then_some(t), expected)
}

/// Map a single lexical token, leaving the input untouched when it does not match.
pub(crate) fn token_map<'a, T>(
    convert: impl Fn(Token<'a>) -> Option<T>,
    expected: &'static str,
) -> impl Fn(Grammar<'a>) -> Parsed<'a, T> {
    move |i| match i.peek().and_then(&convert) {
        Some(value) => Ok((i.take_from(1), value)),
        None => Err(Err::Error(i.error(expected))),
    }
}

pub(crate) fn spanned<'a, T>(
    mut parser: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, (T, SourceSpan)> {
    move |i| {
        let (rest, value) = parser.parse(i)?;
        let start = i.peek().map_or(i.end, |t| t.span.start);
        let end = if rest.pos == i.pos {
            start
        } else {
            rest.tokens[rest.pos - 1].span.end
        };
        Ok((rest, (value, SourceSpan { start, end })))
    }
}

/// A comma commits the next item. Some SQL lists allow a final comma before the closing delimiter.
pub(crate) fn comma1<'a, T>(
    item: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
    trailing: bool,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, Vec<T>> {
    comma_list(item, move |i| trailing && (i.at(")") || i.at("]")))
}

pub(crate) fn clause_list<'a, T>(
    item: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, Vec<T>> {
    comma_list(item, |i| {
        i.peek().is_none_or(|t| match t.kind {
            Kind::Word => keywords::has_flag(t.text, keywords::CLAUSE_LIST_END),
            _ => matches!(t.text, ")" | ";"),
        })
    })
}

fn comma_list<'a, T>(
    mut item: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
    end: impl Fn(Grammar<'a>) -> bool,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, Vec<T>> {
    move |i| {
        let (mut rest, first) = item.parse(i)?;
        let mut values = vec![first];
        while let Ok((next, _)) = match_text(",")(rest) {
            rest = next;
            if end(rest) {
                break;
            }
            let (next, value) = item.parse(rest).map_err(|e| match e {
                Err::Error(err) => Err::Failure(err),
                other => other,
            })?;
            values.push(value);
            rest = next;
        }
        Ok((rest, values))
    }
}

pub(crate) fn enclosed_list<'a, T>(
    open: &'static str,
    close: &'static str,
    item: impl Parser<Grammar<'a>, Output = T, Error = SyntaxError>,
    trailing: bool,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, Vec<T>> {
    let mut items = comma1(item, trailing);
    move |i| {
        let (rest, _) = match_text(open)(i)?;
        if let Ok((rest, _)) = match_text(close)(rest) {
            return Ok((rest, Vec::new()));
        }
        let (rest, values) = nom::combinator::cut(&mut items).parse(rest)?;
        let (rest, _) = nom::combinator::cut(match_text(close)).parse(rest)?;
        Ok((rest, values))
    }
}

/// Adapt a cursor-based production as a backtrackable alternative. Cuts within it select
/// its local error. The enclosing rule owns commitment when this adapter returns.
pub(crate) fn production<'a, T>(
    mut parse: impl FnMut(&mut Grammar<'a>) -> Result<T>,
) -> impl FnMut(Grammar<'a>) -> Parsed<'a, T> {
    move |mut i| {
        let value = parse(&mut i).map_err(|e| {
            if e.fatal {
                Err::Failure(e)
            } else {
                Err::Error(e)
            }
        })?;
        Ok((i, value))
    }
}

impl<'a> Grammar<'a> {
    pub(crate) fn accept<T>(
        &mut self,
        mut parser: impl Parser<Self, Output = T, Error = SyntaxError>,
    ) -> Result<T> {
        match parser.parse(*self) {
            Ok((rest, value)) => {
                *self = rest;
                Ok(value)
            }
            Err(Err::Error(e) | Err::Failure(e)) => Err(e),
            Err(Err::Incomplete(_)) => unreachable!("complete SQL input"),
        }
    }
}

/// Successful alternatives discard their failed siblings. First parse without allocating
/// their diagnostics. Only a rejected statement replays the same grammar to render the error.
fn diagnose<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    mut parse: impl FnMut(Grammar<'a>) -> Result<T>,
) -> ParseResult<T> {
    let input = Grammar {
        tokens,
        pos: 0,
        depth: 0,
        end: sql.len(),
        diagnostics: false,
    };
    parse(input)
        .or_else(|_| {
            parse(Grammar {
                diagnostics: true,
                ..input
            })
        })
        .map_err(|e| e.into_error(sql).into())
}

pub(crate) fn complete_spanned<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    parser: fn(Grammar<'a>) -> Parsed<'a, T>,
) -> ParseResult<(T, SourceSpan)> {
    diagnose(sql, tokens, |mut i| {
        let value = i.accept(spanned(parser))?;
        i.finish()?;
        Ok(value)
    })
}

pub(crate) fn complete<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    parser: fn(Grammar<'a>) -> Parsed<'a, T>,
) -> ParseResult<T> {
    diagnose(sql, tokens, |mut i| {
        let value = i.accept(parser)?;
        i.finish()?;
        Ok(value)
    })
}

pub(crate) fn optional_complete<'a, T>(
    sql: &str,
    tokens: &'a [Token<'a>],
    parser: fn(Grammar<'a>) -> Parsed<'a, T>,
) -> ParseResult<Option<T>> {
    diagnose(sql, tokens, |mut i| {
        let value = i.accept(nom::combinator::opt(parser))?;
        if value.is_some() {
            i.finish()?;
        }
        Ok(value)
    })
}
impl Grammar<'_> {
    fn finish(&mut self) -> Result<()> {
        while self.eat(";") {}
        if self.peek().is_some() {
            return Err(self.error("Expected end of statement"));
        }
        Ok(())
    }
}
