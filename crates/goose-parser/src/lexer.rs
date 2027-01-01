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

//! Lexical grammar shared by SQL parsing, statement framing, and parameter substitution.

use nom::IResult;
use nom::Parser;
use nom::branch::alt;
use nom::bytes::complete::tag;
use nom::bytes::complete::take_while;
use nom::bytes::complete::take_while1;
use nom::character::complete::one_of;
use nom::combinator::opt;
use nom::combinator::recognize;
use nom::sequence::pair;
use nom::sequence::preceded;

use crate::ParseError;
use crate::SourceSpan;

/// Keeps a quoted, single-component filename distinct from a catalog identifier.
pub fn quoted_location(name: &str) -> exn::Result<String, ParseError> {
    let name = name.trim();
    if name.is_empty() {
        exn::bail!(ParseError::invalid_sql(
            "Expected a non-empty quoted path or URI"
        ));
    }
    if name == "-" || name.contains('/') || std::path::Path::new(name).is_absolute() {
        Ok(name.to_owned())
    } else {
        Ok(format!("./{name}"))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Word,
    Identifier,
    String,
    EscapedString,
    NationalString,
    Hex,
    Binary,
    Number,
    Parameter,
    Symbol,
    Trivia,
}

#[derive(Clone, Copy, Debug)]
pub struct Token<'a> {
    pub kind: Kind,
    pub text: &'a str,
    pub span: SourceSpan,
}

/// Original source and its significant tokens. Nested queries borrow a range
/// of these tokens, so diagnostics remain relative to the submitted statement.
pub(crate) fn grammar_tokens(sql: &str) -> exn::Result<Vec<Token<'_>>, ParseError> {
    let mut tokens = Vec::new();
    for token in TokenCursor::new(sql) {
        let token = token?;
        if token.kind != Kind::Trivia {
            tokens.push(token);
        }
    }
    Ok(tokens)
}

impl Token<'_> {
    pub(crate) fn word(self, word: &str) -> bool {
        self.kind == Kind::Word && self.text.eq_ignore_ascii_case(word)
    }

    pub(crate) fn is_identifier(self) -> bool {
        matches!(self.kind, Kind::Word | Kind::Identifier)
    }

    // Storage and CALL options accept quoted SQL literals, including E and N forms.
    // Dollar-quoted text belongs to query expressions.
    pub(crate) fn is_option_string(self) -> bool {
        matches!(self.kind, Kind::EscapedString | Kind::NationalString)
            || (self.kind == Kind::String && self.text.starts_with('\''))
    }

    pub fn value(self) -> String {
        if self.kind == Kind::NationalString {
            return self.text[2..self.text.len() - 1].replace("''", "'");
        }
        if self.kind == Kind::EscapedString {
            let mut value = String::new();
            escape_literal(self.text, |_, c| value.push(c)).expect("validated escape literal");
            return value;
        }
        if self.kind == Kind::Identifier || self.kind == Kind::String {
            if self.text.starts_with('$') {
                let width = self.text[1..].find('$').expect("lexed dollar delimiter") + 2;
                return self.text[width..self.text.len() - width].to_owned();
            }
            let quote = &self.text[..1];
            return self.text[1..self.text.len() - 1].replace(&quote.repeat(2), quote);
        }
        if self.kind == Kind::Number {
            return strip_underscores(self.text);
        }
        self.text.to_owned()
    }
}

pub(crate) fn strip_underscores(text: &str) -> String {
    if text.contains('_') {
        text.replace('_', "")
    } else {
        text.to_owned()
    }
}

impl std::fmt::Display for Token<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.text)
    }
}

fn word_start(c: char) -> bool {
    c.is_alphabetic() || c == '_'
}
fn word_continue(c: char) -> bool {
    c.is_alphanumeric() || matches!(c, '_' | '$')
}

fn scan_radix_digits(input: &str, is_digit: impl Fn(u8) -> bool) -> usize {
    let bytes = input.as_bytes();
    if !bytes.first().copied().is_some_and(&is_digit) {
        return 0;
    }
    let mut i = 1;
    while i < bytes.len() {
        if is_digit(bytes[i]) {
            i += 1;
        } else if bytes[i] == b'_' && bytes.get(i + 1).copied().is_some_and(&is_digit) {
            i += 2;
        } else {
            break;
        }
    }
    i
}

fn decimal_digits(input: &str) -> IResult<&str, &str> {
    let len = scan_radix_digits(input, |b| b.is_ascii_digit());
    if len == 0 {
        Err(nom::Err::Error(nom::error::Error::new(
            input,
            nom::error::ErrorKind::Digit,
        )))
    } else {
        Ok((&input[len..], &input[..len]))
    }
}

fn number(input: &str) -> IResult<&str, &str> {
    recognize(pair(
        alt((
            recognize(pair(
                decimal_digits,
                opt(pair(tag("."), opt(decimal_digits))),
            )),
            recognize(preceded(tag("."), decimal_digits)),
        )),
        opt((one_of("eE"), opt(one_of("+-")), decimal_digits)),
    ))
    .parse(input)
}

fn ordinary(input: &str) -> IResult<&str, Kind> {
    alt((
        take_while1(char::is_whitespace).map(|_: &str| Kind::Trivia),
        recognize(pair(take_while1(word_start), take_while(word_continue))).map(|_| Kind::Word),
        number.map(|_| Kind::Number),
        alt((
            tag("!~*"),
            tag("~*"),
            tag("->>"),
            tag("#>>"),
            tag("<=>"),
            tag("::"),
            tag(":="),
            tag("=>"),
            tag("<="),
            tag(">="),
            tag("<>"),
            tag("!="),
            tag("||"),
            tag("<<"),
            tag(">>"),
            tag("->"),
            tag("#>"),
            tag("!~"),
            tag("//"),
        ))
        .map(|_| Kind::Symbol),
        nom::character::complete::anychar.map(|_| Kind::Symbol),
    ))
    .parse(input)
}

enum EscapeScan {
    Valid(usize),
    Invalid(usize),
    Unterminated,
}

/// Scans an E-prefixed string literal once, decoding escape sequences and locating its
/// closing quote even when an escape sequence inside the literal is invalid.
fn scan_escape_literal(input: &str, mut emit: impl FnMut(usize, char)) -> EscapeScan {
    let Some(body) = input.get(2..) else {
        return EscapeScan::Unterminated;
    };
    let mut chars = body.char_indices().peekable();
    let mut valid = true;
    while let Some((pos, c)) = chars.next() {
        if c == '\'' {
            if chars.next_if(|&(_, c)| c == '\'').is_some() {
                emit(pos, '\'');
                continue;
            }
            let len = 2 + pos + 1;
            return if valid {
                EscapeScan::Valid(len)
            } else {
                EscapeScan::Invalid(len)
            };
        }
        if c != '\\' {
            emit(pos, c);
            continue;
        }
        let Some((_, esc)) = chars.next() else {
            return EscapeScan::Unterminated;
        };
        let decoded = match esc {
            'n' => Some('\n'),
            'r' => Some('\r'),
            't' => Some('\t'),
            'b' => Some('\x08'),
            'f' => Some('\x0c'),
            'u' | 'U' => {
                let mut n = 0u32;
                let mut ok = true;
                for _ in 0..if esc == 'u' { 4 } else { 8 } {
                    let Some((_, digit)) = chars.next_if(|&(_, c)| c.is_ascii_hexdigit()) else {
                        ok = false;
                        break;
                    };
                    if let Some(d) = digit.to_digit(16)
                        && let Some(next) = n.checked_mul(16).and_then(|v| v.checked_add(d))
                    {
                        n = next;
                    } else {
                        ok = false;
                    }
                }
                ok.then(|| char::from_u32(n)).flatten()
            }
            'x' | '0'..='7' => {
                let (radix, limit, mut n) = if esc == 'x' {
                    (16, 2, None)
                } else {
                    (8, 2, esc.to_digit(8))
                };
                for _ in 0..limit {
                    let Some((_, digit)) = chars.next_if(|&(_, c)| c.is_digit(radix)) else {
                        break;
                    };
                    n = Some(
                        n.unwrap_or(0) * radix + digit.to_digit(radix).expect("checked digit"),
                    );
                }
                // Three octal digits reach 0o777, beyond one byte.
                u8::try_from(n.unwrap_or(u32::from('x')))
                    .ok()
                    .filter(u8::is_ascii)
                    .map(char::from)
            }
            other => Some(other),
        };
        match decoded {
            Some('\0') | None => valid = false,
            Some(ch) => emit(pos, ch),
        }
    }
    EscapeScan::Unterminated
}

/// Returns the byte length of an E-prefixed string and emits decoded scalars
/// with their byte offsets relative to the start of the literal's contents.
/// Scanning and materialization share the same escape rules.
pub(crate) fn escape_literal(input: &str, emit: impl FnMut(usize, char)) -> Option<usize> {
    match scan_escape_literal(input, emit) {
        EscapeScan::Valid(len) => Some(len),
        EscapeScan::Invalid(_) | EscapeScan::Unterminated => None,
    }
}

fn quoted(input: &str, quote: char) -> Option<usize> {
    let mut i = quote.len_utf8();
    loop {
        i += input.get(i..)?.find(quote)? + quote.len_utf8();
        if !input[i..].starts_with(quote) {
            return Some(i);
        }
        i += quote.len_utf8();
    }
}

fn block_comment(input: &str) -> Option<usize> {
    let mut depth = 1;
    let mut pos = 2;
    let bytes = input.as_bytes();
    while pos + 1 < bytes.len() {
        match &bytes[pos..pos + 2] {
            b"/*" => {
                depth += 1;
                pos += 2;
            }
            b"*/" => {
                depth -= 1;
                pos += 2;
                if depth == 0 {
                    return Some(pos);
                }
            }
            _ => pos += 1,
        }
    }
    None
}

/// Raw lexical step produced by [`TokenCursor`] without allocating, used directly
/// by both strict lexing and lenient statement framing / comment stripping.
#[derive(Clone, Copy, Debug)]
pub(crate) enum RawToken<'a> {
    Whitespace(SourceSpan),
    LineComment {
        span: SourceSpan,
        terminated: bool,
    },
    BlockComment(SourceSpan),
    UnterminatedBlockComment(SourceSpan),
    UnterminatedQuoted {
        span: SourceSpan,
        message: &'static str,
    },
    InvalidEscape {
        start: usize,
    },
    InvalidHex {
        start: usize,
    },
    GluedNumber {
        span: SourceSpan,
    },
    InvalidToken {
        span: SourceSpan,
    },
    Token(Token<'a>),
}

/// Zero-allocation lexical cursor over SQL source text.
#[derive(Clone, Copy, Debug)]
pub struct TokenCursor<'a> {
    sql: &'a str,
    pos: usize,
}

impl<'a> TokenCursor<'a> {
    pub const fn new(sql: &'a str) -> Self {
        Self { sql, pos: 0 }
    }

    pub const fn position(&self) -> usize {
        self.pos
    }

    pub fn remaining(&self) -> &'a str {
        &self.sql[self.pos..]
    }

    pub(crate) fn next_raw(&mut self) -> Option<RawToken<'a>> {
        if self.pos >= self.sql.len() {
            return None;
        }
        let start = self.pos;
        let input = &self.sql[start..];

        if input.starts_with("--") {
            let newline = input.find(['\r', '\n']);
            let len = newline.unwrap_or(input.len());
            let end = start + len;
            self.pos = end;
            return Some(RawToken::LineComment {
                span: SourceSpan { start, end },
                terminated: newline.is_some(),
            });
        }
        if input.starts_with("/*") {
            return Some(match block_comment(input) {
                Some(len) => {
                    let end = start + len;
                    self.pos = end;
                    RawToken::BlockComment(SourceSpan { start, end })
                }
                None => {
                    self.pos = self.sql.len();
                    RawToken::UnterminatedBlockComment(SourceSpan {
                        start,
                        end: self.sql.len(),
                    })
                }
            });
        }
        if input.starts_with("0x") || input.starts_with("0X") {
            let digits = scan_radix_digits(&input[2..], |b| b.is_ascii_hexdigit());
            let end = start + 2 + digits;
            if digits == 0 {
                if self.sql[end..].starts_with(word_continue) {
                    return Some(self.finish_numeric(start, end, Kind::Hex));
                }
                self.pos = end;
                return Some(RawToken::InvalidHex { start });
            }
            return Some(self.finish_numeric(start, end, Kind::Hex));
        }
        if input.starts_with("0b") || input.starts_with("0B") {
            let digits = scan_radix_digits(&input[2..], |b| matches!(b, b'0' | b'1'));
            let end = start + 2 + digits;
            if digits == 0 {
                let glued = self.sql[end..]
                    .find(|c| !word_continue(c))
                    .unwrap_or(self.sql.len() - end);
                let span = SourceSpan {
                    start,
                    end: end + glued,
                };
                self.pos = span.end;
                return Some(RawToken::GluedNumber { span });
            }
            return Some(self.finish_numeric(start, end, Kind::Binary));
        }
        if input.starts_with("N'") || input.starts_with("n'") {
            return Some(match quoted(&input[1..], '\'') {
                Some(n) => {
                    let end = start + 1 + n;
                    self.pos = end;
                    RawToken::Token(Token {
                        kind: Kind::NationalString,
                        text: &self.sql[start..end],
                        span: SourceSpan { start, end },
                    })
                }
                None => {
                    self.pos = self.sql.len();
                    RawToken::UnterminatedQuoted {
                        span: SourceSpan {
                            start,
                            end: self.sql.len(),
                        },
                        message: "Unterminated national string",
                    }
                }
            });
        }
        if input.starts_with("E'") || input.starts_with("e'") {
            return Some(match scan_escape_literal(input, |_, _| {}) {
                EscapeScan::Valid(len) => {
                    let end = start + len;
                    self.pos = end;
                    RawToken::Token(Token {
                        kind: Kind::EscapedString,
                        text: &self.sql[start..end],
                        span: SourceSpan { start, end },
                    })
                }
                EscapeScan::Invalid(len) => {
                    self.pos = start + len;
                    RawToken::InvalidEscape { start }
                }
                EscapeScan::Unterminated => {
                    self.pos = self.sql.len();
                    RawToken::UnterminatedQuoted {
                        span: SourceSpan {
                            start,
                            end: self.sql.len(),
                        },
                        message: "Invalid or unterminated escape string",
                    }
                }
            });
        }
        if let Some(quote) = input
            .chars()
            .next()
            .filter(|q| matches!(q, '\'' | '"' | '`'))
        {
            return Some(match quoted(input, quote) {
                Some(len) => {
                    let end = start + len;
                    self.pos = end;
                    RawToken::Token(Token {
                        kind: if quote == '\'' {
                            Kind::String
                        } else {
                            Kind::Identifier
                        },
                        text: &self.sql[start..end],
                        span: SourceSpan { start, end },
                    })
                }
                None => {
                    self.pos = self.sql.len();
                    RawToken::UnterminatedQuoted {
                        span: SourceSpan {
                            start,
                            end: self.sql.len(),
                        },
                        message: "Unterminated quoted token",
                    }
                }
            });
        }
        if let Some(rest) = input.strip_prefix('$') {
            let name = rest
                .char_indices()
                .find(|(_, c)| !c.is_alphanumeric() && *c != '_')
                .map_or(rest.len(), |(i, _)| i);
            if rest[name..].starts_with('$')
                && (name == 0 || rest.chars().next().is_some_and(word_start))
            {
                let delimiter = &input[..name + 2];
                let content = &input[delimiter.len()..];
                return Some(match content.find(delimiter) {
                    Some(offset) => {
                        let end = start + delimiter.len() * 2 + offset;
                        self.pos = end;
                        RawToken::Token(Token {
                            kind: Kind::String,
                            text: &self.sql[start..end],
                            span: SourceSpan { start, end },
                        })
                    }
                    None => {
                        self.pos = self.sql.len();
                        RawToken::UnterminatedQuoted {
                            span: SourceSpan {
                                start,
                                end: self.sql.len(),
                            },
                            message: "Unterminated dollar-quoted string",
                        }
                    }
                });
            }
            let end = start + name + 1;
            self.pos = end;
            return Some(RawToken::Token(Token {
                kind: if name == 0 {
                    Kind::Symbol
                } else {
                    Kind::Parameter
                },
                text: &self.sql[start..end],
                span: SourceSpan { start, end },
            }));
        }

        let Ok((remaining, kind)) = ordinary(input) else {
            self.pos = self.sql.len();
            return Some(RawToken::InvalidToken {
                span: SourceSpan {
                    start,
                    end: self.sql.len(),
                },
            });
        };
        let end = start + (input.len() - remaining.len());
        if kind == Kind::Trivia {
            self.pos = end;
            return Some(RawToken::Whitespace(SourceSpan { start, end }));
        }
        if kind == Kind::Number {
            return Some(self.finish_numeric(start, end, Kind::Number));
        }
        self.pos = end;
        Some(RawToken::Token(Token {
            kind,
            text: &self.sql[start..end],
            span: SourceSpan { start, end },
        }))
    }

    fn finish_numeric(&mut self, start: usize, end: usize, kind: Kind) -> RawToken<'a> {
        // Reject trailing underscores, consecutive underscores, or glued suffixes
        // like `100_`, `1__000`, `1._0`, `0b102`, or `2day`.
        if self.sql[end..].starts_with(word_continue) {
            let glued = self.sql[end..]
                .find(|c| !word_continue(c))
                .unwrap_or(self.sql.len() - end);
            let span = SourceSpan {
                start,
                end: end + glued,
            };
            self.pos = span.end;
            return RawToken::GluedNumber { span };
        }
        self.pos = end;
        RawToken::Token(Token {
            kind,
            text: &self.sql[start..end],
            span: SourceSpan { start, end },
        })
    }
}

impl<'a> Iterator for TokenCursor<'a> {
    type Item = exn::Result<Token<'a>, ParseError>;

    fn next(&mut self) -> Option<Self::Item> {
        let raw = self.next_raw()?;
        let sql = self.sql;
        let fail = |msg: &str, span: SourceSpan| ParseError::invalid_sql(msg).at(sql, span).into();
        let tail_span = |start| SourceSpan {
            start,
            end: sql.len(),
        };
        Some(match raw {
            RawToken::Whitespace(span)
            | RawToken::LineComment { span, .. }
            | RawToken::BlockComment(span) => Ok(Token {
                kind: Kind::Trivia,
                text: &sql[span.start..span.end],
                span,
            }),
            RawToken::Token(tok) => Ok(tok),
            RawToken::UnterminatedBlockComment(span) => {
                Err(fail("Unterminated block comment", span))
            }
            RawToken::UnterminatedQuoted { span, message } => Err(fail(message, span)),
            RawToken::InvalidEscape { start } => {
                self.pos = sql.len();
                Err(fail(
                    "Invalid or unterminated escape string",
                    tail_span(start),
                ))
            }
            RawToken::InvalidHex { start } => {
                self.pos = sql.len();
                Err(fail("Expected hexadecimal digits", tail_span(start)))
            }
            RawToken::GluedNumber { span } => {
                self.pos = sql.len();
                Err(fail("Invalid numeric literal", span))
            }
            RawToken::InvalidToken { span } => Err(fail("Invalid SQL token", span)),
        })
    }
}

pub fn lex(sql: &str) -> exn::Result<Vec<Token<'_>>, ParseError> {
    TokenCursor::new(sql).collect()
}
