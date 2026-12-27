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

use std::collections::BTreeSet;

/// Built-in macros that expand their arguments to text, configuration or file contents
/// at compile time, so a path written inside them never runs.
const INERT_MACROS: &[&str] = &[
    "cfg",
    "compile_error",
    "concat",
    "concat_bytes",
    "env",
    "include_bytes",
    "include_str",
    "option_env",
    "stringify",
];

#[derive(Clone, Copy)]
pub struct Token<'a> {
    pub text: &'a str,
    pub offset: usize,
}

fn raw_string_end(bytes: &[u8], start: usize) -> Option<usize> {
    let prefix = match bytes.get(start..)? {
        [b'r', ..] => 1,
        [b'b' | b'c', b'r', ..] => 2,
        _ => return None,
    };
    let hashes = bytes[start + prefix..]
        .iter()
        .take_while(|&&byte| byte == b'#')
        .count();
    let quote = start + prefix + hashes;
    if bytes.get(quote) != Some(&b'"') {
        return None;
    }
    let suffix = &bytes[quote + 1..];
    let end = suffix.iter().enumerate().find_map(|(index, &byte)| {
        (byte == b'"'
            && suffix.get(index + 1..index + 1 + hashes) == Some(&bytes[start + prefix..quote]))
        .then_some(quote + index + 2 + hashes)
    });
    Some(end.unwrap_or(bytes.len()))
}

fn quoted_end(bytes: &[u8], start: usize, quote: u8) -> usize {
    let mut end = start + 1;
    while let Some(&byte) = bytes.get(end) {
        end += 1;
        match byte {
            b'\\' => end = (end + 1).min(bytes.len()),
            byte if byte == quote => break,
            _ => {}
        }
    }
    end
}

fn comment_end(bytes: &[u8], start: usize) -> usize {
    let mut depth = 1;
    let mut index = start + 2;
    while index < bytes.len() && depth > 0 {
        match &bytes[index..] {
            [b'/', b'*', ..] => {
                depth += 1;
                index += 2;
            }
            [b'*', b'/', ..] => {
                depth -= 1;
                index += 2;
            }
            _ => index += 1,
        }
    }
    index
}

pub fn rust_tokens(source: &str, retain_strings: bool) -> Vec<Token<'_>> {
    let ident = |byte: u8| byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii();
    let bytes = source.as_bytes();
    let mut index = 0;
    let mut tokens = Vec::new();
    while index < bytes.len() {
        let start = index;
        let byte = bytes[index];
        if byte.is_ascii_whitespace() {
            index += 1;
        } else if bytes[index..].starts_with(b"//") {
            index += bytes[index..]
                .iter()
                .position(|&byte| byte == b'\n')
                .unwrap_or(bytes.len() - index);
        } else if bytes[index..].starts_with(b"/*") {
            index = comment_end(bytes, index);
        } else if let Some(end) = raw_string_end(bytes, index) {
            index = end;
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'"' || matches!(&bytes[index..], [b'b' | b'c', b'"', ..]) {
            index = quoted_end(bytes, index + usize::from(byte != b'"'), b'"');
            if retain_strings {
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else if byte == b'\'' || bytes[index..].starts_with(b"b'") {
            let quote = index + usize::from(byte == b'b');
            let first = quote + 1;
            if bytes.get(first) == Some(&b'\\') {
                index = quoted_end(bytes, quote, b'\'');
            } else if let Some(ch) = source[first..].chars().next() {
                let after = first + ch.len_utf8();
                if bytes.get(after) == Some(&b'\'') {
                    index = after + 1;
                }
            }
            if start == index {
                // This is a lifetime or label.
                index += 1;
                tokens.push(Token {
                    text: &source[start..index],
                    offset: start,
                });
            }
        } else {
            index += 1;
            if ident(byte) {
                if bytes[start..].starts_with(b"r#")
                    && bytes.get(start + 2).is_some_and(|&b| ident(b))
                {
                    index += 1;
                }
                while bytes.get(index).is_some_and(|&byte| ident(byte)) {
                    index += 1;
                }
            }
            tokens.push(Token {
                text: source[start..index].trim_start_matches("r#"),
                offset: start,
            });
        }
    }
    tokens
}

pub fn starts_with(tokens: &[Token<'_>], expected: &[&str]) -> bool {
    tokens.len() >= expected.len()
        && tokens
            .iter()
            .zip(expected)
            .all(|(token, expected)| token.text == *expected)
}

pub fn after_pair(tokens: &[Token<'_>], start: usize, open: &str, close: &str) -> usize {
    let mut depth = 0;
    for (index, token) in tokens.iter().enumerate().skip(start) {
        if token.text == open {
            depth += 1;
        } else if token.text == close {
            depth -= 1;
            if depth == 0 {
                return index + 1;
            }
        }
    }
    tokens.len()
}

/// Splits the tokens between a predicate's parentheses at top-level commas.
pub fn cfg_arguments<'t, 'a>(tokens: &'t [Token<'a>]) -> Vec<&'t [Token<'a>]> {
    let mut arguments = Vec::new();
    let mut depth = 0_usize;
    let mut start = 0;
    for (index, token) in tokens.iter().enumerate() {
        match token.text {
            "(" => depth += 1,
            ")" => depth = depth.saturating_sub(1),
            "," if depth == 0 => {
                arguments.push(&tokens[start..index]);
                start = index + 1;
            }
            _ => {}
        }
    }
    arguments.push(&tokens[start..]);
    arguments.retain(|argument| !argument.is_empty());
    arguments
}

/// Returns whether a `cfg` predicate can hold only when compiling tests.
///
/// `all(..)` is test-only when any argument is; `any(..)` only when every argument is.
/// `any(test, feature = "x")` therefore stays production code, because enabling the
/// feature compiles it into a normal build.
pub fn cfg_test_only(predicate: &[Token<'_>]) -> bool {
    match predicate {
        [single] => single.text == "test",
        [operator, open, inner @ .., close] if open.text == "(" && close.text == ")" => {
            let arguments = cfg_arguments(inner);
            match operator.text {
                "all" => arguments.iter().any(|argument| cfg_test_only(argument)),
                "any" => {
                    !arguments.is_empty()
                        && arguments.iter().all(|argument| cfg_test_only(argument))
                }
                _ => false,
            }
        }
        _ => false,
    }
}

/// Matches a `#[cfg(..)]` or `#![cfg(..)]` attribute whose predicate is test-only.
/// Returns the attribute's token length and whether it is an inner attribute.
pub fn test_cfg(tokens: &[Token<'_>]) -> Option<(usize, bool)> {
    let inner = starts_with(tokens, &["#", "!"]);
    let open = 1 + usize::from(inner);
    if !starts_with(tokens, &["#"]) || !starts_with(tokens.get(open..)?, &["[", "cfg", "("]) {
        return None;
    }
    let close = after_pair(tokens, open + 2, "(", ")");
    if tokens.get(close)?.text != "]" {
        return None;
    }
    cfg_test_only(&tokens[open + 3..close - 1]).then_some((close + 1, inner))
}

pub fn is_async_test_attribute(tokens: &[Token<'_>]) -> bool {
    starts_with(tokens, &["#", "[", "tokio", ":", ":", "test"])
}

/// Returns the index after the arguments of the inert macro invocation at `index`,
/// such as `stringify!(..)`, or `None` when no inert macro starts there.
pub fn inert_macro_end(tokens: &[Token<'_>], index: usize) -> Option<usize> {
    if !INERT_MACROS.contains(&text_at(tokens, index)) || text_at(tokens, index + 1) != "!" {
        return None;
    }
    let open = text_at(tokens, index + 2);
    let close = match open {
        "(" => ")",
        "[" => "]",
        "{" => "}",
        _ => return None,
    };
    Some(after_pair(tokens, index + 2, open, close))
}

/// Production tokens of `source`: test-only items are removed. The arguments of an
/// inert macro are kept verbatim, so an attribute or item written inside
/// `stringify!(..)` never removes the code around it.
pub fn production_tokens(source: &str) -> Vec<Token<'_>> {
    let raw = rust_tokens(source, false);
    let mut production = Vec::with_capacity(raw.len());
    let mut blocks = Vec::new();
    let mut index = 0;
    while index < raw.len() {
        if let Some(end) = inert_macro_end(&raw, index) {
            production.extend_from_slice(&raw[index..end]);
            index = end;
            continue;
        }
        let remaining = &raw[index..];
        let cfg = test_cfg(remaining);
        if let Some((_, true)) = cfg {
            let Some((block_start, output_start)) = blocks.pop() else {
                return Vec::new();
            };
            production.truncate(output_start);
            index = after_pair(&raw, block_start, "{", "}");
            continue;
        }
        let attribute_len = if let Some((len, false)) = cfg {
            len
        } else if starts_with(remaining, &["#", "[", "test", "]"]) {
            4
        } else {
            match raw[index].text {
                "{" => blocks.push((index, production.len())),
                "}" => {
                    blocks.pop();
                }
                _ => {}
            }
            production.push(raw[index]);
            index += 1;
            continue;
        };
        index += attribute_len;
        while starts_with(&raw[index..], &["#", "["]) {
            index = after_pair(&raw, index + 1, "[", "]");
        }
        while index < raw.len() {
            match raw[index].text {
                "{" => {
                    index = after_pair(&raw, index, "{", "}");
                    break;
                }
                "(" => index = after_pair(&raw, index, "(", ")"),
                "[" => index = after_pair(&raw, index, "[", "]"),
                ";" => {
                    index += 1;
                    break;
                }
                _ => index += 1,
            }
        }
    }
    production
}

pub fn source_violation(path: &str, source: &str, offset: usize, message: &str) -> String {
    let line = source[..offset]
        .bytes()
        .filter(|&byte| byte == b'\n')
        .count()
        + 1;
    format!("{path}:{line}: {message}")
}

/// Names that the `use` declarations of a file bring into scope: `(local name, import
/// path)` bindings and the paths of glob imports. Every binding applies to the whole
/// file, whatever block or module declares it. Imports resolve within the file only: a
/// name re-exported by another module of the crate is not followed.
#[derive(Default)]
pub struct Imports<'a> {
    names: Vec<(&'a str, Vec<&'a str>)>,
    globs: Vec<Vec<&'a str>>,
}

impl<'a> Imports<'a> {
    /// Collects the bindings of every `use` item in `tokens`. A `use` written inside an
    /// inert macro such as `stringify!` binds nothing.
    pub fn collect(tokens: &[Token<'a>]) -> Self {
        let mut imports = Self::default();
        let mut index = 0;
        while let Some(token) = tokens.get(index) {
            if let Some(end) = inert_macro_end(tokens, index) {
                index = end;
                continue;
            }
            if starts_with(&tokens[index..], &["extern", "crate", "std", "as"])
                && let Some(alias) = tokens.get(index + 4)
            {
                imports.names.push((alias.text, vec!["std"]));
            }
            if token.text == "use"
                && let Some(end) = use_item_end(tokens, index)
            {
                imports.tree(&tokens[index + 1..end], 0, Vec::new());
                index = end + 1;
                continue;
            }
            index += 1;
        }
        imports.names.retain(|(name, _)| *name != "_");
        imports
    }

    /// Collects the paths referenced in a single use tree starting at `tokens[index..]`,
    /// including `_`-aliased entries and glob prefixes.
    pub fn tree_paths(tokens: &[Token<'a>], index: usize) -> Vec<Vec<&'a str>> {
        let mut group = Self::default();
        group.tree(tokens, index, Vec::new());
        group
            .names
            .into_iter()
            .map(|(_, path)| path)
            .chain(group.globs)
            .collect()
    }

    /// Records the bindings of the use tree at `tokens[index..]` under `path` and
    /// returns the index after the tree.
    fn tree(&mut self, tokens: &[Token<'a>], mut index: usize, mut path: Vec<&'a str>) -> usize {
        while let Some(token) = tokens.get(index) {
            match token.text {
                ":" => index += 1,
                "*" => {
                    self.globs.push(path);
                    return index + 1;
                }
                "{" => {
                    index += 1;
                    while let Some(token) = tokens.get(index) {
                        match token.text {
                            "}" => return index + 1,
                            "," => index += 1,
                            _ => {
                                let next = self.tree(tokens, index, path.clone());
                                if next == index {
                                    return tokens.len();
                                }
                                index = next;
                            }
                        }
                    }
                    return index;
                }
                _ if is_word(token) => {
                    // `self` in a group binds the path that leads to the group.
                    if token.text != "self" || path.is_empty() {
                        path.push(token.text);
                    }
                    index += 1;
                    if text_at(tokens, index) == ":" {
                        continue;
                    }
                    let mut name = path.last().copied();
                    if text_at(tokens, index) == "as" {
                        name = tokens.get(index + 1).map(|token| token.text);
                        index += 2;
                    }
                    if let Some(name) = name {
                        self.names.push((name, path));
                    }
                    return index;
                }
                _ => return index,
            }
        }
        index
    }

    /// Full paths that `path` may stand for.
    ///
    /// The first segment resolves through every binding of that name, hop by hop, so
    /// after `use std::thread as a; use a as b;` the path `b::spawn` stands for
    /// `std::thread::spawn`. A leading `self` is dropped before each hop, and a binding
    /// never resolves the first segment of its own import path, as in `use log::log;`. A
    /// first segment that no binding names resolves once through each glob import, and
    /// the joined path resolves on. A chain without a cycle uses each binding at most
    /// once, so the walk stops after one hop more than there are bindings and a cycle
    /// such as `use a as b; use b as a;` ends there without a full path.
    pub fn expand(&self, path: &[&'a str]) -> Vec<Vec<&'a str>> {
        let mut seen = BTreeSet::from([path.to_vec()]);
        // `(path, whether a glob import may still resolve it, binding that produced it)`.
        let mut frontier = vec![(path.to_vec(), true, None)];
        let mut expanded = Vec::new();
        for _ in 0..=self.names.len() + 1 {
            let mut next = Vec::new();
            for (mut path, glob, via) in frontier {
                if path.len() > 1 && path[0] == "self" {
                    path.remove(0);
                }
                let before = next.len();
                for (binding, (name, full)) in self.names.iter().enumerate() {
                    if *name == path[0] && via != Some(binding) {
                        next.push(([full.as_slice(), &path[1..]].concat(), glob, Some(binding)));
                    }
                }
                if next.len() > before {
                    continue;
                }
                if glob {
                    for prefix in &self.globs {
                        next.push(([prefix.as_slice(), &path].concat(), false, None));
                    }
                }
                expanded.push(path);
            }
            next.retain(|(path, ..)| seen.insert(path.clone()));
            if next.is_empty() {
                break;
            }
            frontier = next;
        }
        expanded
    }
}

pub fn is_word(token: &Token<'_>) -> bool {
    token
        .text
        .bytes()
        .next()
        .is_some_and(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || !byte.is_ascii())
}

pub fn text_at<'a>(tokens: &[Token<'a>], index: usize) -> &'a str {
    tokens.get(index).map_or("", |token| token.text)
}

/// Returns the index of the `;` that ends the `use` item at `start`, or `None` when the
/// keyword does not start an import, as in a `use<..>` capture bound.
pub fn use_item_end(tokens: &[Token<'_>], start: usize) -> Option<usize> {
    let next = tokens.get(start + 1)?;
    if !is_word(next) && !matches!(next.text, ":" | "{" | "*") {
        return None;
    }
    let mut depth = 0_usize;
    for (index, token) in tokens.iter().enumerate().skip(start + 1) {
        match token.text {
            "{" => depth += 1,
            "}" => depth = depth.checked_sub(1)?,
            ";" if depth == 0 => return Some(index),
            _ => {}
        }
    }
    None
}

/// Returns the index after the generic argument list whose `<` is at `open`, or `None`
/// when the list does not close before its expression does. The tokenizer splits `->`
/// and `>>` into single characters, so a `>` after `-` is an arrow and `>>` closes two
/// lists.
pub fn after_generics(tokens: &[Token<'_>], open: usize) -> Option<usize> {
    let mut depth = 0_usize;
    let mut index = open;
    while let Some(token) = tokens.get(index) {
        index = match token.text {
            "<" => {
                depth += 1;
                index + 1
            }
            ">" if tokens[index - 1].text != "-" => {
                depth = depth.checked_sub(1)?;
                if depth == 0 {
                    return Some(index + 1);
                }
                index + 1
            }
            "(" => after_pair(tokens, index, "(", ")"),
            "[" => after_pair(tokens, index, "[", "]"),
            "{" => after_pair(tokens, index, "{", "}"),
            ")" | "]" | "}" | ";" => return None,
            _ => index + 1,
        };
    }
    None
}

/// Returns the index of the `(` that calls the path or method ending before `end`,
/// directly or after a turbofish as in `spawn::<F, T>(f)`. A path that continues after
/// its turbofish, as in `Vec::<u8>::new()`, is not a call of the segments before it.
pub fn call_open(tokens: &[Token<'_>], end: usize) -> Option<usize> {
    let open = if starts_with(tokens.get(end..)?, &[":", ":", "<"]) {
        after_generics(tokens, end + 2)?
    } else {
        end
    };
    (text_at(tokens, open) == "(").then_some(open)
}
