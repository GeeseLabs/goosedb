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

//! SQL wildcards and literal searches over UTF-8 views and storage slabs.

use std::borrow::Cow;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Utf8FlatView;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;

use crate::error::FunctionError;
use crate::string::find_literal;
use crate::string::find_literal_bytes;
use crate::string::match_text;
use crate::string::valid_rows;

#[derive(Clone, Copy)]
pub(crate) enum LiteralPattern<'a> {
    Exact(&'a str),
    Prefix(&'a str),
    Suffix(&'a str),
    Contains(&'a str),
}

impl<'a> LiteralPattern<'a> {
    fn parse(pattern: &'a str) -> Option<Self> {
        let value = pattern.trim_matches('%');
        if value.contains(['%', '_']) {
            return None;
        }
        Some(match (pattern.starts_with('%'), pattern.ends_with('%')) {
            (true, true) => Self::Contains(value),
            (false, true) => Self::Prefix(value),
            (true, false) => Self::Suffix(value),
            (false, false) => Self::Exact(value),
        })
    }

    pub(crate) fn matches(self, text: &str) -> bool {
        match self {
            Self::Exact(s) => text == s,
            Self::Prefix(s) => text.starts_with(s),
            Self::Suffix(s) => text.ends_with(s),
            Self::Contains(s) => find_literal(text, s).is_some(),
        }
    }

    pub(crate) fn eval(
        self,
        input: VectorView<'_, Utf8Type>,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        let (source, kind) = match self {
            Self::Exact(s) => (s, PatternKind::Exact(0, s.len())),
            Self::Prefix(s) => (s, PatternKind::Prefix(0, s.len())),
            Self::Suffix(s) => (s, PatternKind::Suffix(0, s.len())),
            Self::Contains(s) => (s, PatternKind::Contains(0, s.len())),
        };
        LiteralLikeMatcher::build(Cow::Borrowed(source), kind, input.len())
            .eval_ref(input, false, active)
    }

    fn into_kind(self, source: &str) -> PatternKind {
        match self {
            Self::Exact(s) => {
                let (a, b) = span(source, s);
                PatternKind::Exact(a, b)
            }
            Self::Prefix(s) => {
                let (a, b) = span(source, s);
                PatternKind::Prefix(a, b)
            }
            Self::Suffix(s) => {
                let (a, b) = span(source, s);
                PatternKind::Suffix(a, b)
            }
            Self::Contains(s) => {
                let (a, b) = span(source, s);
                PatternKind::Contains(a, b)
            }
        }
    }
}

#[derive(Clone, Copy)]
enum Token<'a> {
    Literal(&'a str),
    One,
    Many,
}

// A quoted character starts a literal, even when the escape itself is '%' or '_'.
// Validate the end before matching so an early mismatch cannot hide a bad escape.
fn tokens(mut pattern: &str, escape: Option<char>) -> impl Iterator<Item = Token<'_>> + Clone {
    std::iter::from_fn(move || {
        let first = pattern.chars().next()?;
        let quoted = Some(first) == escape;
        if quoted {
            pattern = &pattern[first.len_utf8()..];
        } else if first == '%' || first == '_' {
            pattern = &pattern[1..];
            return Some(if first == '%' {
                Token::Many
            } else {
                Token::One
            });
        }
        let start = if quoted {
            pattern.chars().next()?.len_utf8()
        } else {
            first.len_utf8()
        };
        let end = pattern[start..]
            .find(|c| c == '%' || c == '_' || Some(c) == escape)
            .map_or(pattern.len(), |i| start + i);
        let (literal, tail) = pattern.split_at(end);
        pattern = tail;
        Some(Token::Literal(literal))
    })
}

// Only the latest '%' needs a retry point. Once a fixed-width run matches,
// moving it later cannot leave more space for the rest of the pattern.
fn wildcard_match<'a>(
    mut text: &str,
    mut steps: impl Iterator<Item = Token<'a>> + Clone,
    mut first_hit: Option<usize>,
) -> bool {
    let mut retry = None;
    let mut seek = false;
    loop {
        let before = steps.clone();
        match steps.next() {
            Some(Token::Many) => {
                retry = None;
                seek = true;
                continue;
            }
            Some(Token::One) => {
                // %_ and _% accept the same strings.
                let Some(ch) = text.chars().next() else {
                    return false;
                };
                text = &text[ch.len_utf8()..];
                continue;
            }
            Some(Token::Literal(s)) if seek => {
                if steps.clone().next().is_none() {
                    return text.ends_with(s);
                }
                let Some(pos) = first_hit.take().or_else(|| find_literal(text, s)) else {
                    return false;
                };
                // Retain overlapping occurrences at the next character boundary.
                retry = Some((&text[pos + s.chars().next().unwrap().len_utf8()..], before));
                text = &text[pos + s.len()..];
                seek = false;
                continue;
            }
            Some(Token::Literal(s)) => {
                if let Some(rest) = text.strip_prefix(s) {
                    text = rest;
                    continue;
                }
            }
            None if seek || text.is_empty() => return true,
            None => {}
        }
        let Some((tail, restart)) = retry.take() else {
            return false;
        };
        text = tail;
        steps = restart;
        seek = true;
    }
}

#[derive(Debug, Clone, Copy)]
enum Step {
    Literal(usize, usize),
    One,
    Many,
}

fn span(source: &str, part: &str) -> (usize, usize) {
    let start = part.as_ptr() as usize - source.as_ptr() as usize;
    (start, start + part.len())
}

impl Step {
    fn token(self, source: &str) -> Token<'_> {
        match self {
            Self::Literal(a, b) => Token::Literal(&source[a..b]),
            Self::One => Token::One,
            Self::Many => Token::Many,
        }
    }
}

/// Percent-only multi-literal pattern (`[prefix]%mid_0%...%mid_k%[suffix]`) with zero `_`
/// wildcards. Because there are no single-char wildcards, checking prefix/suffix first and
/// greedily finding each interior literal in order via SWAR is exact and linear-time.
#[derive(Debug, Clone)]
struct MultiLiteralSpec {
    prefix: Option<(usize, usize)>,
    suffix: Option<(usize, usize)>,
    middles: Arc<[(usize, usize)]>,
    min_len: usize,
}

impl MultiLiteralSpec {
    fn try_parse(pattern: &str, escape: Option<char>) -> Option<Self> {
        if escape.is_some_and(|c| pattern.contains(c)) || pattern.contains('_') {
            return None;
        }
        let leading_pct = pattern.starts_with('%');
        let trailing_pct = pattern.ends_with('%');
        let mut parts: Vec<(usize, usize)> = Vec::new();
        let mut offset = 0usize;
        for seg in pattern.split('%') {
            if !seg.is_empty() {
                parts.push((offset, offset + seg.len()));
            }
            offset += seg.len() + 1;
        }
        if parts.len() < 2 {
            return None;
        }
        let min_len: usize = parts.iter().map(|&(a, b)| b - a).sum();
        let prefix = (!leading_pct).then(|| parts.remove(0));
        let suffix = (!trailing_pct).then(|| parts.pop().unwrap());
        Some(Self {
            prefix,
            suffix,
            middles: parts.into(),
            min_len,
        })
    }

    #[inline]
    fn matches_bytes(&self, source: &str, mut bytes: &[u8]) -> bool {
        if bytes.len() < self.min_len {
            return false;
        }
        let src = source.as_bytes();
        if let Some((a, b)) = self.prefix {
            let p = &src[a..b];
            let Some(rest) = bytes.strip_prefix(p) else {
                return false;
            };
            bytes = rest;
        }
        if let Some((a, b)) = self.suffix {
            let s = &src[a..b];
            let Some(rest) = bytes.strip_suffix(s) else {
                return false;
            };
            bytes = rest;
        }
        for &(a, b) in self.middles.iter() {
            let m = &src[a..b];
            let Some(pos) = find_literal_bytes(bytes, m) else {
                return false;
            };
            bytes = &bytes[pos + m.len()..];
        }
        true
    }

    /// Confirms the remainder after the first middle literal was already located at `start`
    /// inside `bytes` (only called when `self.prefix.is_none()` and `!self.middles.is_empty()`).
    #[inline]
    fn confirm_after_first_middle(&self, source: &str, bytes: &[u8], start: usize) -> bool {
        if bytes.len() < self.min_len {
            return false;
        }
        let src = source.as_bytes();
        let (a0, b0) = self.middles[0];
        let mut rest = &bytes[start + (b0 - a0)..];
        if let Some((a, b)) = self.suffix {
            let s = &src[a..b];
            let Some(trimmed) = rest.strip_suffix(s) else {
                return false;
            };
            rest = trimmed;
        }
        for &(a, b) in &self.middles[1..] {
            let m = &src[a..b];
            let Some(pos) = find_literal_bytes(rest, m) else {
                return false;
            };
            rest = &rest[pos + m.len()..];
        }
        true
    }
}

#[derive(Debug, Clone)]
enum PatternKind {
    Exact(usize, usize),
    Prefix(usize, usize),
    Suffix(usize, usize),
    Contains(usize, usize),
    MultiLiteral(MultiLiteralSpec),
    Compiled(Arc<[Step]>),
    Streaming(Option<char>),
}

impl PatternKind {
    fn parse(pattern: &str, escape: Option<char>) -> Self {
        if escape.is_none_or(|c| !pattern.contains(c)) {
            if let Some(literal) = LiteralPattern::parse(pattern) {
                return literal.into_kind(pattern);
            }
            if let Some(multi) = MultiLiteralSpec::try_parse(pattern, escape) {
                return Self::MultiLiteral(multi);
            }
        }
        Self::Streaming(escape)
    }

    fn matches(&self, source: &str, text: &str) -> bool {
        match self {
            Self::Exact(a, b) => text == &source[*a..*b],
            Self::Prefix(a, b) => text.starts_with(&source[*a..*b]),
            Self::Suffix(a, b) => text.ends_with(&source[*a..*b]),
            Self::Contains(a, b) => find_literal(text, &source[*a..*b]).is_some(),
            Self::MultiLiteral(spec) => spec.matches_bytes(source, text.as_bytes()),
            Self::Compiled(steps) => {
                wildcard_match(text, steps.iter().map(|s| s.token(source)), None)
            }
            Self::Streaming(escape) => wildcard_match(text, tokens(source, *escape), None),
        }
    }

    // The slab search already located the first literal after the leading '%'.
    fn confirm(&self, source: &str, text: &str, start: usize) -> bool {
        match self {
            Self::Contains(..) => true,
            Self::MultiLiteral(spec) => {
                spec.confirm_after_first_middle(source, text.as_bytes(), start)
            }
            Self::Compiled(steps) => {
                wildcard_match(text, steps.iter().map(|s| s.token(source)), Some(start))
            }
            _ => unreachable!("only leading substring searches use slab hits"),
        }
    }
}

pub(crate) fn like_escape(escape: &str) -> exn::Result<Option<char>, FunctionError> {
    let mut chars = escape.chars();
    let first = chars.next();
    if chars.next().is_some() {
        exn::bail!(FunctionError::invalid_sql(
            "LIKE ESCAPE expects one character"
        ));
    }
    Ok(first)
}

fn validate_escape(pattern: &str, escape: Option<char>) -> exn::Result<(), FunctionError> {
    if let Some(c) = escape
        && !pattern
            .chars()
            .rev()
            .take_while(|&ch| ch == c)
            .count()
            .is_multiple_of(2)
    {
        exn::bail!(FunctionError::invalid_sql("Trailing LIKE escape"));
    }
    Ok(())
}

pub(crate) fn eval_like_pattern(
    text: &str,
    pattern: &str,
    escape: Option<char>,
) -> exn::Result<bool, FunctionError> {
    validate_escape(pattern, escape)?;
    Ok(PatternKind::parse(pattern, escape).matches(pattern, text))
}

/// A literal SQL pattern compiled once for a vector or a storage dictionary.
#[derive(Debug, Clone)]
pub struct LiteralLikeMatcher<'a> {
    source: Cow<'a, str>,
    kind: PatternKind,
    substring: Option<Arc<regex::bytes::Regex>>,
}

fn slab_hits<'s>(
    search: &'s regex::bytes::Regex,
    slab: &'s [u8],
) -> impl FnMut(usize, usize) -> Option<regex::bytes::Match<'s>> + 's {
    let mut hit = search.find(slab);
    move |start, end| {
        // A hit in a gap can overlap a valid hit at the start of the next string.
        if hit.is_some_and(|m| m.start() < start) {
            hit = search.find_at(slab, start);
        }
        let m = hit?;
        if m.start() < end {
            hit = search.find_at(slab, end);
        }
        Some(m)
    }
}

// SQL literals repeat across batches, dictionaries, and multi-LIKE filters.
// Keep a bounded multi-slot LRU cache per worker so sibling LIKE predicates
// do not evict each other and trigger repeated regex compilation.
fn literal_search(needle: &str) -> Option<Arc<regex::bytes::Regex>> {
    const CACHE_CAP: usize = 16;
    type Entry = (String, Arc<regex::bytes::Regex>);
    thread_local! {
        static CACHE: std::cell::RefCell<Vec<Entry>> = const { std::cell::RefCell::new(Vec::new()) };
    }
    CACHE.with_borrow_mut(|entries| {
        if let Some(pos) = entries.iter().position(|(key, _)| key == needle) {
            let entry = entries.remove(pos);
            let re = entry.1.clone();
            entries.insert(0, entry);
            return Some(re);
        }
        let re = Arc::new(regex::bytes::Regex::new(&regex::escape(needle)).ok()?);
        if entries.len() >= CACHE_CAP {
            entries.pop();
        }
        entries.insert(0, (needle.to_owned(), re.clone()));
        Some(re)
    })
}

fn match_views(flat: Utf8FlatView<'_>, matches: impl Fn(&StringView) -> bool) -> Bitmap {
    let mut bits = MutableBitmap::new_all_unset(flat.views.len());
    for (i, view) in flat.views.iter().enumerate() {
        if flat.nulls.is_none_or(|valid| valid.is_set(i)) && matches(view) {
            bits.set(i);
        }
    }
    bits.freeze()
}

// Every view carries its first four bytes. Reject mismatches before fetching
// an out-of-line string or interpreting any remaining wildcard tokens.
fn match_prefix(
    flat: Utf8FlatView<'_>,
    prefix: &str,
    confirm: impl Fn(&StringView) -> bool,
) -> Bitmap {
    let needle = prefix.as_bytes();
    let n = needle.len().min(4);
    let mut word = [0; 4];
    word[..n].copy_from_slice(&needle[..n]);
    let word = u32::from_le_bytes(word);
    let mask = if n == 0 { 0 } else { u32::MAX >> ((4 - n) * 8) };
    match_views(flat, |view| {
        view.len as usize >= needle.len()
            && (view.prefix_u32_le() & mask) == word
            && (needle.len() <= 4 || view.as_bytes(flat.buffers)[4..].starts_with(&needle[4..]))
            && confirm(view)
    })
}

impl<'a> LiteralLikeMatcher<'a> {
    pub fn new(pattern: &'a str, rows: usize) -> Self {
        let kind = PatternKind::parse(pattern, None);
        Self::build(Cow::Borrowed(pattern), kind, rows)
    }

    fn build(source: Cow<'a, str>, mut kind: PatternKind, rows: usize) -> Self {
        // Limit token storage even when a pattern comes from a very large SQL value.
        // Longer patterns use the same matcher over the original string.
        const MAX_TOKENS: usize = 256;
        if let PatternKind::Streaming(escape) = kind
            && rows > 1
        {
            let src = source.as_ref();
            let mut iter = tokens(src, escape);
            let steps: Vec<_> = iter
                .by_ref()
                .take(MAX_TOKENS)
                .map(|t| match t {
                    Token::Literal(s) => {
                        let (a, b) = span(src, s);
                        Step::Literal(a, b)
                    }
                    Token::One => Step::One,
                    Token::Many => Step::Many,
                })
                .collect();
            if iter.next().is_none() {
                kind = PatternKind::Compiled(steps.into());
            }
        }
        let src = source.as_ref();
        let needle = match &kind {
            PatternKind::Contains(a, b) => Some(&src[*a..*b]),
            PatternKind::MultiLiteral(spec)
                if spec.prefix.is_none() && !spec.middles.is_empty() =>
            {
                let (a, b) = spec.middles[0];
                Some(&src[a..b])
            }
            PatternKind::Compiled(steps) => match steps.as_ref() {
                [Step::Many, Step::Literal(a, b), ..] => Some(&src[*a..*b]),
                _ => None,
            },
            _ => None,
        };
        let substring = needle
            .filter(|s| rows >= 64 && (2..=256).contains(&s.len()))
            .and_then(literal_search);
        Self {
            source,
            kind,
            substring,
        }
    }

    /// Match successive non-overlapping strings in one slab. Each text must be the
    /// slice of `slab` starting at the supplied offset.
    pub fn slab_matcher<'s>(
        &'s mut self,
        slab: &'s [u8],
    ) -> impl FnMut(usize, &str) -> exn::Result<bool, FunctionError> + 's + use<'s, 'a> {
        let mut hits = self.substring.as_ref().map(|s| slab_hits(s, slab));
        let source = self.source.as_ref();
        let kind = &self.kind;
        move |start, text| match &mut hits {
            Some(hit) => {
                let end = start + text.len();
                Ok(hit(start, end).is_some_and(|m| {
                    m.end() <= end && kind.confirm(source, text, m.start() - start)
                }))
            }
            None => Ok(kind.matches(source, text)),
        }
    }

    fn match_flat(&self, flat: Utf8FlatView<'_>) -> Option<Vector> {
        let len = flat.views.len();
        let source = self.source.as_ref();
        let values = match &self.kind {
            PatternKind::Contains(a, b) if a == b => flat
                .nulls
                .cloned()
                .unwrap_or_else(|| Bitmap::new_all_set(len)),
            PatternKind::Suffix(a, b) => {
                let s = &source[*a..*b];
                match_views(flat, |view| {
                    view.as_bytes(flat.buffers).ends_with(s.as_bytes())
                })
            }
            PatternKind::Prefix(a, b) => match_prefix(flat, &source[*a..*b], |_| true),
            PatternKind::Exact(a, b) => {
                let s = &source[*a..*b];
                match_prefix(flat, s, |view| view.len as usize == s.len())
            }
            PatternKind::MultiLiteral(spec) if let Some((a, b)) = spec.prefix => {
                let first = &source[a..b];
                let src = source.as_bytes();
                match_prefix(flat, first, |view| {
                    let bytes = view.as_bytes(flat.buffers);
                    if bytes.len() < spec.min_len {
                        return false;
                    }
                    let mut rest = &bytes[first.len()..];
                    if let Some((sa, sb)) = spec.suffix {
                        let suf = &src[sa..sb];
                        let Some(trimmed) = rest.strip_suffix(suf) else {
                            return false;
                        };
                        rest = trimmed;
                    }
                    for &(ma, mb) in spec.middles.iter() {
                        let m = &src[ma..mb];
                        let Some(pos) = find_literal_bytes(rest, m) else {
                            return false;
                        };
                        rest = &rest[pos + m.len()..];
                    }
                    true
                })
            }
            PatternKind::MultiLiteral(spec) if let Some((sa, sb)) = spec.suffix => {
                let src = source.as_bytes();
                let suf = &src[sa..sb];
                match_views(flat, |view| {
                    let bytes = view.as_bytes(flat.buffers);
                    if bytes.len() < spec.min_len {
                        return false;
                    }
                    let Some(mut rest) = bytes.strip_suffix(suf) else {
                        return false;
                    };
                    for &(ma, mb) in spec.middles.iter() {
                        let m = &src[ma..mb];
                        let Some(pos) = find_literal_bytes(rest, m) else {
                            return false;
                        };
                        rest = &rest[pos + m.len()..];
                    }
                    true
                })
            }
            PatternKind::Compiled(steps)
                if let [Step::Literal(a, b), rest @ ..] = steps.as_ref() =>
            {
                let first = &source[*a..*b];
                match_prefix(flat, first, |view| {
                    let text = view.as_str(flat.buffers);
                    wildcard_match(
                        &text[first.len()..],
                        rest.iter().map(|s| s.token(source)),
                        None,
                    )
                })
            }
            _ => match &self.substring {
                Some(search) => self.match_slabs(flat, search)?,
                None => match_views(flat, |view| {
                    self.kind.matches(source, view.as_str(flat.buffers))
                }),
            },
        };
        Some(Vector::Flat(FlatVector::Boolean {
            values,
            nulls: flat.nulls.cloned(),
        }))
    }

    fn match_slabs(&self, flat: Utf8FlatView<'_>, search: &regex::bytes::Regex) -> Option<Bitmap> {
        let views = flat.views;
        let source = self.source.as_ref();
        let mut bits = MutableBitmap::new_all_unset(views.len());
        // A complete literal hit needs no UTF-8 decoding or wildcard confirmation.
        let contains = matches!(self.kind, PatternKind::Contains(..));
        let mut first = 0;
        while first < views.len() {
            let view = &views[first];
            if flat.nulls.is_some_and(|valid| !valid.is_set(first)) {
                first += 1;
                continue;
            }
            let scalar = |row: usize| {
                let view = &views[row];
                if contains {
                    return search.is_match(view.as_bytes(flat.buffers));
                }
                search.find(view.as_bytes(flat.buffers)).is_some_and(|m| {
                    self.kind
                        .confirm(source, view.as_str(flat.buffers), m.start())
                })
            };
            if view.is_inline() {
                if scalar(first) {
                    bits.set(first);
                }
                first += 1;
                continue;
            }
            let (buffer, base) = view.out_of_line_loc();
            let mut end = base as usize + view.len as usize;
            let mut last = first + 1;
            // Flat views can share slabs across batches. Search only neighboring
            // physical spans; dictionaries, gaps, and reordered rows remain bounded.
            while let Some(next) = views.get(last) {
                if next.is_inline() || flat.nulls.is_some_and(|valid| !valid.is_set(last)) {
                    break;
                }
                let (next_buffer, pos) = next.out_of_line_loc();
                let pos = pos as usize;
                if next_buffer != buffer
                    || pos < end
                    || pos - end > size_of::<goose_vector::StringView>()
                {
                    break;
                }
                end = pos + next.len as usize;
                last += 1;
            }
            if last == first + 1 {
                if scalar(first) {
                    bits.set(first);
                }
            } else {
                let slab = flat.buffers[buffer as usize].get(base as usize..end)?;
                let mut hits = slab_hits(search, slab);
                for (i, view) in views[first..last].iter().enumerate() {
                    let row = first + i;
                    let start = (view.out_of_line_loc().1 - base) as usize;
                    let stop = start + view.len as usize;
                    match hits(start, stop) {
                        Some(m)
                            if m.end() <= stop
                                && (contains
                                    || self.kind.confirm(
                                        source,
                                        view.as_str(flat.buffers),
                                        m.start() - start,
                                    )) =>
                        {
                            bits.set(row)
                        }
                        None => break,
                        _ => {}
                    }
                }
            }
            first = last;
        }
        Some(bits.freeze())
    }

    fn matches_ref(&self, text: &str) -> bool {
        let source = self.source.as_ref();
        if let Some(search) = &self.substring {
            return search
                .find(text.as_bytes())
                .is_some_and(|m| self.kind.confirm(source, text, m.start()));
        }
        self.kind.matches(source, text)
    }

    pub fn matches(&mut self, text: &str) -> exn::Result<bool, FunctionError> {
        Ok(self.matches_ref(text))
    }

    fn eval_ref(
        &self,
        input: VectorView<'_, Utf8Type>,
        lowercase: bool,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        if !lowercase
            && active.is_none_or(|v| v.active_count() >= input.len().div_ceil(2))
            && let VectorView::Flat(flat) = input
        {
            let masked_nulls;
            let flat = if active.and_then(SelectivityVector::bitmap).is_some() {
                masked_nulls = valid_rows(flat.nulls, active);
                Utf8FlatView {
                    nulls: masked_nulls.as_ref(),
                    ..flat
                }
            } else {
                flat
            };
            if let Some(result) = self.match_flat(flat) {
                return Ok(result);
            }
        }
        let mut text_buffer = String::new();
        match_text(input, active, |s| {
            if lowercase {
                crate::kernels::write_string_case(s, false, &mut text_buffer)
                    .map_err(FunctionError::from_vector)?;
                Ok(self.matches_ref(&text_buffer))
            } else {
                Ok(self.matches_ref(s))
            }
        })
    }
}

/// A reusable compiled LIKE matcher owning its parsed pattern and optional slab search index.
#[derive(Debug, Clone)]
pub struct CompiledLikeMatcher {
    matcher: LiteralLikeMatcher<'static>,
    lowercase: bool,
}

impl CompiledLikeMatcher {
    pub fn approx_memory_bytes(&self) -> usize {
        let source_bytes = match &self.matcher.source {
            Cow::Owned(s) => s.capacity(),
            Cow::Borrowed(_) => 0,
        };
        let kind_bytes = match &self.matcher.kind {
            PatternKind::Compiled(steps) => std::mem::size_of_val(steps.as_ref()),
            PatternKind::MultiLiteral(spec) => std::mem::size_of_val(spec.middles.as_ref()),
            _ => 0,
        };
        source_bytes
            + self
                .matcher
                .substring
                .as_ref()
                .map_or(0, |r| r.as_str().len())
            + kind_bytes
    }

    pub fn try_new(pattern: &str, escape: Option<&str>, lowercase: bool) -> Option<Self> {
        let escape = escape.map(like_escape).transpose().ok()?.flatten();
        validate_escape(pattern, escape).ok()?;
        let kind = PatternKind::parse(pattern, escape);
        Some(Self::from_kind(pattern, kind, lowercase))
    }

    pub(crate) fn literal(pattern: &str, literal: LiteralPattern<'_>) -> Self {
        let kind = literal.into_kind(pattern);
        Self::from_kind(pattern, kind, false)
    }

    fn from_kind(pattern: &str, kind: PatternKind, lowercase: bool) -> Self {
        // Tokenize, but skip the optional thread-local slab regex under a pool.
        let rows = if goose_vector::eval_memory::is_active() {
            2
        } else {
            usize::MAX
        };
        Self {
            matcher: LiteralLikeMatcher::build(Cow::Owned(pattern.to_owned()), kind, rows),
            lowercase,
        }
    }

    pub fn eval(
        &self,
        input: &Vector,
        active: Option<&SelectivityVector>,
    ) -> exn::Result<Vector, FunctionError> {
        let len = input.len();
        if let Some(sel) = active
            && sel.len() != len
        {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Active selection length {} does not match vector length {len}",
                sel.len()
            )));
        }
        let mask = active.and_then(SelectivityVector::bitmap);
        if len == 0
            || input.data_type() == DataType::Null
            || active.is_some_and(SelectivityVector::is_empty_selection)
        {
            return Ok(Vector::new_null(DataType::Boolean, len));
        }
        if let Vector::Constant(c) = input {
            if c.value().is_null() {
                return Ok(Vector::new_null(DataType::Boolean, len));
            }
            let ScalarValue::Utf8(s) = c.value() else {
                exn::bail!(FunctionError::type_mismatch("Expected LIKE input text"));
            };
            let mut buffer = String::new();
            let text = if self.lowercase {
                crate::kernels::write_string_case(s, false, &mut buffer)
                    .map_err(FunctionError::from_vector)?;
                &buffer
            } else {
                s
            };
            return Vector::new_constant(ScalarValue::Boolean(self.matcher.matches_ref(text)), len)
                .with_active_rows(mask)
                .map_err(FunctionError::from_vector);
        }
        if let Vector::Dictionary(d) = input
            && d.values.len() < len
        {
            let (nulls, used) = d.active_codes(mask);
            let values_vec = d.values.to_vector();
            let values = self.eval(&values_vec, Some(&SelectivityVector::from_bitmap(used)))?;
            return Vector::from_dictionary(d.indices.clone(), values, nulls)
                .map_err(FunctionError::from_vector);
        }
        let text = input
            .view::<Utf8Type>()
            .ok_or_else(|| FunctionError::type_mismatch("Expected LIKE input text"))?;
        self.matcher.eval_ref(text, self.lowercase, active)
    }
}

pub fn match_literal_like(
    input: VectorView<'_, Utf8Type>,
    pattern: &str,
    lowercase: bool,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    LiteralLikeMatcher::new(pattern, input.len()).eval_ref(input, lowercase, active)
}

pub(crate) fn match_escaped_like(
    input: VectorView<'_, Utf8Type>,
    pattern: &str,
    escape: &str,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    // Report an invalid escape only if a selected non-null value needs it.
    let parsed = like_escape(escape).and_then(|c| {
        validate_escape(pattern, c)?;
        Ok(c)
    });
    match parsed {
        Ok(c) => {
            let kind = PatternKind::parse(pattern, c);
            LiteralLikeMatcher::build(Cow::Borrowed(pattern), kind, input.len())
                .eval_ref(input, false, active)
        }
        Err(_) => match_text(input, active, |s| {
            eval_like_pattern(s, pattern, like_escape(escape)?)
        }),
    }
}
