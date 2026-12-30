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

//! Pure-`std` `#[stacksafe]` RFC 8259 JSON parser and serializer for [`VariantValue`].

use std::fmt::Write;

use goose_common::error::IrError;
use goose_types::temporal::format_date32;
use stacksafe::stacksafe;

use crate::builder::VariantBuilder;
use crate::path::PathSegment;
use crate::value::VariantRef;
use crate::value::VariantValue;

/// Parses an RFC 8259 JSON text into a self-contained [`VariantValue`].
pub fn parse_json(input: &str) -> Result<VariantValue, IrError> {
    let mut builder = VariantBuilder::with_capacity(input.len().saturating_add(16));
    parse_json_into(input, &mut builder)?;
    builder.finish()
}

/// Parses an RFC 8259 JSON text directly into an existing [`VariantBuilder`].
pub fn parse_json_into(input: &str, builder: &mut VariantBuilder) -> Result<(), IrError> {
    parse_json_paths_into(input, builder, None)
}

/// Validates RFC 8259 JSON text without materializing a [`VariantValue`].
pub fn validate_json(input: &str) -> bool {
    validate_json_with_scratch(input, &mut String::new())
}

/// Validates RFC 8259 JSON text reusing a caller-owned escape scratch buffer.
pub fn validate_json_with_scratch(input: &str, scratch: &mut String) -> bool {
    let mut parser = JsonParser::new(input, scratch);
    let mut unused = VariantBuilder::new();
    parser.parse_value::<false>(&mut unused).is_ok() && parser.end().is_ok()
}

/// Literal object-member paths compiled once per scan for pruning JSON into a [`VariantBuilder`].
/// A whole-object read dominates other paths sharing that prefix.
#[derive(Debug, Default)]
pub struct FieldProjection {
    children: std::collections::HashMap<String, Self>,
    whole: bool,
}

impl FieldProjection {
    pub fn new<'a>(paths: impl IntoIterator<Item = &'a [String]>) -> Self {
        let mut projection = Self::default();
        for path in paths {
            let mut node = &mut projection;
            for key in path {
                if node.whole {
                    break;
                }
                node = node.children.entry(key.clone()).or_default();
            }
            node.whole = true;
            node.children.clear();
        }
        projection
    }
}

/// Literal object-member paths compiled once per scan for slicing raw JSON byte ranges
/// without materializing a [`VariantValue`].
#[derive(Debug, Default)]
pub struct LeafProjection {
    children: std::collections::HashMap<String, Self>,
    outputs: Vec<usize>,
    descendants: Vec<usize>,
}

impl LeafProjection {
    /// Compile simultaneous literal-path captures. A path can request both the
    /// Variant and text views of a member, including a whole parent object.
    pub fn new<'a>(paths: impl Iterator<Item = &'a [String]>) -> Self {
        let mut projection = Self::default();
        for (i, path) in paths.enumerate() {
            projection.descendants.push(i);
            let mut node = &mut projection;
            for key in path {
                node = node.children.entry(key.clone()).or_default();
                node.descendants.push(i);
            }
            node.outputs.push(i);
        }
        projection
    }

    /// Return half-open byte ranges of observed values; an empty range denotes
    /// a missing member, while the raw token `null` remains a present value.
    pub fn read_leaves(
        &self,
        input: &str,
        ranges: &mut Vec<(usize, usize)>,
    ) -> Result<(), IrError> {
        ranges.clear();
        ranges.resize(self.descendants.len(), (0, 0));
        let mut scratch = String::new();
        let mut parser = JsonParser::new(input, &mut scratch);
        let mut unused = VariantBuilder::new();
        parser.skip_ws();
        if parser.peek() == Some(b'{') {
            parser.parse_object::<false>(
                &mut unused,
                ObjectMode::MultiLeaf {
                    tree: self,
                    ranges: ranges.as_mut_slice(),
                },
            )?;
        } else {
            parser.parse_value::<false>(&mut unused)?;
        }
        parser.end()
    }
}

pub fn parse_json_paths_into(
    input: &str,
    builder: &mut VariantBuilder,
    fields: Option<&FieldProjection>,
) -> Result<(), IrError> {
    parse_json_paths_with_scratch(input, builder, fields, &mut String::new())
}

/// Reuse the escape buffer across JSON rows. Decoded values are copied into the builder.
pub fn parse_json_paths_with_scratch(
    input: &str,
    builder: &mut VariantBuilder,
    fields: Option<&FieldProjection>,
    scratch: &mut String,
) -> Result<(), IrError> {
    let mut parser = JsonParser::new(input, scratch);
    parser.skip_ws();
    if let Some(fields) = fields.filter(|f| !f.whole)
        && parser.peek() == Some(b'{')
    {
        parser.parse_object::<true>(builder, ObjectMode::Prune(fields))?;
    } else {
        parser.parse_value::<true>(builder)?;
    }
    parser.end()
}

/// Validate the entire input and borrow the selected member's original JSON
/// bytes. A later duplicate replaces an earlier value, including a missing path.
pub fn json_leaf<'a>(input: &'a str, path: &[String]) -> Result<Option<&'a str>, IrError> {
    json_leaf_with_scratch(input, path, &mut String::new())
}

/// Like [`json_leaf`], reusing a caller-owned escape scratch buffer across rows.
pub fn json_leaf_with_scratch<'a>(
    input: &'a str,
    path: &[String],
    scratch: &mut String,
) -> Result<Option<&'a str>, IrError> {
    let mut parser = JsonParser::new(input, scratch);
    let mut unused = VariantBuilder::new();
    let mut found = None;
    parser.skip_ws();
    if path.is_empty() {
        let start = parser.pos;
        parser.parse_value::<false>(&mut unused)?;
        found = Some(&input[start..parser.pos]);
    } else if parser.peek() == Some(b'{') {
        parser.parse_object::<false>(
            &mut unused,
            ObjectMode::SingleLeaf {
                path,
                found: &mut found,
            },
        )?;
    } else {
        parser.parse_value::<false>(&mut unused)?;
    }
    parser.end()?;
    Ok(found)
}

/// Validate the entire input and borrow the raw JSON bytes of the value at `path`,
/// supporting object fields and non-negative array indexes. Later duplicate object
/// keys replace earlier values, including clearing descendants when absent.
pub fn json_path_leaf_with_scratch<'a>(
    input: &'a str,
    path: &[PathSegment],
    scratch: &mut String,
) -> Result<Option<&'a str>, IrError> {
    let mut parser = JsonParser::new(input, scratch);
    let mut unused = VariantBuilder::new();
    let mut found = None;
    parser.parse_leaf_step(&mut unused, path, &mut found)?;
    parser.end()?;
    Ok(found)
}

enum ObjectMode<'a, 'p, 'r> {
    Full,
    Prune(&'p FieldProjection),
    SingleLeaf {
        path: &'p [String],
        found: &'r mut Option<&'a str>,
    },
    SinglePathLeaf {
        path: &'p [PathSegment],
        found: &'r mut Option<&'a str>,
    },
    MultiLeaf {
        tree: &'p LeafProjection,
        ranges: &'r mut [(usize, usize)],
    },
}

struct JsonParser<'a, 's> {
    src: &'a str,
    bytes: &'a [u8],
    pos: usize,
    scratch: &'s mut String,
}

impl<'a, 's> JsonParser<'a, 's> {
    fn new(src: &'a str, scratch: &'s mut String) -> Self {
        Self {
            src,
            bytes: src.as_bytes(),
            pos: 0,
            scratch,
        }
    }

    fn end(&mut self) -> Result<(), IrError> {
        self.skip_ws();
        if self.pos != self.bytes.len() {
            return Err(IrError::invalid_sql(format!(
                "Unexpected trailing characters in JSON at byte {}",
                self.pos
            )));
        }
        Ok(())
    }

    #[inline]
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() {
            match self.bytes[self.pos] {
                b' ' | b'\t' | b'\r' | b'\n' => self.pos += 1,
                _ => break,
            }
        }
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    // Recursion only enters through parse_array or parse_object, both stack guarded.
    fn parse_value<const EMIT: bool>(
        &mut self,
        builder: &mut VariantBuilder,
    ) -> Result<(), IrError> {
        self.skip_ws();
        let Some(b) = self.peek() else {
            return Err(IrError::invalid_sql("Unexpected end of JSON input"));
        };
        match b {
            b'n' => {
                if self.bytes[self.pos..].starts_with(b"null") {
                    self.pos += 4;
                    if EMIT {
                        builder.add_json_null();
                    }
                    Ok(())
                } else {
                    Err(IrError::invalid_sql(format!(
                        "Invalid JSON literal at byte {}",
                        self.pos
                    )))
                }
            }
            b't' => {
                if self.bytes[self.pos..].starts_with(b"true") {
                    self.pos += 4;
                    if EMIT {
                        builder.add_bool(true);
                    }
                    Ok(())
                } else {
                    Err(IrError::invalid_sql(format!(
                        "Invalid JSON literal at byte {}",
                        self.pos
                    )))
                }
            }
            b'f' => {
                if self.bytes[self.pos..].starts_with(b"false") {
                    self.pos += 5;
                    if EMIT {
                        builder.add_bool(false);
                    }
                    Ok(())
                } else {
                    Err(IrError::invalid_sql(format!(
                        "Invalid JSON literal at byte {}",
                        self.pos
                    )))
                }
            }
            b'"' => {
                let text = self.parse_string()?;
                if EMIT {
                    builder.add_string(text)?;
                }
                Ok(())
            }
            b'[' => self.parse_array::<EMIT>(builder),
            b'{' => self.parse_object::<EMIT>(builder, ObjectMode::Full),
            b'-' | b'0'..=b'9' => self.parse_number::<EMIT>(builder),
            other => Err(IrError::invalid_sql(format!(
                "Unexpected character '{}' in JSON at byte {}",
                other as char, self.pos
            ))),
        }
    }

    fn parse_leaf_step(
        &mut self,
        builder: &mut VariantBuilder,
        path: &[PathSegment],
        found: &mut Option<&'a str>,
    ) -> Result<(), IrError> {
        self.skip_ws();
        match path.first() {
            None => {
                let start = self.pos;
                self.parse_value::<false>(builder)?;
                *found = Some(&self.src[start..self.pos]);
                Ok(())
            }
            Some(PathSegment::Field(_)) if self.peek() == Some(b'{') => {
                self.parse_object::<false>(builder, ObjectMode::SinglePathLeaf { path, found })
            }
            Some(PathSegment::Index(i)) if *i >= 0 && self.peek() == Some(b'[') => {
                self.parse_array_leaf(builder, *i as usize, &path[1..], found)
            }
            _ => self.parse_value::<false>(builder),
        }
    }

    #[stacksafe]
    fn parse_array_leaf(
        &mut self,
        builder: &mut VariantBuilder,
        target_index: usize,
        rest: &[PathSegment],
        found: &mut Option<&'a str>,
    ) -> Result<(), IrError> {
        self.pos += 1; // '['
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(());
        }
        let mut index = 0usize;
        loop {
            if index == target_index {
                self.parse_leaf_step(builder, rest, found)?;
            } else {
                self.parse_value::<false>(builder)?;
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                    index += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    return Ok(());
                }
                _ => {
                    return Err(IrError::invalid_sql(format!(
                        "Expected ',' or ']' in JSON array at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    #[stacksafe]
    fn parse_array<const EMIT: bool>(
        &mut self,
        builder: &mut VariantBuilder,
    ) -> Result<(), IrError> {
        self.pos += 1; // '['
        if EMIT {
            builder.begin_array();
        }
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            if EMIT {
                builder.end_array()?;
            }
            return Ok(());
        }
        loop {
            self.parse_value::<EMIT>(builder)?;
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b']') => {
                    self.pos += 1;
                    if EMIT {
                        builder.end_array()?;
                    }
                    return Ok(());
                }
                _ => {
                    return Err(IrError::invalid_sql(format!(
                        "Expected ',' or ']' in JSON array at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    #[stacksafe]
    fn parse_object<const EMIT: bool>(
        &mut self,
        builder: &mut VariantBuilder,
        mut mode: ObjectMode<'a, '_, '_>,
    ) -> Result<(), IrError> {
        self.pos += 1; // '{'
        if EMIT {
            builder.begin_object();
        }
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            if EMIT {
                builder.end_object()?;
            }
            return Ok(());
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(IrError::invalid_sql(format!(
                    "Expected JSON object key string at byte {}",
                    self.pos
                )));
            }
            let key = self.parse_string()?;
            let selected = match &mode {
                ObjectMode::Prune(fields) => fields.children.get(key),
                _ => None,
            };
            let keep = match &mode {
                ObjectMode::Full => EMIT,
                ObjectMode::Prune(_) => EMIT && selected.is_some(),
                ObjectMode::SingleLeaf { .. }
                | ObjectMode::SinglePathLeaf { .. }
                | ObjectMode::MultiLeaf { .. } => false,
            };
            if keep {
                builder.add_string(key)?;
            }
            let leaf_child = match &mode {
                ObjectMode::MultiLeaf { tree, .. } => tree.children.get(key),
                _ => None,
            };
            let follow_single = match &mode {
                ObjectMode::SingleLeaf { path, .. } => {
                    path.first().is_some_and(|field| field == key)
                }
                ObjectMode::SinglePathLeaf { path, .. } => {
                    matches!(path.first(), Some(PathSegment::Field(field)) if field == key)
                }
                _ => false,
            };
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(IrError::invalid_sql(format!(
                    "Expected ':' after JSON object key at byte {}",
                    self.pos
                )));
            }
            self.pos += 1;
            self.skip_ws();
            match &mut mode {
                ObjectMode::MultiLeaf { ranges, .. } if let Some(child) = leaf_child => {
                    // JSON object keys are last-wins. Replacing an ancestor also
                    // clears descendants omitted by its later occurrence.
                    for &i in &child.descendants {
                        ranges[i] = (0, 0);
                    }
                    let start = self.pos;
                    if !child.children.is_empty() && self.peek() == Some(b'{') {
                        self.parse_object::<false>(
                            builder,
                            ObjectMode::MultiLeaf {
                                tree: child,
                                ranges,
                            },
                        )?;
                    } else {
                        self.parse_value::<false>(builder)?;
                    }
                    for &i in &child.outputs {
                        ranges[i] = (start, self.pos);
                    }
                }
                ObjectMode::SingleLeaf { path, found } if follow_single => {
                    **found = None;
                    if path.len() > 1 && self.peek() == Some(b'{') {
                        self.parse_object::<false>(
                            builder,
                            ObjectMode::SingleLeaf {
                                path: &path[1..],
                                found,
                            },
                        )?;
                    } else {
                        let start = self.pos;
                        self.parse_value::<false>(builder)?;
                        if path.len() == 1 {
                            **found = Some(&self.src[start..self.pos]);
                        }
                    }
                }
                ObjectMode::SinglePathLeaf { path, found } if follow_single => {
                    **found = None;
                    self.parse_leaf_step(builder, &path[1..], found)?;
                }
                ObjectMode::Prune(_)
                    if let Some(child) = selected.filter(|field| keep && !field.whole)
                        && self.peek() == Some(b'{') =>
                {
                    self.parse_object::<true>(builder, ObjectMode::Prune(child))?;
                }
                _ if keep => self.parse_value::<true>(builder)?,
                _ => self.parse_value::<false>(builder)?,
            }
            self.skip_ws();
            match self.peek() {
                Some(b',') => {
                    self.pos += 1;
                }
                Some(b'}') => {
                    self.pos += 1;
                    if EMIT {
                        builder.end_object()?;
                    }
                    return Ok(());
                }
                _ => {
                    return Err(IrError::invalid_sql(format!(
                        "Expected ',' or '}}' in JSON object at byte {}",
                        self.pos
                    )));
                }
            }
        }
    }

    fn parse_string(&mut self) -> Result<&str, IrError> {
        self.pos += 1; // opening '"'
        let start = self.pos;
        // Fast path: scan until '"' or '\\' with zero allocation.
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                let s = &self.src[start..self.pos];
                self.pos += 1;
                return Ok(s);
            }
            if b == b'\\' {
                break;
            }
            if b < 0x20 {
                return Err(IrError::invalid_sql(format!(
                    "Unescaped control character in JSON string at byte {}",
                    self.pos
                )));
            }
            self.pos += 1;
        }
        if self.pos >= self.bytes.len() {
            return Err(IrError::invalid_sql("Unterminated JSON string"));
        }

        // Slow path: decode escapes into `self.scratch`.
        self.scratch.clear();
        self.scratch.push_str(&self.src[start..self.pos]);
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(self.scratch);
            }
            if b == b'\\' {
                self.pos += 1;
                let Some(&esc) = self.bytes.get(self.pos) else {
                    return Err(IrError::invalid_sql("Unterminated escape in JSON string"));
                };
                self.pos += 1;
                match esc {
                    b'"' => self.scratch.push('"'),
                    b'\\' => self.scratch.push('\\'),
                    b'/' => self.scratch.push('/'),
                    b'b' => self.scratch.push('\u{0008}'),
                    b'f' => self.scratch.push('\u{000C}'),
                    b'n' => self.scratch.push('\n'),
                    b'r' => self.scratch.push('\r'),
                    b't' => self.scratch.push('\t'),
                    b'u' => {
                        let (ch, consumed) = decode_unicode_escape(&self.bytes[self.pos..])?;
                        self.pos += consumed;
                        self.scratch.push(ch);
                    }
                    other => {
                        return Err(IrError::invalid_sql(format!(
                            "Invalid escape sequence '\\{}' in JSON string",
                            other as char
                        )));
                    }
                }
            } else if b < 0x20 {
                return Err(IrError::invalid_sql(format!(
                    "Unescaped control character in JSON string at byte {}",
                    self.pos
                )));
            } else {
                let ch_start = self.pos;
                self.pos += 1;
                while self.pos < self.bytes.len() {
                    let next = self.bytes[self.pos];
                    if next == b'"' || next == b'\\' || next < 0x20 {
                        break;
                    }
                    self.pos += 1;
                }
                self.scratch.push_str(&self.src[ch_start..self.pos]);
            }
        }
        Err(IrError::invalid_sql("Unterminated JSON string"))
    }

    fn parse_number<const EMIT: bool>(
        &mut self,
        builder: &mut VariantBuilder,
    ) -> Result<(), IrError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => {
                self.pos += 1;
                if matches!(self.peek(), Some(b'0'..=b'9')) {
                    return Err(IrError::invalid_sql(format!(
                        "Leading zero not allowed in JSON number at byte {start}"
                    )));
                }
            }
            Some(b'1'..=b'9') => {
                self.pos += 1;
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => {
                return Err(IrError::invalid_sql(format!(
                    "Invalid JSON number at byte {start}"
                )));
            }
        }

        let mut is_float = false;
        if self.peek() == Some(b'.') {
            is_float = true;
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(IrError::invalid_sql(format!(
                    "Missing fractional digits in JSON number at byte {start}"
                )));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        let exponent = matches!(self.peek(), Some(b'e' | b'E'));
        if exponent {
            is_float = true;
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(IrError::invalid_sql(format!(
                    "Missing exponent digits in JSON number at byte {start}"
                )));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }

        let raw = &self.src[start..self.pos];
        // The grammar is complete. Without an exponent, a token this short
        // cannot reach the overflow boundary of a finite f64.
        if !EMIT && !exponent && raw.len() <= 308 {
            return Ok(());
        }
        if !is_float {
            if let Ok(i) = raw.parse::<i64>() {
                if EMIT {
                    builder.add_i64(i);
                }
                return Ok(());
            }
            if !raw.starts_with('-')
                && let Ok(u) = raw.parse::<u64>()
            {
                if EMIT {
                    builder.add_u64(u);
                }
                return Ok(());
            }
            if let Ok(value) = raw.parse::<i128>()
                && goose_types::decimal::check_unbounded(value, 0).is_ok()
            {
                if EMIT {
                    builder.add_decimal128(value, 0);
                }
                return Ok(());
            }
        }
        let f = raw
            .parse::<f64>()
            .map_err(|e| IrError::invalid_sql(format!("Invalid JSON number '{raw}': {e}")))?;
        if !f.is_finite() {
            return Err(IrError::overflow(format!(
                "JSON number '{raw}' overflows f64"
            )));
        }
        if EMIT {
            builder.add_f64(f);
        }
        Ok(())
    }
}

/// Decodes a `\uXXXX` (or UTF-16 surrogate pair `\uXXXX\uYYYY`) starting right after `\u`.
/// Returns `(decoded_char, bytes_consumed)`.
pub(crate) fn decode_unicode_escape(bytes: &[u8]) -> Result<(char, usize), IrError> {
    fn parse_hex4(bytes: &[u8]) -> Result<u16, IrError> {
        let Some(slice) = bytes.get(..4) else {
            return Err(IrError::invalid_sql("Truncated \\uXXXX escape in JSON"));
        };
        let mut val = 0u16;
        for &b in slice {
            let digit = match b {
                b'0'..=b'9' => (b - b'0') as u16,
                b'a'..=b'f' => (b - b'a' + 10) as u16,
                b'A'..=b'F' => (b - b'A' + 10) as u16,
                _ => {
                    return Err(IrError::invalid_sql(format!(
                        "Invalid hex digit '{}' in \\uXXXX escape",
                        b as char
                    )));
                }
            };
            val = (val << 4) | digit;
        }
        Ok(val)
    }

    let code = parse_hex4(bytes)?;
    if (0xD800..=0xDBFF).contains(&code) {
        if !bytes[4..].starts_with(b"\\u") {
            return Err(IrError::invalid_sql(format!(
                "Unpaired UTF-16 high surrogate \\u{code:04X} in JSON string"
            )));
        }
        let low = parse_hex4(&bytes[6..])?;
        if !(0xDC00..=0xDFFF).contains(&low) {
            return Err(IrError::invalid_sql(format!(
                "Invalid UTF-16 low surrogate \\u{low:04X} in JSON string"
            )));
        }
        let cp = 0x10000 + (((u32::from(code) - 0xD800) << 10) | (u32::from(low) - 0xDC00));
        let ch = char::from_u32(cp)
            .ok_or_else(|| IrError::invalid_sql("Invalid Unicode code point in JSON string"))?;
        Ok((ch, 10))
    } else if (0xDC00..=0xDFFF).contains(&code) {
        Err(IrError::invalid_sql(format!(
            "Unpaired UTF-16 low surrogate \\u{code:04X} in JSON string"
        )))
    } else {
        let ch = char::from_u32(u32::from(code))
            .ok_or_else(|| IrError::invalid_sql("Invalid Unicode code point in JSON string"))?;
        Ok((ch, 4))
    }
}

/// Serializes `value` as compact RFC 8259 JSON into `out`.
pub fn write_variant_json(value: VariantRef<'_>, out: &mut String) {
    let _ = write_json_with_timestamp_mode(value, out, false);
}

/// Writes JSON incrementally so callers can count or limit output without building it.
pub fn write_variant_json_to(value: VariantRef<'_>, out: &mut dyn Write) -> std::fmt::Result {
    write_json_with_timestamp_mode(value, out, false)
}

#[stacksafe]
pub(crate) fn write_json_with_timestamp_mode<W: Write + ?Sized>(
    value: VariantRef<'_>,
    out: &mut W,
    numeric_timestamps: bool,
) -> std::fmt::Result {
    match value {
        VariantRef::JsonNull => out.write_str("null"),
        VariantRef::Boolean(true) => out.write_str("true"),
        VariantRef::Boolean(false) => out.write_str("false"),
        VariantRef::Int(v) => write!(out, "{v}"),
        VariantRef::UInt(v) => write!(out, "{v}"),
        VariantRef::Float(v) if !v.is_finite() => out.write_str("null"),
        VariantRef::Float(0.0) => out.write_str("0.0"),
        VariantRef::Float(v) => {
            let number = v.to_string();
            out.write_str(&number)?;
            if !number.contains(['.', 'e', 'E']) {
                out.write_str(".0")?;
            }
            Ok(())
        }
        VariantRef::Decimal(v, s) => out.write_str(&goose_types::decimal::format(v, s)),
        VariantRef::Date32(days) => write_json_str_to(&format_date32(days), out),
        VariantRef::TimestampMicros(us) if numeric_timestamps => write!(out, "{us}"),
        VariantRef::TimestampMicros(us) => {
            out.write_char('"')?;
            goose_types::temporal::write_timestamp_micros(us, out)?;
            out.write_char('"')
        }
        VariantRef::String(s) => write_json_str_to(s, out),
        VariantRef::Binary(bytes) => {
            out.write_char('"')?;
            for &b in bytes {
                write!(out, "{b:02x}")?;
            }
            out.write_char('"')
        }
        VariantRef::Array(arr) => {
            out.write_char('[')?;
            for (i, elem) in arr.iter().enumerate() {
                if i > 0 {
                    out.write_char(',')?;
                }
                write_json_with_timestamp_mode(elem, out, numeric_timestamps)?;
            }
            out.write_char(']')
        }
        VariantRef::Object(obj) => {
            out.write_char('{')?;
            for (i, (k, v)) in obj.iter().enumerate() {
                if i > 0 {
                    out.write_char(',')?;
                }
                write_json_str_to(k, out)?;
                out.write_char(':')?;
                write_json_with_timestamp_mode(v, out, numeric_timestamps)?;
            }
            out.write_char('}')
        }
    }
}

pub fn write_json_str(s: &str, out: &mut String) {
    let _ = write_json_str_to(s, out);
}

fn write_json_str_to(s: &str, out: &mut (impl Write + ?Sized)) -> std::fmt::Result {
    out.write_char('"')?;
    let mut last = 0usize;
    for (idx, b) in s.bytes().enumerate() {
        let esc = match b {
            b'"' => Some("\\\""),
            b'\\' => Some("\\\\"),
            0x08 => Some("\\b"),
            0x0C => Some("\\f"),
            b'\n' => Some("\\n"),
            b'\r' => Some("\\r"),
            b'\t' => Some("\\t"),
            0x00..=0x1F => None,
            _ => continue,
        };
        if idx > last {
            out.write_str(&s[last..idx])?;
        }
        if let Some(seq) = esc {
            out.write_str(seq)?;
        } else {
            write!(out, "\\u{b:04x}")?;
        }
        last = idx + 1;
    }
    if last < s.len() {
        out.write_str(&s[last..])?;
    }
    out.write_char('"')
}
