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

use std::sync::Arc;

use serde::de::DeserializeSeed;

use crate::IoError;
use crate::object_store::ObjectStore;
use crate::text_source::read_byte_range;
use crate::text_stream::MAX_TEXT_RECORD_BYTES;

/// Length including the newline if present. The same 8-byte scan handles
/// both range alignment and ordinary JSONL framing.
#[inline]
pub(crate) fn line_len(bytes: &[u8]) -> usize {
    crate::text_source::csv::visit_separators(bytes, [b'\n'; 3], std::ops::ControlFlow::Break)
        .break_value()
        .map_or(bytes.len(), |offset| offset + 1)
}

/// Find an unambiguous object-sequence boundary at or after the requested byte.
/// After a closing object, only a comma or a parent closing delimiter can follow
/// inside one valid record. A newline alone may occur anywhere in pretty JSON.
fn sequence_cut(data: &[u8], eof: bool) -> Option<usize> {
    let mut rest = data;
    while !rest.is_empty() {
        let line = rest;
        let len = line_len(rest);
        rest = &rest[len..];
        if !line[..len].ends_with(b"\n") {
            break;
        }
        if line[..len].trim_ascii_end().ends_with(b"}") {
            match rest.trim_ascii_start().first() {
                Some(b',' | b'}' | b']') => {}
                Some(_) => return Some(data.len() - rest.len()),
                None => break,
            }
        }
    }
    eof.then_some(data.len())
}

pub(crate) fn read_jsonl_aligned_stripe(
    key: &str,
    store: Option<&Arc<dyn ObjectStore>>,
    byte_start: u64,
    byte_end: u64,
    file_len: u64,
    aligned_boundaries: bool,
) -> exn::Result<Vec<u8>, IoError> {
    if byte_start >= byte_end || byte_start >= file_len {
        return Ok(Vec::new());
    }
    let len = (byte_end - byte_start) as usize;
    let read = |offset, count| {
        if !crate::text_source::is_remote_uri(key) {
            goose_vector::ScanByteBudget::current().charge(count)?;
        }
        read_byte_range(key, store, offset, count)
    };
    if aligned_boundaries {
        return read(byte_start, len);
    }
    // A small lookahead covers ordinary rows without a second request. Adjacent
    // producers find exactly the same cut starting at their shared target offset.
    let mut buf = read(
        byte_start,
        len.saturating_add(512)
            .min((file_len - byte_start) as usize),
    )?;
    let mut start = (byte_start == 0).then_some(0);
    loop {
        let offset = byte_start + buf.len() as u64;
        let eof = offset >= file_len;
        start = start.or_else(|| sequence_cut(&buf, eof));
        let end = if byte_end >= file_len {
            Some(buf.len())
        } else {
            sequence_cut(buf.get(len..).unwrap_or_default(), eof).map(|n| len + n)
        };
        if let (Some(start), Some(end)) = (start, end) {
            buf.truncate(end);
            buf.drain(..start.min(buf.len()));
            return Ok(buf);
        }
        if buf.len().saturating_sub(len) > MAX_TEXT_RECORD_BYTES {
            exn::bail!(IoError::data_corruption(
                "JSONL record exceeds the size limit"
            ));
        }
        let lookahead = buf
            .len()
            .saturating_sub(len)
            .clamp(4096, MAX_TEXT_RECORD_BYTES);
        let chunk = read(offset, (file_len - offset).min(lookahead as u64) as usize)?;
        if chunk.is_empty() {
            exn::bail!(IoError::data_corruption("Unexpected end of JSONL input"));
        }
        buf.extend_from_slice(&chunk);
    }
}

pub(crate) fn format_jsonl_error(
    prefix: &str,
    line_number: Option<usize>,
    err: &serde_json::Error,
) -> String {
    let msg = err.to_string();
    let detail = msg
        .rsplit_once(" at line ")
        .map(|(head, _)| head)
        .unwrap_or(&msg);
    match line_number {
        Some(line) => format!("{prefix} at line {line}, column {}: {detail}", err.column()),
        None => format!("{prefix} at column {}: {detail}", err.column()),
    }
}

#[derive(Debug)]
pub(crate) struct JsonObject(pub(crate) Vec<(String, crate::text_source::infer::InferredType)>);

impl<'de> serde::Deserialize<'de> for JsonObject {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct JsonObjectVisitor;

        impl<'de> serde::de::Visitor<'de> for JsonObjectVisitor {
            type Value = JsonObject;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut fields: Vec<(String, crate::text_source::infer::InferredType)> =
                    Vec::with_capacity(map.size_hint().unwrap_or(0).min(64));
                let mut index: Option<std::collections::HashMap<String, usize>> = None;
                while let Some((key, ty)) =
                    map.next_entry::<String, crate::text_source::infer::InferredType>()?
                {
                    if let Some(idx_map) = &mut index {
                        if let Some(&pos) = idx_map.get(&key) {
                            fields[pos].1 = ty;
                        } else {
                            let pos = fields.len();
                            idx_map.insert(key.clone(), pos);
                            fields.push((key, ty));
                        }
                    } else if let Some((_, slot)) = fields.iter_mut().find(|(k, _)| k == &key) {
                        *slot = ty;
                    } else {
                        if fields.len() == 16 {
                            let mut idx_map = std::collections::HashMap::with_capacity(32);
                            for (pos, (k, _)) in fields.iter().enumerate() {
                                idx_map.insert(k.clone(), pos);
                            }
                            idx_map.insert(key.clone(), fields.len());
                            index = Some(idx_map);
                        }
                        fields.push((key, ty));
                    }
                }
                Ok(JsonObject(fields))
            }
        }

        de.deserialize_map(JsonObjectVisitor)
    }
}

pub(crate) fn json_objects(
    data: &[u8],
    ignore_errors: bool,
    truncated: bool,
) -> impl Iterator<Item = exn::Result<JsonObject, IoError>> + '_ {
    crate::text_source::document::sequence(
        data.strip_prefix(&[0xef, 0xbb, 0xbf]).unwrap_or(data),
        truncated,
    )
    .enumerate()
    .filter(|(_, line)| !line.iter().all(u8::is_ascii_whitespace))
    .filter_map(move |(idx, line)| {
        let line_number = idx + 1;
        if line.len() > MAX_TEXT_RECORD_BYTES {
            return Some(Err(IoError::data_corruption(format!(
                "JSONL record at line {line_number} exceeds the size limit"
            ))
            .into()));
        }
        match serde_json::from_slice(line) {
            Ok(obj) => Some(Ok(obj)),
            Err(_) if ignore_errors => None,
            Err(e) => Some(Err(exn::Exn::new(IoError::data_corruption(
                format_jsonl_error("Invalid JSONL object", Some(line_number), &e),
            )))),
        }
    })
}

#[derive(serde::Deserialize)]
struct Key<'a>(#[serde(borrow)] std::borrow::Cow<'a, str>);

#[derive(Default)]
pub struct Cell<'a> {
    value: Option<&'a serde_json::value::RawValue>,
    exact: bool,
    fallback: Option<std::borrow::Cow<'a, str>>,
    ambiguous: bool,
}

impl<'a> Cell<'a> {
    pub fn get(&self) -> Option<&'a serde_json::value::RawValue> {
        self.value.filter(|_| self.exact || !self.ambiguous)
    }
}

impl<'a> Cell<'a> {
    fn read<M: serde::de::MapAccess<'a>>(
        &mut self,
        map: &mut M,
        capture: bool,
    ) -> Result<(), M::Error> {
        if capture {
            if let Some(previous) = self.value.replace(map.next_value()?) {
                crate::text_source::infer::JsonTypeVisitor::VALIDATE
                    .deserialize(&mut serde_json::Deserializer::from_str(previous.get()))
                    .map_err(serde::de::Error::custom)?;
            }
        } else {
            map.next_value_seed(crate::text_source::infer::JsonTypeVisitor::VALIDATE)?;
        }
        Ok(())
    }
}

pub struct Projection {
    capture: usize,
    pub(crate) cells: usize,
    exact: std::collections::HashMap<String, usize>,
    folded: std::collections::HashMap<String, usize>,
}
impl Projection {
    pub fn new(schema: &goose_ir::Schema, indices: &[usize]) -> Self {
        let names = crate::unique_folded_names(schema.fields.iter().map(|f| (f.name.as_str(), ())));
        let mut exact = std::collections::HashMap::new();
        let mut folded = std::collections::HashMap::new();
        let mut captured = vec![false; schema.len()];
        for &i in indices {
            captured[i] = true;
        }
        let remaining = (0..schema.len()).filter(|&i| !captured[i]);
        for (index, phys) in indices.iter().copied().chain(remaining).enumerate() {
            let name = &schema.fields[phys].name;
            exact.insert(name.clone(), index);
            let lower = name.to_ascii_lowercase();
            if names.get(&lower) == Some(&Some(())) {
                folded.insert(lower, index);
            }
        }
        Self {
            exact,
            folded,
            capture: indices.len(),
            cells: schema.len(),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn read<'a>(
        &self,
        line: &'a str,
        cells: &mut [Cell<'a>],
        lower: &mut String,
    ) -> exn::Result<(), IoError> {
        self.read_at(line, None, cells, lower)
    }

    pub(crate) fn read_at<'a>(
        &self,
        line: &'a str,
        line_number: Option<usize>,
        cells: &mut [Cell<'a>],
        lower: &mut String,
    ) -> exn::Result<(), IoError> {
        cells.fill_with(Cell::default);
        let mut de = serde_json::Deserializer::from_str(line);
        ProjectedRow {
            projection: self,
            cells,
            lower,
        }
        .deserialize(&mut de)
        .and_then(|()| de.end())
        .map_err(|e| {
            IoError::data_corruption(format_jsonl_error("Invalid JSONL object", line_number, &e))
                .into()
        })
    }
}

struct ProjectedRow<'a, 'de> {
    projection: &'a Projection,
    cells: &'a mut [Cell<'de>],
    lower: &'a mut String,
}
impl<'de> serde::de::DeserializeSeed<'de> for ProjectedRow<'_, 'de> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_map(self)
    }
}
impl<'de> serde::de::Visitor<'de> for ProjectedRow<'_, 'de> {
    type Value = ();
    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("a JSON object")
    }
    fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        while let Some(Key(key)) = map.next_key()? {
            if let Some(&index) = self.projection.exact.get(key.as_ref()) {
                self.cells[index].read(&mut map, index < self.projection.capture)?;
                self.cells[index].exact = true;
                continue;
            }
            let lower = if key.bytes().any(|b| b.is_ascii_uppercase()) {
                self.lower.clear();
                self.lower.push_str(&key);
                self.lower.make_ascii_lowercase();
                self.lower.as_str()
            } else {
                key.as_ref()
            };
            if let Some(&index) = self.projection.folded.get(lower) {
                let cell = &mut self.cells[index];
                if !cell.exact {
                    cell.ambiguous |= cell.fallback.as_ref().is_some_and(|prev| prev != &key);
                    cell.fallback = Some(key);
                    cell.read(&mut map, index < self.projection.capture)?;
                    continue;
                }
            }
            map.next_value_seed(crate::text_source::infer::JsonTypeVisitor::VALIDATE)?;
        }
        if self.cells.iter().any(|cell| cell.ambiguous && !cell.exact) {
            return Err(serde::de::Error::custom(
                "Ambiguous case-insensitive JSON field match",
            ));
        }
        Ok(())
    }
}
