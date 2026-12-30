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

use std::borrow::Cow;

use goose_ir::DataType;
use goose_ir::VariantBuilder;
use goose_vector::BinaryViewBuilder;
use goose_vector::FixedColumnBuilder;
use goose_vector::StringViewBuilder;
use goose_vector::VariantVectorBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::text_source::TextScanOptions;
use crate::text_source::infer::JsonText;
use crate::text_source::infer::csv_word_with_column;
use crate::text_source::infer::is_null_text_with;
use crate::text_source::infer::json_word;

/// Borrow the display spelling of a short, already validated JSON number.
/// A decimal with at most 15 significant digits round-trips through f64.
/// Removing insignificant fractional zeros therefore yields its shortest
/// spelling. Longer significands and exponents go through the Variant writer.
fn short_number_text(raw: &str) -> Option<&str> {
    if !matches!(raw.as_bytes().first(), Some(b'0'..=b'9' | b'-')) {
        return None;
    }
    if !raw.contains(['.', 'e', 'E']) && raw.len() <= 18 {
        return Some(if raw == "-0" { "0" } else { raw });
    }
    if raw.len() > 15 || raw.contains(['e', 'E']) || !raw.contains('.') {
        return None;
    }
    let trimmed = raw.trim_end_matches('0').trim_end_matches('.');
    Some(if trimmed == "-0" { "0" } else { trimmed })
}

pub enum Column {
    Siblings {
        paths: goose_ir::variant::json::LeafProjection,
        values: Vec<Column>,
        ranges: Vec<(usize, usize)>,
    },
    Leaf {
        path: std::sync::Arc<[String]>,
        values: Box<Column>,
    },
    Strings(StringViewBuilder),
    Variant {
        rows: VariantVectorBuilder,
        scratch: VariantBuilder,
    },
    Binary {
        rows: BinaryViewBuilder,
        scratch: Vec<u8>,
    },
    Fixed(FixedColumnBuilder),
}

impl Column {
    pub fn new(dt: &DataType, cap: usize) -> Self {
        if *dt == DataType::Utf8 {
            return Self::Strings(StringViewBuilder::with_capacity(cap));
        }
        if *dt == DataType::Variant {
            return Self::Variant {
                rows: VariantVectorBuilder::with_capacity(cap),
                scratch: VariantBuilder::new(),
            };
        }
        if *dt == DataType::Binary {
            return Self::Binary {
                rows: BinaryViewBuilder::with_capacity(cap),
                scratch: Vec::new(),
            };
        }
        Self::Fixed(FixedColumnBuilder::with_capacity(dt, cap).expect("fixed-width text column"))
    }

    pub fn leaves(leaves: &[&goose_vector::VariantLeaf], cap: usize) -> Self {
        if let [leaf] = leaves {
            return Self::leaf(leaf, cap);
        }
        Self::Siblings {
            paths: goose_ir::variant::json::LeafProjection::new(
                leaves.iter().map(|leaf| leaf.path.as_ref()),
            ),
            values: leaves
                .iter()
                .map(|leaf| Self::new(&leaf.data_type(), cap))
                .collect(),
            ranges: vec![(0, 0); leaves.len()],
        }
    }

    pub fn take_leaf(&mut self, index: usize, dt: &DataType, cap: usize) -> Vector {
        match self {
            Self::Siblings { values, .. } => values[index].take(dt, cap),
            _ => self.take(dt, cap),
        }
    }

    pub fn leaf(leaf: &goose_vector::VariantLeaf, cap: usize) -> Self {
        Self::Leaf {
            path: leaf.path.clone(),
            values: Box::new(Self::new(&leaf.data_type(), cap)),
        }
    }

    fn append_leaf(&mut self, raw: Option<&str>) -> exn::Result<(), IoError> {
        let error = |e: goose_ir::IrError| IoError::data_corruption(e.to_string());
        match self {
            Self::Variant { rows, scratch } => {
                if let Some(raw) = raw.filter(|s| s.trim() != "null") {
                    scratch.clear();
                    goose_ir::variant::parse_json_into(raw, scratch).map_err(error)?;
                    rows.try_append_builder(scratch)
                        .map_err(IoError::from_vector)?;
                } else {
                    rows.append_null();
                }
            }
            Self::Strings(rows) => {
                let Some(raw) = raw.filter(|s| *s != "null") else {
                    rows.append_null();
                    return Ok(());
                };
                let text = if raw.starts_with('"') && !raw.as_bytes().contains(&b'\\') {
                    Cow::Borrowed(&raw[1..raw.len() - 1])
                } else if raw.starts_with('"') {
                    let JsonText(text) = serde_json::from_str(raw)
                        .map_err(|e| IoError::data_corruption(e.to_string()))?;
                    text
                } else if matches!(raw, "true" | "false") {
                    Cow::Borrowed(raw)
                } else if let Some(number) = short_number_text(raw) {
                    Cow::Borrowed(number)
                } else {
                    let value = goose_ir::variant::parse_json(raw).map_err(error)?;
                    Cow::Owned(
                        value
                            .as_ref()
                            .to_display_string()
                            .expect("non-null JSON leaf"),
                    )
                };
                rows.try_append_str(&text).map_err(IoError::from_vector)?;
            }
            _ => unreachable!("literal member output type"),
        }
        Ok(())
    }

    /// A quoted field is never a null marker for a string column, so `""`
    /// reads as an empty string and `"NULL"` as the text `NULL`.
    pub(crate) fn csv(
        &mut self,
        raw: Option<&str>,
        quoted: bool,
        dt: &DataType,
        opts: &TextScanOptions,
        strict_inferred_col: Option<&str>,
    ) -> exn::Result<(), IoError> {
        if let Self::Strings(b) = self {
            if let Some(raw) = raw.filter(|s| quoted || !is_null_text_with(s, opts)) {
                b.try_append_str(raw).map_err(IoError::from_vector)?;
            } else {
                b.append_null();
            }
            return Ok(());
        }
        if let Self::Variant { rows, scratch } = self {
            if let Some(text) =
                raw.filter(|s| !is_null_text_with(s, opts) && !is_null_text_with(s.trim(), opts))
            {
                scratch.clear();
                if goose_ir::variant::parse_json_into(text.trim(), scratch).is_err() {
                    scratch.clear();
                    scratch.add_string(text).map_err(IoError::from)?;
                }
                rows.try_append_builder(scratch)
                    .map_err(IoError::from_vector)?;
            } else {
                rows.append_null();
            }
            return Ok(());
        }
        self.primitive(raw, |raw, scratch| {
            csv_word_with_column(raw, dt, opts, strict_inferred_col, scratch)
        })
    }

    fn primitive(
        &mut self,
        raw: Option<&str>,
        parse: impl FnOnce(&str, Option<&mut Vec<u8>>) -> exn::Result<Option<u128>, IoError>,
    ) -> exn::Result<(), IoError> {
        match self {
            Self::Fixed(b) => b.push(match raw {
                Some(raw) => parse(raw, None)?,
                None => None,
            }),
            Self::Binary { rows, scratch } => {
                if raw
                    .map(|raw| parse(raw, Some(scratch)))
                    .transpose()?
                    .flatten()
                    .is_some()
                {
                    rows.try_append(scratch).map_err(IoError::from_vector)?;
                } else {
                    rows.append_null();
                }
            }
            _ => unreachable!("primitive text column"),
        }
        Ok(())
    }

    pub fn json(
        &mut self,
        raw: Option<&serde_json::value::RawValue>,
        dt: &DataType,
        fields: Option<&goose_ir::variant::json::FieldProjection>,
    ) -> exn::Result<(), IoError> {
        let raw = raw.map(|v| v.get()).filter(|s| *s != "null");
        if let Self::Siblings {
            paths,
            values,
            ranges,
        } = self
        {
            if let Some(input) = raw {
                paths
                    .read_leaves(input, ranges)
                    .map_err(|e| IoError::data_corruption(e.to_string()))?;
                for (column, &(a, b)) in values.iter_mut().zip(ranges.iter()) {
                    column.append_leaf((a < b).then(|| &input[a..b]))?;
                }
            } else {
                for column in values {
                    column.append_leaf(None)?;
                }
            }
            return Ok(());
        }
        if let Self::Leaf { path, values } = self {
            let found = raw
                .map(|s| goose_ir::variant::json::json_leaf(s, path))
                .transpose()
                .map_err(|e| IoError::data_corruption(e.to_string()))?
                .flatten();
            return values.append_leaf(found);
        }
        if let Self::Variant { rows, scratch } = self {
            if let Some(s) = raw {
                scratch.clear();
                goose_ir::variant::json::parse_json_paths_into(s, scratch, fields)
                    .map_err(|e| IoError::data_corruption(e.to_string()))?;
                rows.try_append_builder(scratch)
                    .map_err(IoError::from_vector)?;
            } else {
                rows.append_null();
            }
            return Ok(());
        }
        if let Self::Strings(builder) = self {
            if let Some(text) = raw {
                let value = if text.starts_with('"') {
                    let JsonText(value) = serde_json::from_str(text).map_err(|e| {
                        IoError::data_corruption(format!("Invalid JSONL string: {e}"))
                    })?;
                    value
                } else {
                    // Containers and numbers retain canonical JSON formatting.
                    let parsed = serde_json::from_str::<serde_json::Value>(text).map_err(|_| {
                        IoError::data_corruption(format!("JSONL value cannot be converted to {dt}"))
                    })?;
                    Cow::Owned(parsed.to_string())
                };
                builder
                    .try_append_str(&value)
                    .map_err(IoError::from_vector)?;
            } else {
                builder.append_null();
            }
            return Ok(());
        }
        self.primitive(raw, |raw, scratch| json_word(raw, dt, scratch))
    }

    pub fn truncate(&mut self, len: usize) {
        match self {
            Self::Siblings { values, .. } => values.iter_mut().for_each(|c| c.truncate(len)),
            Self::Leaf { values, .. } => values.truncate(len),
            Self::Strings(b) => b.truncate(len),
            Self::Variant { rows, .. } => rows.truncate(len),
            Self::Fixed(b) => b.truncate(len),
            Self::Binary { rows, .. } => rows.truncate(len),
        }
    }

    pub fn take(&mut self, dt: &DataType, cap: usize) -> Vector {
        match self {
            Self::Siblings { values, .. } => values[0].take(dt, cap),
            Self::Leaf { values, .. } => values.take(dt, cap),
            Self::Strings(b) => {
                Vector::Flat(std::mem::replace(b, StringViewBuilder::with_capacity(cap)).finish())
            }
            Self::Variant { rows, .. } => Vector::Flat(
                std::mem::replace(rows, VariantVectorBuilder::with_capacity(cap)).finish(),
            ),
            Self::Fixed(b) => std::mem::replace(
                b,
                FixedColumnBuilder::with_capacity(dt, cap).expect("fixed-width text column"),
            )
            .finish(),
            Self::Binary { rows, .. } => Vector::Flat(
                std::mem::replace(rows, BinaryViewBuilder::with_capacity(cap)).finish(),
            ),
        }
    }
}
