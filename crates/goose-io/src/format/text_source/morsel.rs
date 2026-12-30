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

//! Parallel byte-range [`TextMorsel`] descriptor, CSV column position cache, and per-file metadata.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::OnceLock;

use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::IoError;
use crate::table_source::CustomMorsel;
use crate::text_source::TextFormat;
use crate::text_source::TextScanOptions;
use crate::text_source::csv::CsvRecord;
use crate::text_source::csv::map_csv_headers;
use crate::text_source::csv::normalize_csv_names;
use crate::text_stream::TextCompression;

/// Path values of the physical columns of one file, by column index.
pub(crate) type PhysicalHiveValues = Arc<HashMap<usize, ScalarValue>>;

#[derive(Debug, Clone)]
pub(crate) enum TextMorselPayload {
    Csv {
        // Completed record spanning the preceding positional read, if any.
        prefix: Option<bytes::Bytes>,
        start_line: Option<usize>,
        file_col_count: usize,
        positions: Arc<[Option<usize>]>,
    },
    Jsonl {
        document: bool,
        leaves: Vec<goose_vector::VariantLeaf>,
        variant_fields: Vec<(usize, Arc<goose_ir::variant::json::FieldProjection>)>,
    },
}

#[derive(Debug, Clone)]
pub struct TextMorsel {
    pub file_key: String,
    pub stripe_idx: u64,
    pub byte_start: u64,
    pub byte_end: u64,
    pub format: TextFormat,
    pub(crate) compression: TextCompression,
    pub(crate) buffered_text: Option<bytes::Bytes>,
    pub(crate) payload: TextMorselPayload,
    pub(crate) options: Arc<TextScanOptions>,
    pub physical_schema: Schema,
    pub full_schema: Schema,
    pub projection: Option<Vec<usize>>,
    pub hive_values: Vec<ScalarValue>,
    /// Path values of physical columns, which a file may leave out.
    pub(crate) physical_hive_values: PhysicalHiveValues,
    /// True when `byte_start..byte_end` is already aligned to exact record boundaries (CSV/TSV
    /// or single-stripe JSONL); false for lazy JSONL mid-file byte ranges that trim the partial
    /// leading line and extend through the trailing newline.
    pub aligned_boundaries: bool,
    pub file_len: u64,
}

impl TextMorsel {
    pub(crate) fn is_json_document(&self) -> bool {
        matches!(
            self.payload,
            TextMorselPayload::Jsonl { document: true, .. }
        )
    }

    pub(crate) fn json_leaves(&self) -> &[goose_vector::VariantLeaf] {
        match &self.payload {
            TextMorselPayload::Jsonl { leaves, .. } => leaves,
            TextMorselPayload::Csv { .. } => &[],
        }
    }

    pub(crate) fn json_variant_fields(
        &self,
    ) -> &[(usize, Arc<goose_ir::variant::json::FieldProjection>)] {
        match &self.payload {
            TextMorselPayload::Jsonl { variant_fields, .. } => variant_fields,
            TextMorselPayload::Csv { .. } => &[],
        }
    }

    pub(crate) fn csv_start_line(&self) -> Option<usize> {
        match &self.payload {
            TextMorselPayload::Csv { start_line, .. } => *start_line,
            TextMorselPayload::Jsonl { .. } => None,
        }
    }

    pub(crate) fn physical_leaves(
        &self,
        leaves: &[goose_vector::VariantLeaf],
    ) -> Option<Vec<goose_vector::VariantLeaf>> {
        (self.format == TextFormat::Jsonl).then_some(())?;
        leaves
            .iter()
            .map(|leaf| {
                let phys = if let Some(p) = &self.projection {
                    let phys = *p.get(leaf.output)?;
                    if p.iter().filter(|&&i| i == phys).count() != 1 {
                        return None;
                    }
                    phys
                } else {
                    leaf.output
                };
                let field = self.physical_schema.fields.get(phys)?;
                (!self.physical_hive_values.contains_key(&phys)
                    && field.data_type == goose_ir::DataType::Variant
                    && !leaf.path.is_empty())
                .then(|| goose_vector::VariantLeaf {
                    output: phys,
                    ..leaf.clone()
                })
            })
            .collect()
    }
}

impl CustomMorsel for TextMorsel {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn project_variant_paths(&mut self, fields: &[(usize, Arc<[Vec<String>]>)]) {
        if let TextMorselPayload::Jsonl { variant_fields, .. } = &mut self.payload {
            *variant_fields = fields
                .iter()
                .filter_map(|(output, keys)| {
                    let phys = match &self.projection {
                        Some(projection) => *projection.get(*output)?,
                        None => *output,
                    };
                    // Duplicate output positions may have independent whole-object consumers, and
                    // physical Hive Variant columns need full-object decoding so omitted records
                    // receive their path value.
                    if keys.is_empty()
                        || self.physical_hive_values.contains_key(&phys)
                        || self
                            .projection
                            .as_ref()
                            .is_some_and(|p| p.iter().filter(|&&i| i == phys).count() > 1)
                    {
                        return None;
                    }
                    (phys < self.physical_schema.len()).then(|| {
                        (
                            phys,
                            Arc::new(goose_ir::variant::json::FieldProjection::new(
                                keys.iter().map(Vec::as_slice),
                            )),
                        )
                    })
                })
                .collect();
        }
    }

    fn with_variant_paths(
        &self,
        fields: &[(usize, Arc<[Vec<String>]>)],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mut cloned = self.clone();
        cloned.project_variant_paths(fields);
        Some(Arc::new(cloned))
    }

    fn supports_sibling_variant_leaves(&self) -> bool {
        true
    }

    fn with_variant_leaves(
        &self,
        leaves: &[goose_vector::VariantLeaf],
    ) -> Option<Arc<dyn CustomMorsel>> {
        let mapped = self.physical_leaves(leaves)?;
        let mut split = self.clone();
        if let TextMorselPayload::Jsonl { leaves: slot, .. } = &mut split.payload {
            *slot = mapped;
        }
        Some(Arc::new(split))
    }

    fn estimated_rows(&self) -> usize {
        ((self.byte_end.saturating_sub(self.byte_start)) / 64).max(1) as usize
    }

    fn planned_scan_bytes(&self) -> Option<u64> {
        // Buffered stripes of a compressed input use decompressed byte offsets.
        (self.compression == TextCompression::None || self.buffered_text.is_none())
            .then(|| self.byte_end.saturating_sub(self.byte_start))
    }

    fn estimated_storage_bytes(&self) -> Option<u64> {
        Some(self.byte_end.saturating_sub(self.byte_start))
    }

    fn locality_key(&self) -> Option<&str> {
        Some(&self.file_key)
    }

    fn locality_offset(&self) -> u64 {
        self.byte_start
    }

    fn locality_sub_id(&self) -> u64 {
        self.byte_start / (4 << 20)
    }
}

#[derive(Clone)]
pub(crate) struct CsvStripes {
    pub(crate) target: u64,
    pub(crate) ranges: Vec<(u64, u64)>,
    pub(crate) start_lines: Option<Vec<usize>>,
}

#[derive(Clone)]
pub(crate) struct CsvColumns {
    pub(crate) positions: Arc<[Option<usize>]>,
    pub(crate) count: usize,
}

impl CsvColumns {
    pub(crate) fn from_record(
        data: &[u8],
        fields: &CsvRecord,
        schema: &Schema,
        header: bool,
        physical_hive: &HashMap<usize, ScalarValue>,
    ) -> exn::Result<Self, IoError> {
        let count = fields.len();
        if !header {
            return Self::positional_with_hive(schema.len(), count, physical_hive);
        }
        let mut names = (0..count)
            .map(|i| fields.get(data, i).map(str::to_owned))
            .collect::<exn::Result<Vec<_>, _>>()?;
        normalize_csv_names(&mut names);
        Ok(Self {
            positions: map_csv_headers(&names, schema),
            count,
        })
    }

    fn positional(schema_len: usize, count: usize) -> Self {
        let positions = (0..schema_len).map(|i| (i < count).then_some(i)).collect();
        Self { positions, count }
    }

    pub(crate) fn positional_with_hive(
        schema_len: usize,
        count: usize,
        physical_hive: &HashMap<usize, ScalarValue>,
    ) -> exn::Result<Self, IoError> {
        if !physical_hive.is_empty() {
            if count + physical_hive.len() == schema_len {
                let mut next_col = 0usize;
                let positions = (0..schema_len)
                    .map(|i| {
                        if physical_hive.contains_key(&i) {
                            None
                        } else {
                            let col = next_col;
                            next_col += 1;
                            Some(col)
                        }
                    })
                    .collect();
                return Ok(Self { positions, count });
            }
            if count > 0 && count < schema_len {
                exn::bail!(IoError::data_corruption(format!(
                    "Ambiguous headerless CSV column count {count} for schema of {schema_len} columns with {} Hive partition column(s)",
                    physical_hive.len()
                )));
            }
        }
        Ok(Self::positional(schema_len, count))
    }
}

pub(crate) struct TextFileEntry {
    pub(crate) key: String,
    /// Lazily resolved file length so pruned Hive partition files trigger zero HEAD/GET requests.
    pub(crate) file_len: OnceLock<u64>,
    pub(crate) compression: OnceLock<TextCompression>,
    pub(crate) json_document: OnceLock<bool>,
    /// Cached quote-safe record stripe ranges `(start, end)` for CSV/TSV files.
    pub(crate) csv_stripes: parking_lot::Mutex<Option<CsvStripes>>,
    pub(crate) csv_positions: OnceLock<CsvColumns>,
}

impl TextFileEntry {
    pub(crate) fn new(key: &str, format: TextFormat) -> Self {
        Self {
            key: key.to_owned(),
            json_document: if format != TextFormat::Jsonl {
                OnceLock::from(false)
            } else if TextCompression::location(key)
                .0
                .rsplit_once('.')
                .is_some_and(|(_, e)| e.eq_ignore_ascii_case("json"))
            {
                OnceLock::from(true)
            } else {
                OnceLock::new()
            },
            file_len: OnceLock::new(),
            compression: OnceLock::new(),
            csv_stripes: Default::default(),
            csv_positions: OnceLock::new(),
        }
    }
}
