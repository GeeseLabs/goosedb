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

//! Shared planning for virtual length projections.
//!
//! Both scan planning and the scan-byte estimators resolve a [`LengthReadPlan`] once per scan,
//! so they agree on whether a projection can use its length region or must decode the raw column
//! as a fallback, and on how many bytes each stripe reads.

use exn::Result;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::LengthKind;
use goose_ir::LengthProjection;
use goose_ir::Schema;

use super::GooseOpenedFile;
use crate::IoError;
use crate::goose_db::catalog::StripeView;
use crate::goose_db::stripe::BlockSpan;

#[derive(Clone, Copy, Debug)]
pub(crate) struct LengthProjectionRead {
    pub(crate) column: usize,
    pub(crate) kind: LengthKind,
    pub(crate) nullable: bool,
    pub(crate) fallback: bool,
    pub(crate) id: ColumnId,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct LengthReadPlan {
    entries: Vec<LengthProjectionRead>,
}

impl LengthReadPlan {
    pub(super) fn resolve(
        schema: &Schema,
        files: &[GooseOpenedFile],
        projections: &[LengthProjection],
    ) -> Result<Self, IoError> {
        let mut entries = Vec::with_capacity(projections.len());
        for lp in projections {
            let src = schema
                .fields
                .get(lp.column)
                .ok_or_else(|| IoError::invalid_sql("Invalid Goose length projection"))?;
            let valid = match (&src.data_type, lp.kind) {
                (DataType::Utf8, LengthKind::Byte | LengthKind::Char) => true,
                (DataType::Binary, LengthKind::Byte) => true,
                _ => false,
            };
            if !valid {
                exn::bail!(IoError::invalid_sql(format!(
                    "Goose length projection is incompatible with column '{}'",
                    src.name
                )));
            }
            // A column without a length region on any stripe falls back to decoding the raw
            // column and deriving lengths from it.
            let mut has_region = true;
            'files: for f in files {
                for s_idx in 0..f.file.num_stripes() {
                    let sv = f.file.stripe(s_idx)?;
                    let cv = sv.column(lp.column)?;
                    cv.validate_for_field(schema.field(lp.column))?;
                    if cv.paged_meta()?.length.is_none() {
                        has_region = false;
                        break 'files;
                    }
                }
            }
            entries.push(LengthProjectionRead {
                column: lp.column,
                kind: lp.kind,
                nullable: src.nullable,
                fallback: !has_region,
                id: lp.id,
            });
        }
        Ok(Self { entries })
    }

    pub(crate) fn entries(&self) -> &[LengthProjectionRead] {
        &self.entries
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn fallback_columns(&self) -> Vec<usize> {
        let mut columns: Vec<usize> = self
            .entries
            .iter()
            .filter(|entry| entry.fallback)
            .map(|entry| entry.column)
            .collect();
        columns.sort_unstable();
        columns.dedup();
        columns
    }

    fn stripe_read(&self, sv: &StripeView<'_>) -> Result<StripeLengthRead, IoError> {
        let mut spans = Vec::with_capacity(self.entries.len());
        let mut seen_spans: Vec<(u64, u32)> = Vec::new();
        let mut region_bytes = 0u64;
        for entry in &self.entries {
            let span = if entry.fallback {
                None
            } else {
                sv.column(entry.column)?.paged_meta()?.length
            };
            if let Some(span) = span {
                let key = (span.offset, span.compressed_len);
                if !seen_spans.contains(&key) {
                    seen_spans.push(key);
                    region_bytes = region_bytes.saturating_add(u64::from(span.compressed_len));
                }
            }
            spans.push(span);
        }
        Ok(StripeLengthRead {
            spans,
            region_bytes,
        })
    }

    /// Returns the per-output length spans for `sv` and the total compressed bytes the scan
    /// reads from `sv` for the projected raw columns, predicate columns and length outputs.
    pub(crate) fn stripe_scan_bytes(
        &self,
        sv: &StripeView<'_>,
        projected_columns: &[usize],
        predicate_columns: &[usize],
    ) -> Result<(StripeLengthRead, u64), IoError> {
        let mut data_columns: Vec<usize> = Vec::new();
        for &column in projected_columns.iter().chain(predicate_columns) {
            if !data_columns.contains(&column) {
                data_columns.push(column);
            }
        }
        for entry in &self.entries {
            if entry.fallback && !data_columns.contains(&entry.column) {
                data_columns.push(entry.column);
            }
        }
        let mut bytes = 0u64;
        for &column in &data_columns {
            bytes = bytes.saturating_add(sv.column(column)?.scan_storage_bytes());
        }
        let stripe_read = self.stripe_read(sv)?;
        bytes = bytes.saturating_add(stripe_read.region_bytes);
        // A pure length-only scan still needs one column's page index to learn the page layout.
        if data_columns.is_empty() && !self.entries.is_empty() {
            let dummy = self.entries[0].column;
            if let Ok(p) = sv.column(dummy).and_then(|c| c.paged_meta()) {
                bytes = bytes.saturating_add(u64::from(p.page_index.compressed_len));
            }
        }
        Ok((stripe_read, bytes))
    }
}

pub(crate) struct StripeLengthRead {
    /// Region span per output entry, or `None` when that output uses raw-column fallback.
    pub(crate) spans: Vec<Option<BlockSpan>>,
    /// Compressed bytes of distinct length regions read for this stripe.
    pub(crate) region_bytes: u64,
}
