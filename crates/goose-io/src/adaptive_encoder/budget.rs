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

use goose_ir::ErrorCode;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SinkMemoryReservation;
use goose_vector::SinkMemoryReservations;

use super::ActiveAdaptiveArrowWriter;
use super::AdaptiveParquetWriter;
use crate::IoError;

/// Charge shared by the query and container pools, independently held by each part through
/// final footer creation and remote upload. Bounds retained engine payload and encoder inputs.
/// The native codec allocator and process RSS are outside parquet-rs's accounting API.
pub(crate) struct ParquetMemory {
    resize: SinkMemoryReservation,
    fixed: usize,
    group_footer: usize,
    group_work: usize,
    target_work: usize,
}

impl ParquetMemory {
    pub(crate) fn new(
        make: &SinkMemoryReservations,
        schema: &Schema,
    ) -> exn::Result<Self, IoError> {
        let mut resize = (make.create)();
        // Schema and plan.
        // One footer descriptor per flat column, including
        // bounded min/max, encoder lists and serialization workspace at close.
        let fixed = schema.fields.iter().fold(2 * 1024usize, |sum, f| {
            sum.saturating_add(1024)
                .saturating_add(f.name.len().saturating_mul(4))
        });
        resize(fixed)?;
        Ok(Self {
            resize,
            fixed,
            group_footer: 256usize.saturating_add(schema.len().saturating_mul(1024)),
            group_work: 0,
            target_work: make.target_work_bytes,
        })
    }

    pub(crate) fn write(
        &mut self,
        writer: &mut AdaptiveParquetWriter,
        batch: &RowVector,
        allow_roll: bool,
        relieve: &mut impl FnMut() -> exn::Result<bool, IoError>,
    ) -> exn::Result<usize, IoError> {
        writer.bounded_work_bytes = Some(self.target_work);
        let mut offset = 0;
        let mut rows = batch.num_rows;
        while offset < batch.num_rows {
            // Decoded size accounts for repeated dictionary/constant values. Include column
            // descriptors, Arrow conversion, dictionary/page assembly and compressed output.
            let cells = rows.saturating_mul(batch.columns.len());
            let work = batch
                .decoded_bytes_in_range(offset..offset + rows)
                .saturating_add(cells.saturating_mul(16))
                .saturating_mul(4);
            let (groups, pending, output) = state(writer);
            if self.group_work.saturating_add(work) > self.target_work {
                if pending > 0 {
                    if writer.writer.is_none() {
                        self.drain_sample(writer)?;
                    } else {
                        self.flush(writer)?;
                    }
                    continue;
                }
                if rows > 1 {
                    rows = rows.div_ceil(2);
                    continue;
                }
            }
            let group_rows = writer.plan.chosen_row_group_rows;
            let new_groups = pending.saturating_add(rows).div_ceil(group_rows);
            let next = self
                .base(groups.saturating_add(new_groups), output)
                .saturating_add(self.group_work)
                .saturating_add(work);
            if let Err(error) = (self.resize)(next) {
                if error.code != ErrorCode::MemoryLimitExceeded {
                    return Err(error);
                }
                if pending > 0 {
                    if writer.writer.is_none() {
                        self.drain_sample(writer)?;
                    } else {
                        self.flush(writer)?;
                    }
                    continue;
                }
                if relieve()? {
                    continue;
                }
                if allow_roll && groups > 0 {
                    return Ok(offset);
                }
                if rows == 1 {
                    let detail = IoError::new(
                        error.code,
                        format!(
                            "{} (Parquet writer {} completed groups, {} bytes retained, next row {} bytes)",
                            error.message,
                            groups,
                            self.base(groups, output),
                            work
                        ),
                    );
                    return Err(error.raise(detail));
                }
                rows = rows.div_ceil(2);
                continue;
            }
            if rows == batch.num_rows {
                writer.write_batch(batch)?;
            } else {
                writer.write_batch(&batch.slice(offset, rows))?;
            }
            let (now_groups, now_pending, output) = state(writer);
            self.group_work = match &writer.writer {
                Some(_) => active_work(writer),
                None => self.group_work.saturating_add(work),
            };
            // Keep room to flush the pending group even if other operators consume the remaining
            // pool.
            let held = self
                .base(
                    now_groups.saturating_add(usize::from(now_pending > 0)),
                    output,
                )
                .saturating_add(self.group_work);
            while let Err(err) = (self.resize)(held) {
                if err.code != ErrorCode::MemoryLimitExceeded {
                    return Err(err);
                }
                if relieve()? {
                    continue;
                }
                if now_pending > 0 {
                    self.flush(writer)?;
                    break;
                }
                return Err(err);
            }
            offset += rows;
            if allow_roll && self.should_roll(writer) {
                break;
            }
            rows = rows.min(batch.num_rows - offset);
        }
        Ok(offset)
    }

    /// Close a directory shard before its growing footer competes with subsequent row groups.
    pub(crate) fn should_roll(&self, writer: &AdaptiveParquetWriter) -> bool {
        let (groups, _, output) = state(writer);
        groups
            .saturating_mul(self.group_footer)
            .saturating_add(output)
            > self.target_work.max(self.group_footer.saturating_mul(4))
    }

    fn drain_sample(&mut self, writer: &mut AdaptiveParquetWriter) -> exn::Result<(), IoError> {
        writer.initialize_writer()?;
        self.group_work = active_work(writer);
        let (groups, pending, output) = state(writer);
        let held = self
            .base(groups.saturating_add(usize::from(pending > 0)), output)
            .saturating_add(self.group_work);
        if let Err(err) = (self.resize)(held) {
            if err.code == ErrorCode::MemoryLimitExceeded && pending > 0 {
                return self.flush(writer);
            }
            return Err(err);
        }
        Ok(())
    }

    fn flush(&mut self, writer: &mut AdaptiveParquetWriter) -> exn::Result<(), IoError> {
        if writer.writer.is_none() {
            writer.initialize_writer()?;
        }
        match writer.writer.as_mut().expect("pending group has a writer") {
            ActiveAdaptiveArrowWriter::Remote(w) => w.flush(),
            ActiveAdaptiveArrowWriter::File(w) => w.flush(),
            ActiveAdaptiveArrowWriter::Memory(w) => w.flush(),
        }
        .map_err(|e| {
            crate::parquet_writer::storage_error(&e).unwrap_or_else(|| {
                IoError::transport(format!("Failed to flush bounded Parquet row group: {e}"))
            })
        })?;
        self.group_work = 0;
        let (groups, _, output) = state(writer);
        let retained = self.base(groups, output);
        (self.resize)(retained)
    }

    fn base(&self, groups: usize, output: usize) -> usize {
        self.fixed
            .saturating_add(groups.saturating_mul(self.group_footer))
            .saturating_add(output.saturating_mul(2))
    }
}

fn active_work(writer: &AdaptiveParquetWriter) -> usize {
    match &writer.writer {
        Some(ActiveAdaptiveArrowWriter::Remote(w)) => {
            w.memory_size().saturating_add(w.in_progress_size())
        }
        Some(ActiveAdaptiveArrowWriter::File(w)) => {
            w.memory_size().saturating_add(w.in_progress_size())
        }
        Some(ActiveAdaptiveArrowWriter::Memory(w)) => {
            w.memory_size().saturating_add(w.in_progress_size())
        }
        None => 0,
    }
}

fn state(writer: &AdaptiveParquetWriter) -> (usize, usize, usize) {
    match &writer.writer {
        None => (0, writer.buffered_rows, 0),
        Some(ActiveAdaptiveArrowWriter::Remote(w)) => {
            (w.flushed_row_groups().len(), w.in_progress_rows(), 0)
        }
        Some(ActiveAdaptiveArrowWriter::File(w)) => {
            (w.flushed_row_groups().len(), w.in_progress_rows(), 0)
        }
        Some(ActiveAdaptiveArrowWriter::Memory(w)) => (
            w.flushed_row_groups().len(),
            w.in_progress_rows(),
            w.inner().capacity(),
        ),
    }
}
