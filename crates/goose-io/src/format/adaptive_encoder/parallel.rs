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

use std::path::Path;
use std::sync::Arc;

use arrow_schema::Schema as ArrowSchema;
use goose_vector::IoWakeSignal;
use goose_vector::RowVector;
use goose_vector::SinkEncodeTask;
use goose_vector::source::SinkIoWait;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parquet::file::writer::SerializedFileWriter;

use crate::IoError;
use crate::adaptive_encoder::ActiveAdaptiveArrowWriter;
use crate::adaptive_encoder::AdaptiveParquetWriter;
use crate::adaptive_encoder::GROUP_BUFFER_MAX_BYTES;
use crate::adaptive_encoder::WriterState;
use crate::adaptive_encoder::estimate_batch_bytes;
use crate::arrow_batch::to_record_batch;
use crate::io_channel::AsyncIoSignal;
use crate::local_io::AdmittedFile;
use crate::parquet_writer::EncodedColumn;
use crate::parquet_writer::GroupFactory;
use crate::parquet_writer::append_group;

pub(crate) enum Output {
    Remote(Box<SerializedFileWriter<crate::opendal_store::upload::Upload>>),
    File(AdmittedFile),
    Memory(Vec<u8>),
}

enum GroupFile {
    Remote(SerializedFileWriter<crate::opendal_store::upload::Upload>),
    File(SerializedFileWriter<AdmittedFile>),
    Memory(SerializedFileWriter<Vec<u8>>),
}

fn parquet_error(error: parquet::errors::ParquetError) -> IoError {
    crate::parquet_writer::storage_error(&error).unwrap_or_else(|| {
        IoError::data_corruption(format!("Parquet row group write failed: {error}"))
    })
}

struct OrderedOutput {
    file: Option<GroupFile>,
    next: usize,
    failed: bool,
}

struct GroupCommit {
    state: Mutex<OrderedOutput>,
    ready: Condvar,
    wait: Option<SinkIoWait>,
    signal: Arc<AsyncIoSignal>,
}

impl GroupCommit {
    fn notify(&self) {
        if self.wait.is_some() {
            self.signal.notify();
        } else {
            self.ready.notify_all();
        }
    }
}

struct Ticket {
    commit: Arc<GroupCommit>,
    index: usize,
    complete: bool,
}

// A failed or abandoned producer must wake later producers waiting for its ordinal.
impl Drop for Ticket {
    fn drop(&mut self) {
        if !self.complete {
            self.commit.state.lock().failed = true;
            self.commit.notify();
        }
    }
}

impl Ticket {
    fn append(&mut self, chunks: Vec<EncodedColumn>) -> exn::Result<(), IoError> {
        // Only the current ticket may take the file. Never hold the
        // ordering mutex across a driver suspension, including upload I/O.
        let mut file = loop {
            let mut state = self.commit.state.lock();
            if state.failed {
                exn::bail!(IoError::data_corruption(
                    "Parquet row group producer failed"
                ));
            }
            if state.next == self.index {
                break state.file.take().expect("current ticket owns the file");
            }
            if let Some(wait) = self.commit.wait {
                let observed = self.commit.signal.generation();
                drop(state);
                wait(self.commit.signal.clone(), observed)?;
            } else {
                self.commit.ready.wait(&mut state);
            }
        };
        let result = match &mut file {
            GroupFile::Remote(f) => append_group(f, chunks),
            GroupFile::File(f) => append_group(f, chunks),
            GroupFile::Memory(f) => append_group(f, chunks),
        };
        let mut state = self.commit.state.lock();
        state.file = Some(file);
        result.map_err(parquet_error)?;
        state.next += 1;
        drop(state);
        self.index += 1;
        self.commit.notify();
        Ok(())
    }
}

pub(crate) struct ParallelGroups {
    schema: Arc<ArrowSchema>,
    factory: Arc<GroupFactory>,
    commit: Arc<GroupCommit>,
    assigned: usize,
    rows_per_group: usize,
    kind: GroupKind,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GroupKind {
    Remote,
    File,
    Memory,
}

impl ParallelGroups {
    pub(crate) fn is_remote(&self) -> bool {
        self.kind == GroupKind::Remote
    }

    pub(crate) fn is_memory(&self) -> bool {
        self.kind == GroupKind::Memory
    }

    pub(crate) fn bytes_written(&self) -> u64 {
        match &self.commit.state.lock().file {
            Some(GroupFile::Remote(f)) => f.bytes_written() as u64,
            Some(GroupFile::File(f)) => f.bytes_written() as u64,
            Some(GroupFile::Memory(f)) => f.bytes_written() as u64,
            None => 0,
        }
    }

    fn new(
        schema: Arc<ArrowSchema>,
        writer: ActiveAdaptiveArrowWriter,
        rows_per_group: usize,
        wait: Option<SinkIoWait>,
    ) -> exn::Result<Self, IoError> {
        let (file, factory, kind) = match writer {
            ActiveAdaptiveArrowWriter::Remote(w) => {
                let (w, f) = w.into_serialized_writer().map_err(parquet_error)?;
                (GroupFile::Remote(w), f, GroupKind::Remote)
            }
            ActiveAdaptiveArrowWriter::File(w) => {
                let (w, f) = w.into_serialized_writer().map_err(parquet_error)?;
                (GroupFile::File(w), f, GroupKind::File)
            }
            ActiveAdaptiveArrowWriter::Memory(w) => {
                let (w, f) = w.into_serialized_writer().map_err(parquet_error)?;
                (GroupFile::Memory(w), f, GroupKind::Memory)
            }
        };
        Ok(Self {
            schema,
            factory: Arc::new(factory),
            commit: Arc::new(GroupCommit {
                state: Mutex::new(OrderedOutput {
                    file: Some(file),
                    next: 0,
                    failed: false,
                }),
                ready: Condvar::new(),
                wait,
                signal: Arc::default(),
            }),
            assigned: 0,
            rows_per_group,
            kind,
        })
    }

    fn task(&mut self, batches: Vec<RowVector>, rows: usize) -> SinkEncodeTask {
        let mut ticket = Ticket {
            commit: self.commit.clone(),
            index: self.assigned,
            complete: false,
        };
        let schema = self.schema.clone();
        let factory = self.factory.clone();
        let limit = self.rows_per_group;
        self.assigned += rows.div_ceil(limit);
        Box::new(move || {
            let mut batches = batches.iter().map(|b| to_record_batch(&schema, b));
            let mut current = batches.next().transpose()?;
            let mut offset = 0;
            while current.is_some() {
                let mut writers = factory.group(ticket.index).map_err(parquet_error)?;
                let mut remaining = limit;
                while let Some(batch) = &current {
                    let count = remaining.min(batch.num_rows() - offset);
                    let part = batch.slice(offset, count);
                    writers.write(&part).map_err(parquet_error)?;
                    offset += count;
                    remaining -= count;
                    if offset == batch.num_rows() {
                        current = batches.next().transpose()?;
                        offset = 0;
                    }
                    if remaining == 0 {
                        break;
                    }
                }
                let chunks = writers.close().map_err(parquet_error)?;
                ticket.append(chunks)?;
            }
            ticket.complete = true;
            drop(ticket);
            Ok(())
        })
    }
}

impl AdaptiveParquetWriter {
    pub fn prepare_shared_batch(
        &mut self,
        batch: &RowVector,
    ) -> exn::Result<Option<SinkEncodeTask>, IoError> {
        self.prepare_shared_batch_with_wait(batch, None)
    }

    pub(crate) fn prepare_shared_batch_with_wait(
        &mut self,
        batch: &RowVector,
        wait: Option<SinkIoWait>,
    ) -> exn::Result<Option<SinkEncodeTask>, IoError> {
        let batch = self.checked_batch(batch)?;
        if batch.num_rows == 0 {
            return Ok(None);
        }
        let bytes = estimate_batch_bytes(&batch);
        self.total_rows += batch.num_rows as u64;
        self.total_uncomp_est_bytes = self.total_uncomp_est_bytes.saturating_add(bytes as u64);
        match &mut self.state {
            WriterState::Buffering {
                batches,
                rows,
                est_bytes,
                ..
            } => {
                *rows += batch.num_rows;
                *est_bytes = est_bytes.saturating_add(bytes);
                batches.push(batch);
                let br = *rows;
                let bb = *est_bytes;
                if self.sampling_window_open(br, bb) {
                    return Ok(None);
                }
                let WriterState::Buffering {
                    target,
                    batches,
                    rows,
                    est_bytes,
                    ..
                } = std::mem::replace(&mut self.state, WriterState::Failed)
                else {
                    unreachable!();
                };
                let props = self.properties_for(&batches)?;
                let path = target.path().map(Path::to_path_buf);
                let writer = self.open_writer(target, props)?;
                let groups = ParallelGroups::new(
                    self.arrow_schema.clone(),
                    writer,
                    self.plan.chosen_row_group_rows,
                    wait,
                )?;
                self.state = WriterState::Parallel {
                    groups,
                    path,
                    batches,
                    rows,
                    est_bytes,
                };
            }
            WriterState::Parallel {
                batches,
                rows,
                est_bytes,
                ..
            } => {
                *rows += batch.num_rows;
                *est_bytes = est_bytes.saturating_add(bytes);
                batches.push(batch);
            }
            WriterState::Serial { .. } => {
                exn::bail!(IoError::internal(
                    "Cannot prepare shared batches on a serial Parquet writer"
                ));
            }
            WriterState::Failed => unreachable!("checked above"),
        }
        let WriterState::Parallel {
            groups,
            batches: buffered_batches,
            rows: buffered_rows,
            est_bytes: buffered_est_bytes,
            ..
        } = &mut self.state
        else {
            unreachable!("initialized above");
        };
        if *buffered_rows < groups.rows_per_group && *buffered_est_bytes < GROUP_BUFFER_MAX_BYTES {
            return Ok(None);
        }
        let mut batches = std::mem::take(buffered_batches);
        let mut rows = std::mem::take(buffered_rows);
        *buffered_est_bytes = 0;
        // Keep the trailing slice for the next driver, unless byte pressure calls for
        // an early flush. Only the final input batch can cross this boundary in normal use.
        let left = rows % groups.rows_per_group;
        if left > 0 && rows >= groups.rows_per_group {
            let mut remaining = left;
            while remaining > 0 {
                let tail = batches.pop().expect("nonempty buffered group");
                let count = remaining.min(tail.num_rows);
                let split = tail.num_rows - count;
                buffered_batches.push(tail.slice(split, count));
                if split > 0 {
                    batches.push(tail.slice(0, split));
                }
                remaining -= count;
            }
            buffered_batches.reverse();
            *buffered_est_bytes = buffered_batches.iter().map(estimate_batch_bytes).sum();
            *buffered_rows = left;
            rows -= left;
        }
        Ok(Some(groups.task(batches, rows)))
    }

    pub(crate) fn finish_parallel(&mut self) -> exn::Result<Output, IoError> {
        let WriterState::Parallel {
            mut groups,
            batches,
            rows,
            ..
        } = std::mem::replace(&mut self.state, WriterState::Failed)
        else {
            unreachable!("parallel writer initialized");
        };
        if rows > 0 {
            groups.task(batches, rows)()?;
        }
        let owned = Arc::try_unwrap(groups.commit)
            .map_err(|_| IoError::internal("Parquet producers still active at finish"))?;
        let state = owned.state.into_inner();
        if state.failed || state.next != groups.assigned {
            exn::bail!(IoError::data_corruption("Incomplete Parquet row groups"));
        }
        match state.file.expect("all producers finished") {
            GroupFile::Remote(f) => Ok(Output::Remote(Box::new(f))),
            GroupFile::File(f) => f.into_inner().map(Output::File),
            GroupFile::Memory(f) => f.into_inner().map(Output::Memory),
        }
        .map_err(|e| exn::Exn::new(parquet_error(e)))
    }
}
