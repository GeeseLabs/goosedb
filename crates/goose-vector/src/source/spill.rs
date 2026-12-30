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

use goose_ir::Schema;

use crate::batch::RowVector;
use crate::source::error::IoError;
use crate::source::error::WireGrantEntry;
use crate::source::scan::TableSource;
use crate::source::sink::SinkRuntime;

/// Streaming writer for one operator spill file (external sort run, radix agg partition, or
/// Grace hash-join partition).
pub trait SpillFileWriter: Send {
    /// Bytes held between writes by the output buffer, encoder scratch and frame index.
    /// Used on a forced spill to discount retained memory from the amount released.
    fn retained_bytes(&self) -> usize;

    /// Encodes, compresses, and appends `batch` to this spill file, returning compressed on-disk
    /// bytes written for this batch.
    fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError>;

    /// Appends the rows in order. A sequential consumer may receive several
    /// smaller batches when encoding a single frame would exceed the budget.
    fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
        self.write_batch(batch)
    }

    /// Stores an opaque shuffle chunk as one indexed record. Row-only spill
    /// implementations can carry it as a binary value without mounting it.
    fn write_wire_chunk(&mut self, bytes: &[u8]) -> exn::Result<u64, IoError> {
        let schema = Arc::new(Schema::new(vec![goose_ir::Field::new(
            "frame",
            goose_ir::DataType::Binary,
            false,
        )]));
        let column = crate::Vector::new_constant(goose_ir::ScalarValue::Binary(bytes.to_vec()), 1);
        let batch = RowVector::new(schema, vec![column]).map_err(IoError::from_vector)?;
        self.write_batch(&batch)
    }

    /// Flushes and seals this spill file, returning a thread-safe random/sequential reader.
    fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError>;
}

/// Coalesced span of one or more wire chunks read in a single positional I/O call.
pub struct WireChunkSpan {
    pub bytes: Vec<u8>,
    pub ranges: Vec<std::ops::Range<usize>>,
}

/// Thread-safe random/sequential reader over a finalized operator spill file.
pub trait SpillFileReader: Send + Sync {
    fn num_batches(&self) -> usize;
    /// Exact number of rows in the decoded batch, when indexed.
    fn batch_rows(&self, _idx: usize) -> Option<usize> {
        None
    }
    /// Uncompressed frame length from the file index, if available without reading its data.
    fn decoded_batch_bytes(&self, _idx: usize) -> Option<usize> {
        None
    }
    /// Peak frame and decoder buffer bytes, when the reader can determine them in advance.
    fn read_working_bytes(&self, idx: usize) -> Option<usize> {
        self.decoded_batch_bytes(idx)
            .map(|size| size.saturating_mul(2))
    }
    fn read_batch(&self, idx: usize) -> exn::Result<RowVector, IoError>;

    /// Reads an opaque record written by `write_wire_chunk`.
    fn read_wire_chunk(&self, idx: usize) -> exn::Result<Vec<u8>, IoError> {
        let batch = self.read_batch(idx)?;
        if batch.num_rows == 1
            && batch.columns.len() == 1
            && let goose_ir::ScalarValue::Binary(bytes) = batch.column(0).get_scalar(0)
        {
            return Ok(bytes);
        }
        exn::bail!(IoError::data_corruption("Invalid spilled wire chunk"))
    }

    /// Reads multiple opaque records written by `write_wire_chunk`, coalescing contiguous
    /// or nearby on-disk ranges into zero-copy spans when supported by the backing reader.
    fn read_wire_chunks(&self, indices: &[usize]) -> exn::Result<Vec<WireChunkSpan>, IoError> {
        let mut out = Vec::with_capacity(indices.len());
        for &idx in indices {
            let bytes = self.read_wire_chunk(idx)?;
            let len = bytes.len();
            out.push(WireChunkSpan {
                bytes,
                ranges: std::iter::once(0..len).collect(),
            });
        }
        Ok(out)
    }
}

/// Per-query operator spill runtime with RAII directory cleanup on `Drop`.
pub trait SpillRuntime: Send + Sync {
    fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError>;
    fn bytes_spilled(&self) -> u64;
    fn files_created(&self) -> u64;
    /// Current live bytes resident on disk across open spill files (decremented on `Drop`).
    fn live_bytes(&self) -> u64 {
        0
    }
    /// Returns `(used_bytes, capacity_bytes)` for the local spill volume or quota when bounded,
    /// allowing shuffle reservoirs to overflow to object storage once local disk usage reaches
    /// its 80% threshold before hitting `ENOSPC`.
    fn local_disk_usage(&self) -> Option<(u64, u64)> {
        None
    }
}

/// Pluggable worker-side storage provider for decoding self-contained stage scan descriptors,
/// running sinks, and executing compaction tasks without coupling `goose-exec` to `goose-io`.
pub trait WorkerStorageProvider: SinkRuntime {
    /// Decodes a stage scan source. When `replay_off_owner` is `true`, replays may reuse
    /// immutable data while protecting the receiving worker's resident scans.
    fn decode_stage_source(
        &self,
        name: &str,
        schema: &Schema,
        payload: &[u8],
        credentials: Vec<WireGrantEntry>,
        replay_off_owner: bool,
    ) -> exn::Result<Arc<dyn TableSource>, IoError>;

    /// Builds a stage-scoped [`SinkRuntime`] parameterized with the Coordinator-supplied sink
    /// credentials for a distributed sink stage.
    fn sink_runtime_with_credentials(
        &self,
        _credentials: Vec<WireGrantEntry>,
    ) -> exn::Result<Option<Arc<dyn SinkRuntime>>, IoError> {
        Ok(None)
    }

    fn execute_compaction_task_json(&self, task_json: &[u8]) -> exn::Result<Vec<u8>, IoError>;
}

thread_local! {
    static PREFETCH_LIMIT: std::cell::Cell<usize> = const { std::cell::Cell::new(usize::MAX) };
}

/// Scoped cap inherited by prefetch hubs built during synchronous scan planning.
pub struct PrefetchLimit(usize, std::marker::PhantomData<std::rc::Rc<()>>);

impl PrefetchLimit {
    pub fn enter(bytes: usize) -> Self {
        Self(
            PREFETCH_LIMIT.replace(bytes.min(Self::current())),
            std::marker::PhantomData,
        )
    }
    pub fn current() -> usize {
        PREFETCH_LIMIT.get()
    }
}

impl Drop for PrefetchLimit {
    fn drop(&mut self) {
        PREFETCH_LIMIT.set(self.0);
    }
}
