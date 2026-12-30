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

//! Pure I/O-agnostic scan source, extensible morsel, and sink/storage provider traits.
//!
//! Keeping these traits in `goose-vector` (which depends only on `goose-ir`, `exn`, and
//! `macroweave`) decouples `goose-exec` from `goose-io` so the execution engine remains
//! synchronous and completely free of `tokio`, `serde`, `arrow-*`, `parquet`, `opendal`, and
//! `cache2`.

use std::path::PathBuf;

mod error;
mod scan;
mod sink;
mod spill;

pub use error::ColumnEndpoints;
pub use error::IoError;
pub use error::STAGE_SOURCE_KIND_IO;
pub use error::STAGE_SOURCE_KIND_MEMORY;
pub use error::WireGrantEntry;
pub use error::redact_wire_uri;
pub use scan::CustomMorsel;
pub use scan::FileOwners;
pub use scan::IoMorsel;
pub use scan::IoSignalWaker;
pub use scan::IoWakeSignal;
pub use scan::LocalScanPrefetcher;
pub use scan::MemoryMorsel;
pub use scan::MemoryTableSource;
pub use scan::MorselBatchCursor;
pub use scan::MorselCursor;
pub use scan::MorselIoState;
pub use scan::MorselPoll;
pub use scan::PlannedFilePruning;
pub use scan::ScanAggAdjOp;
pub use scan::ScanAggOp;
pub use scan::ScanAggSpec;
pub use scan::ScanAggStateKind;
pub use scan::ScanMorsels;
pub use scan::ScanPlanRequest;
pub use scan::ScanPlanStats;
pub use scan::SplitSkipCheck;
pub use scan::SplitSortBounds;
pub use scan::TableSource;
pub use scan::VariantLeaf;
pub use sink::ShuffleRangePrefetcher;
pub use sink::ShuffleRangeRequest;
pub use sink::ShuffleRangeResult;
pub use sink::ShuffleRequestObserver;
pub use sink::ShuffleSegmentId;
pub use sink::ShuffleSegmentWriter;
pub use sink::ShuffleStore;
pub use sink::SinkCommitInfo;
pub use sink::SinkDriverWriter;
pub use sink::SinkEncodeTask;
pub use sink::SinkIoWait;
pub use sink::SinkMemoryReservation;
pub use sink::SinkMemoryReservations;
pub use sink::SinkRuntime;
pub use sink::WireChunkCompression;
pub use sink::WireColumnCodec;
pub use sink::WireColumnEncoding;
pub use sink::install_wire_chunk_compression;
pub use sink::install_wire_chunk_compression_for_host;
pub use sink::wire_chunk_compression;
pub use sink::wire_chunk_compression_for_host;
pub use spill::PrefetchLimit;
pub use spill::SpillFileReader;
pub use spill::SpillFileWriter;
pub use spill::SpillRuntime;
pub use spill::WireChunkSpan;
pub use spill::WorkerStorageProvider;

/// Resident storage metadata. Keys and locations are unredacted and must be
/// checked against the session policy before use.
#[derive(Clone, Copy)]
pub enum TableStorage<'a> {
    /// If encoded for a worker, the payload uses the memory table codec.
    /// Wrappers forwarding a memory stage payload must forward this variant.
    Memory,
    Sample,
    External,

    Parquet {
        keys: &'a [String],
        paths: &'a [PathBuf],
    },
    Goose(&'a [String]),
    Avro(&'a [String]),
    Csv(&'a [String]),
    Tsv(&'a [String]),
    Jsonl(&'a [String]),

    Iceberg {
        location: &'a str,
        metadata_location: Option<&'a str>,
        active_snapshot_id: Option<i64>,
        current_snapshot_id: Option<i64>,
        format_version: i32,
    },
}

impl<'a> TableStorage<'a> {
    pub fn format_name(self) -> &'static str {
        match self {
            Self::Memory => "memory",
            Self::Sample => "sample",
            Self::External => "external",
            Self::Parquet { .. } => "parquet",
            Self::Goose(_) => "goose",
            Self::Avro(_) => "avro",
            Self::Csv(_) => "csv",
            Self::Tsv(_) => "tsv",
            Self::Jsonl(_) => "jsonl",
            Self::Iceberg { .. } => "iceberg",
        }
    }

    /// Directly bound files. Iceberg resolves its files through manifests.
    pub fn keys(self) -> &'a [String] {
        match self {
            Self::Parquet { keys, .. }
            | Self::Goose(keys)
            | Self::Avro(keys)
            | Self::Csv(keys)
            | Self::Tsv(keys)
            | Self::Jsonl(keys) => keys,
            Self::Memory | Self::Sample | Self::External | Self::Iceberg { .. } => &[],
        }
    }
}
