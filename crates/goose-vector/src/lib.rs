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

//! 64-byte-aligned columnar vectors (`Flat`, `Dictionary`, `Constant`), `StringView`,
//! `VariantSlice` arena storage, lazy `SelectivityVector` bitmaps, zero-copy `GooseFrame` wire and
//! spill framing, runtime filters, and I/O-agnostic storage/sink/spill traits (`source`).

mod container_memory;
mod deadline;
mod dispatch;
pub mod eval_memory;
pub mod io_scheduler;
mod scan_budget;
mod spill_workspace;
pub use container_memory::ContainerMemory;
pub use container_memory::QueryMemoryLimitGuard;
pub use container_memory::RetainedBuffer;
pub use deadline::QueryDeadline;
pub use scan_budget::FragmentAttempt;
pub use scan_budget::NO_FLOW_OP;
pub use scan_budget::QueryCpuScope;
pub use scan_budget::ReadLimiter;
pub use scan_budget::ReadLimits;
pub use scan_budget::RemoteScanCharge;
pub use scan_budget::ScanBudgetScope;
pub use scan_budget::ScanByteBudget;
pub use scan_budget::ScanInventory;
pub use scan_budget::ScanOccurrences;
pub use scan_budget::ScanPass;
pub use scan_budget::ShardSnapshot;
pub use scan_budget::ThreadCpuSnapshot;
pub use scan_budget::ThreadFlowOpGuard;
pub use scan_budget::WorkerScanSnapshot;
pub use scan_budget::current_thread_flow_op;
pub use scan_budget::enter_thread_flow_op;
pub use scan_budget::flush_active_query_cpu;
pub use scan_budget::maybe_flush_active_query_cpu;
#[cfg(feature = "test-utils")]
pub use spill_workspace::DEFAULT_SPILL_SLOTS;
#[cfg(feature = "test-utils")]
pub use spill_workspace::SpillAction;
#[cfg(feature = "test-utils")]
pub use spill_workspace::SpillEvent;
pub use spill_workspace::SpillPermit;
pub use spill_workspace::SpillWorkspace;
#[cfg(feature = "test-utils")]
pub use spill_workspace::SpillWorkspaceCore;
#[cfg(feature = "test-utils")]
pub use spill_workspace::SpillWorkspaceSnapshot;
pub use spill_workspace::SpillWriterCharge;
#[cfg(feature = "test-utils")]
pub use spill_workspace::TicketId;
#[cfg(feature = "test-utils")]
pub use spill_workspace::TraceFrame;
#[cfg(feature = "test-utils")]
pub use spill_workspace::TraceViolation;
#[cfg(feature = "test-utils")]
pub use spill_workspace::WaiterEntry;
#[cfg(feature = "test-utils")]
pub use spill_workspace::check_trace;
#[cfg(feature = "test-utils")]
pub use spill_workspace::check_trace_quiescent;
#[cfg(feature = "test-utils")]
pub use spill_workspace::export_trace_jsonl;
#[cfg(feature = "test-utils")]
pub use spill_workspace::export_trace_jsonl_with_data_pool_brackets;
pub(crate) mod batch;
pub mod bitmap;
pub mod buffer;
mod builder;
pub use builder::ColumnBuilder;
pub use builder::FixedColumnBuilder;
pub use builder::FixedColumnRef;
pub mod concrete;
pub mod error;
pub(crate) mod frame;
mod min_max;
pub use min_max::min_max;
pub mod runtime_filter;
pub(crate) mod serialize;
pub mod source;
pub mod vector;

pub use batch::RowVector;
pub use bitmap::Bitmap;
pub use bitmap::MAX_U16_SELECTION_LEN;
pub use bitmap::MutableBitmap;
pub use bitmap::SelectivityVector;
pub use buffer::AlignedBuffer;
pub use buffer::AlignedSlab;
pub use buffer::CACHE_LINE_ALIGN;
pub use buffer::MutableAlignedSlab;
pub use buffer::MutableBuffer;
pub use concrete::BooleanType;
pub use concrete::ConcreteDatum;
pub use concrete::ConcreteDatumRef;
pub use concrete::ConcreteFlatVectorBuilder;
pub use concrete::ConcreteFlatView;
pub use concrete::ConcreteType;
pub use concrete::DataRange;
pub use concrete::Date32;
pub use concrete::Date32Type;
pub use concrete::Decimal128;
pub use concrete::Decimal128Type;
pub use concrete::DecimalMeta;
pub use concrete::Float32;
pub use concrete::Float32Type;
pub use concrete::Float64;
pub use concrete::Float64Type;
pub use concrete::InfallibleFlatVectorBuilder;
pub use concrete::Int32;
pub use concrete::Int32Type;
pub use concrete::Int64;
pub use concrete::Int64Type;
pub use concrete::NullRange;
pub use concrete::OrderedF32;
pub use concrete::OrderedF64;
pub use concrete::TimestampMicros;
pub use concrete::TimestampMicrosType;
pub use concrete::Utf8FlatView;
pub use concrete::Utf8Type;
pub use concrete::VariantType;
pub use concrete::VectorView;
pub use error::VectorError;
pub use error::report_from_exn_frame;
pub use frame::ColEncodeReport;
pub use frame::FrameEncodeOutcome;
pub use frame::GOOSE_FRAME_FLAG_COLUMN_ENCODED;
pub use frame::GOOSE_FRAME_HEADER_LEN;
pub use frame::GOOSE_FRAME_MAGIC;
pub use frame::GOOSE_FRAME_VERSION;
pub use frame::GooseFrame;
pub use macroweave;
pub use runtime_filter::BloomFilter;
pub use runtime_filter::EXACT_BITSET_MAX_SPAN;
pub use runtime_filter::IntFilterWidth;
pub use runtime_filter::IntMembership;
pub use runtime_filter::RuntimeFilter;
pub use runtime_filter::RuntimeFilterKind;
pub use runtime_filter::exact_bitset_allowed_with_budget;
pub use serialize::COLUMN_ENCODED_CHUNK_FLAG;
pub use serialize::COMPRESSED_CHUNK_FLAG;
pub use serialize::RowVectorChunkEncoder;
pub use serialize::decode_row_vector_chunk;
pub use serialize::decode_row_vector_chunk_with_codec;
#[cfg(feature = "test-utils")]
pub use serialize::encode_row_vector_chunk;
#[cfg(feature = "test-utils")]
pub use serialize::encode_row_vector_chunk_compressed;
pub use serialize::row_vector_chunk_decode_reservation;
#[cfg(feature = "test-utils")]
pub use serialize::try_encode_row_vector_chunk_compressed;
pub use source::ColumnEndpoints;
pub use source::CustomMorsel;
pub use source::IoError;
pub use source::IoMorsel;
pub use source::IoSignalWaker;
pub use source::IoWakeSignal;
pub use source::LocalScanPrefetcher;
pub use source::MemoryMorsel;
pub use source::MemoryTableSource;
pub use source::MorselBatchCursor;
pub use source::MorselCursor;
pub use source::MorselIoState;
pub use source::MorselPoll;
pub use source::PrefetchLimit;
pub use source::STAGE_SOURCE_KIND_IO;
pub use source::STAGE_SOURCE_KIND_MEMORY;
pub use source::ScanAggAdjOp;
pub use source::ScanAggOp;
pub use source::ScanAggSpec;
pub use source::ScanAggStateKind;
pub use source::ScanMorsels;
pub use source::ScanPlanRequest;
pub use source::ScanPlanStats;
pub use source::ShuffleRangePrefetcher;
pub use source::ShuffleRangeRequest;
pub use source::ShuffleRangeResult;
pub use source::ShuffleSegmentId;
pub use source::ShuffleSegmentWriter;
pub use source::ShuffleStore;
pub use source::SinkCommitInfo;
pub use source::SinkDriverWriter;
pub use source::SinkEncodeTask;
pub use source::SinkMemoryReservation;
pub use source::SinkMemoryReservations;
pub use source::SinkRuntime;
pub use source::SpillFileReader;
pub use source::SpillFileWriter;
pub use source::SpillRuntime;
pub use source::SplitSkipCheck;
pub use source::SplitSortBounds;
pub use source::TableSource;
pub use source::VariantLeaf;
pub use source::WireChunkCompression;
pub use source::WireChunkSpan;
pub use source::WireColumnCodec;
pub use source::WireColumnEncoding;
pub use source::WireGrantEntry;
pub use source::WorkerStorageProvider;
pub use source::install_wire_chunk_compression;
pub use source::install_wire_chunk_compression_for_host;
pub use source::redact_wire_uri;
pub use source::wire_chunk_compression;
pub use source::wire_chunk_compression_for_host;
pub use vector::BinaryView;
pub use vector::BinaryViewBuilder;
pub use vector::ConstantVector;
pub use vector::DecodedRow;
pub use vector::DictionaryVector;
pub use vector::FlatVector;
pub use vector::StringBuffer;
pub use vector::StringView;
pub use vector::StringViewBuilder;
pub use vector::VariantSlice;
pub use vector::VariantVectorBuilder;
pub use vector::Vector;
pub use vector::VectorIdentity;
