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

//! Table-source traits, custom `FormatDriver` SPI, dataset/Hive layout discovery, Parquet, Avro,
//! CSV/TSV/JSONL readers and encoders, and Apache Arrow IPC / C Data Interface interoperability.

pub(crate) mod adaptive_encoder;
pub(crate) mod arrow_batch;
pub mod arrow_ffi;
pub mod arrow_ipc;
pub(crate) mod avro_source;
pub mod dataset_layout;
pub mod format_spi;
pub mod glob_hive;
pub(crate) mod local_scan;
pub(crate) mod parquet_reader;
pub(crate) mod parquet_variant;
pub(crate) mod parquet_writer;
pub(crate) mod range_source;
pub(crate) mod stage_scan;
pub mod table_source;
pub(crate) mod text_source;
pub(crate) mod text_stream;
