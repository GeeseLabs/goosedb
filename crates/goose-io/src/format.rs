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

pub mod adaptive_encoder;
pub mod arrow_batch;
pub mod arrow_ffi;
pub mod arrow_ipc;
pub mod avro_source;
pub mod coalesce;
pub mod dataset_layout;
pub mod glob_hive;
pub mod goose_db;
pub mod local_scan;
pub mod nested_arrow;
pub mod parquet_reader;
pub mod parquet_variant;
pub mod parquet_writer;
pub mod range_source;
pub mod scan_agg;
pub mod scan_cursor;
pub mod stage_scan;
pub mod table_source;
pub mod text_source;
pub mod text_stream;
