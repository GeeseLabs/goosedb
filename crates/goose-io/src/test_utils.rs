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

//! Internal hooks re-exported exclusively under the `test-utils` feature for
//! unit tests in `tests/unit.rs`. Default production builds never compile this
//! module.

mod caching_hooks;
mod formats;
pub mod iceberg;
mod storage;

pub use caching_hooks::auth;
pub use caching_hooks::aws_credentials;
pub use caching_hooks::caching;
pub use caching_hooks::credentials;
pub use caching_hooks::delegation;
pub use caching_hooks::global;
pub use caching_hooks::http_client;
pub use caching_hooks::policy;
pub use caching_hooks::secrets;
pub use formats::adaptive_encoder;
pub use formats::arrow_batch;
pub use formats::arrow_ffi;
pub use formats::dirty_parquet;
pub use formats::glob_hive;
pub use formats::goose_db;
pub use formats::parquet_reader;
pub use formats::parquet_variant;
pub use formats::prefetch;
pub use formats::text_source;
pub use formats::text_stream;
pub use storage::cached_reader;
pub use storage::io_channel;
pub use storage::io_scheduler;
pub use storage::local_io;
pub use storage::local_scan;
pub use storage::location;
pub use storage::object_store;
pub use storage::opendal_store;
pub use storage::pread;
pub use storage::range_source;
pub use storage::shuffle_store;
pub use storage::sink;
pub use storage::spill;
pub use storage::stage_scan;
pub use storage::table_source;
pub use storage::uring;
pub use storage::windows_file;
