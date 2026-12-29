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

mod unit {
    pub(crate) mod request_log;

    mod adaptive_encoder;
    mod arrow_batch;
    mod arrow_ffi;
    mod arrow_ipc;
    mod auth;
    mod avro_source;
    mod aws_credentials;
    mod cache_degradation;
    mod cached_reader;
    mod caching;
    mod credentials;
    mod dataset_layout;
    mod delegation;
    mod glob_hive;
    mod global;
    mod goose_db;
    mod http_client;
    mod iceberg;
    mod io_channel;
    mod io_scheduler;
    mod local_io;
    mod local_scan;
    mod location;
    mod mounts;
    mod object_store;
    mod opendal_store;
    mod parquet_reader;
    mod parquet_variant;
    mod percent;
    mod policy;
    mod pread;
    mod prefetch;
    mod range_source;
    mod secrets;
    mod shuffle_store;
    mod sink;
    mod spill;
    mod stage_scan;
    mod storage_provider;
    mod text_source;
    mod uring;
    mod windows_file;
    mod workspace;
}

pub(crate) fn replace_with_matching_times(path: &std::path::Path, replacement: &std::path::Path) {
    #[cfg(windows)]
    use std::os::windows::fs::FileTimesExt;

    let original = std::fs::metadata(path).unwrap();
    let times = std::fs::FileTimes::new().set_modified(original.modified().unwrap());
    #[cfg(windows)]
    let times = times.set_created(original.created().unwrap());
    std::fs::File::options()
        .write(true)
        .open(replacement)
        .unwrap()
        .set_times(times)
        .unwrap();
    std::fs::rename(replacement, path).unwrap();
    let current = std::fs::metadata(path).unwrap();
    assert_eq!(current.len(), original.len());
    assert_eq!(current.modified().unwrap(), original.modified().unwrap());
    #[cfg(windows)]
    assert_eq!(current.created().unwrap(), original.created().unwrap());
}
