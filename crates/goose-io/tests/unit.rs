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

    mod arrow_batch;
    mod arrow_ffi;
    mod arrow_ipc;
    mod auth;
    mod cache_degradation;
    mod credentials;
    mod glob_hive;
    mod global;
    mod goose_fetch_rows;
    mod goose_nested_and_dict_rle;
    mod http_client;
    mod io_channel;
    mod io_scheduler;
    mod local_scan;
    mod object_store;
    mod parquet_reader;
    mod percent;
    mod policy;
    mod pread;
    mod prefetch;
    mod range_source;
    mod scan_agg;
    mod spill;
    mod uring;
    mod windows_file;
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
