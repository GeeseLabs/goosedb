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

use goose_io::PreadFile;
use goose_io::test_utils::local_scan::*;
use goose_io::test_utils::uring::DIRECT_MIN_FILE_BYTES;
use goose_io::test_utils::uring::uring_unavailable;

fn with_local_io<T>(mode: &str, f: impl FnOnce() -> T) -> T {
    let context = goose_ir::GlobalContext::builder_from_host()
        .env("GOOSE_LOCAL_IO", mode)
        .build();
    let _guard = context.enter();
    f()
}

/// A scan with no driver, no file or `GOOSE_LOCAL_IO=pread` acquires no ring.
#[test]
fn acquire_for_files_declines_without_drivers_files_or_uring_mode() {
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file()
        .set_len(DIRECT_MIN_FILE_BYTES + 4096)
        .unwrap();
    let pread = PreadFile::open(file.path()).unwrap();

    with_local_io("uring_buffered", || {
        assert!(LocalUringDriver::acquire_for_files([&pread], 0).is_empty());
        assert!(LocalUringDriver::acquire_for_files(std::iter::empty(), 2).is_empty());
        let drivers = LocalUringDriver::acquire_for_files([&pread], 2);
        assert!(drivers.len() <= 2);
        if uring_unavailable() {
            assert!(drivers.is_empty());
        }
    });
    for mode in ["pread", "off"] {
        with_local_io(mode, || {
            assert!(LocalUringDriver::acquire_for_files([&pread], 2).is_empty());
        });
    }
}

/// A driver ignores handles it did not create and reads on demand without a prefetch.
#[test]
fn driver_ignores_absent_and_foreign_handles() {
    let file = tempfile::NamedTempFile::new().unwrap();
    file.as_file().set_len(4096).unwrap();
    let pread = PreadFile::open(file.path()).unwrap();
    with_local_io("uring_buffered", || {
        for driver in LocalUringDriver::acquire_for_files([&pread], 1) {
            assert!(driver.reap_handle(None).unwrap().is_none());
            assert!(driver.reap_handle(Some(Box::new(7_u32))).unwrap().is_none());
            driver.discard_handle(Box::new("foreign"));
            assert!(driver.prefetch_ranges(&pread, Vec::new(), 4096).is_none());
        }
    });
}
