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

use std::io;

use goose_io::test_utils::windows_file::*;
use goose_ir::hash::Xxh3_64;

#[test]
fn native_and_fallback_identities_with_identical_numeric_payloads_do_not_collide() {
    let native = WindowsFileId::FileId128 {
        volume: 0x1234_5678,
        id: u128::from(0xDEAD_BEEF_u64).to_le_bytes(),
    };
    let fallback = fallback_identity_from_raw(0x1234_5678, 0, 0xDEAD_BEEF)
        .expect("non-zero fallback identity");

    assert_ne!(native, fallback);

    let mut h1 = Xxh3_64::new();
    native.update_hash(&mut h1);
    let mut h2 = Xxh3_64::new();
    fallback.update_hash(&mut h2);
    assert_ne!(h1.digest(), h2.digest());
}

#[test]
fn fallback_gate_only_allows_unsupported_info_class_errors() {
    for code in [1, 50, 87, 120] {
        assert!(is_file_id_info_unsupported(&io::Error::from_raw_os_error(
            code
        )));
    }
    for code in [2, 5, 6, 32, 1117] {
        assert!(!is_file_id_info_unsupported(&io::Error::from_raw_os_error(
            code
        )));
    }
    assert!(!is_file_id_info_unsupported(&io::Error::other(
        "non-os error"
    )));
}

#[test]
fn fallback_rejects_zero_volume_and_zero_index() {
    let err = fallback_identity_from_raw(0, 0, 0).expect_err("all-zero fallback must fail");
    assert_eq!(err.kind(), io::ErrorKind::Unsupported);
}

#[cfg(windows)]
#[test]
fn metadata_handle_opens_directories_without_auth_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let handle = open_metadata_handle(dir.path()).expect("open directory metadata handle");
    assert!(handle.metadata().expect("metadata").is_dir());
}
