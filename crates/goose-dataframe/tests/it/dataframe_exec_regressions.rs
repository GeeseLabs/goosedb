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

use std::ptr;
use std::sync::mpsc;
use std::time::Duration;

use goose_dataframe::Database;
use goose_dataframe::ffi::*;
use goose_ir::ErrorCode;

#[test]
fn c_abi_rejects_unknown_sizes_before_accessing_the_tail() {
    assert!(include_str!("../../include/goose.h").contains("#define GOOSE_ABI_VERSION 1"));
    // SAFETY: The version is static. All pointers are live and size words are initialized.
    unsafe {
        assert_eq!(
            std::ffi::CStr::from_ptr(goose_version()).to_bytes(),
            env!("CARGO_PKG_VERSION").as_bytes()
        );
        let session = goose_session_open(ptr::null_mut(), ptr::null(), ptr::null_mut());
        assert!(!session.is_null());
        for size in [0, size_of::<usize>(), usize::MAX] {
            let mut error = ptr::null();
            let mut options: GooseSessionOptions = std::mem::zeroed();
            options.struct_size = size;
            assert!(goose_session_open(ptr::null_mut(), &options, &mut error).is_null());
            assert!(!error.is_null());
            assert!(
                std::ffi::CStr::from_ptr(error)
                    .to_str()
                    .unwrap()
                    .contains("struct_size")
            );
            let mut progress: GooseProgress = std::mem::zeroed();
            progress.struct_size = size;
            progress.phase = u32::MAX;
            assert_eq!(goose_session_progress(session, &mut progress), -1);
            assert_eq!(progress.phase, u32::MAX);
        }
        goose_session_close(session);
    }
}

#[test]
fn cancel_releases_output_while_reader_holds_stream_lock() {
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    let mut stream = session
        .query("SELECT * FROM generate_series(1, 1000000)", &[])
        .unwrap();
    assert!(stream.next_batch().unwrap().is_some());
    std::thread::scope(|scope| {
        stream.with_locked_stream_for_test(|pool| {
            let wait_for = |condition: fn(usize) -> bool| {
                for _ in 0..2000 {
                    if condition(pool.reserved_bytes()) {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(1));
                }
                panic!("Unexpected reserved bytes: {}", pool.reserved_bytes());
            };
            wait_for(|bytes| bytes > 0);
            let (done, completed) = mpsc::channel();
            scope.spawn(move || {
                session.cancel();
                done.send(()).unwrap();
            });
            completed.recv_timeout(Duration::from_secs(2)).unwrap();
            wait_for(|bytes| bytes == 0);
        });
    });
    assert_eq!(stream.next_batch().unwrap_err().code, ErrorCode::Cancelled);
}

#[test]
fn session_and_stream_cancellation_are_reported_before_eof() {
    let db = Database::open("", Default::default()).unwrap();
    let session = db.session(Default::default()).unwrap();
    for replace in [false, true] {
        let mut stream = session
            .query("SELECT * FROM generate_series(1, 1000000)", &[])
            .unwrap();
        assert!(stream.next_batch().unwrap().is_some());
        if replace {
            session
                .query("SELECT 1", &[])
                .unwrap()
                .collect_with_profile()
                .unwrap();
            assert!(stream.next_batch().unwrap().is_some());
            stream.cancel_handle().cancel();
        } else {
            session.cancel();
            assert_eq!(session.progress().phase, "cancelled");
        }
        assert_eq!(
            stream.collect_with_profile().unwrap_err().code,
            ErrorCode::Cancelled
        );
    }
}
