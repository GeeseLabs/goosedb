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

use goose_exec::distributed::cluster::StageRoster;

#[test]
fn stage_roster_opened_partitioned_separates_lost_workers_for_clear_job() {
    let initial = vec![
        "127.0.0.1:41001".to_owned(),
        "127.0.0.1:41002".to_owned(),
        "127.0.0.1:41003".to_owned(),
    ];
    let roster = StageRoster::new(&initial, None);
    {
        let mut members = roster.members.lock();
        members.lost.insert("127.0.0.1:41002".to_owned());
    }

    let (live, lost) = roster.opened_partitioned();
    assert_eq!(
        live,
        vec!["127.0.0.1:41001".to_owned(), "127.0.0.1:41003".to_owned()]
    );
    assert_eq!(lost, vec!["127.0.0.1:41002".to_owned()]);
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn direct_tcp_connect_enables_so_keepalive() {
    use std::ffi::c_int;
    use std::ffi::c_void;
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;
    use std::os::fd::RawFd;

    #[cfg(target_os = "linux")]
    const SOL_SOCKET: c_int = 1;
    #[cfg(target_os = "linux")]
    const SO_KEEPALIVE: c_int = 9;
    #[cfg(target_os = "macos")]
    const SOL_SOCKET: c_int = 0xffff;
    #[cfg(target_os = "macos")]
    const SO_KEEPALIVE: c_int = 0x0008;

    unsafe extern "C" {
        fn getsockopt(
            socket: RawFd,
            level: c_int,
            name: c_int,
            value: *mut c_void,
            option_len: *mut u32,
        ) -> c_int;
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let accept_thread = std::thread::spawn(move || listener.accept().unwrap());

    let stream = goose_exec::distributed::transport::connect(&addr).unwrap();
    let _server = accept_thread.join().unwrap();

    let mut enabled: c_int = 0;
    let mut len = std::mem::size_of::<c_int>() as u32;
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_SOCKET,
            SO_KEEPALIVE,
            (&mut enabled as *mut c_int).cast::<c_void>(),
            &mut len,
        )
    };
    assert_eq!(rc, 0, "getsockopt(SO_KEEPALIVE) must succeed");
    assert_ne!(
        enabled, 0,
        "direct TCP coordinator/worker sockets must enable SO_KEEPALIVE"
    );
}

#[test]
fn stage_sessions_push_distinguishes_closed_full_and_spawn_failed() {
    use std::sync::Arc;

    use goose_exec::distributed::protocol::WireMessage;
    use goose_exec::distributed::stage_sessions::QueuePushError;
    use goose_exec::distributed::stage_sessions::StageSessions;
    use goose_ir::ErrorCode;
    use parking_lot::Condvar;
    use parking_lot::Mutex;

    let gate = Arc::new((Mutex::new((false, false)), Condvar::new()));
    let gate_worker = Arc::clone(&gate);
    let sessions = StageSessions::new(1, 0, move |_item: usize| {
        let (lock, cv) = &*gate_worker;
        let mut st = lock.lock();
        st.0 = true;
        cv.notify_all();
        while !st.1 {
            cv.wait(&mut st);
        }
    });

    // First item occupies the single session slot.
    sessions.push(1).unwrap();
    {
        let (lock, cv) = &*gate;
        let mut st = lock.lock();
        while !st.0 {
            cv.wait(&mut st);
        }
    }

    // Second item hits `Full` -> maps to ErrorCode::QuotaExceeded.
    let err_full = sessions
        .push(2)
        .expect_err("saturated StageSessions must fail with Full");
    assert!(matches!(err_full, QueuePushError::Full(2)));
    let (item, wire_full) = err_full.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 2);
    assert!(matches!(
        wire_full,
        WireMessage::Error {
            code: ErrorCode::QuotaExceeded,
            ..
        }
    ));

    // Release and close -> subsequent push hits `Closed` -> maps to retryable ErrorCode::Transport.
    {
        let (lock, cv) = &*gate;
        lock.lock().1 = true;
        cv.notify_all();
    }
    sessions.close();
    let err_closed = sessions
        .push(3)
        .expect_err("stopped StageSessions must fail with Closed");
    assert!(matches!(err_closed, QueuePushError::Closed(3)));
    let (item, wire_closed) = err_closed.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 3);
    assert!(matches!(
        wire_closed,
        WireMessage::Error {
            code: ErrorCode::Transport,
            ..
        }
    ));

    // SpawnFailed maps to retryable ErrorCode::Transport preserving the OS error message.
    let err_spawn = QueuePushError::SpawnFailed {
        item: 4usize,
        source: std::io::Error::from(std::io::ErrorKind::WouldBlock),
    };
    let (item, wire_spawn) = err_spawn.into_item_and_wire_error("Worker request queue");
    assert_eq!(item, 4);
    match wire_spawn {
        WireMessage::Error { code, message, .. } => {
            assert_eq!(code, ErrorCode::Transport);
            assert!(
                message.contains("Failed to spawn worker stage thread"),
                "unexpected message: {message}"
            );
        }
        other => panic!("expected WireMessage::Error, got {other:?}"),
    }
}
