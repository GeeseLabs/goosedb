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

use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::thread;
use std::time::Duration;

use fastant::Instant;

use super::*;

#[test]
fn idle_reactor_does_not_busy_poll_with_silent_keepalive_sockets() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let shutdown = Arc::new(AtomicBool::new(false));
    let poll_count = Arc::new(AtomicUsize::new(0));
    let (idle_return, mut idle_rx) = IdleReturn::channel(64).unwrap();
    let ready_queue = Arc::new(ReadyQueue::new(64));

    // Seed 32 silent keep-alive connections into the reactor before starting it.
    let mut clients = Vec::with_capacity(32);
    for _ in 0..32 {
        let client = TcpStream::connect(addr).unwrap();
        let (server, _) = listener.accept().unwrap();
        assert!(idle_return.return_idle(QueuedConn {
            stream: server,
            last_activity: Instant::now(),
            served_any: true,
            timeouts: crate::distributed::transport::TimeoutCache::default(),
        }));
        clients.push(client);
    }
    listener.set_nonblocking(true).unwrap();

    let sh = Arc::clone(&shutdown);
    let rq = Arc::clone(&ready_queue);
    let polls = Arc::clone(&poll_count);
    let handle = thread::spawn(move || {
        unix::run_reactor_inner(
            listener,
            &sh,
            &mut idle_rx,
            &rq,
            64,
            Duration::from_secs(5),
            Some(&polls),
        );
    });

    // Let the reactor ingest the initial 32 sockets and enter its idle wait.
    thread::sleep(Duration::from_millis(50));
    let before = poll_count.load(Ordering::Relaxed);
    thread::sleep(Duration::from_millis(500));
    let delta = poll_count.load(Ordering::Relaxed) - before;

    shutdown.store(true, Ordering::Release);
    idle_return.close();
    ready_queue.close();
    handle.join().unwrap();
    drop(clients);

    assert!(
        delta <= 5,
        "idle reactor with 32 silent keep-alive sockets should sleep on poll() without spinning (woke {delta} times in 500ms)"
    );
}
