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

//! Readiness-driven TCP connection reactor for worker and credit RPC listeners.
//!
//! Freshly accepted sockets and idle keep-alive sockets stay parked in a single OS readiness loop
//! instead of occupying RPC worker threads with timed `peek` polling. Only sockets with readable
//! input (or EOF) are dispatched to the bounded RPC worker pool.

use std::collections::VecDeque;
use std::net::TcpStream;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use parking_lot::Condvar;
use parking_lot::Mutex;

pub(crate) const KEEP_ALIVE_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
#[cfg(unix)]
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(200);

pub struct QueuedConn {
    pub stream: TcpStream,
    pub last_activity: Instant,
    pub served_any: bool,
    pub timeouts: crate::distributed::transport::TimeoutCache,
}

pub struct ReadyQueue {
    state: Mutex<(VecDeque<QueuedConn>, VecDeque<QueuedConn>)>,
    available: Condvar,
    closed: AtomicBool,
    max_len: usize,
}

impl ReadyQueue {
    pub fn new(max_len: usize) -> Self {
        Self {
            state: Mutex::new((VecDeque::new(), VecDeque::new())),
            available: Condvar::new(),
            closed: AtomicBool::new(false),
            max_len,
        }
    }

    pub(crate) fn push_fresh(&self, conn: QueuedConn) -> bool {
        let mut q = self.state.lock();
        if self.closed.load(Ordering::Acquire) {
            return false;
        }
        // Evict an excess idle keep-alive socket before rejecting a freshly accepted connection.
        if q.0.len() + q.1.len() >= self.max_len && q.1.pop_front().is_none() {
            return false;
        }
        q.0.push_back(conn);
        self.available.notify_one();
        true
    }

    pub(crate) fn push_idle(&self, conn: QueuedConn) -> bool {
        let mut q = self.state.lock();
        if self.closed.load(Ordering::Acquire) || q.0.len() + q.1.len() >= self.max_len {
            return false;
        }
        q.1.push_back(conn);
        self.available.notify_one();
        true
    }

    pub(crate) fn pop(&self, shutdown: &AtomicBool) -> Option<QueuedConn> {
        let mut q = self.state.lock();
        loop {
            if let Some(conn) = q.0.pop_front().or_else(|| q.1.pop_front()) {
                return Some(conn);
            }
            if shutdown.load(Ordering::Acquire) || self.closed.load(Ordering::Acquire) {
                return None;
            }
            self.available.wait(&mut q);
        }
    }

    pub fn close(&self) {
        let mut q = self.state.lock();
        self.closed.store(true, Ordering::Release);
        q.0.clear();
        q.1.clear();
        self.available.notify_all();
    }
}

#[cfg(unix)]
pub mod unix {
    use std::ffi::c_int;
    use std::ffi::c_short;
    use std::io::Read;
    use std::io::Write;
    use std::io::{self};
    use std::net::TcpListener;
    use std::os::fd::AsRawFd;
    use std::os::fd::RawFd;
    use std::os::unix::net::UnixStream;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    use fastant::Instant;
    use parking_lot::Mutex;

    use crate::distributed::transport::reactor::KEEP_ALIVE_IDLE_TIMEOUT;
    use crate::distributed::transport::reactor::QueuedConn;
    use crate::distributed::transport::reactor::ReadyQueue;
    use crate::distributed::transport::reactor::SHUTDOWN_POLL_INTERVAL;

    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
    ))]
    type Nfds = std::ffi::c_uint;
    #[cfg(not(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
    )))]
    type Nfds = std::ffi::c_ulong;

    const POLLIN: c_short = 0x0001;
    const POLLERR: c_short = 0x0008;
    const POLLHUP: c_short = 0x0010;
    const POLLNVAL: c_short = 0x0020;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct PollFd {
        fd: RawFd,
        events: c_short,
        revents: c_short,
    }

    unsafe extern "C" {
        fn poll(fds: *mut PollFd, nfds: Nfds, timeout: c_int) -> c_int;
    }

    fn poll_fds(fds: &mut [PollFd], timeout_ms: c_int) -> io::Result<usize> {
        let nfds = Nfds::try_from(fds.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "poll fd set exceeds nfds_t")
        })?;
        // SAFETY: `fds` points to `nfds` initialized `PollFd` entries for the duration of the
        // syscall, and the caller keeps every referenced file descriptor alive across the call.
        let rc = unsafe { poll(fds.as_mut_ptr(), nfds, timeout_ms) };
        if rc < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(rc as usize)
        }
    }

    pub struct IdleReturn {
        inbox: Mutex<Vec<QueuedConn>>,
        closed: AtomicBool,
        wake_pending: AtomicBool,
        wake_tx: UnixStream,
        max_len: usize,
    }

    pub struct IdleReceiver {
        shared: Arc<IdleReturn>,
        wake_rx: UnixStream,
    }

    impl IdleReturn {
        pub fn channel(max_len: usize) -> io::Result<(Arc<Self>, IdleReceiver)> {
            let (wake_rx, wake_tx) = UnixStream::pair()?;
            wake_rx.set_nonblocking(true)?;
            wake_tx.set_nonblocking(true)?;
            let shared = Arc::new(Self {
                inbox: Mutex::new(Vec::new()),
                closed: AtomicBool::new(false),
                wake_pending: AtomicBool::new(false),
                wake_tx,
                max_len,
            });
            let receiver = IdleReceiver {
                shared: Arc::clone(&shared),
                wake_rx,
            };
            Ok((shared, receiver))
        }

        pub fn return_idle(&self, conn: QueuedConn) -> bool {
            let accepted = {
                let mut inbox = self.inbox.lock();
                if self.closed.load(Ordering::Acquire) || inbox.len() >= self.max_len {
                    false
                } else {
                    inbox.push(conn);
                    true
                }
            };
            if accepted {
                self.wake();
            }
            accepted
        }

        pub fn close(&self) {
            {
                let mut inbox = self.inbox.lock();
                self.closed.store(true, Ordering::Release);
                inbox.clear();
            }
            self.wake();
        }

        fn wake(&self) {
            if !self.wake_pending.swap(true, Ordering::SeqCst) {
                loop {
                    match (&self.wake_tx).write(&[1]) {
                        Ok(_) => break,
                        Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                        // `WouldBlock` means unread wake bytes are already queued in the socket.
                        Err(_) => break,
                    }
                }
            }
        }
    }

    impl IdleReceiver {
        fn raw_fd(&self) -> RawFd {
            self.wake_rx.as_raw_fd()
        }

        fn drain_into(&mut self, out: &mut Vec<QueuedConn>) {
            // Drain wake bytes first, clear `wake_pending`, then lock `inbox`.
            // Paired with `return_idle` (lock+push -> `wake_pending.swap(true)` -> write),
            // any connection pushed after `inbox` is unlocked is guaranteed to leave a wake byte.
            let mut buf = [0u8; 64];
            loop {
                match (&self.wake_rx).read(&mut buf) {
                    Ok(0) => break,
                    Ok(_) => continue,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => break,
                }
            }
            self.shared.wake_pending.store(false, Ordering::SeqCst);
            let mut inbox = self.shared.inbox.lock();
            out.append(&mut *inbox);
        }
    }

    pub(crate) fn run_reactor(
        listener: TcpListener,
        shutdown: &AtomicBool,
        idle_rx: &mut IdleReceiver,
        ready_queue: &ReadyQueue,
        max_connections: usize,
        initial_timeout: Duration,
    ) {
        run_reactor_inner(
            listener,
            shutdown,
            idle_rx,
            ready_queue,
            max_connections,
            initial_timeout,
            None,
        );
    }

    pub fn run_reactor_inner(
        listener: TcpListener,
        shutdown: &AtomicBool,
        idle_rx: &mut IdleReceiver,
        ready_queue: &ReadyQueue,
        max_connections: usize,
        initial_timeout: Duration,
        poll_count: Option<&std::sync::atomic::AtomicUsize>,
    ) {
        let mut watched: Vec<QueuedConn> = Vec::new();
        let mut next_watched: Vec<QueuedConn> = Vec::new();
        let mut returned: Vec<QueuedConn> = Vec::new();
        let mut pollfds: Vec<PollFd> = Vec::new();

        loop {
            // A stop sets the flag before it writes a wake byte. Reading the flag after the
            // drain means that consuming that byte cannot hide the stop until the next poll.
            idle_rx.drain_into(&mut returned);
            if shutdown.load(Ordering::Acquire) {
                break;
            }
            for conn in returned.drain(..) {
                if watched.len() >= max_connections {
                    // Prefer keeping the freshly active socket over the oldest idle keep-alive.
                    if let Some(pos) = watched.iter().position(|c| c.served_any) {
                        watched.remove(pos);
                    } else {
                        continue;
                    }
                }
                watched.push(conn);
            }

            let now = Instant::now();
            let mut min_wait = SHUTDOWN_POLL_INTERVAL;
            watched.retain(|conn| {
                let limit = if conn.served_any {
                    KEEP_ALIVE_IDLE_TIMEOUT
                } else {
                    initial_timeout
                };
                let elapsed = now.saturating_duration_since(conn.last_activity);
                if elapsed >= limit {
                    return false;
                }
                min_wait = min_wait.min(limit - elapsed);
                true
            });

            pollfds.clear();
            pollfds.push(PollFd {
                fd: idle_rx.raw_fd(),
                events: POLLIN,
                revents: 0,
            });
            pollfds.push(PollFd {
                fd: listener.as_raw_fd(),
                events: POLLIN,
                revents: 0,
            });
            for conn in &watched {
                pollfds.push(PollFd {
                    fd: conn.stream.as_raw_fd(),
                    events: POLLIN,
                    revents: 0,
                });
            }

            let timeout_ms = (min_wait.as_millis().min(c_int::MAX as u128) as c_int).max(1);
            if let Some(counter) = poll_count {
                counter.fetch_add(1, Ordering::Relaxed);
            }
            match poll_fds(&mut pollfds, timeout_ms) {
                Ok(0) => continue,
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }

            if shutdown.load(Ordering::Acquire) {
                break;
            }

            next_watched.clear();
            for (idx, conn) in watched.drain(..).enumerate() {
                let revents = pollfds[2 + idx].revents;
                if revents == 0 {
                    next_watched.push(conn);
                    continue;
                }
                if (revents & POLLIN) == 0 && (revents & (POLLERR | POLLHUP | POLLNVAL)) != 0 {
                    continue;
                }
                if conn.served_any {
                    let _ = ready_queue.push_idle(conn);
                } else {
                    let _ = ready_queue.push_fresh(conn);
                }
            }
            std::mem::swap(&mut watched, &mut next_watched);

            if (pollfds[1].revents & (POLLERR | POLLHUP | POLLNVAL)) != 0 {
                break;
            }
            if (pollfds[1].revents & POLLIN) != 0 {
                loop {
                    match listener.accept() {
                        Ok((stream, _)) => {
                            // BSD can inherit O_NONBLOCK from the listener.
                            // Framed I/O uses blocking deadlines.
                            if stream.set_nonblocking(false).is_err() {
                                continue;
                            }
                            let _ = stream.set_nodelay(true);
                            crate::distributed::transport::framing::configure_tcp_keepalive(
                                &stream,
                            );
                            if watched.len() >= max_connections {
                                if let Some(pos) = watched.iter().position(|c| c.served_any) {
                                    watched.remove(pos);
                                } else {
                                    continue;
                                }
                            }
                            watched.push(QueuedConn {
                                stream,
                                last_activity: Instant::now(),
                                served_any: false,
                                timeouts: crate::distributed::transport::TimeoutCache::default(),
                            });
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e)
                            if matches!(
                                e.kind(),
                                io::ErrorKind::Interrupted
                                    | io::ErrorKind::ConnectionAborted
                                    | io::ErrorKind::ConnectionReset
                            ) =>
                        {
                            continue;
                        }
                        Err(_) => {
                            // Transient accept failure (for example EMFILE): shed one idle socket
                            // or pause briefly so we do not spin on a persistent listener POLLIN.
                            if let Some(pos) = watched.iter().position(|c| c.served_any) {
                                watched.remove(pos);
                            } else {
                                thread::sleep(Duration::from_millis(5));
                            }
                            break;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(not(unix))]
mod fallback {
    use std::io;
    use std::net::TcpListener;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;
    use std::thread;
    use std::time::Duration;

    use fastant::Instant;
    use parking_lot::Mutex;

    use crate::distributed::transport::reactor::KEEP_ALIVE_IDLE_TIMEOUT;
    use crate::distributed::transport::reactor::QueuedConn;
    use crate::distributed::transport::reactor::ReadyQueue;

    pub(crate) struct IdleReturn {
        inbox: Mutex<Vec<QueuedConn>>,
        closed: AtomicBool,
        max_len: usize,
    }

    pub(crate) struct IdleReceiver {
        shared: Arc<IdleReturn>,
    }

    impl IdleReturn {
        pub(crate) fn channel(max_len: usize) -> io::Result<(Arc<Self>, IdleReceiver)> {
            let shared = Arc::new(Self {
                inbox: Mutex::new(Vec::new()),
                closed: AtomicBool::new(false),
                max_len,
            });
            let receiver = IdleReceiver {
                shared: Arc::clone(&shared),
            };
            Ok((shared, receiver))
        }

        pub(crate) fn return_idle(&self, conn: QueuedConn) -> bool {
            let mut inbox = self.inbox.lock();
            if self.closed.load(Ordering::Acquire) || inbox.len() >= self.max_len {
                return false;
            }
            inbox.push(conn);
            true
        }

        pub(crate) fn close(&self) {
            let mut inbox = self.inbox.lock();
            self.closed.store(true, Ordering::Release);
            inbox.clear();
        }
    }

    pub(crate) fn run_reactor(
        listener: TcpListener,
        shutdown: &AtomicBool,
        idle_rx: &mut IdleReceiver,
        ready_queue: &ReadyQueue,
        max_connections: usize,
        initial_timeout: Duration,
    ) {
        let mut watched: Vec<QueuedConn> = Vec::new();
        let mut next_watched: Vec<QueuedConn> = Vec::new();
        while !shutdown.load(Ordering::Acquire) {
            {
                let mut inbox = idle_rx.shared.inbox.lock();
                for conn in inbox.drain(..) {
                    if watched.len() >= max_connections {
                        if let Some(pos) = watched.iter().position(|c| c.served_any) {
                            watched.remove(pos);
                        } else {
                            continue;
                        }
                    }
                    watched.push(conn);
                }
            }
            let mut progressed = false;
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        progressed = true;
                        let _ = stream.set_nodelay(true);
                        crate::distributed::transport::framing::configure_tcp_keepalive(&stream);
                        if watched.len() >= max_connections {
                            if let Some(pos) = watched.iter().position(|c| c.served_any) {
                                watched.remove(pos);
                            } else {
                                continue;
                            }
                        }
                        watched.push(QueuedConn {
                            stream,
                            last_activity: Instant::now(),
                            served_any: false,
                            timeouts: crate::distributed::transport::TimeoutCache::default(),
                        });
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(_) => return,
                }
            }
            let now = Instant::now();
            next_watched.clear();
            for conn in watched.drain(..) {
                let limit = if conn.served_any {
                    KEEP_ALIVE_IDLE_TIMEOUT
                } else {
                    initial_timeout
                };
                if now.saturating_duration_since(conn.last_activity) >= limit {
                    continue;
                }
                if conn.stream.set_nonblocking(true).is_err() {
                    continue;
                }
                match conn.stream.peek(&mut [0]) {
                    Ok(0) => continue,
                    Ok(_) => {
                        progressed = true;
                        if conn.stream.set_nonblocking(false).is_ok() {
                            if conn.served_any {
                                let _ = ready_queue.push_idle(conn);
                            } else {
                                let _ = ready_queue.push_fresh(conn);
                            }
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        next_watched.push(conn);
                    }
                    Err(_) => continue,
                }
            }
            std::mem::swap(&mut watched, &mut next_watched);
            if !progressed {
                thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

#[cfg(not(unix))]
pub(crate) use fallback::IdleReturn;
#[cfg(not(unix))]
pub(crate) use fallback::run_reactor;
#[cfg(unix)]
pub(crate) use unix::IdleReturn;
#[cfg(unix)]
pub(crate) use unix::run_reactor;
