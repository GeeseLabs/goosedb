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

//! Parked stage continuations must remain visible to worker admission. A fixed pool of
//! blocking RPC handlers would hide all demands behind its first few long-lived stages.
use std::collections::VecDeque;
use std::sync::Arc;
use std::thread::Builder;
use std::thread::JoinHandle;

use goose_ir::ErrorCode;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::protocol::WireMessage;

struct Sessions<T> {
    queued: VecDeque<(Option<Arc<goose_ir::GlobalContext>>, T)>,
    live: usize,
    idle: usize,
    stopped: bool,
    handles: Vec<JoinHandle<()>>,
}

pub struct StageSessions<T> {
    limit: usize,
    warm: usize,
    state: Mutex<Sessions<T>>,
    changed: Condvar,
    run: Box<dyn Fn(T) + Send + Sync>,
}

/// Reason a bounded worker queue or stage session pool refused an incoming request.
#[derive(Debug)]
pub enum QueuePushError<T> {
    /// The worker or tunnel is shutting down; callers should surface a retryable transport error
    /// so the coordinator replays the fragment on a healthy peer instead of failing with quota.
    Closed(T),
    /// The queue or concurrency limit is genuinely saturated.
    Full(T),
    /// Spawning a worker stage thread failed at the OS boundary (for example `EAGAIN`).
    SpawnFailed { item: T, source: std::io::Error },
}

impl<T> QueuePushError<T> {
    pub(crate) fn into_item(self) -> T {
        match self {
            Self::Closed(item) | Self::Full(item) | Self::SpawnFailed { item, .. } => item,
        }
    }

    /// Extracts the rejected item alongside the wire error matching the true refusal reason.
    pub fn into_item_and_wire_error(self, queue_label: &str) -> (T, crate::protocol::WireMessage) {
        match self {
            Self::Closed(item) => (
                item,
                WireMessage::error(
                    ErrorCode::Transport,
                    format!("{queue_label} is shutting down"),
                ),
            ),
            Self::Full(item) => (
                item,
                WireMessage::error(
                    ErrorCode::QuotaExceeded,
                    format!("{queue_label} is saturated"),
                ),
            ),
            Self::SpawnFailed { item, source } => (
                item,
                WireMessage::error(
                    ErrorCode::Transport,
                    format!("Failed to spawn worker stage thread: {source}"),
                ),
            ),
        }
    }
}

impl<T: Send + 'static> StageSessions<T> {
    pub fn new(limit: usize, warm: usize, run: impl Fn(T) + Send + Sync + 'static) -> Arc<Self> {
        Arc::new(Self {
            limit,
            warm,
            state: Mutex::new(Sessions {
                queued: VecDeque::new(),
                live: 0,
                idle: 0,
                stopped: false,
                handles: Vec::new(),
            }),
            changed: Condvar::new(),
            run: Box::new(run),
        })
    }

    pub fn push(self: &Arc<Self>, item: T) -> Result<(), QueuePushError<T>> {
        self.push_with_optional_host(goose_exec::pool::try_active_driver_host(), item)
    }

    pub fn push_for_host(
        self: &Arc<Self>,
        host: Arc<goose_ir::GlobalContext>,
        item: T,
    ) -> Result<(), QueuePushError<T>> {
        self.push_with_optional_host(Some(host), item)
    }

    fn push_with_optional_host(
        self: &Arc<Self>,
        host: Option<Arc<goose_ir::GlobalContext>>,
        item: T,
    ) -> Result<(), QueuePushError<T>> {
        let mut state = self.state.lock();
        if state.stopped {
            return Err(QueuePushError::Closed(item));
        }
        if state.queued.len() >= state.idle {
            if state.live >= self.limit {
                return Err(QueuePushError::Full(item));
            }
            let sessions = self.clone();
            let handle = match Builder::new()
                .name("goose-stage".into())
                .spawn(move || sessions.serve())
            {
                Ok(handle) => handle,
                Err(source) => return Err(QueuePushError::SpawnFailed { item, source }),
            };
            state.live += 1;
            state.handles.retain(|h| !h.is_finished());
            state.handles.push(handle);
        }
        state.queued.push_back((host, item));
        self.changed.notify_one();
        Ok(())
    }

    fn serve(&self) {
        let mut state = self.state.lock();
        loop {
            if state.stopped {
                break;
            }
            if let Some((host, item)) = state.queued.pop_front() {
                drop(state);
                // An idle worker must neither pin the first host nor run another instance's
                // work under it. Release the host before locking the queue again.
                let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    let _driver = host
                        .as_ref()
                        .map(|h| goose_exec::pool::enter_driver_host(Arc::clone(h)));
                    let _context = host.as_ref().map(goose_ir::GlobalContext::enter);
                    (self.run)(item);
                }));
                state = self.state.lock();
            } else if state.idle >= self.warm {
                break;
            } else {
                state.idle += 1;
                self.changed.wait(&mut state);
                state.idle -= 1;
            }
        }
        state.live -= 1;
    }

    pub(crate) fn stop(&self) {
        let mut state = self.state.lock();
        state.stopped = true;
        self.changed.notify_all();
        let queued = std::mem::take(&mut state.queued);
        drop(state);
        drop(queued);
    }

    pub fn close(&self) {
        self.stop();
        let handles = std::mem::take(&mut self.state.lock().handles);
        for handle in handles {
            let _ = handle.join();
        }
    }
}
