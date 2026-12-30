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

use std::collections::VecDeque;
use std::sync::Arc;

use parking_lot::Mutex;

const LATENCY_WINDOW: usize = 256;

#[derive(Debug, Default, Clone, Copy)]
pub struct WireReadSnapshot {
    pub active: u64,
    pub peak_active: u64,
    pub requested_bytes: u128,
    pub peak_requested_bytes: u128,
    pub active_unknown_size: u64,
    pub attempt_p99_us: Option<u64>,
}

#[derive(Default)]
struct State {
    snapshot: WireReadSnapshot,
    recent_us: VecDeque<u64>,
}

/// Physical GET attempts admitted on this host, including retries.
#[derive(Default)]
pub struct WireReads(Mutex<State>);

impl WireReads {
    pub fn snapshot(&self) -> WireReadSnapshot {
        let (mut snapshot, mut times) = {
            let state = self.0.lock();
            (
                state.snapshot,
                state.recent_us.iter().copied().collect::<Vec<_>>(),
            )
        };
        if !times.is_empty() {
            let rank = (times.len() * 99).div_ceil(100) - 1;
            snapshot.attempt_p99_us = Some(*times.select_nth_unstable(rank).1);
        }
        snapshot
    }

    pub fn start(self: &Arc<Self>, bytes: Option<u64>) -> WireRead {
        let mut state = self.0.lock();
        let snap = &mut state.snapshot;
        snap.active += 1;
        snap.peak_active = snap.peak_active.max(snap.active);
        snap.requested_bytes += u128::from(bytes.unwrap_or_default());
        snap.peak_requested_bytes = snap.peak_requested_bytes.max(snap.requested_bytes);
        snap.active_unknown_size += u64::from(bytes.is_none());
        WireRead {
            stats: self.clone(),
            bytes,
            start: fastant::Instant::now(),
        }
    }
}

pub struct WireRead {
    stats: Arc<WireReads>,
    bytes: Option<u64>,
    start: fastant::Instant,
}

impl Drop for WireRead {
    fn drop(&mut self) {
        let elapsed = u64::try_from(self.start.elapsed().as_micros()).unwrap_or(u64::MAX);
        let mut state = self.stats.0.lock();
        state.snapshot.active -= 1;
        state.snapshot.requested_bytes -= u128::from(self.bytes.unwrap_or_default());
        state.snapshot.active_unknown_size -= u64::from(self.bytes.is_none());
        if state.recent_us.len() == LATENCY_WINDOW {
            state.recent_us.pop_front();
        }
        state.recent_us.push_back(elapsed);
    }
}
