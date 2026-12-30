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

//! Logical driver intervals run independently of the thread which executes a quantum.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_ir::timeline::DriverInterval;
use goose_ir::timeline::{self};

use crate::pool::DriverBlock;
use crate::pool::ScopeTask;

/// Per-tenant driver counters captured in a worker slot snapshot.
#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct DriverUsage {
    pub tenant: String,
    pub weight: u32,
    pub service_ns: u64,
    pub runnable: usize,
}

pub struct Pending {
    since: u64,
    state: &'static str,
    deadline: u64,
    signal: Option<Arc<AtomicU64>>,
}

/// Accessed under the scheduler's existing queue lock. Only captured pipelines insert entries.
#[derive(Default)]
pub(crate) struct DriverQueues(BTreeMap<(usize, usize), Pending>);

impl DriverQueues {
    pub(crate) fn ready(&mut self, pipeline: usize, driver: usize) {
        if !timeline::is_active() || pipeline == 0 {
            return;
        }
        self.0.entry((pipeline, driver)).or_insert_with(|| {
            let since = timeline::timestamp().expect("captured pipeline");
            Pending {
                since,
                state: "queued",
                deadline: since,
                signal: None,
            }
        });
    }

    pub(crate) fn park(
        &mut self,
        task: &ScopeTask,
        driver: usize,
        delay: Duration,
        reason: Option<&DriverBlock>,
    ) {
        let ticket = reason.and_then(DriverBlock::ticket);
        let wake = if task.profiling_active && task.profile_pipeline != 0 {
            let since = timeline::timestamp().expect("captured pipeline");
            let signal = ticket.map(|_| Arc::new(AtomicU64::new(u64::MAX)));
            self.0.insert(
                (task.profile_pipeline, driver),
                Pending {
                    since,
                    state: reason.map_or("timer", DriverBlock::state),
                    deadline: since
                        .saturating_add(u64::try_from(delay.as_nanos()).unwrap_or(u64::MAX)),
                    signal: signal.clone(),
                },
            );
            signal
        } else {
            None
        };
        if let Some(ticket) = ticket {
            ticket.subscribe(&task.pool, wake.as_ref());
        }
    }

    pub(crate) fn dispatch(&mut self, pipeline: usize, driver: usize) {
        if !timeline::is_active() || pipeline == 0 {
            return;
        }
        let Some(pending) = self.0.remove(&(pipeline, driver)) else {
            return;
        };
        let now = timeline::timestamp().expect("captured pipeline");
        let signaled = pending
            .signal
            .as_ref()
            .map_or(u64::MAX, |s| s.load(Ordering::Acquire));
        let eligible = pending.deadline.min(signaled).clamp(pending.since, now);
        for (state, from_ns, to_ns) in [
            (pending.state, pending.since, eligible),
            ("queued", eligible, now),
        ] {
            if from_ns < to_ns {
                timeline::driver_interval(DriverInterval {
                    pipeline,
                    driver,
                    state,
                    from_ns,
                    to_ns,
                });
            }
        }
    }
}
