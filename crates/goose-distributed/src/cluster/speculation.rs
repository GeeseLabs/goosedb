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

//! Backup execution of straggling stage fragments.
//!
//! A [`StageRace`] watches the fragments of one replayable stage. A coordinator thread whose
//! own fragment has completed stays as a host for backups on its worker, so a backup always
//! runs on a worker that just proved healthy and is now free. The first attempt to complete a
//! fragment, or to deliver a root row, claims it. Only the claimant's output is ever returned,
//! and the other attempt is stopped, so a fragment contributes its rows exactly once.
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_exec::config::SpeculationConfig;
use goose_exec::engine::RootOutput;
use goose_exec::error::ExecError;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::DistributedError;
use crate::protocol::WireMessage;

/// A fragment whose coordinator thread never started stops holding up hosts after this.
const START_GRACE: Duration = Duration::from_secs(5);

/// The worker that completed a fragment, its instance and the `StageResult`.
pub type Completion = (String, u64, WireMessage);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Primary,
    Backup,
}

enum Phase {
    /// The primary's thread has not dispatched it yet.
    Pending,
    /// The primary is running alone and may be backed up with this request.
    Alone(Arc<WireMessage>),
    /// No (further) backup may start.
    Closed,
}

enum Backup {
    Absent,
    Running,
    Finished(Box<Result<Completion, DistributedError>>),
}

struct Shard {
    phase: Phase,
    started: Duration,
    /// Worker of the primary's current attempt.
    addr: String,
    winner: Option<Role>,
    /// Run time of a completed primary.
    completed: Option<Duration>,
    backup: Backup,
    stop_primary: Arc<AtomicBool>,
    stop_backup: Arc<AtomicBool>,
}

impl Shard {
    fn stop(&self, role: Role) -> &Arc<AtomicBool> {
        match role {
            Role::Primary => &self.stop_primary,
            Role::Backup => &self.stop_backup,
        }
    }
}

struct State {
    shards: Vec<Shard>,
    completed: usize,
    backups: usize,
    /// Shards whose threads offer their worker as a host.
    hosts: Vec<usize>,
}

pub struct StageRace {
    host: Arc<GlobalContext>,
    config: SpeculationConfig,
    created: Duration,
    state: Mutex<State>,
    changed: Condvar,
}

impl StageRace {
    fn now(&self) -> Duration {
        Duration::from_nanos(self.host.monotonic_ns())
    }

    /// `None` when a stage of `width` fragments can never satisfy the trigger.
    pub fn new(
        host: Arc<GlobalContext>,
        config: SpeculationConfig,
        width: usize,
    ) -> Option<Arc<Self>> {
        if !config.enabled || config.required_completions(width) >= width {
            return None;
        }
        let shards = std::iter::repeat_with(|| Shard {
            phase: Phase::Pending,
            started: Duration::ZERO,
            addr: String::new(),
            winner: None,
            completed: None,
            backup: Backup::Absent,
            stop_primary: Arc::default(),
            stop_backup: Arc::default(),
        })
        .take(width)
        .collect();
        let created = Duration::from_nanos(host.monotonic_ns());
        Some(Arc::new(Self {
            host,
            config,
            created,
            state: Mutex::new(State {
                shards,
                completed: 0,
                backups: 0,
                hosts: Vec::new(),
            }),
            changed: Condvar::new(),
        }))
    }

    /// Starts timing the primary of `shard`.
    pub fn begin(self: &Arc<Self>, shard: usize, request: Arc<WireMessage>) -> Entrant {
        let mut state = self.state.lock();
        let entry = &mut state.shards[shard];
        entry.phase = Phase::Alone(request);
        entry.started = self.now();
        drop(state);
        self.changed.notify_all();
        Entrant {
            race: Arc::clone(self),
            shard,
            role: Role::Primary,
        }
    }

    /// Guarantees that hosts stop waiting for `shard` however its primary's thread ends.
    pub fn close_on_drop(&self, shard: usize) -> CloseShard<'_> {
        CloseShard { race: self, shard }
    }

    /// Resolves the fragment once its primary returned. A primary that lost, or whose worker
    /// failed, yields to a running backup. Any other error would recur, so it stands.
    pub fn finish_primary(
        &self,
        shard: usize,
        result: Result<Completion, DistributedError>,
    ) -> Result<Completion, DistributedError> {
        let error = match result {
            Ok(completion) => return Ok(completion),
            Err(error) => error,
        };
        let mut state = self.state.lock();
        state.shards[shard].phase = Phase::Closed;
        self.changed.notify_all();
        let entry = &state.shards[shard];
        let lost = entry.winner == Some(Role::Backup);
        if matches!(entry.backup, Backup::Absent) {
            return Err(error);
        }
        if !lost && error.code != ErrorCode::Transport {
            entry.stop_backup.store(true, Ordering::Release);
            return Err(error);
        }
        while matches!(state.shards[shard].backup, Backup::Running) {
            self.changed.wait(&mut state);
        }
        match std::mem::replace(&mut state.shards[shard].backup, Backup::Absent) {
            Backup::Finished(result) => result.map_err(|e| if lost { e } else { error }),
            Backup::Absent | Backup::Running => Err(error),
        }
    }

    /// Waits until the worker that completed `host` should back up a straggler. Returns `None`
    /// once this stage can start no more backups. The fastest free worker takes the longest
    /// running straggler.
    pub fn next_backup(self: &Arc<Self>, host: usize) -> Option<BackupTask> {
        let mut state = self.state.lock();
        // The worker of a primary that lost is itself a straggler.
        state.shards[host].completed?;
        state.hosts.push(host);
        let shard = self.wait_for_straggler(&mut state, host);
        state.hosts.retain(|&h| h != host);
        let task = shard.and_then(|shard| {
            let entry = &mut state.shards[shard];
            let Phase::Alone(request) = std::mem::replace(&mut entry.phase, Phase::Closed) else {
                return None;
            };
            entry.backup = Backup::Running;
            state.backups += 1;
            Some(BackupTask {
                request,
                entrant: Entrant {
                    race: Arc::clone(self),
                    shard,
                    role: Role::Backup,
                },
                finished: false,
            })
        });
        drop(state);
        self.changed.notify_all();
        task
    }

    fn wait_for_straggler(
        &self,
        state: &mut parking_lot::MutexGuard<'_, State>,
        host: usize,
    ) -> Option<usize> {
        let width = state.shards.len();
        loop {
            if state.backups >= self.config.max_backups(width) {
                return None;
            }
            let limit = (state.completed >= self.config.required_completions(width)).then(|| {
                let mut durations: Vec<_> =
                    state.shards.iter().filter_map(|s| s.completed).collect();
                self.config.threshold(&mut durations)
            });
            let now = self.now();
            let mut wake: Option<Duration> = None;
            let mut wake_at = |at: Duration| {
                wake = Some(wake.map_or(at, |earlier| earlier.min(at)));
            };
            let mut open = false;
            let mut straggler: Option<(Duration, usize)> = None;
            for (id, shard) in state.shards.iter().enumerate() {
                match &shard.phase {
                    Phase::Closed => {}
                    Phase::Pending => {
                        let until = self.created.saturating_add(START_GRACE);
                        if now < until {
                            open = true;
                            wake_at(until);
                        }
                    }
                    Phase::Alone(_) => {
                        open = true;
                        let Some(limit) = limit else { continue };
                        // The limit is exclusive: qualify only after exceeding it.
                        let due = shard.started.saturating_add(limit);
                        if now <= due {
                            wake_at(due.saturating_add(Duration::from_nanos(1)));
                        } else if straggler.is_none_or(|first| (shard.started, id) < first)
                            && self.best_host(state, id) == Some(host)
                        {
                            straggler = Some((shard.started, id));
                        }
                    }
                }
            }
            if straggler.is_some() || !open {
                return straggler.map(|(_, id)| id);
            }
            match wake {
                Some(at) => {
                    self.changed.wait_for(state, at.saturating_sub(now));
                }
                None => self.changed.wait(state),
            }
        }
    }

    /// The fastest free worker other than the straggler's own.
    fn best_host(&self, state: &State, straggler: usize) -> Option<usize> {
        let busy = &state.shards[straggler].addr;
        state
            .hosts
            .iter()
            .copied()
            .filter(|&h| state.shards[h].addr != *busy)
            .min_by_key(|&h| (state.shards[h].completed, h))
    }
}

pub struct CloseShard<'a> {
    race: &'a StageRace,
    shard: usize,
}

impl Drop for CloseShard<'_> {
    fn drop(&mut self) {
        self.race.state.lock().shards[self.shard].phase = Phase::Closed;
        self.race.changed.notify_all();
    }
}

/// One of the at most two competitors for a fragment.
#[derive(Clone)]
pub struct Entrant {
    race: Arc<StageRace>,
    shard: usize,
    role: Role,
}

impl Entrant {
    /// Set once this attempt's output can no longer be used.
    pub fn stop(&self) -> Arc<AtomicBool> {
        Arc::clone(self.race.state.lock().shards[self.shard].stop(self.role))
    }

    pub fn stopped(&self) -> bool {
        self.race.state.lock().shards[self.shard]
            .stop(self.role)
            .load(Ordering::Acquire)
    }

    pub fn dispatched(&self, addr: &str) {
        if self.role == Role::Primary {
            self.race.state.lock().shards[self.shard].addr = addr.to_owned();
        }
    }

    fn claim_in(&self, state: &mut State) -> bool {
        let entry = &mut state.shards[self.shard];
        let winner = *entry.winner.get_or_insert(self.role);
        if winner != self.role {
            return false;
        }
        entry.phase = Phase::Closed;
        let loser = match self.role {
            Role::Primary => Role::Backup,
            Role::Backup => Role::Primary,
        };
        entry.stop(loser).store(true, Ordering::Release);
        true
    }

    /// Takes the fragment for this attempt unless the other one has it.
    pub fn claim(&self) -> bool {
        let claimed = self.claim_in(&mut self.race.state.lock());
        self.race.changed.notify_all();
        claimed
    }

    /// Records a successful reply. Returns whether this attempt owns the fragment.
    pub fn complete(&self) -> bool {
        let mut state = self.race.state.lock();
        let owned = self.claim_in(&mut state);
        if owned {
            state.completed += 1;
            if self.role == Role::Primary {
                let now = self.race.now();
                let entry = &mut state.shards[self.shard];
                entry.completed = Some(now.saturating_sub(entry.started));
            }
        }
        drop(state);
        self.race.changed.notify_all();
        owned
    }

    /// Lets rows through to `sink` only for the attempt that delivers the first one.
    pub fn gate(&self, sink: &RootOutput) -> RootOutput {
        let entrant = self.clone();
        let sink = Arc::clone(sink);
        Arc::new(move |batch| {
            if !entrant.claim() {
                return Err(ExecError::cancelled("Another attempt completed this fragment").into());
            }
            sink(batch)
        })
    }
}

/// A backup that a host must run.
pub struct BackupTask {
    pub request: Arc<WireMessage>,
    pub entrant: Entrant,
    finished: bool,
}

impl BackupTask {
    pub fn finish(mut self, result: Result<Completion, DistributedError>) {
        self.publish(result);
    }

    fn publish(&mut self, result: Result<Completion, DistributedError>) {
        self.finished = true;
        self.entrant.race.state.lock().shards[self.entrant.shard].backup =
            Backup::Finished(Box::new(result));
        self.entrant.race.changed.notify_all();
    }
}

impl Drop for BackupTask {
    fn drop(&mut self) {
        // A primary may be waiting for this result even if running it unwound.
        if !self.finished {
            self.publish(Err(DistributedError::internal("Backup fragment panicked")));
        }
    }
}
