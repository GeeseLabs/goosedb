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

//! Schedule work exposed by an output boundary. Only the adapters at the bottom
//! know how to pull a batch or close a writer. The scheduler owns concurrency,
//! cancellation between units, credit checkpoints and phase accounting.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::ProfileStart;
use crate::engine::steps::DriverSink;
use crate::error::ExecError;
use crate::metrics::OutputSchedule;
use crate::pool::credit;
use crate::spill_buffer::BatchStream;
use crate::stage::StageShuffleSink;

pub struct Admission {
    pub requested: usize,
    pub units: usize,
    pub finish_only: bool,
    pub ordered: bool,
    pub concurrent: bool,
    pub capacity: usize,
}

impl Admission {
    pub fn schedule(&self) -> OutputSchedule {
        let wanted = self.requested.min(self.units).max(1);
        let lanes = if self.ordered || !self.concurrent {
            1
        } else {
            wanted.min(self.capacity.max(1))
        };
        OutputSchedule {
            runs: 1,
            finish_only_runs: u64::from(self.finish_only),
            requested: self.requested.max(1) as u64,
            admitted: lanes as u64,
            ordered_runs: u64::from(self.ordered && wanted > 1),
            exchange_limited_runs: u64::from(!self.ordered && !self.concurrent && wanted > 1),
            memory_limited_runs: u64::from(!self.ordered && self.concurrent && lanes < wanted),
            ..Default::default()
        }
    }
}

#[derive(Default)]
struct DriverStats {
    batches: u64,
    finishes: u64,
    finish_wall_ns: u64,
    finish_cpu_ns: u64,
    cpu_ns: Option<u64>,
}

impl DriverStats {
    fn finish(
        &mut self,
        host: Option<&GlobalContext>,
        close: impl FnOnce() -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let cpu = host.and_then(GlobalContext::thread_cpu_time_ns);
        let start = ProfileStart::now();
        close()?;
        self.finishes += 1;
        self.finish_wall_ns += start.elapsed_ns();
        match cpu.and_then(|v| host?.thread_cpu_time_ns()?.checked_sub(v)) {
            Some(ns) => self.finish_cpu_ns += ns,
            None => self.cpu_ns = None,
        }
        Ok(())
    }
}

#[cfg(feature = "test-utils")]
pub fn schedule<S, T>(
    admission: Admission,
    open: impl Fn() -> S + Sync,
    next: impl Fn() -> exn::Result<Option<T>, ExecError> + Sync,
    consume: impl Fn(&mut S, T) -> exn::Result<(), ExecError> + Sync,
    close: impl Fn(S) -> exn::Result<(), ExecError> + Sync,
) -> exn::Result<OutputSchedule, ExecError> {
    let host = crate::pool::try_active_driver_host();
    schedule_for_optional_host(host.as_deref(), admission, open, next, consume, close)
}

#[cfg(feature = "test-utils")]
pub fn schedule_for_host<S, T>(
    host: &GlobalContext,
    admission: Admission,
    open: impl Fn() -> S + Sync,
    next: impl Fn() -> exn::Result<Option<T>, ExecError> + Sync,
    consume: impl Fn(&mut S, T) -> exn::Result<(), ExecError> + Sync,
    close: impl Fn(S) -> exn::Result<(), ExecError> + Sync,
) -> exn::Result<OutputSchedule, ExecError> {
    schedule_for_optional_host(Some(host), admission, open, next, consume, close)
}

fn schedule_for_optional_host<S, T>(
    host: Option<&GlobalContext>,
    admission: Admission,
    open: impl Fn() -> S + Sync,
    next: impl Fn() -> exn::Result<Option<T>, ExecError> + Sync,
    consume: impl Fn(&mut S, T) -> exn::Result<(), ExecError> + Sync,
    close: impl Fn(S) -> exn::Result<(), ExecError> + Sync,
) -> exn::Result<OutputSchedule, ExecError> {
    let mut summary = admission.schedule();
    let stopped = AtomicBool::new(false);
    let start = ProfileStart::now();
    let work = |stats: &mut DriverStats| -> exn::Result<(), ExecError> {
        let mut state = open();
        while !stopped.load(Ordering::Acquire) {
            let Some(item) = next()? else {
                if !admission.finish_only && !stopped.load(Ordering::Acquire) {
                    stats.finish(host, || close(state))?;
                }
                break;
            };
            if admission.finish_only {
                stats.finish(host, || consume(&mut state, item))?;
            } else {
                consume(&mut state, item)?;
                stats.batches += 1;
            }
            credit::checkpoint(None)?;
        }
        Ok(())
    };
    let run = |_| -> exn::Result<DriverStats, ExecError> {
        let mut stats = DriverStats {
            cpu_ns: host.and_then(GlobalContext::thread_cpu_time_ns),
            ..Default::default()
        };
        if !stopped.load(Ordering::Acquire) {
            work(&mut stats).inspect_err(|_| stopped.store(true, Ordering::Release))?;
        }
        stats.cpu_ns = stats
            .cpu_ns
            .and_then(|t| host?.thread_cpu_time_ns()?.checked_sub(t));
        Ok(stats)
    };
    // Only retained, unordered hash output enters the pool. Its publication
    // either runs inline or has independent senders. A live stream stays on
    // its caller and keeps any enclosing credit continuation. Under a simulation
    // a lane without one gets its own, so exhausted exchange credit suspends it
    // as a blocked driver instead of waiting on the only thread.
    let results = if summary.admitted == 1 {
        vec![credit::cooperative(|| run(0))?]
    } else {
        let count = summary.admitted as usize;
        let mapped = match host {
            Some(host) => {
                crate::pool::MorselThreadPool::current_or_for_host(host).map(count, count, run)
            }
            None => crate::pool::MorselThreadPool::current_map(count, count, run),
        };
        mapped
            .into_iter()
            .collect::<exn::Result<Vec<_>, ExecError>>()?
    };
    summary.wall_ns = start.elapsed_ns();
    for s in results {
        summary.active += u64::from(s.batches > 0 || (admission.finish_only && s.finishes > 0));
        summary.batches += s.batches;
        summary.finishes += s.finishes;
        summary.finish_wall_ns += s.finish_wall_ns;
        if let Some(ns) = s.cpu_ns {
            summary.cpu_samples += 1;
            summary.cpu_ns += ns;
            summary.finish_cpu_ns += s.finish_cpu_ns;
        }
    }
    Ok(summary)
}

/// Hash exchanges may consume an unordered result in any batch order. Pull
/// sources such as an external sort must preserve their ordered cursor.
pub(crate) fn drain(
    rows: &BatchStream,
    ordered: bool,
    stream: &dyn StageShuffleSink,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<OutputSchedule, ExecError> {
    let host = ctx.host();
    let admission = Admission {
        requested: ctx.config.num_drivers,
        units: rows.num_batches(),
        finish_only: false,
        ordered,
        concurrent: stream.concurrent_writers(),
        capacity: stream.writer_capacity(),
    };
    schedule_for_optional_host(
        host.as_deref(),
        admission,
        || stream.boxed_writer(),
        || rows.next_charged_batch_checking(None, "Shuffle root", &|| ctx.check_cancelled()),
        |writer, (batch, _charge)| {
            ctx.check_cancelled()?;
            writer.push(batch)
        },
        |writer| writer.finish(),
    )
}

/// All unmatched join rows have been emitted. Transfer each writer exactly
/// once; a single lane consumes in driver order when the edge requires it.
pub(crate) fn finish_stream(
    sinks: Vec<DriverSink<'_>>,
    ordered: bool,
    stream: &dyn StageShuffleSink,
    ctx: &ExecutionContext<'_>,
) -> exn::Result<OutputSchedule, ExecError> {
    let host = ctx.host();
    let admission = Admission {
        requested: ctx.config.num_drivers,
        units: sinks.len(),
        finish_only: true,
        ordered,
        concurrent: stream.concurrent_writers(),
        capacity: stream.writer_capacity(),
    };
    let pending = Mutex::new(sinks.into_iter());
    schedule_for_optional_host(
        host.as_deref(),
        admission,
        || (),
        || {
            ctx.check_cancelled()?;
            Ok(pending.lock().next())
        },
        |(), sink| match sink {
            DriverSink::Stream(writer) => writer.finish(),
            _ => Err(ExecError::internal("Unexpected shuffle sink").into()),
        },
        |()| Ok(()),
    )
}
