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

//! Driver task scheduling: run per-driver sink tasks in time quanta on the morsel pool
//! and retire sibling drivers after the first error.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

use crate::engine::ExecutionContext;
use crate::engine::grouping::partial::PartialSink;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::sink::build_driver_sink;
use crate::engine::steps::DriverSink;
use crate::engine::steps::StreamStep;
use crate::engine::steps::pipeline_limit_exhausted;
use crate::error::ExecError;
use crate::metrics::OperatorMetrics;
use crate::operators::hash_join::JoinProbeScratch;
use crate::pool::DriverBlock;
use crate::pool::MorselThreadPool;
use crate::pool::QuantumStep;

pub(crate) fn run_driver_tasks<T: Send>(
    count: usize,
    missing_msg: &'static str,
    work: impl Fn(usize) -> exn::Result<T, ExecError> + Sync,
) -> exn::Result<Vec<T>, ExecError> {
    let outcomes: Vec<Mutex<Option<exn::Result<T, ExecError>>>> =
        (0..count).map(|_| Mutex::new(None)).collect();
    MorselThreadPool::current_scope(count, &|idx| {
        *outcomes[idx].lock() = Some(work(idx));
    });
    outcomes
        .into_iter()
        .map(|slot| slot.into_inner().expect(missing_msg))
        .collect()
}

/// Keeps one sink, join scratch set, and source cursor with each logical driver.
pub struct SinkDriverState<'a, S> {
    pub sink: DriverSink<'a>,
    pub scratches: Vec<JoinProbeScratch>,
    pub cursor: S,
    pub blocked: Option<DriverBlock>,
    /// Wait begun on the thread that parked this continuation.
    pub suspended: Option<(goose_ir::task_path::Wait, u64)>,
    // A leased scan must acknowledge its claimed indices even after a sibling reaches LIMIT.
    pub has_open_claim: bool,
}

pub(crate) fn run_sink_driver_tasks_quanta<'a, S: Send>(
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    steps: &[StreamStep],
    ctx: &ExecutionContext<'_>,
    metrics: &Arc<OperatorMetrics>,
    cursor: impl Fn(usize) -> S + Sync,
    advance: impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync,
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let init = |driver| -> exn::Result<_, ExecError> {
        Ok(SinkDriverState {
            sink: build_driver_sink(sink_kind, driver, count, ctx, metrics)?,
            scratches: (0..steps.len())
                .map(|_| JoinProbeScratch::default())
                .collect(),
            cursor: cursor(driver),
            blocked: None,
            suspended: None,
            has_open_claim: false,
        })
    };
    let host = ctx.host();
    let more = |state: &mut SinkDriverState<'a, S>| {
        if let Some((reason, start)) = state.suspended.take() {
            metrics.record_wait(
                reason,
                crate::pool::monotonic_ns(host.as_deref()).saturating_sub(start),
            );
        }
        if !state.has_open_claim && (pipeline_limit_exhausted(steps) || sink_kind.branch_done()) {
            return Ok(false);
        }
        let pending = advance(state)?;
        if pending && let Some(blocked) = &state.blocked {
            use goose_ir::task_path::Wait;

            use crate::pool::DriverBlockKind;
            let reason = match blocked.kind {
                DriverBlockKind::ScanIo => Wait::ScanIo,
                DriverBlockKind::ExchangeInput => Wait::Input,
                DriverBlockKind::OutputCredit => Wait::Credit,
                DriverBlockKind::SinkIo => Wait::ExchangeFinish,
            };
            state.suspended = Some((reason, crate::pool::monotonic_ns(host.as_deref())));
        }
        Ok(pending)
    };
    schedule_on(
        host.clone(),
        |host| {
            host.map(|h| MorselThreadPool::current_or_for_host(h).for_tenant(&ctx.config.tenant))
                .or_else(|| {
                    MorselThreadPool::try_current().map(|p| p.for_tenant(&ctx.config.tenant))
                })
        },
        sink_kind,
        count,
        &init,
        &more,
    )
}

pub fn schedule_sink_drivers<'a, S: Send>(
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    more: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    schedule_on(
        crate::pool::try_active_driver_host(),
        |host| {
            host.map(MorselThreadPool::current_or_for_host)
                .or_else(MorselThreadPool::try_current)
        },
        sink_kind,
        count,
        init,
        more,
    )
}

#[cfg(feature = "test-utils")]
pub fn schedule_sink_drivers_for_host<'a, S: Send>(
    host: Arc<goose_ir::GlobalContext>,
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    more: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    schedule_on(
        Some(host),
        |host| host.map(MorselThreadPool::current_or_for_host),
        sink_kind,
        count,
        init,
        more,
    )
}

// Resolve the pool lazily so an inline pull never starts worker threads.
fn schedule_on<'a, S: Send>(
    host: Option<Arc<goose_ir::GlobalContext>>,
    pool: impl FnOnce(Option<&goose_ir::GlobalContext>) -> Option<Arc<MorselThreadPool>>,
    sink_kind: &PipelineSinkKind<'a>,
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    more: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let sink_kind = sink_kind.target();
    let pull = match sink_kind {
        PipelineSinkKind::Pull(sink)
        | PipelineSinkKind::GracePull(sink)
        | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Pull(sink), _) => Some(sink),
        _ => None,
    };
    // Checks the context only: a native query must not create the process pool here.
    if pull.is_some()
        && host
            .as_deref()
            .is_some_and(crate::pool::simulation_active_for_host)
    {
        // A simulated pool runs every driver on one thread, so no pull sink may park
        // it on the output slot. Each driver yields to the cooperative scheduler
        // instead, and the first error retires its siblings. Credit-paced sinks below
        // keep their continuations, which suspend as blocked simulated drivers. A
        // cancelled stream or query fails the driver instead of ending it as complete.
        let sim_pool = pool(host.as_deref()).expect("simulated host has a morsel pool");
        let result = run_driver_tasks_quanta(&sim_pool, count, init, &|state| {
            if let Some(sink) = pull
                && sink.producer_retired()?
            {
                return Ok(false);
            }
            more(state)
        });
        if result.is_err()
            && let Some(sink) = pull
        {
            sink.cancel_producer();
        }
        return result;
    }
    if let PipelineSinkKind::Pull(sink)
    | PipelineSinkKind::GracePull(sink)
    | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Pull(sink), _) = sink_kind
    {
        return run_scoped_sink_drivers(
            host,
            pool,
            count,
            "Missing pull driver outcome",
            &|| sink.cancel_producer(),
            &|d, host| {
                let mut state = init(d)?;
                while !sink.producer_retired()? && more(&mut state)? {
                    if let Some(reason) = state.blocked.take() {
                        match host {
                            Some(host) => reason.wait_local_for_host(host),
                            None => reason.wait_local(),
                        }
                    }
                }
                Ok(state.sink)
            },
        );
    }
    if matches!(sink_kind, PipelineSinkKind::TableSink { runtime, spec, .. } if runtime.upload_buffer_bytes(spec).is_some())
        || matches!(
            sink_kind,
            PipelineSinkKind::Stream(_)
                | PipelineSinkKind::HashAggStreamingPartial(_, PartialSink::Shuffle(_), _)
        )
    {
        let _driver = pool(host.as_deref()).map(|p| p.enter_driver());
        return crate::pool::credit::run(count, |d| {
            let mut state = init(d)?;
            while more(&mut state)? {
                crate::pool::credit::checkpoint(state.blocked.take())?;
            }
            Ok(state.sink)
        });
    }
    if let Some(pool) = pool(host.as_deref()) {
        run_driver_tasks_quanta(&pool, count, init, more)
    } else {
        (0..count)
            .map(|d| {
                let mut state = init(d)?;
                while more(&mut state)? {
                    if let Some(reason) = state.blocked.take() {
                        reason.wait_local();
                    }
                }
                Ok(state.sink)
            })
            .collect()
    }
}

pub fn run_driver_tasks_quanta<'a, S: Send>(
    pool: &MorselThreadPool,
    count: usize,
    init: &(impl Fn(usize) -> exn::Result<SinkDriverState<'a, S>, ExecError> + Sync),
    advance: &(impl Fn(&mut SinkDriverState<'a, S>) -> exn::Result<bool, ExecError> + Sync),
) -> exn::Result<Vec<DriverSink<'a>>, ExecError> {
    let results: Vec<_> = (0..count).map(|_| Mutex::new(None)).collect();
    // The first failure retires every sibling at its next step, so no driver keeps
    // producing into, or waiting on, a pipeline whose result is already an error.
    let aborted = AtomicBool::new(false);
    let first_error = Mutex::new(None);
    let init = |d| (!aborted.load(Ordering::Acquire)).then(|| init(d));
    pool.scope_quanta(count, &init, &|d, state, budget| {
        let Some(state) = state else {
            return QuantumStep::Done;
        };
        let outcome = state.and_then(|mut state| {
            while !aborted.load(Ordering::Acquire) && advance(&mut state)? {
                if let Some(reason) = state.blocked.take() {
                    return Ok(QuantumStep::Blocked(Some(Ok(state)), reason));
                }
                if budget.should_yield() {
                    return Ok(QuantumStep::Continue(Some(Ok(state))));
                }
            }
            if !aborted.load(Ordering::Acquire) {
                *results[d].lock() = Some(state.sink);
            }
            Ok(QuantumStep::Done)
        });
        outcome.unwrap_or_else(|e| {
            first_error.lock().get_or_insert(e);
            aborted.store(true, Ordering::Release);
            QuantumStep::Done
        })
    });
    if let Some(error) = first_error.into_inner() {
        return Err(error);
    }
    results
        .into_iter()
        .map(|r| {
            r.into_inner()
                .ok_or_else(|| ExecError::internal("Missing driver result").into())
        })
        .collect()
}

type ScopedSinkWork<'a, T> =
    dyn Fn(usize, Option<&goose_ir::GlobalContext>) -> exn::Result<T, ExecError> + Sync + 'a;

/// Runs pull-stream drivers outside the morsel pool so a paused consumer
/// holding a channel-full pull stream cannot block a pool worker during nested scopes.
fn run_scoped_sink_drivers<T: Send>(
    global: Option<Arc<goose_ir::GlobalContext>>,
    pool: impl FnOnce(Option<&goose_ir::GlobalContext>) -> Option<Arc<MorselThreadPool>>,
    count: usize,
    missing_msg: &'static str,
    abort: &(dyn Fn() + Sync),
    work: &ScopedSinkWork<'_, T>,
) -> exn::Result<Vec<T>, ExecError> {
    if count <= 1 {
        return match work(0, global.as_deref()) {
            Ok(value) => Ok(vec![value]),
            Err(error) => {
                abort();
                Err(error)
            }
        };
    }
    let first_error = Mutex::new(None);
    let outcomes: Vec<Mutex<Option<T>>> = (0..count).map(|_| Mutex::new(None)).collect();
    let pool = pool(global.as_deref());
    let deadline = goose_vector::QueryDeadline::current();
    let scan_budget = goose_vector::ScanByteBudget::current();
    let record_error = |error: exn::Exn<ExecError>| {
        let mut first = first_error.lock();
        if first.is_none() {
            *first = Some(error);
            abort();
        }
    };
    let run_one = |driver: usize, host: Option<&goose_ir::GlobalContext>| {
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| work(driver, host)))
            .unwrap_or_else(|_| Err(ExecError::internal("Pipeline driver panicked").into()));
        match outcome {
            Ok(value) => *outcomes[driver].lock() = Some(value),
            Err(error) => record_error(error),
        }
    };
    std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(count - 1);
        for driver in 1..count {
            let global = global.clone();
            let pool = pool.clone();
            let scan_budget = scan_budget.clone();
            let record_error = &record_error;
            let run_one = &run_one;
            match std::thread::Builder::new()
                .name(format!("goose-pull-{driver}"))
                .spawn_scoped(scope, move || {
                    let _global = global.as_ref().map(goose_ir::GlobalContext::enter);
                    let _query = pool.as_ref().map(MorselThreadPool::enter_driver);
                    let _deadline = deadline.enter_for_optional_host(global.clone());
                    let _scan_budget = scan_budget.enter();
                    run_one(driver, global.as_deref());
                }) {
                Ok(handle) => handles.push(handle),
                Err(error) => {
                    record_error(
                        ExecError::internal(format!(
                            "Could not start pipeline driver thread: {error}"
                        ))
                        .into(),
                    );
                    break;
                }
            }
        }
        run_one(0, global.as_deref());
        for handle in handles {
            if handle.join().is_err() {
                record_error(ExecError::internal("Pipeline driver panicked").into());
            }
        }
    });
    if let Some(error) = first_error.into_inner() {
        return Err(error);
    }
    outcomes
        .into_iter()
        .map(|slot| {
            slot.into_inner()
                .ok_or_else(|| ExecError::internal(missing_msg).into())
        })
        .collect()
}
