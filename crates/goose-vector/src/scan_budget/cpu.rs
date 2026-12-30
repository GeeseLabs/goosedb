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

//! CPU time charged to a query using calling-thread CPU clocks retired periodically and on exit.
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU32;
use std::sync::atomic::Ordering;

use crate::scan_budget::ScanByteBudget;

/// Sentinel value indicating no active flow-plan operator on the current thread.
pub const NO_FLOW_OP: u32 = 0;

/// Cache-line-padded per-thread active flow operator slot.
///
/// Written exclusively by its owning OS thread via relaxed atomics when flow sampling is active,
/// and read periodically by the background flow-sampling thread.
#[repr(align(64))]
#[derive(Debug, Default)]
struct ThreadFlowSlot {
    active_op: AtomicU32,
    last_op: AtomicU32,
}

/// Per-thread CPU and active-operator snapshot captured from a query's live CPU ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadCpuSnapshot {
    pub id: String,
    pub cpu_ns: u64,
    pub active: bool,
    /// 0-based flow plan node index currently executing on this thread, if any.
    pub active_op: Option<u32>,
    /// Most recent 0-based flow plan node index observed on this thread in this query, if any.
    pub last_op: Option<u32>,
}

#[derive(Debug)]
struct ThreadCpuEntry {
    retired_ns: u64,
    active_count: usize,
    slot: Arc<ThreadFlowSlot>,
}

#[derive(Default, Debug)]
struct CpuState {
    retired_ns: u64,
    supported: bool,
    capacity: u64,
    threads: BTreeMap<Arc<str>, ThreadCpuEntry>,
    workers: Option<BTreeMap<String, WorkerCpu>>,
}

pub(crate) struct QueryCpuLedger {
    host: Arc<goose_ir::GlobalContext>,
    state: Mutex<CpuState>,
}

impl std::fmt::Debug for QueryCpuLedger {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryCpuLedger")
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl QueryCpuLedger {
    pub(crate) fn new(host: Arc<goose_ir::GlobalContext>) -> Self {
        Self {
            host,
            state: Mutex::new(CpuState::default()),
        }
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn host(&self) -> &Arc<goose_ir::GlobalContext> {
        &self.host
    }
}

#[derive(Debug, Default)]
struct WorkerCpu {
    last: Option<(u64, u64)>,
    available: bool,
}

/// Minimum calling-thread CPU time between periodic flushes of an active scope.
const FLUSH_INTERVAL_NS: u64 = 10_000_000;
/// Upper bound on adaptive sampling stride between periodic CPU clock checks.
const MAX_FLUSH_STRIDE: u32 = 64;

type Ledger = Arc<QueryCpuLedger>;
struct CpuSample {
    ledger: Ledger,
    host: Arc<goose_ir::GlobalContext>,
    start: u64,
    label: Arc<str>,
    until_sample: u32,
    stride: u32,
}
thread_local! {
    static ACTIVE: RefCell<Option<CpuSample>> = const { RefCell::new(None) };
    static THREAD_INFO: (Arc<str>, Arc<ThreadFlowSlot>) = {
        let label = std::thread::current()
            .name()
            .filter(|name| !name.is_empty())
            .unwrap_or("main")
            .to_owned();
        (Arc::from(label), Arc::new(ThreadFlowSlot::default()))
    };
}

fn current_thread_info() -> (Arc<str>, Arc<ThreadFlowSlot>) {
    THREAD_INFO.with(|(label, slot)| (Arc::clone(label), Arc::clone(slot)))
}

/// RAII guard restoring the previous active flow operator on the current thread.
pub struct ThreadFlowOpGuard {
    prev: u32,
    active: bool,
    _nosend: std::marker::PhantomData<*mut ()>,
}

impl Drop for ThreadFlowOpGuard {
    #[inline]
    fn drop(&mut self) {
        if self.active {
            THREAD_INFO.with(|(_, slot)| {
                slot.active_op.store(self.prev, Ordering::Relaxed);
            });
        }
    }
}

/// Set the current thread's active flow operator encoding (`0` = none, `idx + 1` = node `idx`).
#[inline]
pub fn enter_thread_flow_op(encoded_op: u32) -> ThreadFlowOpGuard {
    if encoded_op == NO_FLOW_OP {
        return ThreadFlowOpGuard {
            prev: NO_FLOW_OP,
            active: false,
            _nosend: std::marker::PhantomData,
        };
    }
    let prev = THREAD_INFO.with(|(_, slot)| {
        let prev = slot.active_op.load(Ordering::Relaxed);
        slot.active_op.store(encoded_op, Ordering::Relaxed);
        slot.last_op.store(encoded_op, Ordering::Relaxed);
        prev
    });
    ThreadFlowOpGuard {
        prev,
        active: true,
        _nosend: std::marker::PhantomData,
    }
}

/// Read the current thread's active flow operator encoding (`0` = none, `idx + 1` = node `idx`).
#[inline]
pub fn current_thread_flow_op() -> u32 {
    THREAD_INFO.with(|(_, slot)| slot.active_op.load(Ordering::Relaxed))
}

fn decode_flow_op(encoded: u32) -> Option<u32> {
    encoded.checked_sub(1)
}

fn retire_delta(ledger: &Ledger, label: &Arc<str>, delta: u64) {
    if delta == 0 {
        return;
    }
    let mut state = ledger.state.lock().expect("CPU ledger");
    state.retired_ns = state.retired_ns.saturating_add(delta);
    if let Some(entry) = state.threads.get_mut(label) {
        entry.retired_ns = entry.retired_ns.saturating_add(delta);
    }
}

fn begin(ledger: Ledger, host: Arc<goose_ir::GlobalContext>) -> Option<CpuSample> {
    let start = host.thread_cpu_time_ns()?;
    let (label, slot) = current_thread_info();
    if slot.active_op.load(Ordering::Relaxed) == NO_FLOW_OP {
        slot.last_op.store(NO_FLOW_OP, Ordering::Relaxed);
    }
    let mut state = ledger.state.lock().expect("CPU ledger");
    state.supported = true;
    let entry = state
        .threads
        .entry(Arc::clone(&label))
        .or_insert_with(|| ThreadCpuEntry {
            retired_ns: 0,
            active_count: 0,
            slot,
        });
    entry.active_count += 1;
    drop(state);
    Some(CpuSample {
        ledger,
        host,
        start,
        label,
        until_sample: 1,
        stride: 1,
    })
}

fn finish(active: CpuSample) -> (Ledger, Arc<goose_ir::GlobalContext>) {
    let delta = active
        .host
        .thread_cpu_time_ns()
        .map(|end| end.saturating_sub(active.start));
    let mut state = active.ledger.state.lock().expect("CPU ledger");
    if let Some(delta) = delta {
        state.retired_ns = state.retired_ns.saturating_add(delta);
    }
    if let Some(entry) = state.threads.get_mut(&active.label) {
        entry.active_count = entry.active_count.saturating_sub(1);
        if let Some(delta) = delta {
            entry.retired_ns = entry.retired_ns.saturating_add(delta);
        }
    }
    drop(state);
    (active.ledger, active.host)
}

/// Flushes accumulated CPU time for the calling thread's active query scope into its ledger.
///
/// Reads only the calling thread's own CPU clock so long-running operators publish live CPU
/// progress without cross-thread clock reads.
pub fn flush_active_query_cpu() {
    ACTIVE.with_borrow_mut(|slot| {
        let Some(active) = slot.as_mut() else {
            return;
        };
        let Some(now) = active.host.thread_cpu_time_ns() else {
            return;
        };
        let delta = now.saturating_sub(active.start);
        active.start = active.start.max(now);
        active.until_sample = active.stride;
        retire_delta(&active.ledger, &active.label, delta);
    });
}

/// Periodically flushes accumulated CPU time for the calling thread's active query scope.
///
/// Uses an adaptive call stride and a 10 ms CPU-time threshold to avoid per-batch clock
/// syscalls and ledger lock contention while keeping live progress reporting up to date.
#[inline]
pub fn maybe_flush_active_query_cpu() {
    ACTIVE.with_borrow_mut(|slot| {
        let Some(active) = slot.as_mut() else {
            return;
        };
        if active.until_sample > 1 {
            active.until_sample -= 1;
            return;
        }
        let Some(now) = active.host.thread_cpu_time_ns() else {
            active.until_sample = MAX_FLUSH_STRIDE;
            return;
        };
        let delta = now.saturating_sub(active.start);
        if delta >= FLUSH_INTERVAL_NS {
            active.start = active.start.max(now);
            if delta >= FLUSH_INTERVAL_NS * 4 {
                active.stride = 1;
            } else if delta >= FLUSH_INTERVAL_NS * 2 {
                active.stride = (active.stride / 2).max(1);
            }
            active.until_sample = active.stride;
            retire_delta(&active.ledger, &active.label, delta);
        } else {
            if delta < FLUSH_INTERVAL_NS / 4 {
                active.stride = (active.stride * 2).min(MAX_FLUSH_STRIDE);
            }
            active.until_sample = active.stride;
        }
    });
}

enum CpuRestore {
    Unchanged,
    Clear,
    Restore(Ledger, Arc<goose_ir::GlobalContext>),
}

/// Restores the previous query when the pool executes a nested driver on this thread.
pub struct QueryCpuScope {
    restore: CpuRestore,
    _nosend: std::marker::PhantomData<*mut ()>,
}

impl Drop for QueryCpuScope {
    fn drop(&mut self) {
        match std::mem::replace(&mut self.restore, CpuRestore::Unchanged) {
            CpuRestore::Unchanged => {}
            CpuRestore::Clear => {
                if let Some(current) = ACTIVE.take() {
                    finish(current);
                }
                ACTIVE.set(None);
            }
            CpuRestore::Restore(previous, host) => {
                if let Some(current) = ACTIVE.take() {
                    finish(current);
                }
                ACTIVE.set(begin(previous, host));
            }
        }
    }
}

impl ScanByteBudget {
    pub fn enter_query_cpu(&self) -> QueryCpuScope {
        let target = self.progress.as_ref().map(|s| (&s.cpu, &s.cpu.host));
        Self::enter_cpu_target(target)
    }

    pub fn enter_query_cpu_for_host(&self, host: &Arc<goose_ir::GlobalContext>) -> QueryCpuScope {
        let target = self.progress.as_ref().map(|s| (&s.cpu, host));
        Self::enter_cpu_target(target)
    }

    fn enter_cpu_target(target: Option<(&Ledger, &Arc<goose_ir::GlobalContext>)>) -> QueryCpuScope {
        let same = ACTIVE.with_borrow(|active| match (active, target) {
            (None, None) => true,
            (Some(old), Some((new_ledger, new_host))) => {
                Arc::ptr_eq(&old.ledger, new_ledger) && Arc::ptr_eq(&old.host, new_host)
            }
            _ => false,
        });
        if same {
            return QueryCpuScope {
                restore: CpuRestore::Unchanged,
                _nosend: std::marker::PhantomData,
            };
        }
        let restore = match ACTIVE.take().map(finish) {
            Some((previous, prev_host)) => CpuRestore::Restore(previous, prev_host),
            None => CpuRestore::Clear,
        };
        ACTIVE.set(target.and_then(|(ledger, host)| begin(Arc::clone(ledger), Arc::clone(host))));
        QueryCpuScope {
            restore,
            _nosend: std::marker::PhantomData,
        }
    }

    pub fn set_cpu_capacity(&self, capacity: usize) {
        if let Some(s) = &self.progress {
            Self::apply_cpu_capacity(&s.cpu, &s.cpu.host, capacity);
        }
    }

    pub fn set_cpu_capacity_for_host(&self, host: &goose_ir::GlobalContext, capacity: usize) {
        if let Some(s) = &self.progress {
            Self::apply_cpu_capacity(&s.cpu, host, capacity);
        }
    }

    fn apply_cpu_capacity(
        ledger: &QueryCpuLedger,
        host: &goose_ir::GlobalContext,
        capacity: usize,
    ) {
        let mut state = ledger.state.lock().expect("CPU ledger");
        state.capacity = capacity as u64;
        state.supported = host.thread_cpu_time_ns().is_some();
    }

    pub fn set_cpu_workers(&self, workers: &[String]) {
        if let Some(s) = &self.progress {
            s.cpu.state.lock().expect("CPU ledger").workers = Some(
                workers
                    .iter()
                    .map(|k| (k.clone(), WorkerCpu::default()))
                    .collect(),
            );
        }
    }

    pub fn observe_worker_cpu(&self, addr: &str, usage: Option<(u64, u64)>) {
        let Some(s) = &self.progress else { return };
        let mut state = s.cpu.state.lock().expect("CPU ledger");
        if let Some(workers) = &mut state.workers {
            let sample = workers.entry(addr.to_owned()).or_default();
            sample.available = usage.is_some();
            if let Some((ns, cores)) = usage {
                sample.last = Some((sample.last.map_or(ns, |(last, _)| last.max(ns)), cores));
            }
        }
    }

    pub fn query_cpu(&self) -> Option<(u64, u64)> {
        let state = self
            .progress
            .as_ref()?
            .cpu
            .state
            .lock()
            .expect("CPU ledger");
        if let Some(workers) = &state.workers {
            if workers.is_empty() {
                return None;
            }
            return workers
                .values()
                .try_fold((0u64, 0u64), |(cpu, cap), sample| {
                    if !sample.available {
                        return None;
                    }
                    let (ns, cores) = sample.last?;
                    Some((cpu.saturating_add(ns), cap.saturating_add(cores)))
                });
        }
        if !state.supported || state.capacity == 0 {
            return None;
        }
        Some((state.retired_ns, state.capacity))
    }

    /// Sums cumulative CPU observed from all reporting workers, even if some leased workers
    /// never reported or disconnected mid-query.
    pub fn observed_query_cpu(&self) -> Option<(u64, u64)> {
        let state = self
            .progress
            .as_ref()?
            .cpu
            .state
            .lock()
            .expect("CPU ledger");
        if let Some(workers) = &state.workers {
            let mut seen = false;
            let mut total = (0u64, 0u64);
            for sample in workers.values() {
                if let Some((ns, cores)) = sample.last {
                    seen = true;
                    total.0 = total.0.saturating_add(ns);
                    total.1 = total.1.saturating_add(cores);
                }
            }
            return seen.then_some(total);
        }
        if !state.supported || state.capacity == 0 {
            return None;
        }
        Some((state.retired_ns, state.capacity))
    }

    pub fn query_thread_cpus(&self) -> Option<Vec<ThreadCpuSnapshot>> {
        let state = self
            .progress
            .as_ref()?
            .cpu
            .state
            .lock()
            .expect("CPU ledger");
        if state.workers.is_some() || !state.supported || state.capacity == 0 {
            return None;
        }
        let mut out = Vec::with_capacity(state.threads.len());
        for (label, entry) in &state.threads {
            let active = entry.active_count > 0;
            let active_op = active
                .then(|| decode_flow_op(entry.slot.active_op.load(Ordering::Relaxed)))
                .flatten();
            let last_op = decode_flow_op(entry.slot.last_op.load(Ordering::Relaxed));
            out.push(ThreadCpuSnapshot {
                id: label.to_string(),
                cpu_ns: entry.retired_ns,
                active,
                active_op,
                last_op,
            });
        }
        Some(out)
    }
}
