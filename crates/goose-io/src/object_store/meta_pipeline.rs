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

//! Staged async I/O + parallel CPU metadata decoding pipelines.
//!
//! Decouples non-blocking object-store fetches (spawned onto the resident `goose-io`
//! Tokio runtime) from CPU-bound Avro/Thrift/statistics decoding (on the caller
//! and scoped worker threads) through bounded `io_channel` queues with automatic
//! backpressure and `Drop` auto-cancellation.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Waker;

use asyncband::event::ManualResetEvent;
use goose_ir::GlobalContext;
use parking_lot::Mutex;

use crate::IoError;
use crate::io_channel::IoReceiver;
use crate::io_channel::bounded_io_channel;
use crate::object_store::BoxFuture;
use crate::object_store::IoRequestContext;
use crate::object_store::JoinAllResults;
use crate::object_store::query_read;

const MAX_DECODE_WORKERS: usize = 32;
const MAX_LOCAL_METADATA_WORKERS: usize = 64;

pub(crate) fn metadata_decode_threads(work_hint: usize) -> usize {
    metadata_decode_threads_for_host(&crate::object_store::ambient_host(), work_hint)
}

pub(crate) fn metadata_decode_threads_for_host(host: &GlobalContext, work_hint: usize) -> usize {
    host.available_parallelism()
        .clamp(1, MAX_DECODE_WORKERS)
        .min(work_hint.max(1))
}

pub(crate) fn local_metadata_threads(work_hint: usize) -> usize {
    local_metadata_threads_for_host(&crate::object_store::ambient_host(), work_hint)
}

pub(crate) fn local_metadata_threads_for_host(host: &GlobalContext, work_hint: usize) -> usize {
    host.available_parallelism()
        .clamp(1, MAX_LOCAL_METADATA_WORKERS)
        .min(work_hint.max(1))
}

struct SharedError {
    failed: AtomicBool,
    first: Mutex<Option<exn::Exn<IoError>>>,
    cancel: ManualResetEvent,
}

impl SharedError {
    fn new() -> Self {
        Self {
            failed: AtomicBool::new(false),
            first: Mutex::new(None),
            cancel: ManualResetEvent::new(),
        }
    }

    fn is_failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn record(&self, err: exn::Exn<IoError>) {
        let mut slot = self.first.lock();
        if slot.is_none() {
            *slot = Some(err);
        }
        drop(slot);
        self.failed.store(true, Ordering::Release);
        self.cancel.set();
    }

    fn take(&self) -> Option<exn::Exn<IoError>> {
        self.first.lock().take()
    }
}

/// Spawns `fetch` concurrently onto the resident `goose-io` runtime (up to
/// `io_concurrency` in flight), streams raw payloads through a bounded channel
/// with backpressure and `Drop` auto-cancellation, and interleaves CPU-bound
/// `decode` across the calling thread and scoped worker threads.
///
/// Results are returned in the exact input order of `items`.
pub(crate) fn run_interleaved_fetch_decode<Ctx, Item, Raw, Out, FetchFn, DecodeFn>(
    ctx: Ctx,
    items: Vec<Item>,
    io_concurrency: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<Vec<Out>, IoError>
where
    Ctx: Send + Sync + 'static,
    Item: Send + Sync + 'static,
    Raw: Send + 'static,
    Out: Send,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Item) -> BoxFuture<'a, exn::Result<Raw, IoError>>
        + Send
        + Sync
        + 'static,
    DecodeFn: Fn(&Item, Raw) -> exn::Result<Out, IoError> + Sync,
{
    run_interleaved_fetch_decode_with_request(
        IoRequestContext::capture(),
        ctx,
        items,
        io_concurrency,
        fetch,
        decode,
    )
}

fn run_interleaved_fetch_decode_with_request<Ctx, Item, Raw, Out, FetchFn, DecodeFn>(
    request: IoRequestContext,
    ctx: Ctx,
    items: Vec<Item>,
    io_concurrency: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<Vec<Out>, IoError>
where
    Ctx: Send + Sync + 'static,
    Item: Send + Sync + 'static,
    Raw: Send + 'static,
    Out: Send,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Item) -> BoxFuture<'a, exn::Result<Raw, IoError>>
        + Send
        + Sync
        + 'static,
    DecodeFn: Fn(&Item, Raw) -> exn::Result<Out, IoError> + Sync,
{
    let total = items.len();
    if total == 0 {
        return Ok(Vec::new());
    }
    let jobs: Vec<(usize, Item)> = items.into_iter().enumerate().collect();
    let results: Mutex<Vec<Option<Out>>> = Mutex::new((0..total).map(|_| None).collect());
    run_staged_pipeline_inner(
        request,
        ctx,
        jobs,
        Vec::new(),
        io_concurrency.max(1).min(total),
        total,
        move |ctx, (_, item)| fetch(ctx, item),
        |(idx, item), raw, _| {
            let decoded = decode(&item, raw)?;
            results.lock()[idx] = Some(decoded);
            Ok(())
        },
    )?;
    results
        .into_inner()
        .into_iter()
        .map(|slot| {
            slot.ok_or_else(|| {
                exn::Exn::new(IoError::internal(
                    "Async metadata fetch pipeline terminated before producing all items",
                ))
            })
        })
        .collect()
}

struct StagedQueueState<Job> {
    high: VecDeque<Job>,
    low: VecDeque<Job>,
    waiters: Vec<Waker>,
    closed: bool,
}

struct StagedIoQueue<Job> {
    state: Mutex<StagedQueueState<Job>>,
    pending: AtomicUsize,
}

impl<Job> StagedIoQueue<Job> {
    fn new(high: Vec<Job>, low: Vec<Job>) -> Self {
        let pending = high.len() + low.len();
        Self {
            state: Mutex::new(StagedQueueState {
                high: high.into(),
                low: low.into(),
                waiters: Vec::new(),
                closed: pending == 0,
            }),
            pending: AtomicUsize::new(pending),
        }
    }

    fn push_low(&self, job: Job) {
        self.pending.fetch_add(1, Ordering::AcqRel);
        let waker = {
            let mut state = self.state.lock();
            if state.closed {
                self.pending.fetch_sub(1, Ordering::AcqRel);
                return;
            }
            state.low.push_back(job);
            state.waiters.pop()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn finish_one(&self) -> bool {
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.close();
            true
        } else {
            false
        }
    }

    fn close(&self) {
        let waiters = {
            let mut state = self.state.lock();
            state.closed = true;
            state.high.clear();
            state.low.clear();
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    fn pop_async(&self) -> StagedPopFuture<'_, Job> {
        StagedPopFuture { queue: self }
    }
}

struct StagedPopFuture<'a, Job> {
    queue: &'a StagedIoQueue<Job>,
}

impl<Job> Future for StagedPopFuture<'_, Job> {
    type Output = Option<Job>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.queue.state.lock();
        if let Some(job) = state.high.pop_front().or_else(|| state.low.pop_front()) {
            return Poll::Ready(Some(job));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        if !state.waiters.iter().any(|w| w.will_wake(cx.waker())) {
            state.waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Runs a zero-barrier two-stage async-fetch + parallel-CPU-decode pipeline.
///
/// High-priority jobs (e.g. Stage 1 Iceberg manifests) are dispatched on `goose-io`
/// before low-priority jobs (e.g. Stage 2 Parquet footers), streaming raw results
/// over a bounded channel to CPU decode workers. Newly discovered child jobs passed
/// to `enqueue_low` immediately wake async I/O workers while Stage 1 continues.
pub fn run_staged_interleaved_pipeline<Ctx, Job, Raw, FetchFn, DecodeFn>(
    ctx: Ctx,
    initial_high: Vec<Job>,
    initial_low: Vec<Job>,
    io_concurrency: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<(), IoError>
where
    Ctx: Send + Sync + 'static,
    Job: Send + 'static,
    Raw: Send + 'static,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Job) -> BoxFuture<'a, exn::Result<Raw, IoError>>
        + Send
        + Sync
        + 'static,
    DecodeFn: Fn(Job, Raw, &mut dyn FnMut(Job)) -> exn::Result<(), IoError> + Sync,
{
    let total_initial = initial_high.len() + initial_low.len();
    run_staged_pipeline_inner(
        IoRequestContext::capture(),
        ctx,
        initial_high,
        initial_low,
        io_concurrency,
        total_initial.max(4),
        fetch,
        decode,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "internal staged metadata pipeline worker taking explicit request and callbacks"
)]
fn run_staged_pipeline_inner<Ctx, Job, Raw, FetchFn, DecodeFn>(
    request: IoRequestContext,
    ctx: Ctx,
    initial_high: Vec<Job>,
    initial_low: Vec<Job>,
    io_concurrency: usize,
    cpu_hint: usize,
    fetch: FetchFn,
    decode: DecodeFn,
) -> exn::Result<(), IoError>
where
    Ctx: Send + Sync + 'static,
    Job: Send + 'static,
    Raw: Send + 'static,
    FetchFn: for<'a> Fn(&'a Ctx, &'a Job) -> BoxFuture<'a, exn::Result<Raw, IoError>>
        + Send
        + Sync
        + 'static,
    DecodeFn: Fn(Job, Raw, &mut dyn FnMut(Job)) -> exn::Result<(), IoError> + Sync,
{
    let total_initial = initial_high.len() + initial_low.len();
    if total_initial == 0 {
        return Ok(());
    }
    let (host, _) = request.resolved_host_and_io();
    let io_workers = io_concurrency.max(1);
    let cpu_workers = if io_workers == 1 {
        1
    } else {
        metadata_decode_threads_for_host(&host, cpu_hint)
    };
    let max_buffered = io_workers.clamp(8, 128);

    let ctx = Arc::new(ctx);
    let fetch = Arc::new(fetch);
    let staged_queue = Arc::new(StagedIoQueue::new(initial_high, initial_low));
    let shared_err = Arc::new(SharedError::new());
    let (tx, rx) = bounded_io_channel::<exn::Result<(Job, Raw), IoError>>(max_buffered);

    let scan_budget = request.budget.clone();
    let deadline = request.deadline;
    let request = Arc::new(request);
    let producer = {
        let ctx = Arc::clone(&ctx);
        let fetch = Arc::clone(&fetch);
        let staged_queue = Arc::clone(&staged_queue);
        let shared_err = Arc::clone(&shared_err);
        request.spawn_io(async move {
            let run = query_read(&scan_budget, deadline, async {
                let worker = || {
                    let ctx = Arc::clone(&ctx);
                    let fetch = Arc::clone(&fetch);
                    let staged_queue = Arc::clone(&staged_queue);
                    let shared_err = Arc::clone(&shared_err);
                    let tx = tx.clone();
                    async move {
                        loop {
                            if shared_err.is_failed() || tx.is_closed() {
                                return Ok(());
                            }
                            let job = tokio::select! {
                                biased;
                                () = shared_err.cancel.wait() => return Ok(()),
                                job = staged_queue.pop_async() => match job {
                                    Some(job) => job,
                                    None => return Ok(()),
                                },
                            };
                            let fetched = tokio::select! {
                                biased;
                                () = shared_err.cancel.wait() => return Ok(()),
                                res = fetch(&ctx, &job) => res,
                            };
                            match fetched {
                                Ok(raw) => {
                                    let sent = tokio::select! {
                                        biased;
                                        () = shared_err.cancel.wait() => false,
                                        ok = tx.send(Ok((job, raw))) => ok.is_ok(),
                                    };
                                    if !sent {
                                        return Ok(());
                                    }
                                }
                                Err(err) => {
                                    shared_err.record(err);
                                    staged_queue.close();
                                    return Ok(());
                                }
                            }
                        }
                    }
                };
                let workers: Vec<BoxFuture<'static, exn::Result<(), IoError>>> = (0..io_workers)
                    .map(|_| Box::pin(worker()) as BoxFuture<'static, _>)
                    .collect();
                drop(tx);
                JoinAllResults::new(workers).await?;
                Ok(())
            })
            .await;
            if let Err(err) = run {
                shared_err.record(err);
                staged_queue.close();
            }
        })
    };
    rx.attach_abort(producer.abort_handle());

    struct CloseQueueOnDrop<J>(Arc<StagedIoQueue<J>>);
    impl<J> Drop for CloseQueueOnDrop<J> {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _queue_guard = CloseQueueOnDrop(Arc::clone(&staged_queue));

    struct ConsumerAbortGuard<'a, J, R> {
        staged_queue: &'a StagedIoQueue<J>,
        rx: &'a IoReceiver<exn::Result<(J, R), IoError>>,
        completed: bool,
    }
    impl<J, R> Drop for ConsumerAbortGuard<'_, J, R> {
        fn drop(&mut self) {
            if !self.completed {
                self.staged_queue.close();
                self.rx.close_and_abort();
            }
        }
    }

    let run_consumer = |rx: IoReceiver<exn::Result<(Job, Raw), IoError>>| {
        let mut guard = ConsumerAbortGuard {
            staged_queue: &staged_queue,
            rx: &rx,
            completed: false,
        };
        while let Some(msg) = rx.recv_blocking() {
            if shared_err.is_failed() {
                staged_queue.close();
                rx.close_and_abort();
                break;
            }
            match msg {
                Ok((job, raw)) => {
                    let res = decode(job, raw, &mut |child| {
                        if !shared_err.is_failed() {
                            staged_queue.push_low(child);
                        }
                    });
                    match res {
                        Ok(()) => {
                            if staged_queue.finish_one() {
                                rx.close_and_abort();
                                break;
                            }
                        }
                        Err(err) => {
                            shared_err.record(err);
                            staged_queue.close();
                            rx.close_and_abort();
                            break;
                        }
                    }
                }
                Err(err) => {
                    shared_err.record(err);
                    staged_queue.close();
                    rx.close_and_abort();
                    break;
                }
            }
        }
        guard.completed = true;
    };

    if cpu_workers <= 1 {
        run_consumer(rx);
    } else {
        std::thread::scope(|scope| {
            for _ in 0..cpu_workers.saturating_sub(1) {
                let rx_worker = rx.clone();
                let host = Arc::clone(&host);
                let run_ref = &run_consumer;
                scope.spawn(move || {
                    let _host = host.enter();
                    let _deadline = deadline.replace();
                    run_ref(rx_worker);
                });
            }
            run_consumer(rx);
        });
    }

    if let Some(err) = shared_err.take() {
        return Err(err);
    }
    if staged_queue.pending.load(Ordering::Acquire) != 0 {
        return Err(exn::Exn::new(IoError::internal(
            "Async staged metadata fetch pipeline terminated with pending jobs",
        )));
    }
    Ok(())
}
