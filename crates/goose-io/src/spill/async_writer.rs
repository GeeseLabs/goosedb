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

//! Bounded asynchronous local spill write pipeline (`SpillIoPool` + per-file ordered
//! [`AsyncSpillFile`] strand) overlapping operator encoding/compression with disk writes.

use std::collections::VecDeque;
use std::io::Write;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::IoError;
use crate::local_io::AdmittedFile;
use crate::spill::governor::SpillExtentReservation;
use crate::spill::governor::SpillGovernor;

struct PoolQueue {
    strands: VecDeque<Arc<FileStrand>>,
    running_workers: usize,
    max_workers: usize,
}

/// Bounded asynchronous spill dispatcher routing per-file write strands onto the
/// shared `goose-io` blocking I/O pool with half the host I/O concurrency.
pub(crate) struct SpillIoPool {
    state: Arc<Mutex<PoolQueue>>,
}

impl SpillIoPool {
    pub(crate) fn new() -> Self {
        Self::for_host(&crate::object_store::ambient_host())
    }

    pub(crate) fn for_host(host: &GlobalContext) -> Self {
        let max_workers = crate::global::io_worker_count(host).div_ceil(2);
        Self {
            state: Arc::new(Mutex::new(PoolQueue {
                strands: VecDeque::new(),
                running_workers: 0,
                max_workers,
            })),
        }
    }

    fn enqueue(
        &self,
        strand: Arc<FileStrand>,
        io: &crate::IoGlobalContext,
        host: &Arc<GlobalContext>,
    ) {
        let should_spawn = {
            let mut q = self.state.lock();
            q.strands.push_back(strand);
            if q.running_workers < q.max_workers {
                q.running_workers += 1;
                true
            } else {
                false
            }
        };
        if should_spawn {
            let state = Arc::clone(&self.state);
            drop(crate::object_store::spawn_blocking_io_for_host(
                io,
                Arc::clone(host),
                crate::object_store::io_deadline(),
                move || {
                    drain_pool_worker(state);
                },
            ));
        }
    }
}

fn drain_pool_worker(state: Arc<Mutex<PoolQueue>>) {
    struct WorkerGuard(Arc<Mutex<PoolQueue>>);
    impl Drop for WorkerGuard {
        fn drop(&mut self) {
            let mut q = self.0.lock();
            q.running_workers = q.running_workers.saturating_sub(1);
            let respawn = !q.strands.is_empty() && q.running_workers < q.max_workers;
            let mut next_ctx = None;
            if respawn {
                q.running_workers += 1;
                next_ctx = q
                    .strands
                    .front()
                    .and_then(|strand| strand.pending_context());
            }
            drop(q);
            if respawn {
                let next = Arc::clone(&self.0);
                if let Some((host, io)) = next_ctx {
                    drop(crate::object_store::spawn_blocking_io_for_host(
                        &io,
                        host,
                        crate::object_store::io_deadline(),
                        move || {
                            drain_pool_worker(next);
                        },
                    ));
                } else {
                    drop(crate::object_store::spawn_blocking_io(move || {
                        drain_pool_worker(next);
                    }));
                }
            }
        }
    }

    let _guard = WorkerGuard(Arc::clone(&state));
    loop {
        let strand = {
            let mut q = state.lock();
            match q.strands.pop_front() {
                Some(strand) => strand,
                None => return,
            }
        };
        if strand.run_one_step() {
            let mut q = state.lock();
            q.strands.push_back(strand);
        }
    }
}

struct WriteContext {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    deadline: QueryDeadline,
}

impl WriteContext {
    fn capture(host: &Arc<GlobalContext>, io: &Arc<crate::IoGlobalContext>) -> Self {
        Self {
            host: Arc::clone(host),
            io: Arc::clone(io),
            deadline: crate::object_store::io_deadline(),
        }
    }
}

struct PendingChunk {
    bytes: Vec<u8>,
    reservation: SpillExtentReservation,
    ctx: WriteContext,
}

struct StrandState {
    file: Option<AdmittedFile>,
    file_offset: u64,
    queued: VecDeque<PendingChunk>,
    in_flight_bytes: usize,
    recycled: Option<Vec<u8>>,
    flush_request: Option<WriteContext>,
    active: bool,
    aborted: bool,
    error: Option<IoError>,
}

struct FileStrand {
    path: PathBuf,
    governor: Arc<SpillGovernor>,
    committed_bytes: Arc<AtomicU64>,
    recycle_cap: usize,
    inner: Mutex<StrandState>,
    done_cv: Condvar,
}

impl FileStrand {
    fn new(
        path: PathBuf,
        file: AdmittedFile,
        governor: Arc<SpillGovernor>,
        committed_bytes: Arc<AtomicU64>,
        recycle_cap: usize,
    ) -> Arc<Self> {
        Arc::new(Self {
            path,
            governor,
            committed_bytes,
            recycle_cap,
            inner: Mutex::new(StrandState {
                file: Some(file),
                file_offset: 0,
                queued: VecDeque::new(),
                in_flight_bytes: 0,
                recycled: None,
                flush_request: None,
                active: false,
                aborted: false,
                error: None,
            }),
            done_cv: Condvar::new(),
        })
    }

    fn pending_context(&self) -> Option<(Arc<GlobalContext>, Arc<crate::IoGlobalContext>)> {
        let st = self.inner.lock();
        st.queued
            .front()
            .map(|chunk| (Arc::clone(&chunk.ctx.host), Arc::clone(&chunk.ctx.io)))
            .or_else(|| {
                st.flush_request
                    .as_ref()
                    .map(|ctx| (Arc::clone(&ctx.host), Arc::clone(&ctx.io)))
            })
    }

    /// Executes at most one queued write chunk (or trailing flush) for this file,
    /// returning `true` if the strand still has pending work and should be re-queued
    /// for fair round-robin scheduling across concurrent spill files.
    fn run_one_step(&self) -> bool {
        enum Step {
            Write {
                file: AdmittedFile,
                offset: u64,
                chunk: PendingChunk,
            },
            Flush {
                file: AdmittedFile,
                ctx: WriteContext,
            },
            Done,
        }

        let step = {
            let mut st = self.inner.lock();
            if st.aborted || st.error.is_some() {
                st.queued.clear();
                st.flush_request = None;
                st.in_flight_bytes = 0;
                st.active = false;
                self.done_cv.notify_all();
                return false;
            }
            if let Some(chunk) = st.queued.pop_front() {
                let file = st
                    .file
                    .take()
                    .expect("active spill strand must own AdmittedFile");
                Step::Write {
                    file,
                    offset: st.file_offset,
                    chunk,
                }
            } else if let Some(ctx) = st.flush_request.take() {
                let file = st
                    .file
                    .take()
                    .expect("active spill strand must own AdmittedFile");
                Step::Flush { file, ctx }
            } else {
                st.active = false;
                self.done_cv.notify_all();
                Step::Done
            }
        };

        match step {
            Step::Done => false,
            Step::Write {
                mut file,
                mut offset,
                chunk,
            } => {
                let PendingChunk {
                    mut bytes,
                    reservation,
                    ctx,
                } = chunk;
                let chunk_len = bytes.len();
                let res = {
                    let _host = ctx.host.enter();
                    let _deadline = ctx.deadline.replace();
                    write_chunk_to_file(
                        &mut file,
                        &self.path,
                        &self.governor,
                        &mut offset,
                        &bytes,
                        reservation,
                        &self.committed_bytes,
                    )
                };

                let mut st = self.inner.lock();
                st.file = Some(file);
                st.file_offset = offset;
                st.in_flight_bytes = st.in_flight_bytes.saturating_sub(chunk_len);
                if st.recycled.is_none() && bytes.capacity() <= self.recycle_cap {
                    bytes.clear();
                    st.recycled = Some(bytes);
                }

                if let Err(err) = res {
                    st.error = Some(err);
                    st.queued.clear();
                    st.flush_request = None;
                    st.in_flight_bytes = 0;
                    st.active = false;
                    self.done_cv.notify_all();
                    return false;
                }

                if st.aborted {
                    st.queued.clear();
                    st.flush_request = None;
                    st.in_flight_bytes = 0;
                    st.active = false;
                    self.done_cv.notify_all();
                    return false;
                }

                // Wake any producer blocked on per-file in-flight backpressure.
                self.done_cv.notify_all();

                let more = !st.queued.is_empty() || st.flush_request.is_some();
                if !more {
                    st.active = false;
                    self.done_cv.notify_all();
                }
                more
            }
            Step::Flush { mut file, ctx } => {
                let res = {
                    let _host = ctx.host.enter();
                    let _deadline = ctx.deadline.replace();
                    flush_file(&mut file, &self.path, &self.governor)
                };
                let mut st = self.inner.lock();
                st.file = Some(file);
                if let Err(err) = res {
                    st.error = Some(err);
                    st.queued.clear();
                    st.flush_request = None;
                    st.in_flight_bytes = 0;
                }
                let more = !st.aborted
                    && st.error.is_none()
                    && (!st.queued.is_empty() || st.flush_request.is_some());
                if !more {
                    st.active = false;
                    self.done_cv.notify_all();
                }
                more
            }
        }
    }
}

/// Per-file buffered writer with optional bounded asynchronous flush onto [`SpillIoPool`].
///
/// Small files (that never exceed `flush_threshold` before `finish`) and container-metered
/// writers (`max_queued_bytes == 0`) perform zero background thread wakeups and write inline
/// on the caller thread, preserving exact thread-local context and strict memory bounds.
pub(crate) struct AsyncSpillFile {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    pool: Arc<SpillIoPool>,
    strand: Arc<FileStrand>,
    staging: Vec<u8>,
    staging_reservation: Option<SpillExtentReservation>,
    flush_threshold: usize,
    max_queued_bytes: usize,
    submitted_async: bool,
}

impl AsyncSpillFile {
    #[expect(
        clippy::too_many_arguments,
        reason = "internal async spill file constructor carrying explicit host and I/O contexts"
    )]
    pub(crate) fn new(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        pool: Arc<SpillIoPool>,
        path: PathBuf,
        file: AdmittedFile,
        governor: Arc<SpillGovernor>,
        committed_bytes: Arc<AtomicU64>,
        flush_threshold: usize,
        max_queued_bytes: usize,
    ) -> Self {
        let flush_threshold = flush_threshold.max(4096);
        let recycle_cap = flush_threshold;
        Self {
            host,
            io,
            pool,
            strand: FileStrand::new(path, file, governor, committed_bytes, recycle_cap),
            staging: Vec::with_capacity(flush_threshold),
            staging_reservation: None,
            flush_threshold,
            max_queued_bytes,
            submitted_async: false,
        }
    }

    pub(crate) fn latch_error(&self, err: IoError) {
        let mut st = self.strand.inner.lock();
        if st.error.is_none() {
            st.error = Some(err);
        }
    }

    pub(crate) fn buffer_capacity(&self) -> usize {
        self.staging
            .capacity()
            .saturating_add(self.strand.inner.lock().in_flight_bytes)
    }

    /// Appends `bytes` together with its pre-admitted [`SpillExtentReservation`].
    pub(crate) fn append(
        &mut self,
        bytes: &[u8],
        reservation: SpillExtentReservation,
    ) -> exn::Result<(), IoError> {
        // Fail fast if a prior background or inline write already failed.
        if let Some(err) = self.strand.inner.lock().error.clone() {
            return Err(exn::Exn::new(err));
        }
        if bytes.is_empty() {
            reservation.commit(0);
            return Ok(());
        }

        // Keep `staging.capacity()` strictly bounded to `flush_threshold` so per-writer
        // `retained_bytes()` never bloats under tight query memory pools.
        if !self.staging.is_empty()
            && self.staging.len().saturating_add(bytes.len()) > self.flush_threshold
        {
            self.flush_staging()?;
        }

        if bytes.len() > self.flush_threshold {
            if self.max_queued_bytes > 0 && bytes.len() <= self.max_queued_bytes {
                return self.submit_async_chunk(bytes.to_vec(), reservation);
            }
            return self.write_inline_direct(bytes, reservation);
        }

        if self
            .staging_reservation
            .as_ref()
            .is_some_and(|existing| existing.device_id() != reservation.device_id())
        {
            self.flush_staging()?;
        }

        self.staging.extend_from_slice(bytes);
        match &mut self.staging_reservation {
            Some(existing) => existing.merge(reservation),
            None => self.staging_reservation = Some(reservation),
        }

        if self.staging.len() >= self.flush_threshold {
            self.flush_staging()?;
        }
        Ok(())
    }

    /// Drains any active background write and writes an oversized block directly inline
    /// without growing `self.staging` or exceeding `self.max_queued_bytes`.
    fn write_inline_direct(
        &mut self,
        bytes: &[u8],
        reservation: SpillExtentReservation,
    ) -> exn::Result<(), IoError> {
        let mut st = self.strand.inner.lock();
        if st.active || !st.queued.is_empty() {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            while st.active || (st.error.is_none() && !st.queued.is_empty()) {
                self.strand.done_cv.wait(&mut st);
            }
        }
        if let Some(err) = st.error.clone() {
            return Err(exn::Exn::new(err));
        }
        let mut file = st
            .file
            .take()
            .expect("inline spill writer must own AdmittedFile");
        let mut offset = st.file_offset;
        drop(st);

        let res = {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            write_chunk_to_file(
                &mut file,
                &self.strand.path,
                &self.strand.governor,
                &mut offset,
                bytes,
                reservation,
                &self.strand.committed_bytes,
            )
        };

        let mut st = self.strand.inner.lock();
        st.file = Some(file);
        st.file_offset = offset;
        if let Err(err) = res {
            st.error = Some(err.clone());
            return Err(exn::Exn::new(err));
        }
        Ok(())
    }

    fn submit_async_chunk(
        &mut self,
        bytes: Vec<u8>,
        reservation: SpillExtentReservation,
    ) -> exn::Result<(), IoError> {
        let chunk_len = bytes.len();
        let ctx = WriteContext::capture(&self.host, &self.io);
        let host = Arc::clone(&ctx.host);
        let schedule = {
            let mut st = self.strand.inner.lock();
            if st.error.is_none()
                && !st.aborted
                && st.in_flight_bytes > 0
                && st.in_flight_bytes.saturating_add(chunk_len) > self.max_queued_bytes
            {
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                while st.error.is_none()
                    && !st.aborted
                    && st.in_flight_bytes > 0
                    && st.in_flight_bytes.saturating_add(chunk_len) > self.max_queued_bytes
                {
                    self.strand.done_cv.wait(&mut st);
                }
            }
            if let Some(err) = st.error.clone() {
                return Err(exn::Exn::new(err));
            }
            st.in_flight_bytes = st.in_flight_bytes.saturating_add(chunk_len);
            st.queued.push_back(PendingChunk {
                bytes,
                reservation,
                ctx,
            });
            if !st.active {
                st.active = true;
                true
            } else {
                false
            }
        };
        self.submitted_async = true;
        if schedule {
            self.pool.enqueue(Arc::clone(&self.strand), &self.io, &host);
        }
        Ok(())
    }

    fn flush_staging(&mut self) -> exn::Result<(), IoError> {
        if self.staging.is_empty() {
            if let Some(res) = self.staging_reservation.take() {
                res.commit(0);
            }
            return Ok(());
        }

        // Synchronous inline path when async queuing is disabled (tight container memory).
        if self.max_queued_bytes == 0 && !self.submitted_async {
            let reservation = self
                .staging_reservation
                .take()
                .expect("non-empty staging buffer must carry reservation");
            let mut st = self.strand.inner.lock();
            if let Some(err) = st.error.clone() {
                self.staging.clear();
                return Err(exn::Exn::new(err));
            }
            let mut file = st
                .file
                .take()
                .expect("inline spill writer must own AdmittedFile");
            let mut offset = st.file_offset;
            drop(st);

            let res = write_chunk_to_file(
                &mut file,
                &self.strand.path,
                &self.strand.governor,
                &mut offset,
                &self.staging,
                reservation,
                &self.strand.committed_bytes,
            );
            self.staging.clear();

            let mut st = self.strand.inner.lock();
            st.file = Some(file);
            st.file_offset = offset;
            if let Err(err) = res {
                st.error = Some(err.clone());
                return Err(exn::Exn::new(err));
            }
            return Ok(());
        }

        // Asynchronous bounded submission onto `SpillIoPool`.
        let reservation = self
            .staging_reservation
            .take()
            .expect("non-empty staging buffer must carry reservation");
        let chunk_len = self.staging.len();
        let ctx = WriteContext::capture(&self.host, &self.io);
        let host = Arc::clone(&ctx.host);

        let schedule = {
            let mut st = self.strand.inner.lock();
            if st.error.is_none()
                && !st.aborted
                && st.in_flight_bytes > 0
                && st.in_flight_bytes.saturating_add(chunk_len) > self.max_queued_bytes
            {
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                while st.error.is_none()
                    && !st.aborted
                    && st.in_flight_bytes > 0
                    && st.in_flight_bytes.saturating_add(chunk_len) > self.max_queued_bytes
                {
                    self.strand.done_cv.wait(&mut st);
                }
            }
            if let Some(err) = st.error.clone() {
                self.staging.clear();
                return Err(exn::Exn::new(err));
            }
            let recycled = st
                .recycled
                .take()
                .unwrap_or_else(|| Vec::with_capacity(self.flush_threshold));
            let bytes = std::mem::replace(&mut self.staging, recycled);
            st.in_flight_bytes = st.in_flight_bytes.saturating_add(chunk_len);
            st.queued.push_back(PendingChunk {
                bytes,
                reservation,
                ctx,
            });
            if !st.active {
                st.active = true;
                true
            } else {
                false
            }
        };
        self.submitted_async = true;
        if schedule {
            self.pool.enqueue(Arc::clone(&self.strand), &self.io, &host);
        }
        Ok(())
    }

    /// Flushes all buffered and queued writes, calls OS `flush`, closes the underlying
    /// `AdmittedFile`, and surfaces any write/flush error.
    pub(crate) fn finish(mut self) -> exn::Result<(), IoError> {
        if !self.submitted_async {
            // Fast inline path: zero pool wakeup, zero context switch.
            let mut st = self.strand.inner.lock();
            if let Some(err) = st.error.clone() {
                let _ = st.file.take();
                return Err(exn::Exn::new(err));
            }
            let mut file = st
                .file
                .take()
                .expect("inline spill writer must own AdmittedFile");
            let mut offset = st.file_offset;
            drop(st);

            let res = (|| -> Result<(), IoError> {
                let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
                if !self.staging.is_empty() {
                    let reservation = self
                        .staging_reservation
                        .take()
                        .expect("non-empty staging buffer must carry reservation");
                    write_chunk_to_file(
                        &mut file,
                        &self.strand.path,
                        &self.strand.governor,
                        &mut offset,
                        &self.staging,
                        reservation,
                        &self.strand.committed_bytes,
                    )?;
                    self.staging.clear();
                } else if let Some(res) = self.staging_reservation.take() {
                    res.commit(0);
                }
                flush_file(&mut file, &self.strand.path, &self.strand.governor)
            })();
            // Explicitly drop `AdmittedFile` before returning so the OS handle is closed
            // regardless of success or error (before `SpillFile::drop` unlinks on error).
            drop(file);

            let mut st = self.strand.inner.lock();
            st.file_offset = offset;
            if let Err(err) = res {
                st.error = Some(err.clone());
                return Err(exn::Exn::new(err));
            }
            return Ok(());
        }

        // Async path: submit any trailing staged bytes + flush request and drain strand.
        let ctx = WriteContext::capture(&self.host, &self.io);
        let host = Arc::clone(&ctx.host);
        let schedule = {
            let mut st = self.strand.inner.lock();
            if st.error.is_none() {
                if !self.staging.is_empty() {
                    let bytes = std::mem::take(&mut self.staging);
                    let reservation = self
                        .staging_reservation
                        .take()
                        .expect("non-empty staging buffer must carry reservation");
                    let len = bytes.len();
                    st.in_flight_bytes = st.in_flight_bytes.saturating_add(len);
                    st.queued.push_back(PendingChunk {
                        bytes,
                        reservation,
                        ctx: WriteContext::capture(&self.host, &self.io),
                    });
                } else if let Some(res) = self.staging_reservation.take() {
                    res.commit(0);
                }
                st.flush_request = Some(ctx);
                if !st.active {
                    st.active = true;
                    true
                } else {
                    false
                }
            } else {
                self.staging.clear();
                drop(self.staging_reservation.take());
                false
            }
        };
        if schedule {
            self.pool.enqueue(Arc::clone(&self.strand), &self.io, &host);
        }

        let mut st = self.strand.inner.lock();
        if st.active
            || (st.error.is_none() && (!st.queued.is_empty() || st.flush_request.is_some()))
        {
            let _io = goose_ir::task_path::wait(goose_ir::task_path::Wait::Spill);
            while st.active
                || (st.error.is_none() && (!st.queued.is_empty() || st.flush_request.is_some()))
            {
                self.strand.done_cv.wait(&mut st);
            }
        }
        // Close OS file handle before returning to caller.
        let file = st.file.take();
        let err = st.error.clone();
        drop(st);
        drop(file);

        if let Some(err) = err {
            return Err(exn::Exn::new(err));
        }
        Ok(())
    }
}

impl Drop for AsyncSpillFile {
    fn drop(&mut self) {
        // Release any uncommitted staged reservation immediately.
        self.staging.clear();
        drop(self.staging_reservation.take());
        let file = {
            let mut st = self.strand.inner.lock();
            if !st.active && st.file.is_none() && st.queued.is_empty() && st.flush_request.is_none()
            {
                return;
            }
            st.aborted = true;
            st.queued.clear();
            st.flush_request = None;
            st.in_flight_bytes = 0;
            while st.active {
                self.strand.done_cv.wait(&mut st);
            }
            st.file.take()
        };
        drop(file);
    }
}

fn write_chunk_to_file(
    file: &mut AdmittedFile,
    path: &Path,
    governor: &SpillGovernor,
    file_offset: &mut u64,
    buf: &[u8],
    reservation: SpillExtentReservation,
    committed_bytes: &AtomicU64,
) -> Result<(), IoError> {
    file.set_tenant(reservation.tenant());
    let mut written = 0usize;
    while written < buf.len() {
        #[cfg(feature = "test-utils")]
        let slice_end = if let Some(hook) = governor.fault_hook() {
            match hook.before_write(path, *file_offset, buf.len() - written) {
                Ok(None) => buf.len(),
                Ok(Some(limit)) => written.saturating_add(limit.max(1)).min(buf.len()),
                Err(err) => {
                    commit_partial_write(reservation, committed_bytes, written as u64);
                    return Err(classify_spill_write_error(path, err));
                }
            }
        } else {
            buf.len()
        };
        #[cfg(not(feature = "test-utils"))]
        let slice_end = {
            let _ = governor;
            buf.len()
        };

        match file.write(&buf[written..slice_end]) {
            Ok(0) => {
                commit_partial_write(reservation, committed_bytes, written as u64);
                return Err(IoError::internal(format!(
                    "Spill file '{}' write returned zero bytes",
                    path.display()
                )));
            }
            Ok(n) => {
                written += n;
                *file_offset = file_offset.saturating_add(n as u64);
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => {
                commit_partial_write(reservation, committed_bytes, written as u64);
                return Err(classify_spill_write_error(path, err));
            }
        }
    }
    committed_bytes.fetch_add(written as u64, Ordering::Relaxed);
    reservation.commit(written as u64);
    Ok(())
}

fn commit_partial_write(
    reservation: SpillExtentReservation,
    committed_bytes: &AtomicU64,
    written: u64,
) {
    if written != 0 {
        committed_bytes.fetch_add(written, Ordering::Relaxed);
    }
    reservation.commit_partial(written);
}

fn flush_file(
    file: &mut AdmittedFile,
    path: &Path,
    governor: &SpillGovernor,
) -> Result<(), IoError> {
    #[cfg(feature = "test-utils")]
    if let Some(hook) = governor.fault_hook() {
        hook.before_flush(path)
            .map_err(|err| classify_spill_write_error(path, err))?;
    }
    #[cfg(not(feature = "test-utils"))]
    let _ = governor;

    file.flush()
        .map_err(|err| classify_spill_write_error(path, err))
}

/// Classifies local spill write/flush errors so disk exhaustion becomes non-retryable
/// [`ErrorCode::QuotaExceeded`], inner [`IoError`] values (such as [`ErrorCode::Cancelled`])
/// are preserved, and other local filesystem failures become [`ErrorCode::Internal`] rather
/// than retryable transport errors.
pub(crate) fn classify_spill_write_error(path: &Path, error: std::io::Error) -> IoError {
    if let Some(inner) = error.get_ref().and_then(|e| e.downcast_ref::<IoError>()) {
        return inner.clone();
    }
    let message = format!("Failed to write spill file '{}': {error}", path.display());
    if crate::is_disk_full_os_error(&error) {
        IoError::new(ErrorCode::QuotaExceeded, message)
    } else {
        IoError::internal(message)
    }
}
