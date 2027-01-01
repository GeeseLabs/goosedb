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

//! Coalesced column-range batch submission, zero-copy completion slicing, and fallback reads.

use std::collections::HashMap;
use std::sync::Arc;

use goose_vector::io_scheduler::WeightedIoPermit;

use crate::IoError;
use crate::pread::ColumnChunkSlice;
use crate::pread::PreadFile;
use crate::uring::COALESCE_MAX_GAP_BYTES;
use crate::uring::CoalescedSpan;
use crate::uring::ColumnRangeReq;
use crate::uring::DIRECT_ALIGN;
use crate::uring::coalesce_column_ranges;
use crate::uring::linux::AlignedChunkBuf;
use crate::uring::linux::BatchId;
use crate::uring::linux::LocalUring;
use crate::uring::linux::UringBatchHandle;
use crate::uring::linux::align_down_u64;
use crate::uring::linux::align_up_u64;
use crate::uring::linux::ring_ops::InFlightOp;
use crate::uring::linux::ring_ops::SlotOutcome;
use crate::uring::linux::ring_ops::encode_user_data;

/// Reserve half the ring for demand batches so speculative lookahead never starves them.
const MAX_SPECULATIVE_SLOTS: usize = 24;

impl LocalUring {
    /// Submits coalesced column reads for `file` without waiting for completions.
    pub fn submit_batch(
        &mut self,
        file: &PreadFile,
        reqs: Vec<ColumnRangeReq>,
        speculative: bool,
        budget_bytes: usize,
    ) -> exn::Result<UringBatchHandle, IoError> {
        self.reap_ready_cqes();
        let file_len = parquet::file::reader::Length::len(file);
        let (spans, mut deferred) = coalesce_column_ranges(reqs, COALESCE_MAX_GAP_BYTES);
        let batch_id = BatchId {
            ring_id: self.ring_id,
            sequence: self.next_batch_id,
        };
        self.next_batch_id = self.next_batch_id.wrapping_add(1).max(1);

        if self.poisoned {
            for span in &spans {
                self.push_span_to_deferred(span, &mut deferred);
            }
            return Ok(UringBatchHandle {
                batch_id,
                file: file.clone(),
                file_len,
                slot_indices: Vec::new(),
                deferred,
            });
        }

        let first_offset = spans.first().map_or(0, |s| s.start);
        let Some((target_file, use_direct)) = self.target_file_for_strategy(file, first_offset)
        else {
            for span in &spans {
                self.push_span_to_deferred(span, &mut deferred);
            }
            return Ok(UringBatchHandle {
                batch_id,
                file: file.clone(),
                file_len,
                slot_indices: Vec::new(),
                deferred,
            });
        };

        // Pre-plan spans that fit within slot/budget limits so the entire batch acquires ONE
        // shared WeightedIoPermit (weighted by total batch bytes), eliminating intra-batch
        // hold-and-wait deadlocks.
        struct PlannedSpan {
            span: CoalescedSpan,
            aligned_start: u64,
            aligned_len: usize,
            head_trim: usize,
            expected_min_bytes: usize,
        }
        let mut planned: Vec<PlannedSpan> = Vec::with_capacity(spans.len());
        let mut total_aligned_bytes = 0usize;
        let max_slots = if speculative {
            MAX_SPECULATIVE_SLOTS.saturating_sub(self.active_slots())
        } else {
            self.slots.len().saturating_sub(self.active_slots())
        };

        for span in spans {
            let Some(span_end) = span.start.checked_add(span.len as u64) else {
                exn::bail!(IoError::data_corruption("Parquet range offset overflow"));
            };
            if span_end > file_len {
                exn::bail!(IoError::data_corruption(format!(
                    "Requested Parquet span [{}..{span_end}) exceeds file length {file_len}",
                    span.start
                )));
            }
            let (aligned_start, aligned_len, head_trim, expected_min_bytes) = if use_direct {
                let a_start = align_down_u64(span.start, DIRECT_ALIGN as u64);
                let a_end = align_up_u64(span_end, DIRECT_ALIGN as u64)
                    .ok_or_else(|| IoError::overflow("O_DIRECT end alignment overflow"))?;
                let a_len = usize::try_from(a_end - a_start)
                    .map_err(|_| IoError::overflow("O_DIRECT span exceeds address space"))?;
                let trim = (span.start - a_start) as usize;
                let avail = usize::try_from(file_len - a_start)
                    .unwrap_or(usize::MAX)
                    .min(a_len);
                (a_start, a_len, trim, avail)
            } else {
                (span.start, span.len, 0usize, span.len)
            };

            let over_budget = budget_bytes > 0
                && total_aligned_bytes.saturating_add(aligned_len) > budget_bytes
                && (speculative || !planned.is_empty());
            if planned.len() >= max_slots || over_budget {
                self.push_span_to_deferred(&span, &mut deferred);
                continue;
            }
            total_aligned_bytes = total_aligned_bytes.saturating_add(aligned_len);
            planned.push(PlannedSpan {
                span,
                aligned_start,
                aligned_len,
                head_trim,
                expected_min_bytes,
            });
        }

        if planned.is_empty() {
            return Ok(UringBatchHandle {
                batch_id,
                file: file.clone(),
                file_len,
                slot_indices: Vec::new(),
                deferred,
            });
        }

        // Acquire ONE shared device permit for the entire batch without ever blocking while
        // holding permits from another in-flight batch on this ring. Speculative lookahead
        // leaves at least one permit free so synchronous demand reads outside the ring never
        // wait on lookahead.
        let batch_permit: Arc<WeightedIoPermit<'static>> = if speculative {
            match file
                .device()
                .try_acquire_speculative_owned(total_aligned_bytes)
            {
                Some(p) => Arc::new(p),
                None => {
                    for p in planned {
                        self.push_span_to_deferred(&p.span, &mut deferred);
                    }
                    return Ok(UringBatchHandle {
                        batch_id,
                        file: file.clone(),
                        file_len,
                        slot_indices: Vec::new(),
                        deferred,
                    });
                }
            }
        } else {
            let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
            if let Some(p) = file.device().try_acquire_owned(total_aligned_bytes) {
                Arc::new(p)
            } else {
                let deadline = crate::object_store::io_deadline();
                self.drain_in_flight_before_blocking(deadline)?;
                Arc::new(file.device().acquire_blocking_owned(total_aligned_bytes)?)
            }
        };

        let mut slot_indices = Vec::with_capacity(planned.len());
        let mut submitted_any = false;
        let mut build_error: Option<exn::Exn<IoError>> = None;

        for item in planned {
            let Some(slot_idx) = self.free_slot() else {
                self.push_span_to_deferred(&item.span, &mut deferred);
                continue;
            };
            let buf = match AlignedChunkBuf::acquire(item.aligned_len, file.container_memory()) {
                Ok(b) => b,
                Err(err) => {
                    if speculative {
                        self.push_span_to_deferred(&item.span, &mut deferred);
                        continue;
                    }
                    build_error = Some(err);
                    break;
                }
            };
            let entry = &mut self.slots[slot_idx];
            entry.generation = entry.generation.wrapping_add(1).max(1);
            let user_data = encode_user_data(entry.generation, slot_idx);
            entry.op = Some(InFlightOp {
                batch_id,
                user_data,
                file: Arc::clone(&target_file),
                buf,
                permit: Some(Arc::clone(&batch_permit)),
                direct: use_direct,
                pread_ref: file.clone(),
                aligned_start: item.aligned_start,
                aligned_len: item.aligned_len,
                head_trim: item.head_trim,
                user_start: item.span.start,
                user_len: item.span.len,
                expected_min_bytes: item.expected_min_bytes,
                bytes_done: 0,
                slices: item.span.slices,
                kernel_in_flight: false,
                cancelled: false,
                outcome: None,
            });

            if let Err(err) = self.push_read_sqe(slot_idx) {
                let removed = self.slots[slot_idx].op.take();
                if speculative {
                    if let Some(op) = removed {
                        for (col_idx, rel, len) in op.slices {
                            deferred.push(ColumnRangeReq {
                                col_idx,
                                start: op.user_start + rel as u64,
                                len,
                            });
                        }
                    }
                    continue;
                }
                build_error =
                    Some(IoError::transport(format!("io_uring submit push: {err}")).into());
                break;
            }
            slot_indices.push(slot_idx);
            submitted_any = true;
        }
        drop(batch_permit);

        if let Some(err) = build_error {
            if !slot_indices.is_empty() {
                let handle = UringBatchHandle {
                    batch_id,
                    file: file.clone(),
                    file_len,
                    slot_indices,
                    deferred,
                };
                self.discard_batch(handle);
            }
            return Err(err);
        }

        if submitted_any && let Err(err) = self.submit_ignoring_eintr(0) {
            let handle = UringBatchHandle {
                batch_id,
                file: file.clone(),
                file_len,
                slot_indices,
                deferred,
            };
            self.discard_batch(handle);
            exn::bail!(IoError::transport(format!("io_uring submit: {err}")));
        }

        Ok(UringBatchHandle {
            batch_id,
            file: file.clone(),
            file_len,
            slot_indices,
            deferred,
        })
    }

    fn push_span_to_deferred(&self, span: &CoalescedSpan, deferred: &mut Vec<ColumnRangeReq>) {
        for &(col_idx, rel, len) in &span.slices {
            deferred.push(ColumnRangeReq {
                col_idx,
                start: span.start + rel as u64,
                len,
            });
        }
    }

    fn owns_batch(&self, handle: &UringBatchHandle) -> bool {
        handle.batch_id.ring_id == self.ring_id
            && handle.slot_indices.iter().all(|&idx| {
                self.slots[idx]
                    .op
                    .as_ref()
                    .is_some_and(|op| op.batch_id == handle.batch_id)
            })
    }

    /// Waits for every span in `handle` to complete and slices out each column chunk with
    /// zero copies. If `include_deferred` is `true`, any deferred ranges are loaded via
    /// `PreadFile` so all originally requested columns are guaranteed present.
    pub fn reap_batch(
        &mut self,
        handle: UringBatchHandle,
        include_deferred: bool,
    ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
        let _io = goose_ir::task_path::wait_if_running(goose_ir::task_path::Wait::ScanIo);
        let deadline = crate::object_store::io_deadline();
        if !self.owns_batch(&handle) {
            exn::bail!(IoError::internal(
                "io_uring batch does not belong to this driver"
            ));
        }
        let UringBatchHandle {
            batch_id,
            file,
            file_len,
            slot_indices,
            deferred,
        } = handle;

        loop {
            self.reap_ready_cqes();
            let pending = slot_indices.iter().any(|&idx| {
                self.slots[idx]
                    .op
                    .as_ref()
                    .is_some_and(|op| op.kernel_in_flight)
            });
            if !pending {
                break;
            }
            if let Err(err) = self.submit_wait_with_deadline(deadline) {
                self.cancel_and_drain_slots(&slot_indices, batch_id);
                return Err(err);
            }
        }

        struct FallbackSpan {
            start: u64,
            len: usize,
            slices: Vec<(usize, usize, usize)>,
        }
        let mut out: HashMap<usize, ColumnChunkSlice> = HashMap::new();
        let mut fallback_spans: Vec<FallbackSpan> = Vec::new();
        let mut first_err: Option<exn::Exn<IoError>> = None;

        for idx in slot_indices {
            let Some(op) = self.slots[idx].op.take_if(|op| {
                op.batch_id == batch_id && !op.kernel_in_flight && op.outcome.is_some()
            }) else {
                exn::bail!(IoError::internal("io_uring batch slot is not complete"));
            };
            if first_err.is_some() {
                continue;
            }
            match op.outcome.expect("reaped slot must have outcome") {
                SlotOutcome::Ready(span_bytes) => {
                    for (col_idx, rel, len) in op.slices {
                        let col_start = op.user_start + rel as u64;
                        let slice = span_bytes.slice(rel..rel + len);
                        out.insert(
                            col_idx,
                            ColumnChunkSlice::from_bytes(slice, col_start, file_len),
                        );
                    }
                }
                SlotOutcome::FallbackBuffered => {
                    fallback_spans.push(FallbackSpan {
                        start: op.user_start,
                        len: op.user_len,
                        slices: op.slices,
                    });
                }
                SlotOutcome::Err(e) => {
                    first_err = Some(
                        IoError::transport(format!(
                            "io_uring read [{}..+{}) failed: {e}",
                            op.user_start, op.user_len
                        ))
                        .into(),
                    );
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }

        // Before issuing any synchronous PreadFile fallback (which blocks on device.acquire),
        // drain any overlapping in-flight batches on this ring so we hold zero device permits.
        let need_sync_fallback =
            !fallback_spans.is_empty() || (include_deferred && !deferred.is_empty());
        if need_sync_fallback && self.in_flight > 0 {
            self.drain_in_flight_before_blocking(deadline)?;
        }

        for fb in fallback_spans {
            let span_bytes = file.read_bytes_at(fb.start, fb.len)?;
            for (col_idx, rel, len) in fb.slices {
                let col_start = fb.start + rel as u64;
                let slice = span_bytes.slice(rel..rel + len);
                out.insert(
                    col_idx,
                    ColumnChunkSlice::from_bytes(slice, col_start, file_len),
                );
            }
        }

        if include_deferred {
            for req in deferred {
                let chunk = file.read_column_chunk(req.start, req.len)?;
                out.insert(req.col_idx, chunk);
            }
        }

        Ok(out)
    }

    /// Blocking batched read of `reqs` on `file`. When `include_deferred` is `false`, any
    /// spans excluded by `budget_bytes` or ring capacity are omitted from the returned map
    /// so the caller streams them on demand without exceeding its memory window.
    pub(crate) fn read_ranges_blocking_budgeted(
        &mut self,
        file: &PreadFile,
        reqs: Vec<ColumnRangeReq>,
        budget_bytes: usize,
        include_deferred: bool,
    ) -> exn::Result<HashMap<usize, ColumnChunkSlice>, IoError> {
        let handle = self.submit_batch(file, reqs, false, budget_bytes)?;
        self.reap_batch(handle, include_deferred)
    }

    /// Cancels and drains any still-in-flight SQEs belonging to `handle` so its DMA buffers
    /// and file descriptors are released only after the kernel is finished with them.
    pub fn discard_batch(&mut self, handle: UringBatchHandle) {
        // A foreign handle leaves its slots pinned until the owner drains them.
        if self.owns_batch(&handle) {
            self.cancel_and_drain_slots(&handle.slot_indices, handle.batch_id);
        }
    }
}
