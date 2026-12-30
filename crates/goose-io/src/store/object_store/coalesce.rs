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

//! Multi-range coalescing, parallel stripe planning, zero-copy slice reassembly, and O(1)-wakeup
//! concurrent stripe futures for [`crate::object_store::ObjectStore`].

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::task::Wake;
use std::task::Waker;

use bytes::Bytes;
use goose_parquet::ByteRange;
use parking_lot::Mutex;

use crate::IoError;
use crate::object_store::BoxFuture;
use crate::object_store::IoRequestContext;
use crate::object_store::ObjectStoreMetrics;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoalesceOptions {
    /// Maximum gap between adjacent ranges to merge into a single coalesced span.
    pub max_gap_bytes: usize,
    /// Maximum total byte length of a coalesced span (single input ranges larger than
    /// this are preserved intact and then split via multi-stream striping).
    pub max_coalesced_bytes: usize,
    /// Maximum byte length per physical GET request; larger coalesced spans are striped
    /// across parallel GET futures (`0` disables striping).
    pub stripe_size_bytes: usize,
}

impl Default for CoalesceOptions {
    fn default() -> Self {
        Self {
            max_gap_bytes: 128 * 1024,            // 128 KiB
            max_coalesced_bytes: 8 * 1024 * 1024, // 8 MiB
            stripe_size_bytes: 4 * 1024 * 1024,   // 4 MiB
        }
    }
}

pub(crate) fn validate_range_len(range: ByteRange, len: usize) -> exn::Result<(), IoError> {
    if len != range.len {
        exn::bail!(IoError::transport(format!(
            "ObjectStore range at {} returned {len} bytes, expected {}",
            range.start, range.len
        )));
    }
    Ok(())
}

pub(crate) fn validate_range_batch(
    ranges: &[ByteRange],
    buffers: &[Bytes],
) -> exn::Result<(), IoError> {
    if ranges.len() != buffers.len() {
        exn::bail!(IoError::transport(format!(
            "ObjectStore returned {} buffers for {} ranges",
            buffers.len(),
            ranges.len()
        )));
    }
    for (&range, bytes) in ranges.iter().zip(buffers) {
        validate_range_len(range, bytes.len())?;
    }
    Ok(())
}

pub(crate) mod span_internal {
    /// Planned coalesced byte span mapping back to one or more original requested ranges.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct CoalescedSpan {
        pub start: u64,
        pub end: u64,
        /// `(original_index, range_start, range_end)` for every input range satisfied by this
        /// span.
        pub members: Vec<(usize, u64, u64)>,
    }
}
pub(crate) use span_internal::CoalescedSpan;

/// Plans sorted, merged byte spans from arbitrary (possibly unsorted, duplicate, or zero-length)
/// input ranges, honoring `max_gap_bytes` and `max_coalesced_bytes`.
/// Returns `(spans, total_requested_bytes, merged_range_savings)`.
pub(crate) fn plan_coalesced_spans(
    ranges: &[ByteRange],
    opts: CoalesceOptions,
) -> exn::Result<(Vec<CoalescedSpan>, u64, u64), IoError> {
    if ranges.is_empty() {
        return Ok((Vec::new(), 0, 0));
    }

    let mut non_empty: Vec<(usize, u64, u64)> = Vec::with_capacity(ranges.len());
    let mut total_requested = 0u64;
    for (idx, r) in ranges.iter().enumerate() {
        if r.len == 0 {
            continue;
        }
        let end = r.checked_end()?;
        total_requested = total_requested.saturating_add(r.len as u64);
        non_empty.push((idx, r.start, end));
    }

    if non_empty.is_empty() {
        return Ok((Vec::new(), 0, 0));
    }

    non_empty.sort_unstable_by_key(|&(idx, start, end)| (start, end, idx));

    let max_gap = opts.max_gap_bytes as u64;
    let max_coalesced = opts.max_coalesced_bytes as u64;

    let mut spans: Vec<CoalescedSpan> = Vec::with_capacity(non_empty.len());
    let (first_idx, first_start, first_end) = non_empty[0];
    let mut cur = CoalescedSpan {
        start: first_start,
        end: first_end,
        members: vec![(first_idx, first_start, first_end)],
    };

    for &(idx, start, end) in &non_empty[1..] {
        let gap = start.saturating_sub(cur.end);
        let new_end = cur.end.max(end);
        let new_len = new_end - cur.start;
        let fully_contained = end <= cur.end;
        let can_merge = if max_coalesced == 0 {
            fully_contained
        } else {
            gap <= max_gap && (new_len <= max_coalesced || fully_contained)
        };

        if can_merge {
            cur.end = new_end;
            cur.members.push((idx, start, end));
        } else {
            spans.push(cur);
            cur = CoalescedSpan {
                start,
                end,
                members: vec![(idx, start, end)],
            };
        }
    }
    spans.push(cur);

    let savings = non_empty.len().saturating_sub(spans.len()) as u64;
    Ok((spans, total_requested, savings))
}

/// Splits a coalesced span into 1 or more physical stripe sub-ranges according to
/// `stripe_size_bytes`.
pub(crate) fn split_span_stripes(
    span_start: u64,
    span_end: u64,
    stripe_size_bytes: usize,
) -> Vec<(u64, usize)> {
    let span_len = (span_end - span_start) as usize;
    if stripe_size_bytes == 0 || span_len <= stripe_size_bytes {
        return vec![(span_start, span_len)];
    }
    let stripe = stripe_size_bytes as u64;
    let count = span_len.div_ceil(stripe_size_bytes);
    let mut out = Vec::with_capacity(count);
    let mut off = span_start;
    while off < span_end {
        let len = (span_end - off).min(stripe) as usize;
        out.push((off, len));
        off += len as u64;
    }
    out
}

pub(crate) struct CoalescedPlan {
    pub(crate) spans: Vec<CoalescedSpan>,
    pub(crate) requests: Vec<(usize, usize, u64, usize)>,
}

pub(crate) fn prepare_coalesced_requests(
    ranges: &[ByteRange],
    opts: CoalesceOptions,
    metrics: Option<&ObjectStoreMetrics>,
    count_requested: bool,
) -> exn::Result<Option<CoalescedPlan>, IoError> {
    let (spans, total_requested, savings) = plan_coalesced_spans(ranges, opts)?;
    if spans.is_empty() {
        return Ok(None);
    }
    if let Some(m) = metrics {
        if count_requested {
            m.bytes_requested
                .fetch_add(total_requested, Ordering::Relaxed);
        }
        if savings > 0 {
            m.coalesced_ranges.fetch_add(savings, Ordering::Relaxed);
        }
    }
    let mut requests = Vec::new();
    let mut striped_total = 0u64;
    for (span_idx, span) in spans.iter().enumerate() {
        let stripes = split_span_stripes(span.start, span.end, opts.stripe_size_bytes);
        if stripes.len() > 1 {
            striped_total += stripes.len() as u64;
        }
        for (stripe_idx, (s_start, s_len)) in stripes.into_iter().enumerate() {
            requests.push((span_idx, stripe_idx, s_start, s_len));
        }
    }
    if let Some(m) = metrics
        && striped_total > 0
    {
        m.striped_subrequests
            .fetch_add(striped_total, Ordering::Relaxed);
    }
    Ok(Some(CoalescedPlan { spans, requests }))
}

/// Reassembles original input ranges from one span's fetched stripe buffers with zero-copy slicing
/// whenever an input range lies within a single stripe.
pub(crate) fn reassemble_span_into_outputs(
    span: &CoalescedSpan,
    stripes: &[(u64, Bytes)],
    outputs: &mut [Bytes],
) -> exn::Result<(), IoError> {
    for &(orig_idx, r_start, r_end) in &span.members {
        // Fast path: range lies entirely inside one stripe -> zero-copy Bytes::slice.
        if let Some(slice) = stripes.iter().find_map(|(s_start, s_buf)| {
            let s_end = *s_start + s_buf.len() as u64;
            (r_start >= *s_start && r_end <= s_end)
                .then(|| s_buf.slice((r_start - *s_start) as usize..(r_end - *s_start) as usize))
        }) {
            outputs[orig_idx] = slice;
            continue;
        }
        // Cross-stripe path: copy exact overlapping portions into one contiguous buffer.
        let total_len = (r_end - r_start) as usize;
        let mut merged = Vec::with_capacity(total_len);
        for (s_start, s_buf) in stripes {
            let s_end = *s_start + s_buf.len() as u64;
            let ov_start = r_start.max(*s_start);
            let ov_end = r_end.min(s_end);
            if ov_start < ov_end {
                let rel_s = (ov_start - *s_start) as usize;
                let rel_e = (ov_end - *s_start) as usize;
                merged.extend_from_slice(&s_buf[rel_s..rel_e]);
            }
        }
        if merged.len() != total_len {
            exn::bail!(IoError::transport(
                "ObjectStore stripes do not cover the requested range"
            ));
        }
        outputs[orig_idx] = Bytes::from(merged);
    }
    Ok(())
}

struct ReadyState {
    queue: VecDeque<usize>,
    queued: Vec<bool>,
    parent: Option<Waker>,
}

pub(crate) struct ReadyQueue {
    state: Mutex<ReadyState>,
}

struct SlotWaker {
    index: usize,
    ready: Arc<ReadyQueue>,
}

impl Wake for SlotWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let parent = {
            let mut state = self.ready.state.lock();
            if !state.queued[self.index] {
                state.queued[self.index] = true;
                state.queue.push_back(self.index);
            }
            state.parent.clone()
        };
        if let Some(waker) = parent {
            waker.wake();
        }
    }
}

pub(crate) mod test_internal {
    /// Zero-dependency concurrent future join combinator for borrowed futures (`Pin<Box<dyn Future
    /// + Send + '_>>`) with O(1)-per-wakeup readiness tracking.
    pub struct JoinAllResults<'a, T> {
        pub(crate) futures:
            Vec<Option<crate::object_store::BoxFuture<'a, exn::Result<T, crate::IoError>>>>,
        pub(crate) results: Vec<Option<T>>,
        pub(crate) wakers: Vec<std::task::Waker>,
        pub(crate) ready: std::sync::Arc<crate::object_store::coalesce::ReadyQueue>,
        pub(crate) remaining: usize,
        pub(crate) started: bool,
    }
}
pub(crate) use test_internal::JoinAllResults;

impl<'a, T: Unpin> JoinAllResults<'a, T> {
    pub fn new(futures: Vec<BoxFuture<'a, exn::Result<T, IoError>>>) -> Self {
        let len = futures.len();
        let ready = Arc::new(ReadyQueue {
            state: Mutex::new(ReadyState {
                queue: (0..len).collect(),
                queued: vec![true; len],
                parent: None,
            }),
        });
        let wakers = (0..len)
            .map(|index| {
                Waker::from(Arc::new(SlotWaker {
                    index,
                    ready: Arc::clone(&ready),
                }))
            })
            .collect();
        Self {
            futures: futures.into_iter().map(Some).collect(),
            results: (0..len).map(|_| None).collect(),
            wakers,
            ready,
            remaining: len,
            started: false,
        }
    }
}

impl<'a, T: Unpin + 'a> Future for JoinAllResults<'a, T> {
    type Output = exn::Result<Vec<T>, IoError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.as_mut().get_mut();
        if !this.started {
            this.started = true;
            // The join replaces the parent waker with independent slot wakers.
            if let Some(request) = IoRequestContext::from_poll(cx) {
                for slot in &mut this.futures {
                    *slot = slot
                        .take()
                        .map(|f| Box::pin(request.clone().bind(f)) as BoxFuture<'_, _>);
                }
            }
        }
        if this.remaining == 0 {
            let out = this
                .results
                .iter_mut()
                .map(|r| r.take().expect("missing join result"))
                .collect();
            return Poll::Ready(Ok(out));
        }

        {
            let mut state = this.ready.state.lock();
            if !state
                .parent
                .as_ref()
                .is_some_and(|w| w.will_wake(cx.waker()))
            {
                state.parent = Some(cx.waker().clone());
            }
        }

        // Bound polls per turn so self-waking futures (e.g. `yield_now`) cannot starve the runtime.
        let poll_limit = this.futures.len().max(32);
        let mut polls = 0usize;
        loop {
            if polls >= poll_limit {
                let has_more = !this.ready.state.lock().queue.is_empty();
                if has_more {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                break;
            }
            let next_idx = {
                let mut state = this.ready.state.lock();
                let idx = state.queue.pop_front();
                if let Some(i) = idx {
                    state.queued[i] = false;
                }
                idx
            };
            let Some(idx) = next_idx else {
                break;
            };
            let Some(fut) = this.futures[idx].as_mut() else {
                continue;
            };
            polls += 1;
            let mut slot_cx = Context::from_waker(&this.wakers[idx]);
            match fut.as_mut().poll(&mut slot_cx) {
                Poll::Ready(Ok(val)) => {
                    this.futures[idx] = None;
                    this.results[idx] = Some(val);
                    this.remaining -= 1;
                    if this.remaining == 0 {
                        let out = this
                            .results
                            .iter_mut()
                            .map(|r| r.take().expect("missing join result"))
                            .collect();
                        return Poll::Ready(Ok(out));
                    }
                }
                Poll::Ready(Err(err)) => {
                    // Drop remaining futures immediately to cancel in-flight work.
                    for slot in &mut this.futures {
                        *slot = None;
                    }
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => {}
            }
        }

        Poll::Pending
    }
}
