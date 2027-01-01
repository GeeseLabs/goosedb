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

//! Cost-aware gap-bridged byte-span coalescer shared across local and remote scan cursors.
//!
//! Coalesces surviving page/column spans into bounded sequential range reads, cutting object-store
//! `GET` fanout while bounding read amplification.

use bytes::Bytes;
use exn::Result;

use crate::IoError;
use crate::object_store::ByteRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CoalescePolicy {
    pub max_gap_bytes: u64,
    pub max_run_bytes: u64,
    pub max_amplification_num: u64,
    pub max_amplification_den: u64,
    pub free_gap_floor_bytes: u64,
}

impl CoalescePolicy {
    pub fn remote_object_store(base_max_gap: usize) -> Self {
        Self {
            max_gap_bytes: (base_max_gap as u64).max(1 << 20),
            max_run_bytes: 16 << 20,
            max_amplification_num: 1,
            max_amplification_den: 2,
            free_gap_floor_bytes: 256 << 10,
        }
    }

    pub fn local_nvme(split_morsel: bool) -> Self {
        let gap = if split_morsel { 16 << 10 } else { 64 << 10 };
        Self {
            max_gap_bytes: gap,
            max_run_bytes: 16 << 20,
            max_amplification_num: 1,
            max_amplification_den: 2,
            free_gap_floor_bytes: gap,
        }
    }

    /// Gap-bounded coalescing with no extra amplification-ratio cap beyond `max_gap_bytes` and
    /// `max_run_bytes`.
    pub const fn gap_bounded(max_gap_bytes: u64, max_run_bytes: u64) -> Self {
        Self {
            max_gap_bytes,
            max_run_bytes,
            max_amplification_num: 1,
            max_amplification_den: 1,
            free_gap_floor_bytes: max_run_bytes,
        }
    }

    #[inline]
    fn allows_bridge(
        &self,
        gap: u64,
        next_run_len: u64,
        next_wasted: u64,
        next_useful: u64,
    ) -> bool {
        if next_run_len > self.max_run_bytes || gap > self.max_gap_bytes {
            return false;
        }
        if next_wasted <= self.free_gap_floor_bytes {
            return true;
        }
        u128::from(next_wasted) * u128::from(self.max_amplification_den.max(1))
            <= u128::from(next_useful) * u128::from(self.max_amplification_num)
    }
}

#[derive(Clone, Copy, Debug)]
struct SpanRef {
    phys_idx: usize,
    rel_offset: usize,
    len: usize,
}

#[derive(Clone, Debug)]
pub struct CoalescedReadPlan {
    physical: Vec<ByteRange>,
    refs: Vec<Option<SpanRef>>,
    total_physical: u64,
    #[cfg(feature = "test-utils")]
    total_useful: u64,
}

impl CoalescedReadPlan {
    pub fn build(spans: &[(u64, usize)], policy: CoalescePolicy) -> Result<Self, IoError> {
        let mut refs: Vec<Option<SpanRef>> = vec![None; spans.len()];
        let mut indexed: Vec<(u64, u64, usize)> = Vec::with_capacity(spans.len());
        for (orig_i, &(start, len)) in spans.iter().enumerate() {
            if len == 0 {
                continue;
            }
            let end = start
                .checked_add(len as u64)
                .ok_or_else(|| IoError::overflow("Byte range offset + length overflow"))?;
            indexed.push((start, end, orig_i));
        }
        if indexed.is_empty() {
            return Ok(Self {
                physical: Vec::new(),
                refs,
                total_physical: 0,
                #[cfg(feature = "test-utils")]
                total_useful: 0,
            });
        }
        indexed.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));

        struct UsefulSeg {
            start: u64,
            end: u64,
            members: Vec<(usize, u64, usize)>,
        }
        let mut segs: Vec<UsefulSeg> = Vec::with_capacity(indexed.len());
        for (s, e, orig_i) in indexed {
            let len = (e - s) as usize;
            if let Some(last) = segs.last_mut()
                && s <= last.end
            {
                let next_end = last.end.max(e);
                if usize::try_from(next_end - last.start).is_ok()
                    && next_end - last.start <= policy.max_run_bytes.max(e - s)
                {
                    last.end = next_end;
                    last.members.push((orig_i, s, len));
                    continue;
                }
            }
            segs.push(UsefulSeg {
                start: s,
                end: e,
                members: vec![(orig_i, s, len)],
            });
        }

        #[cfg(feature = "test-utils")]
        let total_useful: u64 = segs.iter().map(|seg| seg.end - seg.start).sum();

        let mut physical: Vec<ByteRange> = Vec::new();
        let mut total_physical = 0u64;
        let mut i = 0usize;
        while i < segs.len() {
            let run_start = segs[i].start;
            let mut run_end = segs[i].end;
            let mut run_useful = run_end - run_start;
            let mut run_wasted = 0u64;
            let mut j = i + 1;
            while j < segs.len() {
                let gap = segs[j].start.saturating_sub(run_end);
                let cand_end = run_end.max(segs[j].end);
                let cand_run_len = cand_end - run_start;
                if usize::try_from(cand_run_len).is_err() {
                    break;
                }
                let cand_useful = run_useful + (segs[j].end - segs[j].start);
                let cand_wasted = run_wasted + gap;
                if !policy.allows_bridge(gap, cand_run_len, cand_wasted, cand_useful) {
                    break;
                }
                run_end = cand_end;
                run_useful = cand_useful;
                run_wasted = cand_wasted;
                j += 1;
            }
            let phys_idx = physical.len();
            let phys_len = usize::try_from(run_end - run_start)
                .map_err(|_| IoError::overflow("Coalesced physical range exceeds usize"))?;
            physical.push(ByteRange::new(run_start, phys_len));
            total_physical = total_physical.saturating_add(run_end - run_start);
            for seg in &segs[i..j] {
                for &(orig_i, orig_start, orig_len) in &seg.members {
                    let rel = usize::try_from(orig_start - run_start)
                        .map_err(|_| IoError::overflow("Relative span offset overflow"))?;
                    refs[orig_i] = Some(SpanRef {
                        phys_idx,
                        rel_offset: rel,
                        len: orig_len,
                    });
                }
            }
            i = j;
        }

        Ok(Self {
            physical,
            refs,
            total_physical,
            #[cfg(feature = "test-utils")]
            total_useful,
        })
    }

    #[inline]
    pub fn physical_ranges(&self) -> &[ByteRange] {
        &self.physical
    }

    #[inline]
    pub fn total_physical_bytes(&self) -> u64 {
        self.total_physical
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn total_useful_bytes(&self) -> u64 {
        self.total_useful
    }

    pub fn scatter(&self, fetched: &[Bytes]) -> Result<Vec<Bytes>, IoError> {
        if fetched.len() != self.physical.len() {
            exn::bail!(IoError::transport(format!(
                "Coalesced read returned {} chunks for {} physical ranges",
                fetched.len(),
                self.physical.len()
            )));
        }
        for (buf, pr) in fetched.iter().zip(self.physical.iter()) {
            if buf.len() != pr.len {
                exn::bail!(IoError::data_corruption(format!(
                    "Short read on coalesced range at {}: got {} bytes, expected {}",
                    pr.start,
                    buf.len(),
                    pr.len
                )));
            }
        }
        let mut out = Vec::with_capacity(self.refs.len());
        for slot in &self.refs {
            match slot {
                None => out.push(Bytes::new()),
                Some(r) => {
                    let chunk = &fetched[r.phys_idx];
                    let end = r
                        .rel_offset
                        .checked_add(r.len)
                        .filter(|&e| e <= chunk.len())
                        .ok_or_else(|| {
                            IoError::data_corruption("Coalesced span slice out of bounds")
                        })?;
                    out.push(chunk.slice(r.rel_offset..end));
                }
            }
        }
        Ok(out)
    }
}
