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

//! Prefetching 64-row salted block probe kernels for packed u64/u128, UTF-8, and generic keys.

use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::JoinType;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;

use super::super::NULL_ROW_SENTINEL;
use super::super::hash_u64;
use super::super::lookup::EntryGeneric;
use super::super::lookup::EntryU64;
use super::super::lookup::EntryU128;
use super::super::lookup::equal_value_with_nulls;
use super::super::lookup::mix_directory_hash;
use super::super::lookup::resolve_bucket_range;
use super::super::lookup::salted_tag;
use super::super::lookup_pack::hash_wide;
use super::MatchRows;
use super::ProbeEmitter;
use crate::error::ExecError;

/// Minimum 64-bit salted directory slots (256 KiB directory) to engage split-phase
/// block prefetching across all hashed key layouts (`DomainU64`/`DomainU128`/`Utf8`/`Generic`).
pub const SALTED_BLOCK_MIN_BUCKETS: usize = 32_768;

/// Number of probe rows overlapped per split-phase block. 64 slots decouple
/// hashing from directory loads so hardware out-of-order execution overlaps memory
/// latency across architectures while keeping stack buffers in L1.
pub(super) const PACKED_BLOCK_SIZE: usize = 64;

struct SaltedBlockOut<'a> {
    bloom_seen: u64,
    bloom_passed: u64,
    out_probe: &'a mut Vec<u32>,
    out_build: &'a mut Vec<u32>,
    identity: bool,
}

pub(crate) struct SaltedU64Rows<'a> {
    pub(crate) entries: &'a [EntryU64],
    pub(crate) directory: &'a [u64],
    pub(crate) overflow: &'a [(u32, u32)],
    pub(crate) probe: &'a [u64],
    pub(crate) valid: Option<&'a Bitmap>,
}

impl MatchRows for SaltedU64Rows<'_> {
    #[inline]
    fn visit(&self, row: usize, mut next: impl FnMut(u32) -> bool) {
        if self.valid.is_some_and(|valid| !valid.is_set(row)) {
            return;
        }
        let key = self.probe[row];
        let sh = mix_directory_hash(hash_u64(key));
        let slot = sh as usize & (self.directory.len() - 1);
        let word = self.directory[slot];
        let tag = salted_tag(sh);
        if ((word >> 48) as u16 & tag) != tag {
            return;
        }
        let (start, end) = resolve_bucket_range(word, slot, self.overflow);
        for entry in &self.entries[start..end] {
            if entry.key == key && !next(entry.row_id) {
                break;
            }
        }
    }
}

pub(super) trait SaltedBlockSource {
    type Key: Copy + Default;

    fn directory(&self) -> &[u64];
    fn overflow_lens(&self) -> &[(u32, u32)];
    fn valid(&self) -> Option<&Bitmap>;
    fn probe_key_and_hash(&self, row: usize) -> (Self::Key, u64);
    fn visit_bucket(
        &self,
        row: usize,
        key: Self::Key,
        start: usize,
        end: usize,
        on_hit: impl FnMut(u32) -> exn::Result<bool, ExecError>,
    ) -> exn::Result<bool, ExecError>;
}

impl SaltedBlockSource for SaltedU64Rows<'_> {
    type Key = u64;

    #[inline(always)]
    fn directory(&self) -> &[u64] {
        self.directory
    }

    #[inline(always)]
    fn overflow_lens(&self) -> &[(u32, u32)] {
        self.overflow
    }

    #[inline(always)]
    fn valid(&self) -> Option<&Bitmap> {
        self.valid
    }

    #[inline(always)]
    fn probe_key_and_hash(&self, row: usize) -> (u64, u64) {
        let key = self.probe[row];
        (key, hash_u64(key))
    }

    #[inline(always)]
    fn visit_bucket(
        &self,
        _row: usize,
        key: u64,
        start: usize,
        end: usize,
        mut on_hit: impl FnMut(u32) -> exn::Result<bool, ExecError>,
    ) -> exn::Result<bool, ExecError> {
        let mut matched = false;
        for entry in &self.entries[start..end] {
            if entry.key == key {
                matched = true;
                if !on_hit(entry.row_id)? {
                    break;
                }
            }
        }
        Ok(matched)
    }
}

pub(super) struct PackedU128Rows<'a> {
    pub(super) entries: &'a [EntryU128],
    pub(super) directory: &'a [u64],
    pub(super) overflow: &'a [(u32, u32)],
    pub(super) probe: &'a [u128],
    pub(super) valid: Option<&'a Bitmap>,
}

impl SaltedBlockSource for PackedU128Rows<'_> {
    type Key = u128;

    #[inline(always)]
    fn directory(&self) -> &[u64] {
        self.directory
    }

    #[inline(always)]
    fn overflow_lens(&self) -> &[(u32, u32)] {
        self.overflow
    }

    #[inline(always)]
    fn valid(&self) -> Option<&Bitmap> {
        self.valid
    }

    #[inline(always)]
    fn probe_key_and_hash(&self, row: usize) -> (u128, u64) {
        let key = self.probe[row];
        (key, hash_wide(key))
    }

    #[inline(always)]
    fn visit_bucket(
        &self,
        _row: usize,
        key: u128,
        start: usize,
        end: usize,
        mut on_hit: impl FnMut(u32) -> exn::Result<bool, ExecError>,
    ) -> exn::Result<bool, ExecError> {
        let mut matched = false;
        for entry in &self.entries[start..end] {
            if entry.key == key {
                matched = true;
                if !on_hit(entry.row_id)? {
                    break;
                }
            }
        }
        Ok(matched)
    }
}

pub(super) struct Utf8SaltedRows<'a> {
    pub(super) entries: &'a [EntryGeneric],
    pub(super) directory: &'a [u64],
    pub(super) overflow: &'a [(u32, u32)],
    pub(super) probe_hashes: &'a [u64],
    pub(super) probe_views: &'a [StringView],
    pub(super) probe_bufs: &'a [StringBuffer],
    pub(super) build_views: &'a [StringView],
    pub(super) build_bufs: &'a [StringBuffer],
    pub(super) valid: Option<&'a Bitmap>,
}

impl SaltedBlockSource for Utf8SaltedRows<'_> {
    type Key = u64;

    #[inline(always)]
    fn directory(&self) -> &[u64] {
        self.directory
    }

    #[inline(always)]
    fn overflow_lens(&self) -> &[(u32, u32)] {
        self.overflow
    }

    #[inline(always)]
    fn valid(&self) -> Option<&Bitmap> {
        self.valid
    }

    #[inline(always)]
    fn probe_key_and_hash(&self, row: usize) -> (u64, u64) {
        let h = self.probe_hashes[row];
        (h, h)
    }

    #[inline(always)]
    fn visit_bucket(
        &self,
        row: usize,
        h: u64,
        start: usize,
        end: usize,
        mut on_hit: impl FnMut(u32) -> exn::Result<bool, ExecError>,
    ) -> exn::Result<bool, ExecError> {
        let pv = &self.probe_views[row];
        let mut matched = false;
        for entry in &self.entries[start..end] {
            if entry.hash == h
                && pv.eq_view(
                    &self.build_views[entry.row_id as usize],
                    self.probe_bufs,
                    self.build_bufs,
                )
            {
                matched = true;
                if !on_hit(entry.row_id)? {
                    break;
                }
            }
        }
        Ok(matched)
    }
}

pub(super) struct GenericSaltedRows<'a> {
    pub(super) entries: &'a [EntryGeneric],
    pub(super) directory: &'a [u64],
    pub(super) overflow: &'a [(u32, u32)],
    pub(super) probe_hashes: &'a [u64],
    pub(super) probe_keys: &'a [FlatVector],
    pub(super) build_keys: &'a [FlatVector],
    pub(super) null_equals_null: &'a [bool],
    pub(super) valid: Option<&'a Bitmap>,
}

impl SaltedBlockSource for GenericSaltedRows<'_> {
    type Key = u64;

    #[inline(always)]
    fn directory(&self) -> &[u64] {
        self.directory
    }

    #[inline(always)]
    fn overflow_lens(&self) -> &[(u32, u32)] {
        self.overflow
    }

    #[inline(always)]
    fn valid(&self) -> Option<&Bitmap> {
        self.valid
    }

    #[inline(always)]
    fn probe_key_and_hash(&self, row: usize) -> (u64, u64) {
        let h = self.probe_hashes[row];
        (h, h)
    }

    #[inline(always)]
    fn visit_bucket(
        &self,
        row: usize,
        h: u64,
        start: usize,
        end: usize,
        mut on_hit: impl FnMut(u32) -> exn::Result<bool, ExecError>,
    ) -> exn::Result<bool, ExecError> {
        let mut matched = false;
        for entry in &self.entries[start..end] {
            if entry.hash == h {
                let br = entry.row_id as usize;
                let eq =
                    self.probe_keys
                        .iter()
                        .zip(self.build_keys)
                        .enumerate()
                        .all(|(idx, (p, b))| {
                            equal_value_with_nulls(
                                p,
                                row,
                                b,
                                br,
                                self.null_equals_null.get(idx) == Some(&true),
                            )
                        });
                if eq {
                    matched = true;
                    if !on_hit(entry.row_id)? {
                        break;
                    }
                }
            }
        }
        Ok(matched)
    }
}

impl<'a, F: FnMut(RowVector) -> exn::Result<(), ExecError>> ProbeEmitter<'a, F> {
    pub(super) fn probe_salted_block<S: SaltedBlockSource>(
        &mut self,
        src: &S,
        bloom: Option<&super::super::filter::CompositeBloomFilter>,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let _phase = goose_ir::timeline::phase("salted block probe");
        macro_rules! emit_as {
            ($kind:ident) => {
                self.emit_salted_blocks::<
                    S,
                    { matches!(JoinType::$kind, JoinType::Right | JoinType::Full) },
                    { matches!(JoinType::$kind, JoinType::Left | JoinType::Full | JoinType::LeftAnti) },
                    { matches!(JoinType::$kind, JoinType::LeftSemi) },
                    { matches!(JoinType::$kind, JoinType::LeftAnti) },
                    PACKED_BLOCK_SIZE,
                >(src, bloom, probe, build)
            };
        }
        match self.table.join_type {
            JoinType::Inner => emit_as!(Inner),
            JoinType::Left => emit_as!(Left),
            JoinType::Right => emit_as!(Right),
            JoinType::Full => emit_as!(Full),
            JoinType::LeftSemi => emit_as!(LeftSemi),
            JoinType::LeftAnti => emit_as!(LeftAnti),
            JoinType::RightSemi => self.mark_build_rows_salted::<S, PACKED_BLOCK_SIZE>(src, bloom),
            _ => unreachable!("cross and subquery joins have dedicated probes"),
        }
    }

    fn mark_build_rows_salted<S: SaltedBlockSource, const BLOCK: usize>(
        &self,
        src: &S,
        bloom: Option<&super::super::filter::CompositeBloomFilter>,
    ) -> exn::Result<bool, ExecError> {
        if self.table.is_right_semi_exhausted() {
            return Ok(false);
        }
        let mut rows_buf = [0usize; BLOCK];
        let mut keys_buf = [S::Key::default(); BLOCK];
        let mut slots_buf = [usize::MAX; BLOCK];
        let mut words_buf = [0u64; BLOCK];
        let mut bloom_seen = 0u64;
        let mut bloom_passed = 0u64;
        let mut run_block = |rows: &[usize]| -> exn::Result<(), ExecError> {
            let (s, p) = load_salted_block::<S, BLOCK>(
                rows,
                src,
                bloom,
                &mut keys_buf,
                &mut slots_buf,
                &mut words_buf,
            );
            bloom_seen += s;
            bloom_passed += p;
            let overflow = src.overflow_lens();
            for (k, &row) in rows.iter().enumerate() {
                let word = words_buf[k];
                if word != 0 {
                    let (start, end) = resolve_bucket_range(word, slots_buf[k], overflow);
                    src.visit_bucket(row, keys_buf[k], start, end, |hit| {
                        self.table.mark_right_semi_row(hit as usize);
                        Ok(true)
                    })?;
                }
            }
            Ok(())
        };
        if let Some(sel) = &self.probe.selection {
            let mut count = 0usize;
            for row in sel.iter_selected() {
                rows_buf[count] = row;
                count += 1;
                if count == BLOCK {
                    run_block(&rows_buf[..count])?;
                    count = 0;
                }
            }
            if count > 0 {
                run_block(&rows_buf[..count])?;
            }
        } else {
            let mut base = 0usize;
            while base < self.probe.num_rows {
                let count = (self.probe.num_rows - base).min(BLOCK);
                for (k, slot) in rows_buf[..count].iter_mut().enumerate() {
                    *slot = base + k;
                }
                run_block(&rows_buf[..count])?;
                base += count;
            }
        }
        if let Some(b) = bloom {
            b.record_batch(bloom_seen, bloom_passed);
        }
        Ok(false)
    }

    fn emit_salted_blocks<
        S: SaltedBlockSource,
        const MARK: bool,
        const UNMATCHED: bool,
        const SEMI: bool,
        const ANTI: bool,
        const BLOCK: usize,
    >(
        &mut self,
        src: &S,
        bloom: Option<&super::super::filter::CompositeBloomFilter>,
        out_probe: &mut Vec<u32>,
        out_build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut rows_buf = [0usize; BLOCK];
        let mut out = SaltedBlockOut {
            bloom_seen: 0,
            bloom_passed: 0,
            out_probe,
            out_build,
            identity: batch.selection.is_none(),
        };
        if let Some(sel) = &batch.selection {
            let mut count = 0usize;
            for row in sel.iter_selected() {
                rows_buf[count] = row;
                count += 1;
                if count == BLOCK {
                    self.process_salted_block::<S, MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                        &rows_buf[..count],
                        src,
                        bloom,
                        &mut out,
                    )?;
                    count = 0;
                }
            }
            if count > 0 {
                self.process_salted_block::<S, MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                    &rows_buf[..count],
                    src,
                    bloom,
                    &mut out,
                )?;
            }
        } else {
            let mut base = 0usize;
            while base < batch.num_rows {
                let count = (batch.num_rows - base).min(BLOCK);
                for (k, slot) in rows_buf[..count].iter_mut().enumerate() {
                    *slot = base + k;
                }
                self.process_salted_block::<S, MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                    &rows_buf[..count],
                    src,
                    bloom,
                    &mut out,
                )?;
                base += count;
            }
        }
        if let Some(b) = bloom {
            b.record_batch(out.bloom_seen, out.bloom_passed);
        }
        Ok(out.identity)
    }

    #[inline(always)]
    fn process_salted_block<
        S: SaltedBlockSource,
        const MARK: bool,
        const UNMATCHED: bool,
        const SEMI: bool,
        const ANTI: bool,
        const BLOCK: usize,
    >(
        &mut self,
        rows: &[usize],
        src: &S,
        bloom: Option<&super::super::filter::CompositeBloomFilter>,
        out: &mut SaltedBlockOut<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut keys_buf = [S::Key::default(); BLOCK];
        let mut slots_buf = [usize::MAX; BLOCK];
        let mut words_buf = [0u64; BLOCK];
        let (s, p) = load_salted_block::<S, BLOCK>(
            rows,
            src,
            bloom,
            &mut keys_buf,
            &mut slots_buf,
            &mut words_buf,
        );
        out.bloom_seen += s;
        out.bloom_passed += p;
        let out_probe = &mut *out.out_probe;
        let out_build = &mut *out.out_build;
        let identity = &mut out.identity;

        let overflow = src.overflow_lens();
        // Stage 3: scan contiguous bucket slices for tag-passing probes in exact row order.
        for (k, &row) in rows.iter().enumerate() {
            let start = out_probe.len();
            let word = words_buf[k];
            let matched = if word != 0 {
                let (b_start, b_end) = resolve_bucket_range(word, slots_buf[k], overflow);
                src.visit_bucket(row, keys_buf[k], b_start, b_end, |hit| {
                    if ANTI {
                        return Ok(false);
                    }
                    if MARK {
                        let flag = &self.table.matched_build[hit as usize];
                        if !flag.load(Ordering::Relaxed) {
                            flag.store(true, Ordering::Relaxed);
                        }
                    }
                    self.push_pair(row, hit, out_probe, out_build)?;
                    Ok(!SEMI)
                })?
            } else {
                false
            };
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, out_probe, out_build)?;
            }
            *identity &= !self.flushed_any && out_probe.len() == start + 1;
        }
        Ok(())
    }

    #[inline]
    pub(super) fn finish_wall(&self, t0: Instant) {
        self.finish_wall_ns(t0.elapsed().as_nanos() as u64);
    }

    pub(super) fn finish_wall_ns(&self, total_ns: u64) {
        self.table
            .metrics
            .add_wall_ns(total_ns.saturating_sub(self.downstream_ns));
    }
}

fn load_salted_block<S: SaltedBlockSource, const BLOCK: usize>(
    rows: &[usize],
    src: &S,
    bloom: Option<&super::super::filter::CompositeBloomFilter>,
    keys_buf: &mut [S::Key; BLOCK],
    slots_buf: &mut [usize; BLOCK],
    words_buf: &mut [u64; BLOCK],
) -> (u64, u64) {
    let count = rows.len();
    let dir = src.directory();
    let mask = dir.len() - 1;
    let mut tags_buf = [0u16; BLOCK];
    let mut seen = 0u64;
    let mut passed = 0u64;

    match (bloom, src.valid()) {
        (None, Some(valid)) => {
            for k in 0..count {
                let row = rows[k];
                if valid.is_set(row) {
                    let (key, h) = src.probe_key_and_hash(row);
                    let sh = mix_directory_hash(h);
                    keys_buf[k] = key;
                    slots_buf[k] = sh as usize & mask;
                    tags_buf[k] = salted_tag(sh);
                } else {
                    slots_buf[k] = usize::MAX;
                }
                words_buf[k] = 0;
            }
        }
        (None, None) => {
            for k in 0..count {
                let (key, h) = src.probe_key_and_hash(rows[k]);
                let sh = mix_directory_hash(h);
                keys_buf[k] = key;
                slots_buf[k] = sh as usize & mask;
                tags_buf[k] = salted_tag(sh);
                words_buf[k] = 0;
            }
        }
        (Some(bf), Some(valid)) => {
            for k in 0..count {
                let row = rows[k];
                if valid.is_set(row) {
                    let (key, h) = src.probe_key_and_hash(row);
                    seen += 1;
                    if bf.might_contain_hash(h) {
                        passed += 1;
                        let sh = mix_directory_hash(h);
                        keys_buf[k] = key;
                        slots_buf[k] = sh as usize & mask;
                        tags_buf[k] = salted_tag(sh);
                    } else {
                        slots_buf[k] = usize::MAX;
                    }
                } else {
                    slots_buf[k] = usize::MAX;
                }
                words_buf[k] = 0;
            }
        }
        (Some(bf), None) => {
            for k in 0..count {
                let (key, h) = src.probe_key_and_hash(rows[k]);
                seen += 1;
                if bf.might_contain_hash(h) {
                    passed += 1;
                    let sh = mix_directory_hash(h);
                    keys_buf[k] = key;
                    slots_buf[k] = sh as usize & mask;
                    tags_buf[k] = salted_tag(sh);
                } else {
                    slots_buf[k] = usize::MAX;
                }
                words_buf[k] = 0;
            }
        }
    }

    for k in 0..count {
        let slot = slots_buf[k];
        if slot != usize::MAX {
            let word = dir[slot];
            let tag = tags_buf[k];
            if ((word >> 48) as u16 & tag) == tag {
                words_buf[k] = word;
            }
        }
    }
    (seen, passed)
}

pub(super) fn mark_salted_batched<S: SaltedBlockSource, const BLOCK: usize>(
    src: &S,
    num_rows: usize,
    sel: Option<&SelectivityVector>,
    keep: &mut [bool],
) {
    let mut rows_buf = [0usize; BLOCK];
    let mut count = 0usize;
    let mut push = |row: usize, keep: &mut [bool]| {
        if !keep[row] {
            rows_buf[count] = row;
            count += 1;
            if count == BLOCK {
                mark_salted_block::<S, BLOCK>(&rows_buf[..count], src, keep);
                count = 0;
            }
        }
    };
    if let Some(sel) = sel {
        for row in sel.iter_selected() {
            push(row, keep);
        }
    } else {
        for row in 0..num_rows {
            push(row, keep);
        }
    }
    if count > 0 {
        mark_salted_block::<S, BLOCK>(&rows_buf[..count], src, keep);
    }
}

#[inline(always)]
fn mark_salted_block<S: SaltedBlockSource, const BLOCK: usize>(
    rows: &[usize],
    src: &S,
    keep: &mut [bool],
) {
    let mut keys_buf = [S::Key::default(); BLOCK];
    let mut slots_buf = [usize::MAX; BLOCK];
    let mut words_buf = [0u64; BLOCK];
    load_salted_block::<S, BLOCK>(
        rows,
        src,
        None,
        &mut keys_buf,
        &mut slots_buf,
        &mut words_buf,
    );

    let overflow = src.overflow_lens();
    for (k, &row) in rows.iter().enumerate() {
        let word = words_buf[k];
        if word != 0 {
            let (start, end) = resolve_bucket_range(word, slots_buf[k], overflow);
            let matched = src
                .visit_bucket(row, keys_buf[k], start, end, |_| Ok(false))
                .expect("existence check cannot fail");
            if matched {
                keep[row] = true;
            }
        }
    }
}
