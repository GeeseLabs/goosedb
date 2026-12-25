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

use std::sync::Arc;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_ir::Expr;
use goose_ir::GlobalContext;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringBuffer;
use goose_vector::StringView;
use goose_vector::Vector;

use super::DirectIntKey;
use super::EMPTY_BUCKET;
use super::HashJoinTable;
use super::JoinProbeScratch;
use super::NULL_ROW_SENTINEL;
use super::ProbeSpec;
use super::assemble::AssembleSpec;
use super::assemble::BuildPayload;
use super::assemble::assemble_join_batch;
use super::hash_u64;
use super::lookup::EntryGeneric;
use super::lookup::EntryU64;
use super::lookup::EntryU128;
use super::lookup::Lookup;
use super::lookup::Probe;
use super::lookup::equal_value_with_nulls;
use super::lookup::mix_directory_hash;
use super::lookup::resolve_bucket_range;
use super::lookup::salted_tag;
use super::lookup_pack::hash_wide;
use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::KeyPrograms;

/// Select physical inputs used by the residual, keeping their original binding order.
fn residual_inputs(
    filter: &Expr,
    left: &Schema,
    right: &Schema,
) -> (Schema, (Vec<usize>, Vec<usize>)) {
    let combined = left.merge(right);
    let mut needed = vec![false; combined.len()];
    let unresolved = filter.any_expr(&mut |e| {
        if let Expr::Column {
            id,
            qualifier,
            name,
            ..
        } = e
        {
            let Some(slot) = combined.resolve_column(*id, qualifier.as_deref(), name) else {
                return true;
            };
            needed[slot] = true;
        }
        false
    });
    // Preserve evaluation order and original diagnostics for unresolved expressions.
    let slots = (0..combined.len()).filter(|&i| unresolved || needed[i]);
    let fields = slots.clone().map(|i| combined.field(i).clone()).collect();
    let (probe, build) = slots.partition::<Vec<_>, _>(|&i| i < left.len());
    let build = build.into_iter().map(|i| i - left.len()).collect();
    (Schema::new(fields), (probe, build))
}

/// The lookup is specialized once per batch. A visitor can stop on a first
/// witness or downstream error before walking more duplicates.
pub trait MatchRows {
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool);
}

/// Engage split-phase block probing once the hash directory exceeds L2 cache.
/// Kept public for existing unit tests checking large-table block-probe thresholds.
#[cfg(feature = "test-utils")]
pub const PACKED_BLOCK_MIN_BUCKETS: usize = 131_072;

/// Minimum 64-bit salted directory slots (256 KiB directory) to engage split-phase
/// block prefetching across all hashed key layouts (`DomainU64`/`DomainU128`/`Utf8`/`Generic`).
const SALTED_BLOCK_MIN_BUCKETS: usize = 32_768;

/// Number of probe rows overlapped per split-phase block. 64 slots decouple
/// hashing from directory loads so hardware out-of-order execution overlaps memory
/// latency across architectures while keeping stack buffers in L1.
const PACKED_BLOCK_SIZE: usize = 64;

#[cfg(feature = "test-utils")]
pub struct PackedRows<'a> {
    pub build: &'a [u64],
    pub buckets: &'a [u32],
    pub links: &'a [u32],
    pub probe: &'a [u64],
    pub valid: Option<&'a Bitmap>,
}

#[cfg(feature = "test-utils")]
impl MatchRows for PackedRows<'_> {
    #[inline]
    fn visit(&self, row: usize, mut next: impl FnMut(u32) -> bool) {
        if self.valid.is_some_and(|valid| !valid.is_set(row)) {
            return;
        }
        let key = self.probe[row];
        let mut hit = self.buckets[hash_u64(key) as usize & (self.buckets.len() - 1)];
        while hit != EMPTY_BUCKET {
            let i = hit as usize;
            if self.build[i] == key && !next(hit) {
                break;
            }
            hit = self.links[i];
        }
    }
}

struct SaltedU64Rows<'a> {
    entries: &'a [EntryU64],
    directory: &'a [u64],
    overflow: &'a [(u32, u32)],
    probe: &'a [u64],
    valid: Option<&'a Bitmap>,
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

trait SaltedBlockSource {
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

struct PackedU128Rows<'a> {
    entries: &'a [EntryU128],
    directory: &'a [u64],
    overflow: &'a [(u32, u32)],
    probe: &'a [u128],
    valid: Option<&'a Bitmap>,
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

struct Utf8SaltedRows<'a> {
    entries: &'a [EntryGeneric],
    directory: &'a [u64],
    overflow: &'a [(u32, u32)],
    probe_hashes: &'a [u64],
    probe_views: &'a [StringView],
    probe_bufs: &'a [StringBuffer],
    build_views: &'a [StringView],
    build_bufs: &'a [StringBuffer],
    valid: Option<&'a Bitmap>,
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

struct GenericSaltedRows<'a> {
    entries: &'a [EntryGeneric],
    directory: &'a [u64],
    overflow: &'a [(u32, u32)],
    probe_hashes: &'a [u64],
    probe_keys: &'a [FlatVector],
    build_keys: &'a [FlatVector],
    null_equals_null: &'a [bool],
    valid: Option<&'a Bitmap>,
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

struct LookupRows<'a, 'b> {
    probe: &'a Probe<'b>,
    dictionary: Option<&'a goose_vector::DictionaryVector>,
}

impl MatchRows for LookupRows<'_, '_> {
    #[inline]
    fn visit(&self, row: usize, next: impl FnMut(u32) -> bool) {
        let slot = match self.dictionary {
            Some(d) if d.nulls.as_ref().is_some_and(|valid| !valid.is_set(row)) => return,
            Some(d) => d.indices[row] as usize,
            None => row,
        };
        self.probe.visit(slot, next);
    }
}

pub struct ProbeEmitter<'a, F> {
    table: &'a HashJoinTable,
    probe: &'a RowVector,
    assemble: AssembleSpec<'a>,
    chunk_limit: usize,
    emit_batch: F,
    downstream_ns: u64,
    flushed_any: bool,
}

impl<'a, F: FnMut(RowVector) -> exn::Result<(), ExecError>> ProbeEmitter<'a, F> {
    pub fn new(
        table: &'a HashJoinTable,
        probe: &'a RowVector,
        spec: &'a ProbeSpec<'_>,
        emit_batch: F,
    ) -> Self {
        Self {
            table,
            probe,
            assemble: AssembleSpec {
                probe_is_identity: false,
                build_schema: &table.build_batch.schema,
                output_schema: spec.output_schema,
                left_only: matches!(table.join_type, JoinType::LeftSemi | JoinType::LeftAnti),
                can_have_null_build: matches!(table.join_type, JoinType::Left | JoinType::Full),
                output_projection: spec.output_projection,
                right_col_map: table.right_col_map.as_deref(),
            },
            chunk_limit: spec.batch_size.max(1),
            emit_batch,
            downstream_ns: 0,
            flushed_any: false,
        }
    }

    pub fn flush(
        &mut self,
        p_idxs: &mut Vec<u32>,
        b_idxs: &mut Vec<u32>,
        probe_is_identity: bool,
    ) -> exn::Result<(), ExecError> {
        if p_idxs.is_empty() {
            return Ok(());
        }
        // A semi/anti join emits each probe row at most once, in input order.
        // Bound bitmap size to a normal output batch for heavily fragmented input.
        let masked = self.assemble.left_only
            && !probe_is_identity
            && self.probe.num_rows <= self.chunk_limit;
        self.assemble.probe_is_identity = probe_is_identity || masked;
        let mut batch = assemble_join_batch(
            self.probe,
            self.table.build_payload(),
            p_idxs,
            b_idxs,
            &self.assemble,
        )?;
        if masked {
            batch = batch.with_selection(SelectivityVector::from_sorted_u32_indices(
                self.probe.num_rows,
                p_idxs,
            ));
        }
        let _output_charge = self.table.charge_range_batch(&batch)?;
        self.table.metrics.add_rows_out(batch.active_rows() as u64);
        self.table.metrics.add_batches_out(1);
        p_idxs.clear();
        b_idxs.clear();
        let d0 = Instant::now();
        let res = (self.emit_batch)(batch);
        self.downstream_ns = self
            .downstream_ns
            .saturating_add(d0.elapsed().as_nanos() as u64);
        res
    }

    #[inline]
    fn push_pair(
        &mut self,
        row: usize,
        hit: u32,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<(), ExecError> {
        probe.push(row as u32);
        build.push(hit);
        if probe.len() >= self.chunk_limit {
            self.flushed_any = true;
            self.flush(probe, build, false)?;
        }
        Ok(())
    }

    pub fn probe_matches(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        macro_rules! emit_as {
            ($kind:ident) => {
                self.emit_rows::<
                    { matches!(JoinType::$kind, JoinType::Right | JoinType::Full) },
                    { matches!(JoinType::$kind, JoinType::Left | JoinType::Full | JoinType::LeftAnti) },
                    { matches!(JoinType::$kind, JoinType::LeftSemi) },
                    { matches!(JoinType::$kind, JoinType::LeftAnti) },
                >(keys, probe, build)
            };
        }
        match self.table.join_type {
            JoinType::Inner | JoinType::Cross => emit_as!(Inner),
            JoinType::Left => emit_as!(Left),
            JoinType::Right => emit_as!(Right),
            JoinType::Full => emit_as!(Full),
            JoinType::LeftSemi => emit_as!(LeftSemi),
            JoinType::LeftAnti => emit_as!(LeftAnti),
            JoinType::RightSemi => self.mark_build_rows(keys),
            _ => unreachable!("subquery joins have dedicated probes"),
        }
    }

    /// A right semi join emits matched build rows once, after the last probe.
    /// Probing only sets their flags and skips the store for a flag already set.
    fn mark_build_rows(&self, keys: &impl MatchRows) -> exn::Result<bool, ExecError> {
        if self.table.is_right_semi_exhausted() {
            return Ok(false);
        }
        let mark = |row| {
            keys.visit(row, |hit| {
                self.table.mark_right_semi_row(hit as usize);
                true
            })
        };
        match &self.probe.selection {
            Some(sel) => sel.iter_selected().for_each(mark),
            None => (0..self.probe.num_rows).for_each(mark),
        }
        Ok(false)
    }

    fn emit_rows<const MARK: bool, const UNMATCHED: bool, const SEMI: bool, const ANTI: bool>(
        &mut self,
        keys: &impl MatchRows,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut identity = batch.selection.is_none();
        let mut emit_row = |row| -> exn::Result<(), ExecError> {
            let start = probe.len();
            let mut matched = false;
            let mut result = Ok(());
            keys.visit(row, |hit| {
                matched = true;
                if ANTI {
                    return false;
                }
                if MARK {
                    let flag = &self.table.matched_build[hit as usize];
                    if !flag.load(Ordering::Relaxed) {
                        flag.store(true, Ordering::Relaxed);
                    }
                }
                result = self.push_pair(row, hit, probe, build);
                !SEMI && result.is_ok()
            });
            result?;
            if UNMATCHED && !matched {
                self.push_pair(row, NULL_ROW_SENTINEL, probe, build)?;
            }
            identity &= !self.flushed_any && probe.len() == start + 1;
            Ok(())
        };
        if let Some(sel) = &batch.selection {
            sel.iter_selected().try_for_each(emit_row)?;
        } else {
            (0..batch.num_rows).try_for_each(&mut emit_row)?;
        }
        Ok(identity)
    }

    #[cfg(feature = "test-utils")]
    pub fn probe_packed_u64(
        &mut self,
        packed: &PackedRows<'_>,
        probe: &mut Vec<u32>,
        build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let _phase = goose_ir::timeline::phase("packed u64 block");
        self.probe_matches(packed, probe, build)
    }

    fn probe_salted_block<S: SaltedBlockSource>(
        &mut self,
        src: &S,
        bloom: Option<&super::filter::CompositeBloomFilter>,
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
        bloom: Option<&super::filter::CompositeBloomFilter>,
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
        bloom: Option<&super::filter::CompositeBloomFilter>,
        out_probe: &mut Vec<u32>,
        out_build: &mut Vec<u32>,
    ) -> exn::Result<bool, ExecError> {
        let batch = self.probe;
        let mut identity = batch.selection.is_none();
        let mut rows_buf = [0usize; BLOCK];
        let mut bloom_seen = 0u64;
        let mut bloom_passed = 0u64;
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
                        &mut bloom_seen,
                        &mut bloom_passed,
                        out_probe,
                        out_build,
                        &mut identity,
                    )?;
                    count = 0;
                }
            }
            if count > 0 {
                self.process_salted_block::<S, MARK, UNMATCHED, SEMI, ANTI, BLOCK>(
                    &rows_buf[..count],
                    src,
                    bloom,
                    &mut bloom_seen,
                    &mut bloom_passed,
                    out_probe,
                    out_build,
                    &mut identity,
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
                    &mut bloom_seen,
                    &mut bloom_passed,
                    out_probe,
                    out_build,
                    &mut identity,
                )?;
                base += count;
            }
        }
        if let Some(b) = bloom {
            b.record_batch(bloom_seen, bloom_passed);
        }
        Ok(identity)
    }

    #[inline(always)]
    #[expect(
        clippy::too_many_arguments,
        reason = "Monomorphized 64-row block probe loop keeping bloom stats and output buffers in registers"
    )]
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
        bloom: Option<&super::filter::CompositeBloomFilter>,
        bloom_seen: &mut u64,
        bloom_passed: &mut u64,
        out_probe: &mut Vec<u32>,
        out_build: &mut Vec<u32>,
        identity: &mut bool,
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
        *bloom_seen += s;
        *bloom_passed += p;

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
    fn finish_wall(&self, t0: Instant) {
        self.finish_wall_ns(t0.elapsed().as_nanos() as u64);
    }

    fn finish_wall_ns(&self, total_ns: u64) {
        self.table
            .metrics
            .add_wall_ns(total_ns.saturating_sub(self.downstream_ns));
    }
}

/// A direct table emits at most one pair per active probe row. Resolve the
/// physical width, validity and selection outside the inner lookup loop.
#[inline(always)]
fn probe_bitset_slice<const ANTI: bool, const NULL_MATCHES: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    (min, span): (i64, u64),
    words: &[u64],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let contains = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(min as u64);
        offset <= span && (words[(offset >> 6) as usize] & (1u64 << (offset & 63))) != 0
    };
    let mut emit = |row: usize, hit: bool| {
        if hit != ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                let hit = if valid.is_set(row) {
                    contains(values[row])
                } else {
                    NULL_MATCHES
                };
                emit(row, hit);
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, contains(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                let hit = if valid.is_set(row) {
                    contains(value)
                } else {
                    NULL_MATCHES
                };
                emit(row, hit);
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, contains(value));
            }
        }
    }
}

fn probe_direct_slice<const LEFT: bool, const ANTI: bool, T: Copy + Into<i64>>(
    values: &[T],
    sel: Option<&SelectivityVector>,
    valid: Option<&Bitmap>,
    lo: u64,
    buckets: &[u32],
    probe: &mut Vec<u32>,
    build: &mut Vec<u32>,
) {
    let lookup = |value: T| {
        let offset = (value.into() as u64).wrapping_sub(lo);
        if offset < buckets.len() as u64 {
            buckets[offset as usize]
        } else {
            EMPTY_BUCKET
        }
    };
    let mut emit = |row: usize, hit: u32| {
        if hit != EMPTY_BUCKET {
            if !ANTI {
                probe.push(row as u32);
                build.push(hit);
            }
        } else if LEFT || ANTI {
            probe.push(row as u32);
            build.push(NULL_ROW_SENTINEL);
        }
    };
    match (sel, valid) {
        (Some(rows), Some(valid)) => {
            for row in rows.iter_selected() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(values[row])
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (Some(rows), None) => {
            for row in rows.iter_selected() {
                emit(row, lookup(values[row]));
            }
        }
        (None, Some(valid)) => {
            for (row, &value) in values.iter().enumerate() {
                emit(
                    row,
                    if valid.is_set(row) {
                        lookup(value)
                    } else {
                        EMPTY_BUCKET
                    },
                );
            }
        }
        (None, None) => {
            for (row, &value) in values.iter().enumerate() {
                emit(row, lookup(value));
            }
        }
    }
}

impl HashJoinTable {
    // Detach the thread-local scope before invoking any downstream callback.
    fn eval_probe_keys(
        &self,
        keys: &[Expr],
        batch: &RowVector,
    ) -> exn::Result<(Vec<Vector>, MemoryReservation), ExecError> {
        let mut charge = MemoryReservation::new(self.probe_pool.clone(), "HashJoin probe");
        let scope = charge.pool().and_then(MemoryPool::enter_eval_memory_scope);
        let values = self
            .probe_programs
            .get_or_init(|| {
                KeyPrograms::new(keys, &batch.schema).with_pool(self.probe_pool.as_ref())
            })
            .eval(keys, batch)?;
        if scope.is_some() {
            let retained = super::build::retained_key_bytes(batch, &values)?;
            charge.absorb_eval_scope(scope, retained)?;
        }
        Ok((values, charge))
    }

    fn flatten_probe_keys(
        keys: &[Vector],
        charge: &mut MemoryReservation,
    ) -> exn::Result<Vec<FlatVector>, ExecError> {
        keys.iter()
            .map(|key| {
                charge.try_grow(crate::operators::window::flatten_workspace_bytes(key))?;
                key.try_to_flat_shared().map_err(ExecError::from_vector)
            })
            .collect()
    }

    fn eval_residual(
        &self,
        filter: &Expr,
        batch: &RowVector,
    ) -> exn::Result<(SelectivityVector, MemoryReservation), ExecError> {
        let mut charge = MemoryReservation::new(self.probe_pool.clone(), "HashJoin residual");
        let scope = charge.pool().and_then(MemoryPool::enter_eval_memory_scope);
        let sel = self.residual.eval(filter, batch)?;
        let mut retained = 0;
        if let Some(bitmap) = sel.bitmap() {
            bitmap.visit_allocation(&mut |_, bytes| retained = bytes);
        }
        charge.absorb_eval_scope(scope, retained)?;
        Ok((sel, charge))
    }

    #[inline]
    fn mark_right_semi_row(&self, build_row: usize) {
        let flag = &self.matched_build[build_row];
        if !flag.load(Ordering::Relaxed)
            && !flag.swap(true, Ordering::AcqRel)
            && let Some(rem) = &self.unmatched_build
        {
            let prev = rem.fetch_sub(1, Ordering::AcqRel);
            debug_assert!(prev > 0, "RightSemi unmatched_build underflow");
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn probe(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
    ) -> exn::Result<Option<RowVector>, ExecError> {
        let chunks = self.probe_chunks(
            probe_batch,
            probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            4_096,
        )?;
        match chunks.len() {
            0 => Ok(None),
            1 => Ok(chunks.into_iter().next()),
            _ => RowVector::concat(Arc::clone(output_schema), &chunks)
                .map(Some)
                .map_err(ExecError::from_vector),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn probe_chunks(
        &self,
        probe_batch: &RowVector,
        probe_key_exprs: &[Expr],
        residual_filter: Option<&Expr>,
        output_schema: &Arc<Schema>,
        output_projection: Option<&(Vec<usize>, Vec<usize>)>,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let mut scratch = JoinProbeScratch::default();
        let mut out = Vec::new();
        let spec = ProbeSpec {
            probe_keys: probe_key_exprs,
            residual_filter,
            output_schema,
            output_projection,
            batch_size,
        };
        self.probe_with_scratch(probe_batch, &spec, &mut scratch, |batch| {
            out.push(batch);
            Ok(())
        })?;
        Ok(out)
    }

    pub fn probe_with_scratch(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        self.probe_with_scratch_until(probe_batch, spec, scratch, || false, emit_batch)
    }

    pub fn probe_with_scratch_until(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let t0 = Instant::now();
        let active_in = probe_batch.active_rows();
        self.metrics.add_rows_in(active_in as u64);
        self.metrics.add_batches_in(1);

        if probe_batch.num_rows == 0 || active_in == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        if let Some(range) = &self.range {
            let cap = spec.batch_size.max(1);
            let mut charge = MemoryReservation::new(self.probe_pool.clone(), "RangeJoin probe");
            charge.try_grow(cap.saturating_mul(size_of::<[u32; 2]>()))?;
            let mut p = Vec::with_capacity(cap);
            let mut b = Vec::with_capacity(cap);
            let rows = range.matches(probe_batch, &self.build_batch, stop);
            if range.has_residual() {
                charge.try_grow(
                    cap.saturating_mul(size_of::<[u32; 2]>())
                        .saturating_add(probe_batch.num_rows),
                )?;
                return self.probe_candidates(
                    probe_batch,
                    &rows,
                    spec,
                    (&mut p, &mut b),
                    t0,
                    emit_batch,
                );
            }
            let mut emitter = ProbeEmitter::new(self, probe_batch, spec, emit_batch);
            emitter.probe_matches(&rows, &mut p, &mut b)?;
            emitter.flush(&mut p, &mut b, false)?;
            emitter.finish_wall(t0);
            return Ok(());
        }

        if self.join_type == JoinType::Cross
            || (self.join_type == JoinType::Inner && spec.probe_keys.is_empty())
        {
            let compact_probe = probe_batch.compact();
            return self.probe_cross(&compact_probe, spec, t0, stop, emit_batch);
        }

        let Some(index) = &self.index else {
            return self.probe_empty_build(probe_batch, spec, scratch, t0, emit_batch);
        };

        if let Some(flt) = spec.residual_filter {
            if spec.probe_keys.is_empty()
                && matches!(self.join_type, JoinType::LeftSemi | JoinType::LeftAnti)
                && let BuildPayload::Columnar(build_batch) = self.build_payload()
                && build_batch.selection.is_none()
                && build_batch.num_rows > 0
                && (build_batch.num_rows <= 256 || build_batch.num_rows <= active_in)
            {
                return self.probe_keyless_semi_anti_residual(
                    probe_batch,
                    build_batch,
                    flt,
                    spec,
                    scratch,
                    t0,
                    stop,
                    emit_batch,
                );
            }
            return self.probe_with_residual(probe_batch, index, spec, scratch, t0, emit_batch);
        }

        self.probe_equijoin(probe_batch, index, active_in, spec, scratch, t0, emit_batch)
    }

    fn probe_empty_build(
        &self,
        probe_batch: &RowVector,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        match self.join_type {
            JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                unreachable!("subquery join uses its own probe")
            }
            JoinType::Inner | JoinType::Right | JoinType::LeftSemi | JoinType::RightSemi => {
                self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
                Ok(())
            }
            JoinType::Full | JoinType::Left | JoinType::LeftAnti => {
                let compact = probe_batch.compact();
                let probe_rows = compact.num_rows;
                let mut emitter = ProbeEmitter::new(self, &compact, spec, emit_batch);
                let mut off = 0usize;
                while off < probe_rows {
                    let end = (off + emitter.chunk_limit).min(probe_rows);
                    scratch.out_probe_indices.clear();
                    scratch.out_probe_indices.extend(off as u32..end as u32);
                    scratch.out_build_indices.clear();
                    scratch
                        .out_build_indices
                        .resize(end - off, NULL_ROW_SENTINEL);
                    emitter.flush(
                        &mut scratch.out_probe_indices,
                        &mut scratch.out_build_indices,
                        off == 0 && end == probe_rows,
                    )?;
                    off = end;
                }
                emitter.finish_wall(t0);
                Ok(())
            }
            JoinType::Cross => unreachable!(),
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Keeps equijoin fast paths monomorphized without re-evaluating batch metadata"
    )]
    fn probe_equijoin(
        &self,
        probe_batch: &RowVector,
        index: &Lookup,
        active_in: usize,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let (probe_keys, mut keys_charge) = self.eval_probe_keys(spec.probe_keys, probe_batch)?;

        let probe_rows = probe_batch.num_rows;
        let sel = probe_batch.selection.as_ref();
        let chunk_limit = spec.batch_size.max(1);
        let reserve_cap = active_in.min(chunk_limit);
        if scratch.out_probe_indices.capacity() < reserve_cap {
            scratch.out_probe_indices.reserve(reserve_cap);
        }
        if scratch.out_build_indices.capacity() < reserve_cap {
            scratch.out_build_indices.reserve(reserve_cap);
        }
        scratch.out_probe_indices.clear();
        scratch.out_build_indices.clear();

        let mut emitter = ProbeEmitter::new(self, probe_batch, spec, emit_batch);

        // Hash and pack each dictionary value once. The row's validity is distinct from
        // dictionary-value validity; null-safe probes with null indices use the general path.
        let dictionary = match probe_keys.as_slice() {
            [key] => match key {
                Vector::Dictionary(d)
                    if d.values.len() < active_in
                        && (!index.is_null_safe_key(0) || d.nulls.is_none())
                        && self.fast_paths.select(FastPath::JoinDictionaryProbe) =>
                {
                    Some(d)
                }
                _ => None,
            },
            _ => None,
        };

        let dict_val_vec;
        let inputs = if let Some(d) = dictionary {
            dict_val_vec = d.values.to_vector();
            std::slice::from_ref(&dict_val_vec)
        } else {
            probe_keys.as_slice()
        };
        let flat = Self::flatten_probe_keys(inputs, &mut keys_charge)?;

        // Tight vectorized batch fast path for unique direct-mapped integer build tables
        // and existence-only integer bitsets (LeftSemi / LeftAnti).
        if dictionary.is_none()
            && probe_keys.len() == 1
            && active_in <= chunk_limit
            && matches!(
                self.join_type,
                JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
            )
        {
            if let Some((min, span, words, build_dt)) = index.int_bitset_info()
                && let Some(dkey) = DirectIntKey::from_flat(&flat[0], &build_dt)
            {
                return self.probe_int_bitset(
                    probe_batch,
                    dkey,
                    sel,
                    min,
                    span,
                    words,
                    index.int_bitset_null_matches(),
                    scratch,
                    &mut emitter,
                    t0,
                );
            }
            if self.fast_paths.enabled(FastPath::JoinDirectProbe)
                && let Some((lo, buckets, build_dt)) = index.unique_direct_info()
                && let Some(dkey) = DirectIntKey::from_flat(&flat[0], &build_dt)
            {
                self.fast_paths.record(FastPath::JoinDirectProbe);
                return self.probe_direct_unique(
                    probe_batch,
                    dkey,
                    sel,
                    lo,
                    buckets,
                    scratch,
                    &mut emitter,
                    t0,
                );
            }
        }

        let probe = index.probe(
            &flat,
            dictionary.map_or(probe_rows, |d| d.values.len()),
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        let out_probe_indices = &mut scratch.out_probe_indices;
        let out_build_indices = &mut scratch.out_build_indices;

        let active_bloom = self.composite_bloom.as_ref().filter(|b| !b.is_bypassed());
        let matches = if dictionary.is_none() {
            if let (Some((entries, directory, overflow)), Some((values, valid))) =
                (index.salted_u64_info(), probe.hashed_u64_slices())
            {
                let salted = SaltedU64Rows {
                    entries,
                    directory,
                    overflow,
                    probe: values,
                    valid,
                };
                if active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe))
                {
                    emitter.probe_salted_block(
                        &salted,
                        active_bloom,
                        out_probe_indices,
                        out_build_indices,
                    )
                } else {
                    emitter.probe_matches(&salted, out_probe_indices, out_build_indices)
                }
            } else if let (Some((entries, directory, overflow)), Some((values, valid))) =
                (index.salted_u128_info(), probe.hashed_u128_slices())
                && (active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe)))
            {
                let wide = PackedU128Rows {
                    entries,
                    directory,
                    overflow,
                    probe: values,
                    valid,
                };
                emitter.probe_salted_block(
                    &wide,
                    active_bloom,
                    out_probe_indices,
                    out_build_indices,
                )
            } else if let (
                Some((entries, directory, overflow, build_keys, null_eq)),
                Some((probe_hashes, probe_flat_keys, valid)),
            ) = (index.salted_generic_info(), probe.hashed_generic_slices())
                && (active_bloom.is_some()
                    || (directory.len() >= SALTED_BLOCK_MIN_BUCKETS
                        && self.fast_paths.select(FastPath::JoinBlockProbe)))
            {
                if null_eq.is_empty()
                    && let (
                        [
                            FlatVector::Utf8 {
                                views: probe_views,
                                buffers: probe_bufs,
                                ..
                            },
                        ],
                        [
                            FlatVector::Utf8 {
                                views: build_views,
                                buffers: build_bufs,
                                ..
                            },
                        ],
                    ) = (probe_flat_keys, build_keys)
                {
                    let utf8 = Utf8SaltedRows {
                        entries,
                        directory,
                        overflow,
                        probe_hashes,
                        probe_views: probe_views.as_slice(),
                        probe_bufs: probe_bufs.as_slice(),
                        build_views: build_views.as_slice(),
                        build_bufs: build_bufs.as_slice(),
                        valid,
                    };
                    emitter.probe_salted_block(&utf8, None, out_probe_indices, out_build_indices)
                } else {
                    let generic = GenericSaltedRows {
                        entries,
                        directory,
                        overflow,
                        probe_hashes,
                        probe_keys: probe_flat_keys,
                        build_keys,
                        null_equals_null: null_eq,
                        valid,
                    };
                    emitter.probe_salted_block(
                        &generic,
                        active_bloom,
                        out_probe_indices,
                        out_build_indices,
                    )
                }
            } else {
                emitter.probe_matches(
                    &LookupRows {
                        probe: &probe,
                        dictionary,
                    },
                    out_probe_indices,
                    out_build_indices,
                )
            }
        } else {
            emitter.probe_matches(
                &LookupRows {
                    probe: &probe,
                    dictionary,
                },
                out_probe_indices,
                out_build_indices,
            )
        };
        let result = matches.and_then(|identity| {
            emitter.flush(
                out_probe_indices,
                out_build_indices,
                identity && out_probe_indices.len() == probe_rows,
            )
        });
        emitter.finish_wall(t0);
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Existence-only integer bitset probe fast path for LeftSemi/LeftAnti"
    )]
    fn probe_int_bitset<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        dkey: DirectIntKey<'_>,
        sel: Option<&SelectivityVector>,
        min: i64,
        span: u64,
        words: &[u64],
        null_matches: bool,
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match (self.join_type, null_matches) {
                    (JoinType::LeftAnti, false) => {
                        probe_bitset_slice::<true, false, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (JoinType::LeftAnti, true) => {
                        probe_bitset_slice::<true, true, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (_, false) => {
                        probe_bitset_slice::<false, false, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                    (_, true) => {
                        probe_bitset_slice::<false, true, _>(
                            $values,
                            sel,
                            $valid,
                            (min, span),
                            words,
                            out_p,
                            out_b,
                        );
                    }
                }
            };
        }
        match dkey {
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Direct-mapped unique integer probe fast path"
    )]
    fn probe_direct_unique<F: FnMut(RowVector) -> exn::Result<(), ExecError>>(
        &self,
        probe_batch: &RowVector,
        dkey: DirectIntKey<'_>,
        sel: Option<&SelectivityVector>,
        lo: u64,
        buckets: &[u32],
        scratch: &mut JoinProbeScratch,
        emitter: &mut ProbeEmitter<'_, F>,
        t0: Instant,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = probe_batch.num_rows;
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        macro_rules! probe_as {
            ($values:expr, $valid:expr) => {
                match self.join_type {
                    JoinType::Left => probe_direct_slice::<true, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    JoinType::LeftAnti => probe_direct_slice::<false, true, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                    _ => probe_direct_slice::<false, false, _>(
                        $values, sel, $valid, lo, buckets, out_p, out_b,
                    ),
                }
            };
        }
        match dkey {
            DirectIntKey::I32(values, valid) => probe_as!(values, valid),
            DirectIntKey::I64(values, valid) => probe_as!(values, valid),
        }
        emitter.flush(out_p, out_b, sel.is_none() && out_p.len() == probe_rows)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Short-circuiting keyless LeftSemi/LeftAnti residual probe avoids copying probe rows per build row"
    )]
    fn probe_keyless_semi_anti_residual(
        &self,
        probe_batch: &RowVector,
        build_batch: &RowVector,
        flt: &Expr,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let compact_probe = probe_batch.compact();
        let probe_rows = compact_probe.num_rows;
        let bn = build_batch.num_rows;
        debug_assert!(bn > 0);
        if probe_rows == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        let (candidate_schema, (probe_cols, build_cols)) =
            residual_inputs(flt, &compact_probe.schema, &build_batch.schema);
        let candidate_schema = Arc::new(candidate_schema);
        let mut probe_vecs: Vec<Vector> = probe_cols
            .iter()
            .map(|&col| compact_probe.columns[col].clone())
            .collect();

        let mut unmatched = vec![true; probe_rows];
        let mut orig_rows: Vec<u32> = (0..probe_rows as u32).collect();
        let mut keep_local: Vec<u32> = Vec::new();
        let mut columns = Vec::with_capacity(probe_vecs.len() + build_cols.len());
        let mut compact_charge =
            MemoryReservation::new(self.probe_pool.clone(), "HashJoin semi/anti compact");
        let constant_across_build = build_cols.is_empty() && flt.is_deterministic_scalar();

        for b_row in 0..bn {
            let cur_rows = orig_rows.len();
            if cur_rows == 0 || stop() {
                break;
            }
            columns.clear();
            columns.extend(probe_vecs.iter().cloned());
            for &b_col in &build_cols {
                columns.push(Vector::new_constant(
                    build_batch.columns[b_col].get_scalar(b_row),
                    cur_rows,
                ));
            }
            let cand_batch = RowVector::new_with_rows(
                Arc::clone(&candidate_schema),
                std::mem::take(&mut columns),
                cur_rows,
            )
            .map_err(ExecError::from_vector)?;
            let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
            columns = cand_batch.columns;
            let mut any_matched = false;
            for local_row in sel.iter_selected() {
                let orig_row = orig_rows[local_row] as usize;
                if unmatched[orig_row] {
                    unmatched[orig_row] = false;
                    any_matched = true;
                }
            }
            if constant_across_build {
                break;
            }
            if any_matched && b_row + 1 < bn {
                keep_local.clear();
                let mut write = 0;
                for local_idx in 0..cur_rows {
                    let orig_row = orig_rows[local_idx];
                    if unmatched[orig_row as usize] {
                        keep_local.push(local_idx as u32);
                        orig_rows[write] = orig_row;
                        write += 1;
                    }
                }
                orig_rows.truncate(write);
                if orig_rows.is_empty() {
                    break;
                }
                let next_bytes = probe_vecs.iter().fold(0usize, |acc, v| {
                    acc.saturating_add(
                        orig_rows
                            .len()
                            .saturating_mul(v.data_type().nominal_byte_width()),
                    )
                });
                let peak_bytes = compact_charge.bytes().max(next_bytes);
                compact_charge.try_resize(peak_bytes)?;
                for vec in &mut probe_vecs {
                    *vec = vec.take_shared(&keep_local);
                }
                compact_charge.try_resize(next_bytes)?;
            }
        }

        if stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }

        let chunk_limit = spec.batch_size.max(1);
        let out_p = &mut scratch.out_probe_indices;
        let out_b = &mut scratch.out_build_indices;
        out_p.clear();
        out_b.clear();
        let mut emitter = ProbeEmitter::new(self, &compact_probe, spec, emit_batch);
        let emit_unmatched = self.join_type == JoinType::LeftAnti;
        let mut stopped = false;
        for (row, &is_unmatched) in unmatched.iter().enumerate() {
            if is_unmatched == emit_unmatched {
                out_p.push(row as u32);
                out_b.push(NULL_ROW_SENTINEL);
                if out_p.len() >= chunk_limit {
                    emitter.flush(out_p, out_b, false)?;
                    if stop() {
                        stopped = true;
                        break;
                    }
                }
            }
        }
        if !stopped {
            emitter.flush(out_p, out_b, out_p.len() == probe_rows)?;
        }
        emitter.finish_wall(t0);
        Ok(())
    }

    fn probe_with_residual(
        &self,
        probe_batch: &RowVector,
        index: &Lookup,
        spec: &ProbeSpec<'_>,
        scratch: &mut JoinProbeScratch,
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let compact_probe = probe_batch.compact();
        let probe_rows = compact_probe.num_rows;
        let (probe_keys, mut keys_charge) =
            self.eval_probe_keys(spec.probe_keys, &compact_probe)?;
        let flat = Self::flatten_probe_keys(&probe_keys, &mut keys_charge)?;
        let probe = index.probe(
            &flat,
            probe_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );

        self.probe_candidates(
            &compact_probe,
            &LookupRows {
                probe: &probe,
                dictionary: None,
            },
            spec,
            (
                &mut scratch.out_probe_indices,
                &mut scratch.out_build_indices,
            ),
            t0,
            emit_batch,
        )
    }

    fn probe_candidates(
        &self,
        compact_probe: &RowVector,
        probe: &impl MatchRows,
        spec: &ProbeSpec<'_>,
        (out_p, out_b): (&mut Vec<u32>, &mut Vec<u32>),
        t0: Instant,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let flt = spec.residual_filter.expect("candidate filter");
        let probe_rows = compact_probe.num_rows;
        let chunk_limit = spec.batch_size.max(1);
        let (candidate_schema, inputs) =
            residual_inputs(flt, &compact_probe.schema, &self.build_batch.schema);
        let candidate_schema = Arc::new(candidate_schema);
        let capacity = if self.range.is_some() {
            chunk_limit
        } else {
            chunk_limit.min(probe_rows.saturating_mul(2).max(16))
        };
        let mut cand_p = Vec::with_capacity(capacity);
        let mut cand_b = Vec::with_capacity(cand_p.capacity());
        let mut matched_probe = vec![false; probe_rows];
        out_p.clear();
        out_b.clear();

        let mut emitter = ProbeEmitter::new(self, compact_probe, spec, emit_batch);
        let cand_assemble = AssembleSpec {
            probe_is_identity: false,
            build_schema: &self.build_batch.schema,
            output_schema: &candidate_schema,
            left_only: false,
            can_have_null_build: false,
            output_projection: Some(&inputs),
            right_col_map: None,
        };

        let mut eval_candidates = |cp: &mut Vec<u32>,
                                   cb: &mut Vec<u32>,
                                   matched: &mut [bool],
                                   out_p: &mut Vec<u32>,
                                   out_b: &mut Vec<u32>|
         -> exn::Result<(), ExecError> {
            if cp.is_empty() {
                return Ok(());
            }
            let cand_batch =
                assemble_join_batch(compact_probe, self.build_payload(), cp, cb, &cand_assemble)?;
            let _candidate_charge = self.charge_range_batch(&cand_batch)?;
            let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
            for i in sel.iter_selected() {
                let p_row = cp[i];
                let b_row = cb[i];
                let already_matched = matched[p_row as usize];
                matched[p_row as usize] = true;
                match self.join_type {
                    JoinType::LeftMark | JoinType::LeftMarkIn | JoinType::Single => {
                        unreachable!("subquery join uses its own probe")
                    }
                    JoinType::Inner | JoinType::Left | JoinType::Cross => {
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::Right | JoinType::Full => {
                        let mb = &self.matched_build[b_row as usize];
                        if !mb.load(Ordering::Relaxed) {
                            mb.store(true, Ordering::Relaxed);
                        }
                        out_p.push(p_row);
                        out_b.push(b_row);
                    }
                    JoinType::LeftSemi => {
                        if !already_matched {
                            out_p.push(p_row);
                            out_b.push(NULL_ROW_SENTINEL);
                        }
                    }
                    JoinType::RightSemi => {
                        self.mark_right_semi_row(b_row as usize);
                    }
                    JoinType::LeftAnti => {}
                }
                if out_p.len() >= chunk_limit {
                    emitter.flush(out_p, out_b, false)?;
                }
            }
            cp.clear();
            cb.clear();
            Ok(())
        };

        // A build row marked by an earlier probe row needs no further residual evaluation.
        let marks_build = self.join_type == JoinType::RightSemi;
        let mut visit_err: Option<exn::Exn<ExecError>> = None;
        for p_row in 0..probe_rows {
            if compact_probe
                .selection
                .as_ref()
                .is_some_and(|s| !s.is_selected(p_row))
            {
                matched_probe[p_row] = true;
                continue;
            }
            probe.visit(p_row, |br| {
                if marks_build && self.matched_build[br as usize].load(Ordering::Relaxed) {
                    return true;
                }
                cand_p.push(p_row as u32);
                cand_b.push(br);
                if cand_p.len() >= chunk_limit
                    && let Err(e) =
                        eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b)
                {
                    visit_err = Some(e);
                    return false;
                }
                true
            });
            if let Some(err) = visit_err {
                emitter.finish_wall(t0);
                return Err(err);
            }
        }
        eval_candidates(&mut cand_p, &mut cand_b, &mut matched_probe, out_p, out_b)?;

        if matches!(
            self.join_type,
            JoinType::Full | JoinType::Left | JoinType::LeftAnti
        ) {
            for (p_row, &was_matched) in matched_probe.iter().enumerate() {
                if !was_matched {
                    out_p.push(p_row as u32);
                    out_b.push(NULL_ROW_SENTINEL);
                    if out_p.len() >= chunk_limit {
                        emitter.flush(out_p, out_b, false)?;
                    }
                }
            }
        }

        emitter.flush(out_p, out_b, false)?;
        emitter.finish_wall(t0);
        Ok(())
    }

    /// Probes a contiguous linear sub-range `pair_range` of the Cartesian product
    /// `0..(compact_probe.num_rows * self.build_batch.num_rows)`.
    /// Probes a flat `[start, end)` pair range of a keyless cross join, stopping
    /// early if `stop()` becomes true.
    ///
    /// Callers must pass a compacted `compact_probe` (`selection.is_none()`) and
    /// account for `rows_in` / `batches_in` once per input batch before fanning out.
    pub fn probe_cross_range(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        pair_range: std::ops::Range<usize>,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        debug_assert!(compact_probe.selection.is_none());
        let start_ns = GlobalContext::current().monotonic_ns();
        self.probe_cross_pairs(compact_probe, spec, pair_range, stop, emit_batch, || {
            GlobalContext::current()
                .monotonic_ns()
                .saturating_sub(start_ns)
        })
    }

    fn probe_cross(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        t0: Instant,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
    ) -> exn::Result<(), ExecError> {
        let probe_rows = compact_probe.num_rows;
        let bn = self.build_batch.num_rows;
        if probe_rows == 0 || bn == 0 || stop() {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(());
        }
        // Both counts are below `u32::MAX`, so their product fits in a 64-bit `usize`.
        self.probe_cross_pairs(
            compact_probe,
            spec,
            0..probe_rows * bn,
            stop,
            emit_batch,
            || t0.elapsed().as_nanos() as u64,
        )
    }

    fn probe_cross_pairs(
        &self,
        compact_probe: &RowVector,
        spec: &ProbeSpec<'_>,
        pair_range: std::ops::Range<usize>,
        stop: impl Fn() -> bool,
        emit_batch: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
        elapsed_ns: impl Fn() -> u64,
    ) -> exn::Result<(), ExecError> {
        let chunk_limit = spec.batch_size.max(1);
        let probe_rows = compact_probe.num_rows;
        let bn = self.build_batch.num_rows;
        let max_pairs = probe_rows.saturating_mul(bn);
        let start = pair_range.start.min(max_pairs);
        let end = pair_range.end.min(max_pairs);
        if probe_rows == 0 || bn == 0 || start >= end || stop() {
            self.metrics.add_wall_ns(elapsed_ns());
            return Ok(());
        }
        let range_len = end - start;
        let cap = range_len.min(chunk_limit);
        let mut emitter = ProbeEmitter::new(self, compact_probe, spec, emit_batch);
        let mut out_p = Vec::with_capacity(cap);
        let mut out_b = Vec::with_capacity(cap);

        if let Some(flt) = spec.residual_filter {
            // Materialize only columns referenced by the residual predicate before
            // gathering full output columns for surviving pairs.
            let (candidate_schema, inputs) =
                residual_inputs(flt, &compact_probe.schema, &self.build_batch.schema);
            let candidate_schema = Arc::new(candidate_schema);
            let cand_assemble = AssembleSpec {
                probe_is_identity: false,
                build_schema: &self.build_batch.schema,
                output_schema: &candidate_schema,
                left_only: false,
                can_have_null_build: false,
                output_projection: Some(&inputs),
                right_col_map: None,
            };
            let mut cand_p = Vec::with_capacity(cap);
            let mut cand_b = Vec::with_capacity(cap);
            let mut eval_candidates = |cp: &mut Vec<u32>,
                                       cb: &mut Vec<u32>,
                                       out_p: &mut Vec<u32>,
                                       out_b: &mut Vec<u32>|
             -> exn::Result<bool, ExecError> {
                if cp.is_empty() {
                    return Ok(stop());
                }
                let cand_batch = assemble_join_batch(
                    compact_probe,
                    self.build_payload(),
                    cp,
                    cb,
                    &cand_assemble,
                )?;
                let (sel, _filter_charge) = self.eval_residual(flt, &cand_batch)?;
                for i in sel.iter_selected() {
                    out_p.push(cp[i]);
                    out_b.push(cb[i]);
                    if out_p.len() >= chunk_limit {
                        emitter.flush(out_p, out_b, false)?;
                        if stop() {
                            cp.clear();
                            cb.clear();
                            return Ok(true);
                        }
                    }
                }
                cp.clear();
                cb.clear();
                Ok(stop())
            };
            let mut pr = start / bn;
            let mut br = start % bn;
            let mut remaining = range_len;
            let mut stopped = false;
            'residual: while remaining > 0 {
                let row_rem = remaining.min(bn - br);
                let pr_u32 = pr as u32;
                let mut b = br;
                let b_end = br + row_rem;
                while b < b_end {
                    let step = (b_end - b).min(chunk_limit - cand_p.len());
                    cand_p.resize(cand_p.len() + step, pr_u32);
                    cand_b.extend(b as u32..(b + step) as u32);
                    b += step;
                    if cand_p.len() >= chunk_limit
                        && eval_candidates(&mut cand_p, &mut cand_b, &mut out_p, &mut out_b)?
                    {
                        stopped = true;
                        break 'residual;
                    }
                }
                remaining -= row_rem;
                pr += 1;
                br = 0;
            }
            if !stopped && !eval_candidates(&mut cand_p, &mut cand_b, &mut out_p, &mut out_b)? {
                emitter.flush(&mut out_p, &mut out_b, false)?;
            }
        } else {
            let mut pr = start / bn;
            let mut br = start % bn;
            let mut remaining = range_len;
            let mut stopped = false;
            'cross: while remaining > 0 {
                let row_rem = remaining.min(bn - br);
                let pr_u32 = pr as u32;
                let mut b = br;
                let b_end = br + row_rem;
                while b < b_end {
                    let step = (b_end - b).min(chunk_limit - out_p.len());
                    out_p.resize(out_p.len() + step, pr_u32);
                    out_b.extend(b as u32..(b + step) as u32);
                    b += step;
                    if out_p.len() >= chunk_limit {
                        emitter.flush(&mut out_p, &mut out_b, false)?;
                        if stop() {
                            stopped = true;
                            break 'cross;
                        }
                    }
                }
                remaining -= row_rem;
                pr += 1;
                br = 0;
            }
            if !stopped {
                emitter.flush(&mut out_p, &mut out_b, false)?;
            }
        }
        emitter.finish_wall_ns(elapsed_ns());
        Ok(())
    }

    /// Marks `keep[row] = true` for every active row (still `false` in `keep`) whose
    /// `flat_keys` match at least one row in this join table's index.
    pub fn mark_matching_rows(
        &self,
        flat_keys: &[FlatVector],
        num_rows: usize,
        sel: Option<&SelectivityVector>,
        keep: &mut [bool],
        scratch: &mut JoinProbeScratch,
    ) {
        let Some(index) = &self.index else {
            return;
        };
        let probe = index.probe(
            flat_keys,
            num_rows,
            (&mut scratch.probe_hashes, &mut scratch.packed_wide),
        );
        if let (Some((entries, directory, overflow)), Some((values, valid))) =
            (index.salted_u64_info(), probe.hashed_u64_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            let salted = SaltedU64Rows {
                entries,
                directory,
                overflow,
                probe: values,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&salted, num_rows, sel, keep);
            return;
        }
        if let (Some((entries, directory, overflow)), Some((values, valid))) =
            (index.salted_u128_info(), probe.hashed_u128_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            let wide = PackedU128Rows {
                entries,
                directory,
                overflow,
                probe: values,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&wide, num_rows, sel, keep);
            return;
        }
        if let (
            Some((entries, directory, overflow, build_keys, null_eq)),
            Some((probe_hashes, probe_flat_keys, valid)),
        ) = (index.salted_generic_info(), probe.hashed_generic_slices())
            && directory.len() >= SALTED_BLOCK_MIN_BUCKETS
            && self.fast_paths.select(FastPath::JoinBlockProbe)
        {
            if null_eq.is_empty()
                && let (
                    [
                        FlatVector::Utf8 {
                            views: probe_views,
                            buffers: probe_bufs,
                            ..
                        },
                    ],
                    [
                        FlatVector::Utf8 {
                            views: build_views,
                            buffers: build_bufs,
                            ..
                        },
                    ],
                ) = (probe_flat_keys, build_keys)
            {
                let utf8 = Utf8SaltedRows {
                    entries,
                    directory,
                    overflow,
                    probe_hashes,
                    probe_views: probe_views.as_slice(),
                    probe_bufs: probe_bufs.as_slice(),
                    build_views: build_views.as_slice(),
                    build_bufs: build_bufs.as_slice(),
                    valid,
                };
                mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&utf8, num_rows, sel, keep);
                return;
            }
            let generic = GenericSaltedRows {
                entries,
                directory,
                overflow,
                probe_hashes,
                probe_keys: probe_flat_keys,
                build_keys,
                null_equals_null: null_eq,
                valid,
            };
            mark_salted_batched::<_, PACKED_BLOCK_SIZE>(&generic, num_rows, sel, keep);
            return;
        }
        if let Some(sel) = sel {
            for row in sel.iter_selected() {
                if !keep[row] && probe.contains(row) {
                    keep[row] = true;
                }
            }
        } else {
            for (row, kept) in keep.iter_mut().enumerate().take(num_rows) {
                if !*kept && probe.contains(row) {
                    *kept = true;
                }
            }
        }
    }
}

/// Split-phase Stages 1+2 shared by block join emission and existence marking across all
/// hashed key layouts (`DomainU64`, `DomainU128`, `Utf8`, and multi-column `Generic`):
/// compute probe keys/hashes/tags into stack arrays, then load 64-bit directory words and
/// reject empty buckets + >95% false collisions via the 16-bit salted Bloom tag before
/// touching any contiguous entry slice.
#[inline(always)]
fn load_salted_block<S: SaltedBlockSource, const BLOCK: usize>(
    rows: &[usize],
    src: &S,
    bloom: Option<&super::filter::CompositeBloomFilter>,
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

fn mark_salted_batched<S: SaltedBlockSource, const BLOCK: usize>(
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
