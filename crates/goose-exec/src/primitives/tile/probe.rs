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

//! Per-morsel key binding and one-to-one probes. Integer keys read the
//! physical frame. Multi-column and generic keys reuse the index's checked
//! packer, validity and salted directory once for this input.

use std::sync::atomic::Ordering;

use goose_ir::JoinType;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::TileProgram;
use super::join::ProbeKey;
use super::join::ProbePlan;
use crate::FastPath;
use crate::engine::steps::StreamStep;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_join::EMPTY_BUCKET;
use crate::operators::hash_join::NULL_ROW_SENTINEL;
use crate::operators::hash_join::lookup::BoundProbe;
use crate::operators::hash_join::lookup::KeyScratch;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::lookup::Storage;
use crate::operators::hash_join::lookup::find_salted_u64_first;
use crate::operators::not_in::State;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TileFrame;
use crate::primitives::lane_ir::TileSlice;
use crate::spill_arbiter::CheckCancelled;

#[derive(Default)]
pub(super) struct ProbeInput {
    keys: Vec<FlatVector>,
    buffers: KeyScratch,
    charge: Option<MemoryReservation>,
    dictionary: Option<DictionaryVector>,
}

/// Retry the reservation alone. Key expressions may already have been evaluated.
fn reserve_scratch(
    charge: &mut MemoryReservation,
    reclaim: Option<CheckCancelled<'_>>,
    bytes: usize,
) -> exn::Result<(), ExecError> {
    match charge.try_grow(bytes) {
        Err(error) if error.code == goose_ir::ErrorCode::MemoryLimitExceeded => {
            let (Some(check), Some(pool)) = (reclaim, charge.pool()) else {
                return Err(error);
            };
            pool.clone()
                .spill_arbiter
                .readmit(|| charge.try_grow(bytes), check)
        }
        result => result,
    }
}

impl ProbeInput {
    pub fn bind(
        program: &TileProgram,
        batch: &RowVector,
        reclaim: Option<CheckCancelled<'_>>,
    ) -> exn::Result<Vec<Self>, ExecError> {
        let mut out = Vec::new();
        for (i, plan) in program.probes.iter().enumerate() {
            if let StreamStep::HashJoinProbe {
                table,
                residual_filter,
                probe_keys,
                batch_size,
                ..
            } = &program.steps()[plan.step]
                && let Some(index) = table.index.as_ref()
            {
                if matches!(plan.key, ProbeKey::Packed(_)) {
                    out.resize_with(i + 1, Self::default);
                    continue;
                }
                if matches!(plan.key, ProbeKey::Evaluated) {
                    let (values, mut charge) = table.eval_probe_keys(probe_keys, batch)?;
                    let keys = crate::operators::hash_join::HashJoinTable::flatten_probe_keys(
                        &values,
                        &mut charge,
                    )?;
                    reserve_scratch(
                        &mut charge,
                        reclaim,
                        batch
                            .num_rows
                            .saturating_mul(size_of::<u128>())
                            .saturating_add(batch.num_rows.div_ceil(64) * 16),
                    )?;
                    out.resize_with(i + 1, Self::default);
                    out[i].keys = keys;
                    out[i].charge = Some(charge);
                    continue;
                }
                if let Some(col) = plan.dictionary_column
                    && let Vector::Dictionary(d) = batch.column(col)
                    && d.values.len() < batch.active_rows()
                    && (!index.is_null_safe_key(0) || d.nulls.is_none())
                    && !index.is_empty_storage()
                    && table.fast_paths.select(FastPath::JoinDictionaryProbe)
                {
                    let mut charge =
                        MemoryReservation::new(table.probe_pool.clone(), "Dictionary probe keys");
                    reserve_scratch(
                        &mut charge,
                        reclaim,
                        d.values
                            .len()
                            .saturating_mul(16)
                            .saturating_add(d.values.len().div_ceil(64) * 16),
                    )?;
                    out.resize_with(i + 1, Self::default);
                    out[i].charge = Some(charge);
                    out[i].keys.push((*d.values).clone());
                    out[i].dictionary = Some(d.clone());
                    continue;
                }
                if matches!(plan.key, ProbeKey::Word(_))
                    && index.is_unique_direct()
                    && residual_filter.is_none()
                    && batch.active_rows() <= (*batch_size).max(1)
                    && matches!(
                        table.join_type,
                        JoinType::Inner | JoinType::Left | JoinType::LeftSemi | JoinType::LeftAnti
                    )
                {
                    table.fast_paths.record(FastPath::JoinDirectProbe);
                }
            }
            let ProbeKey::Columns(columns) = &plan.key else {
                continue;
            };
            let pool = match &program.steps()[plan.step] {
                StreamStep::HashJoinProbe { table, .. } => table.probe_pool.clone(),
                StreamStep::NotIn(op) => match &op.state {
                    State::Keys(index) => index.1.pool().cloned(),
                    _ => unreachable!(),
                },
                _ => unreachable!(),
            };
            let mut charge = MemoryReservation::new(pool, "Tile probe keys");
            let n = batch.num_rows;
            let mut bytes = n
                .saturating_mul(size_of::<u128>())
                .saturating_add(n.div_ceil(64) * 16);
            for &col in columns {
                let v = batch.column(col);
                if !matches!(v, Vector::Flat(_)) {
                    bytes = bytes.saturating_add(v.decoded_bytes());
                }
            }
            reserve_scratch(&mut charge, reclaim, bytes)?;
            out.resize_with(i + 1, Self::default);
            out[i].charge = Some(charge);
            out[i].keys = columns
                .iter()
                .map(|&col| {
                    batch
                        .column(col)
                        .try_to_flat_shared()
                        .map_err(ExecError::from_vector)
                })
                .collect::<exn::Result<_, _>>()?;
        }
        Ok(out)
    }

    pub fn prepare<'a>(
        inputs: &'a mut [Self],
        program: &'a TileProgram,
        n: usize,
    ) -> Vec<Option<BoundProbe<'a>>> {
        inputs
            .iter_mut()
            .zip(&program.probes)
            .map(|(input, plan)| {
                let index = plan.index(program.steps())?;
                let bloom = match &program.steps()[plan.step] {
                    StreamStep::HashJoinProbe { table, .. } => table.composite_bloom.as_ref(),
                    _ => None,
                };
                if matches!(plan.key, ProbeKey::Packed(_)) {
                    return Some(BoundProbe::registers(index, bloom));
                }
                (!input.keys.is_empty()).then(|| {
                    let dictionary = input.dictionary.as_ref();
                    let rows = dictionary.map_or(n, |d| d.values.len());
                    let probe = index.probe(&input.keys, rows, input.buffers.buffers());
                    BoundProbe::new(probe, dictionary, bloom)
                })
            })
            .collect()
    }
}

#[inline]
fn word_match(index: &Lookup, key: Option<u64>) -> u32 {
    let Some(k) = key else {
        return if index.int_bitset_null_matches() {
            0
        } else {
            NULL_ROW_SENTINEL
        };
    };
    match &index.storage {
        Storage::Direct { min, buckets, .. } => {
            let offset = k.wrapping_sub(*min as u64);
            if offset < buckets.len() as u64 {
                buckets[offset as usize]
            } else {
                EMPTY_BUCKET
            }
        }
        Storage::DomainU64 { table, .. } => {
            find_salted_u64_first(k, &table.entries, &table.directory, &table.overflow_lens)
                .unwrap_or(EMPTY_BUCKET)
        }
        Storage::IntBitset {
            min, max, words, ..
        } => {
            let off = k.wrapping_sub(*min as u64);
            if off <= min.abs_diff(*max) && (words[off as usize >> 6] & (1 << (off & 63))) != 0 {
                0
            } else {
                EMPTY_BUCKET
            }
        }
        _ => unreachable!("unbound integer key domain"),
    }
}

/// A dense tile issues independent directory reads. Sparse tiles only
/// touch valid lanes. The output handle is live through residual evaluation.
#[inline]
pub(super) fn direct(
    frame: &mut TileFrame,
    key: Reg,
    slot: Reg,
    active: u64,
    min: u64,
    buckets: &[u32],
) -> u64 {
    let k = usize::from(key.0);
    let s = usize::from(slot.0);
    let mut valid = active & frame.valid[k];
    let mut hits = 0;
    let (src, dst) = if k < s {
        let (a, b) = frame.lo.split_at_mut(s);
        (&a[k], &mut b[0])
    } else {
        let (a, b) = frame.lo.split_at_mut(k);
        (&b[0], &mut a[s])
    };
    let probe = |value: u64| {
        let offset = value.wrapping_sub(min);
        if offset < buckets.len() as u64 {
            buckets[offset as usize]
        } else {
            EMPTY_BUCKET
        }
    };
    if valid == u64::MAX {
        for (i, (&value, out)) in src.iter().zip(dst.iter_mut()).enumerate() {
            let row = probe(value);
            *out = u64::from(row);
            hits |= u64::from(row != EMPTY_BUCKET) << i;
        }
    } else {
        while valid != 0 {
            let i = valid.trailing_zeros() as usize;
            valid &= valid - 1;
            let row = probe(src[i]);
            dst[i] = u64::from(row);
            hits |= u64::from(row != EMPTY_BUCKET) << i;
        }
    }
    frame.valid[s] = hits;
    hits
}

impl ProbePlan {
    #[inline]
    pub fn candidates(
        &self,
        steps: &[StreamStep],
        binding: Option<&BoundProbe<'_>>,
        frame: &mut TileFrame,
        tile: TileSlice<'_>,
    ) -> u64 {
        let op = &steps[self.step];
        let index = self.index(steps);
        if binding.is_none()
            && let (ProbeKey::Word(reg), Some(dst), Some(index)) = (&self.key, self.slot, index)
            && let Storage::Direct { min, buckets, .. } = &index.storage
        {
            return direct(frame, *reg, dst, tile.active_mask, *min as u64, buckets);
        }
        if let (ProbeKey::Packed(regs), Some(dst), Some(binding)) = (&self.key, self.slot, binding)
            && let [a, b] = regs.as_ref()
            && let Some(lookup) = binding.pair_lookup()
        {
            let l = usize::from(a.0);
            let r = usize::from(b.0);
            let d = usize::from(dst.0);
            let mut active = tile.active_mask & frame.valid[l] & frame.valid[r];
            let mut hits = 0;
            while active != 0 {
                let i = active.trailing_zeros() as usize;
                active &= active - 1;
                let row = lookup(frame.lo[l][i], frame.lo[r][i]);
                frame.lo[d][i] = u64::from(row);
                hits |= u64::from(row != EMPTY_BUCKET) << i;
            }
            frame.valid[d] = hits;
            return hits;
        }
        let anti_null = matches!(op, StreamStep::NotIn(_));
        let mut matches = 0;
        let mut mask = tile.active_mask;
        while mask != 0 {
            let lane = mask.trailing_zeros() as usize;
            let bit = 1u64 << lane;
            mask &= mask - 1;
            let read = |r: Reg| {
                let i = usize::from(r.0);
                (frame.valid[i] & bit != 0).then(|| frame.lo[i][lane])
            };
            let build = match self.key {
                ProbeKey::Empty => NULL_ROW_SENTINEL,
                ProbeKey::Singleton => 0,
                ProbeKey::Cross(_) => unreachable!("cross-product connector"),
                ProbeKey::Word(reg) | ProbeKey::ProbeBitset64(reg) => {
                    let key = read(reg);
                    if anti_null && key.is_none() {
                        continue;
                    }
                    if let Some(binding) = binding {
                        binding.first(tile.row_id(lane) as usize)
                    } else {
                        word_match(index.unwrap(), key)
                    }
                }
                ProbeKey::Packed(ref regs) => binding
                    .expect("register probe")
                    .packed(regs.iter().copied().map(read))
                    .next()
                    .unwrap_or(EMPTY_BUCKET),
                ProbeKey::Columns(_) | ProbeKey::Evaluated => {
                    let probe = binding.expect("bound probe");
                    let row = tile.row_id(lane) as usize;
                    if anti_null && probe.null_key(row) {
                        continue;
                    }
                    probe.first(row)
                }
                ProbeKey::Candidate(k, v) => {
                    let StreamStep::CandidateJoin(join) = op else {
                        unreachable!()
                    };
                    if join.accepts(read(k).map(|x| x as i64), read(v).map(|x| x as i64)) {
                        matches |= bit;
                    }
                    continue;
                }
                ProbeKey::NonNull(reg) => return tile.active_mask & frame.valid[reg.0 as usize],
                ProbeKey::Pass => return tile.active_mask,
                ProbeKey::Reject => return 0,
            };
            if let Some(dst) = self.slot {
                frame.lo[usize::from(dst.0)][lane] = u64::from(build);
            }
            if (build != NULL_ROW_SENTINEL) != anti_null {
                matches |= bit;
            }
        }
        if let Some(dst) = self.slot {
            frame.valid[usize::from(dst.0)] = matches;
        }
        matches
    }

    /// The residual belongs to this join. Publish visits before the next
    /// predicate can suppress a matched row. A rejected left candidate must
    /// regain its probe row with an invalid build handle.
    pub fn confirm(
        &self,
        steps: &[StreamStep],
        frame: &mut TileFrame,
        active: u64,
        matched: u64,
    ) -> u64 {
        let StreamStep::HashJoinProbe { table, .. } = &steps[self.step] else {
            return matched;
        };
        let Some(handle) = self.slot else {
            return matched;
        };
        let d = usize::from(handle.0);
        frame.valid[d] = matched;
        let slots = &mut frame.lo[d];
        let mut keep = matched;
        if matches!(
            table.join_type,
            JoinType::Right | JoinType::Full | JoinType::RightSemi
        ) {
            let mut mask = matched;
            while mask != 0 {
                let lane = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let row = slots[lane] as usize;
                if table.join_type == JoinType::RightSemi {
                    if !table.claim_first_build_visit(row) {
                        keep &= !(1 << lane);
                    }
                } else {
                    table.matched_build[row].store(true, Ordering::Release);
                }
            }
        }
        match table.join_type {
            JoinType::Left | JoinType::Full => {
                let mut missing = active & !matched;
                while missing != 0 {
                    slots[missing.trailing_zeros() as usize] = u64::from(NULL_ROW_SENTINEL);
                    missing &= missing - 1;
                }
                active
            }
            JoinType::LeftAnti => active & !matched,
            _ => keep,
        }
    }
}
