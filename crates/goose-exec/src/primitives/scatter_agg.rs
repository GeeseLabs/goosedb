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

//! Tile reductions into the same fixed-width columns used by ordinary aggregation.
//! All kernels operate directly on registers and preallocated group state.

use goose_ir::DataType;

use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::numeric::NumericAcc;
use crate::operators::hash_agg::numeric::wide_decimal::SMALL_DECIMAL_GROUPS as SMALL_GROUP_LIMIT;
use crate::operators::hash_agg::numeric::wide_decimal::add_extreme;
use crate::operators::hash_agg::numeric::wide_decimal::add_sum;
use crate::operators::hash_agg::slot::typed::TypedAccCol;
use crate::operators::hash_agg::slot::typed::encode_u64_extremum;
use crate::operators::hash_agg::slot::typed::update_float_extremum;
use crate::operators::hash_agg::slot::typed::update_integer_extremum;
use crate::operators::hash_agg::slot::update::sum_wide_slice;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::lane_ir::tile_mask_for_len;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::open_addr::ProbeInput;
pub use crate::primitives::scatter_agg_acc::PrimitiveAccSpec;
pub use crate::primitives::scatter_agg_acc::fixed_accumulators;
pub use crate::primitives::scatter_agg_acc::required_arg_lane_type;
use crate::primitives::span::Wide128;
use crate::primitives::span::Wide192;

/// Independent sums break the dependency chain when consecutive lanes target one group.
const PARTIALS: usize = 4;

#[derive(Clone, Copy)]
enum Groups<'a> {
    Global(u64),
    Scatter {
        lanes: &'a [u8],
        gids: &'a [u32],
        mask: u64,
        ordered: bool,
    },
    Runs {
        lanes: &'a [u8],
        runs: &'a [SegmentedRun64],
        gids: &'a [u32],
    },
}

impl Groups<'_> {
    #[inline]
    fn dense_group(self, valid: u64) -> Option<usize> {
        match self {
            Self::Global(mask) if mask & valid == u64::MAX => Some(0),
            Self::Runs {
                lanes,
                runs: [run],
                gids: [g],
            } if valid == u64::MAX
                && run.start == 0
                && run.end as usize == TILE_LANES
                && ordered_tile(lanes) =>
            {
                Some(*g as usize)
            }
            _ => None,
        }
    }

    #[inline(always)]
    fn count(self, counts: &mut [u64], valid: u64, tile: &mut TileReductions) {
        match self {
            Self::Global(mask) => counts[0] += u64::from((mask & valid).count_ones()),
            Self::Scatter {
                lanes, gids, mask, ..
            } => {
                if mask & valid != mask {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        counts[g as usize] += (valid >> lane) & 1;
                    }
                } else if counts.len() <= SMALL_GROUP_LIMIT {
                    // Each bucket holds at most one tile of rows. Any
                    // fully valid argument sees the same group counts.
                    let totals = tile.counts.get_or_insert_with(|| {
                        let mut partials = [[0u8; SMALL_GROUP_LIMIT]; PARTIALS];
                        for (pos, &g) in gids.iter().enumerate() {
                            partials[pos % PARTIALS][g as usize] += 1;
                        }
                        std::array::from_fn(|g| partials.iter().map(|p| p[g]).sum())
                    });
                    for (count, &n) in counts.iter_mut().zip(totals.iter()) {
                        *count += u64::from(n);
                    }
                } else {
                    for &g in gids {
                        counts[g as usize] += 1;
                    }
                }
            }
            Self::Runs { lanes, runs, gids } => {
                let ordered = valid != u64::MAX && ordered_tile(lanes);
                for (run, &g) in runs.iter().zip(gids) {
                    let len = run.end - run.start;
                    counts[g as usize] += if valid == u64::MAX {
                        u64::from(len)
                    } else if ordered {
                        let active = (valid >> run.start) & tile_mask_for_len(len as usize);
                        u64::from(active.count_ones())
                    } else {
                        lanes[run.start as usize..run.end as usize]
                            .iter()
                            .map(|&lane| (valid >> lane) & 1)
                            .sum::<u64>()
                    };
                }
            }
        }
    }

    /// The input signedness is fixed for the whole column.
    #[inline(always)]
    fn sum_words(
        self,
        valid: u64,
        sums: &mut [i128],
        present: &mut [u8],
        words: &[u64; TILE_LANES],
        widen: impl Fn(u64) -> i128,
    ) {
        if let Some(group) = self.dense_group(valid) {
            sums[group] = sums[group].saturating_add(sum_wide_slice(words, widen));
            present[group] = 1;
        } else if let Self::Runs { lanes, runs, gids } = self {
            // Even 64 unsigned words fit in i128. Merge once per run,
            // independent of how many input lanes were NULL.
            for (run, &g) in runs.iter().zip(gids) {
                let mut total = 0i128;
                let mut live = false;
                for &lane in &lanes[run.start as usize..run.end as usize] {
                    if (valid >> lane) & 1 != 0 {
                        total += widen(words[lane as usize]);
                        live = true;
                    }
                }
                if live {
                    sums[g as usize] = sums[g as usize].saturating_add(total);
                    present[g as usize] = 1;
                }
            }
        } else {
            self.update(valid, sums, present, |sums, present, g, lane| {
                sums[g] = sums[g].saturating_add(widen(words[lane]));
                present[g] = 1;
            });
        }
    }

    /// Dispatch once per column. Global and clustered inputs keep the current
    /// value and its validity, flags or count in registers for the entire run.
    #[inline(always)]
    fn update<T: Copy, U: Copy>(
        self,
        valid: u64,
        values: &mut [T],
        aux: &mut [U],
        mut step: impl FnMut(&mut [T], &mut [U], usize, usize),
    ) {
        match self {
            Self::Global(mask) => {
                let mut active = valid & mask;
                let mut value = [values[0]];
                let mut state = [aux[0]];
                if active == u64::MAX {
                    for lane in 0..TILE_LANES {
                        step(&mut value, &mut state, 0, lane);
                    }
                } else {
                    while active != 0 {
                        let lane = active.trailing_zeros() as usize;
                        step(&mut value, &mut state, 0, lane);
                        active &= active - 1;
                    }
                }
                values[0] = value[0];
                aux[0] = state[0];
            }
            Self::Scatter {
                lanes, gids, mask, ..
            } => {
                if mask & valid == mask {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        step(values, aux, g as usize, lane as usize);
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if (valid >> lane) & 1 != 0 {
                            step(values, aux, g as usize, lane as usize);
                        }
                    }
                }
            }
            Self::Runs { lanes, runs, gids } => {
                for (run, &g) in runs.iter().zip(gids) {
                    let group = g as usize;
                    let mut value = [values[group]];
                    let mut state = [aux[group]];
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if (valid >> lane) & 1 != 0 {
                            step(&mut value, &mut state, 0, lane as usize);
                        }
                    }
                    values[group] = value[0];
                    aux[group] = state[0];
                }
            }
        }
    }
}

/// An exact subtotal of a register. A single destination needs no group scratch.
enum DecimalDelta<const N: usize> {
    Narrow([i64; N]),
    Wide([Wide192; N]),
}

impl<const N: usize> DecimalDelta<N> {
    /// A narrow SUM must observe overflow of any prefix. The narrow tile
    /// bound covers every prefix in each group, including later cancellation.
    #[inline]
    fn try_commit(&self, state: &mut NumericAcc, first: usize, seen: &[u8]) -> bool {
        match (self, state) {
            (Self::Narrow(delta), NumericAcc::DecimalSum { sums, flags }) => {
                let end = first + seen.len();
                let sums = &mut sums[first..end];
                const LIMIT: u128 = (i128::MAX - i64::MAX as i128) as u128;
                if sums.iter().any(|sum| sum.unsigned_abs() > LIMIT) {
                    return false;
                }
                for (g, &n) in seen.iter().enumerate() {
                    if n != 0 {
                        add_sum(&mut sums[g], &mut flags[first + g], i128::from(delta[g]));
                    }
                }
            }
            (delta, NumericAcc::DecimalLimbs { totals, counts, .. }) => {
                for (g, &n) in seen.iter().enumerate() {
                    if n != 0 {
                        match delta {
                            Self::Narrow(sums) => totals[first + g].add_i64(sums[g]),
                            Self::Wide(sums) => totals[first + g].merge(sums[g]),
                        }
                        counts[first + g] += u64::from(n);
                    }
                }
            }
            _ => return false,
        }
        true
    }
}

/// Maximum cached register reductions per tile for non-adjacent shared arguments
/// (e.g. `SUM(x)` followed later by `AVG(x)`).
const DELTA_CACHE_SLOTS: usize = 4;

#[derive(Default)]
struct DeltaCache<const N: usize> {
    entries: [Option<(usize, DecimalDelta<N>)>; DELTA_CACHE_SLOTS],
    len: usize,
}

impl<const N: usize> DeltaCache<N> {
    #[inline]
    fn get(&self, reg: usize) -> Option<&DecimalDelta<N>> {
        for slot in &self.entries[..self.len] {
            if let Some((prior, delta)) = slot
                && *prior == reg
            {
                return Some(delta);
            }
        }
        None
    }

    #[inline]
    fn insert(&mut self, reg: usize, delta: DecimalDelta<N>) {
        if self.len < DELTA_CACHE_SLOTS {
            self.entries[self.len] = Some((reg, delta));
            self.len += 1;
        }
    }
}

/// Scatter counts depend only on the active groups. Decimal subtotals
/// additionally depend on which fully valid register supplied the values.
#[derive(Default)]
struct TileReductions {
    single: DeltaCache<1>,
    scatter: DeltaCache<SMALL_GROUP_LIMIT>,
    counts: Option<[u8; SMALL_GROUP_LIMIT]>,
}

#[inline]
fn ordered_tile(lanes: &[u8]) -> bool {
    lanes == std::array::from_fn::<_, TILE_LANES, _>(|i| i as u8)
}

impl TileReductions {
    /// Count while scattering. A full ordered tile can read the register
    /// sequentially, but callers may also pass a permutation of all 64 lanes.
    #[inline(always)]
    fn scatter_add(
        lanes: &[u8],
        gids: &[u32],
        ordered: bool,
        counts: &mut Option<[u8; SMALL_GROUP_LIMIT]>,
        mut add: impl FnMut(usize, usize, usize),
    ) {
        if counts.is_none() {
            let mut c = [0u8; SMALL_GROUP_LIMIT];
            if ordered {
                for (pos, &g) in (0..TILE_LANES).zip(gids) {
                    let g = g as usize;
                    c[g] += 1;
                    add(g, pos, pos);
                }
            } else {
                for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                    let g = g as usize;
                    c[g] += 1;
                    add(g, lane as usize, pos);
                }
            }
            *counts = Some(c);
        } else if ordered {
            for (pos, &g) in (0..TILE_LANES).zip(gids) {
                add(g as usize, pos, pos);
            }
        } else {
            for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                add(g as usize, lane as usize, pos);
            }
        }
    }

    #[inline(always)]
    fn try_reduce(
        &mut self,
        state: &mut NumericAcc,
        groups: Groups<'_>,
        regs: &TileRegisterFile,
        reg: usize,
        cache_for_reuse: bool,
    ) -> bool {
        let valid = regs.valid[reg];
        let lo = &regs.lo[reg];
        let hi = &regs.hi[reg];
        let bound = regs.dec64_bound[reg];
        let is_dec64 = (bound as i64) >= 0;
        // Bound the sum of absolute coefficients in any group by i64::MAX.
        // LIMIT is a low-bit mask. Fold all excess bits for a vectorizable test.
        const LIMIT: u64 = i64::MAX as u64 / TILE_LANES as u64;
        const { assert!(TILE_LANES.is_power_of_two()) }
        let excess = |lane: usize| {
            let word = lo[lane] as i64;
            let hi_diff = if is_dec64 {
                0
            } else {
                (hi[lane] ^ (word >> 63)) as u64
            };
            hi_diff | (word.unsigned_abs() & !LIMIT)
        };
        // O(1) proof from the tile's `dec64_bound`; only fall back to lane scanning when the
        // coarse bound exceeds `LIMIT` (`2^57 - 1`).
        let dense_small = || {
            bound <= LIMIT
                || (excess(0) == 0
                    && (0..TILE_LANES).fold(0u64, |bits, lane| bits | excess(lane)) == 0)
        };
        if let Some(g) = groups.dense_group(valid) {
            if let Some(delta) = self.single.get(reg) {
                return delta.try_commit(state, g, &[TILE_LANES as u8]);
            }
            let delta = if dense_small() {
                DecimalDelta::Narrow([lo.iter().map(|&v| v as i64).sum()])
            } else {
                // Each limb sum fits in i128. Reduce them independently and
                // propagate the carry from the unsigned low words only once.
                let upper = if is_dec64 {
                    Wide128::from_i128(sum_wide_slice(lo, |v| i128::from((v as i64) >> 63)))
                } else {
                    Wide128::from_i128(sum_wide_slice(hi, i128::from))
                };
                let mut total = Wide192 {
                    lo: 0,
                    mid: upper.lo,
                    hi: upper.hi,
                };
                total.add(sum_wide_slice(lo, i128::from));
                DecimalDelta::Wide([total])
            };
            let committed = delta.try_commit(state, g, &[TILE_LANES as u8]);
            if cache_for_reuse {
                self.single.insert(reg, delta);
            }
            return committed;
        }

        let Groups::Scatter {
            lanes,
            gids,
            mask,
            ordered,
        } = groups
        else {
            return false;
        };
        let num_groups = match state {
            NumericAcc::DecimalSum { sums, .. } => sums.len(),
            NumericAcc::DecimalLimbs { totals, .. } => totals.len(),
            _ => unreachable!(),
        };
        if num_groups > SMALL_GROUP_LIMIT || mask & valid != mask {
            return false;
        }
        if let Some(delta) = self.scatter.get(reg) {
            return delta.try_commit(
                state,
                0,
                &self.counts.as_ref().expect("counted scatter")[..num_groups],
            );
        }
        let fits = if bound <= LIMIT {
            true
        } else if lanes.len() == TILE_LANES {
            dense_small()
        } else {
            lanes.iter().all(|&lane| excess(lane as usize) == 0)
        };
        if !fits && !cache_for_reuse && matches!(state, NumericAcc::DecimalSum { .. }) {
            return false;
        }
        let delta = if fits {
            let mut partials = [[0i64; PARTIALS]; SMALL_GROUP_LIMIT];
            Self::scatter_add(lanes, gids, ordered, &mut self.counts, |g, lane, pos| {
                partials[g][pos & (PARTIALS - 1)] += lo[lane] as i64;
            });
            let mut collapsed = [0i64; SMALL_GROUP_LIMIT];
            for g in 0..num_groups {
                let p = partials[g];
                collapsed[g] = p[0] + p[1] + p[2] + p[3];
            }
            DecimalDelta::Narrow(collapsed)
        } else {
            let mut sums = [Wide192::ZERO; SMALL_GROUP_LIMIT];
            Self::scatter_add(lanes, gids, ordered, &mut self.counts, |g, lane, _| {
                sums[g].add_wide128(regs.wide_lane(reg, lane));
            });
            DecimalDelta::Wide(sums)
        };
        let committed = delta.try_commit(
            state,
            0,
            &self.counts.as_ref().expect("counted scatter")[..num_groups],
        );
        if cache_for_reuse {
            self.scatter.insert(reg, delta);
        }
        committed
    }
}

// Specialize the shared column loop once per group destination.
#[inline(always)]
fn reduce(
    columns: &mut ColumnarAccs,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    groups: Groups<'_>,
) {
    let mut tile = TileReductions::default();
    debug_assert_eq!(columns.cols.len(), arg_regs.len());
    for (index, (col, &arg)) in columns.cols.iter_mut().zip(arg_regs).enumerate() {
        if let TypedAccCol::Count(counts) = col {
            // A filtered COUNT(*) has a predicate register. Only unrestricted
            // COUNT(*) has no register, even when the whole file is empty.
            groups.count(
                counts,
                arg.map_or(u64::MAX, |r| regs.valid[r.0 as usize]),
                &mut tile,
            );
            continue;
        }
        let r = arg.expect("aggregate requires an argument register").0 as usize;
        let valid = regs.valid[r];
        if valid == 0 {
            continue;
        }
        let lo = &regs.lo[r];
        let decimal = |lane: usize| regs.wide_lane(r, lane);
        match col {
            TypedAccCol::SumI64 { sums, has_val } => {
                if matches!(columns.specs[index].output_type, DataType::UInt64) {
                    groups.sum_words(valid, sums, has_val, lo, i128::from);
                } else {
                    groups.sum_words(valid, sums, has_val, lo, |v| i128::from(v as i64));
                }
            }
            TypedAccCol::SumF64 { sums, has_val } => {
                groups.update(valid, sums, has_val, |sums, has_val, g, lane| {
                    sums[g] += f64::from_bits(lo[lane]);
                    has_val[g] = 1;
                });
            }
            TypedAccCol::Avg { sums, counts } => {
                groups.update(valid, sums, counts, |sums, counts, g, lane| {
                    sums[g] += f64::from_bits(lo[lane]);
                    counts[g] += 1;
                });
            }
            TypedAccCol::Numeric(NumericAcc::IntAvg { sums, counts }) => {
                // UInt8..UInt32 lanes also fit in i64. UInt64 AVG is lowered to F64.
                if let Some(group) = groups.dense_group(valid) {
                    sums[group] =
                        sums[group].wrapping_add(sum_wide_slice(lo, |v| i128::from(v as i64)));
                    counts[group] += TILE_LANES as u64;
                } else {
                    groups.update(valid, sums, counts, |sums, counts, g, lane| {
                        sums[g] = sums[g].wrapping_add(i128::from(lo[lane] as i64));
                        counts[g] += 1;
                    });
                }
            }
            TypedAccCol::Numeric(
                state @ (NumericAcc::DecimalSum { .. } | NumericAcc::DecimalLimbs { .. }),
            ) => {
                // Small-group narrow tiles benefit from 4-lane i64 partials even
                // for single-use arguments, and caching avoids repeating work for
                // non-adjacent shared registers such as SUM(x) + AVG(x).
                let cache_for_reuse = arg_regs[index + 1..].contains(&arg);
                if tile.try_reduce(state, groups, regs, r, cache_for_reuse) {
                    continue;
                }
                match state {
                    NumericAcc::DecimalSum { sums, flags } => {
                        groups.update(valid, sums, flags, |sums, flags, g, lane| {
                            add_sum(&mut sums[g], &mut flags[g], decimal(lane).to_i128());
                        });
                    }
                    NumericAcc::DecimalLimbs { totals, counts, .. } => {
                        groups.update(valid, totals, counts, |totals, counts, g, lane| {
                            totals[g].add_wide128(decimal(lane));
                            counts[g] += 1;
                        });
                    }
                    _ => unreachable!(),
                }
            }
            TypedAccCol::Numeric(NumericAcc::DecimalExtremum {
                values,
                valid: present,
                min,
            }) => {
                groups.update(valid, values, present, |values, present, g, lane| {
                    add_extreme(
                        &mut values[g],
                        &mut present[g],
                        *min,
                        decimal(lane).to_i128(),
                    );
                });
            }
            TypedAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
            } => {
                let unsigned = columns.specs[index].output_type == DataType::UInt64;
                groups.update(valid, vals, has_val, |vals, has_val, g, lane| {
                    let value = if unsigned {
                        encode_u64_extremum(lo[lane])
                    } else {
                        lo[lane] as i64
                    };
                    update_integer_extremum(vals, has_val, g, value, *is_min);
                });
            }
            TypedAccCol::ExtremumF64 {
                vals,
                has_val,
                is_min,
            } => {
                groups.update(valid, vals, has_val, |vals, has_val, g, lane| {
                    update_float_extremum(vals, has_val, g, f64::from_bits(lo[lane]), *is_min);
                });
            }
            _ => unreachable!("aggregate not admitted by PrimitiveAccSpec"),
        }
    }
}

/// Reduce the active lanes of a tile into the single global group.
#[inline]
pub fn global_reduce(
    accs: &mut ColumnarAccs,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    active_mask: u64,
    tile_len: usize,
) {
    let active = active_mask & tile_mask_for_len(tile_len);
    if active != 0 {
        reduce(accs, arg_regs, regs, Groups::Global(active));
    }
}

/// Scatter active lane values to their matching group IDs.
#[cfg(feature = "test-utils")]
#[inline]
pub fn scatter_agg(
    accs: &mut ColumnarAccs,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    gids: &[u32],
) {
    debug_assert_eq!(lanes.len(), gids.len());
    debug_assert!(lanes.len() <= TILE_LANES);
    if lanes.is_empty() {
        return;
    }
    let ordered = ordered_tile(lanes);
    let mask = if lanes.len() == TILE_LANES {
        u64::MAX
    } else {
        lanes.iter().fold(0u64, |mask, &lane| mask | (1u64 << lane))
    };
    reduce(
        accs,
        arg_regs,
        regs,
        Groups::Scatter {
            lanes,
            gids,
            mask,
            ordered,
        },
    );
}

#[inline]
pub(crate) fn scatter_agg_ordered(
    accs: &mut ColumnarAccs,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    gids: &[u32],
    ordered: bool,
) {
    debug_assert_eq!(lanes.len(), gids.len());
    debug_assert!(lanes.len() <= TILE_LANES);
    if lanes.is_empty() {
        return;
    }
    let full_ordered = ordered && lanes.len() == TILE_LANES;
    let mask = if full_ordered {
        u64::MAX
    } else {
        lanes.iter().fold(0u64, |mask, &lane| mask | (1u64 << lane))
    };
    reduce(
        accs,
        arg_regs,
        regs,
        Groups::Scatter {
            lanes,
            gids,
            mask,
            ordered: full_ordered,
        },
    );
}

/// Output of [`segmented_reduce_64`] over one contiguous-key run segment.
#[derive(Clone, Copy, Debug, Default)]
pub struct SegmentedRun64 {
    pub key: u64,
    pub hash: u64,
    pub start: u8,
    pub end: u8,
    pub is_null: bool,
}

/// Side-effect-free segmented run detector for contiguous equal 64-bit keys within a
/// 64-lane tile (such as TPC-H Q18 `lineitem` clustered by `l_orderkey`).
///
/// Writes collapsed runs into pre-allocated `out_runs` and returns the number of runs.
#[inline]
pub fn segmented_reduce_64(
    keys: &[u64],
    hashes: &[u64],
    lanes: &[u8],
    key_valid_mask: Option<u64>,
    out_runs: &mut [SegmentedRun64; TILE_LANES],
) -> usize {
    let n = lanes.len();
    if n == 0 {
        return 0;
    }
    let is_null_lane =
        |lane: u8| -> bool { key_valid_mask.is_some_and(|vm| ((vm >> lane) & 1) == 0) };
    let mut num_runs = 0usize;
    let first_lane = lanes[0];
    let mut cur_null = is_null_lane(first_lane);
    let mut cur_key = keys[first_lane as usize];
    let mut cur_hash = hashes[first_lane as usize];
    let mut run_start = 0u8;

    for (pos, &lane) in lanes.iter().enumerate().take(n).skip(1) {
        let null = is_null_lane(lane);
        let k = keys[lane as usize];
        if null != cur_null || (!cur_null && k != cur_key) {
            out_runs[num_runs] = SegmentedRun64 {
                key: cur_key,
                hash: cur_hash,
                start: run_start,
                end: pos as u8,
                is_null: cur_null,
            };
            num_runs += 1;
            cur_null = null;
            cur_key = k;
            cur_hash = hashes[lane as usize];
            run_start = pos as u8;
        }
    }
    out_runs[num_runs] = SegmentedRun64 {
        key: cur_key,
        hash: cur_hash,
        start: run_start,
        end: n as u8,
        is_null: cur_null,
    };
    num_runs + 1
}

/// Applies pre-folded contiguous runs from [`segmented_reduce_64`] directly into `accs`
/// using one `group_id` per run (collapsing repeated hash probes and scatter updates).
#[inline]
pub fn scatter_segmented_runs(
    accs: &mut ColumnarAccs,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    runs: &[SegmentedRun64],
    run_gids: &[u32],
) {
    debug_assert_eq!(runs.len(), run_gids.len());
    if !runs.is_empty() {
        reduce(
            accs,
            arg_regs,
            regs,
            Groups::Runs {
                lanes,
                runs,
                gids: run_gids,
            },
        );
    }
}

/// Borrowed tile inputs passed to [`ingest_tile_grouped_64`] and [`ingest_tile_grouped_128`].
#[derive(Clone, Copy)]
pub struct TileGroupInput<'a> {
    pub arg_regs: &'a [Option<Reg>],
    pub regs: &'a TileRegisterFile,
    pub key_reg: Reg,
    pub hash_reg: Reg,
    pub active_mask: u64,
    pub tile_len: usize,
    pub key_valid: Option<u64>,
}

/// Reduce clustered runs or scatter individual lanes into a 64-bit key table.
#[inline]
pub fn ingest_tile_grouped_64<E>(
    table: &mut OpenAddrTable64,
    input: TileGroupInput<'_>,
    allow_segmented: bool,
    admit: impl FnMut(usize, usize) -> Result<(), E>,
) -> Result<(), E> {
    let TileGroupInput {
        arg_regs,
        regs,
        key_reg,
        hash_reg,
        active_mask,
        tile_len,
        key_valid,
    } = input;
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;

    let mut lanes = [0u8; TILE_LANES];
    let mut n = 0usize;
    if active_mask == u64::MAX && tile_len == TILE_LANES {
        for (i, slot) in lanes.iter_mut().enumerate() {
            *slot = i as u8;
        }
        n = TILE_LANES;
    } else {
        let mut m = active_mask;
        while m != 0 {
            lanes[n] = m.trailing_zeros() as u8;
            n += 1;
            m &= m - 1;
        }
    }

    // Check if the tile has clustered equal consecutive keys (fast 8-lane sample).
    let use_segmented = allow_segmented && n >= 8 && {
        let keys = &regs.lo[kr];
        let mut eq = 0usize;
        let sample = n.min(16);
        for p in 1..sample {
            if keys[lanes[p] as usize] == keys[lanes[p - 1] as usize] {
                eq += 1;
            }
        }
        eq * 2 >= sample - 1
    };

    if use_segmented {
        let mut runs = [SegmentedRun64::default(); TILE_LANES];
        let num_runs = segmented_reduce_64(
            &regs.lo[kr],
            &regs.lo[hr],
            &lanes[..n],
            key_valid,
            &mut runs,
        );
        let mut run_keys = [0u64; TILE_LANES];
        let mut run_hashes = [0u64; TILE_LANES];
        let mut run_valid_mask = 0u64;
        let mut any_null = false;
        for (i, run) in runs[..num_runs].iter().enumerate() {
            run_keys[i] = run.key;
            run_hashes[i] = if run.is_null {
                0
            } else if run.hash != 0 {
                run.hash
            } else {
                hash_mix64(run.key, DEFAULT_HASH_SEED)
            };
            if !run.is_null {
                run_valid_mask |= 1u64 << i;
            } else {
                any_null = true;
            }
        }
        let mut run_gids = [0u32; TILE_LANES];
        table.probe_groups(
            ProbeInput {
                keys: &run_keys[..num_runs],
                hashes: &run_hashes[..num_runs],
                valid_mask: any_null.then_some(run_valid_mask),
            },
            &mut run_gids[..num_runs],
            admit,
        )?;
        scatter_segmented_runs(
            &mut table.accs,
            arg_regs,
            regs,
            &lanes[..n],
            &runs[..num_runs],
            &run_gids[..num_runs],
        );
        return Ok(());
    }

    // Standard scatter path: probe flat open-addressing table and scatter-reduce.
    let mut gids = [0u32; TILE_LANES];
    if n == TILE_LANES && active_mask == u64::MAX {
        let vmask = key_valid.and_then(|kv| (kv != u64::MAX).then_some(kv));
        table.probe_groups(
            ProbeInput {
                keys: &regs.lo[kr],
                hashes: &regs.lo[hr],
                valid_mask: vmask,
            },
            &mut gids,
            admit,
        )?;
    } else {
        let mut tile_keys = [0u64; TILE_LANES];
        let mut tile_hashes = [0u64; TILE_LANES];
        let mut tile_valid_mask = 0u64;
        let mut any_null = false;
        for i in 0..n {
            let lane = lanes[i] as usize;
            tile_keys[i] = regs.lo[kr][lane];
            tile_hashes[i] = regs.lo[hr][lane];
            if let Some(kv) = key_valid {
                if ((kv >> lane) & 1) != 0 {
                    tile_valid_mask |= 1u64 << i;
                } else {
                    any_null = true;
                }
            }
        }
        table.probe_groups(
            ProbeInput {
                keys: &tile_keys[..n],
                hashes: &tile_hashes[..n],
                valid_mask: any_null.then_some(tile_valid_mask),
            },
            &mut gids[..n],
            admit,
        )?;
    }
    let ordered = n == TILE_LANES && active_mask == u64::MAX;
    scatter_agg_ordered(
        &mut table.accs,
        arg_regs,
        regs,
        &lanes[..n],
        &gids[..n],
        ordered,
    );
    Ok(())
}

/// Fused single-pass grouped ingestion over one 64-lane tile for `OpenAddrTable128`.
#[inline]
pub fn ingest_tile_grouped_128<E>(
    table: &mut OpenAddrTable128,
    input: TileGroupInput<'_>,
    admit: impl FnMut(usize, usize) -> Result<(), E>,
) -> Result<(), E> {
    let TileGroupInput {
        arg_regs,
        regs,
        key_reg,
        hash_reg,
        active_mask,
        tile_len,
        key_valid,
    } = input;
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;

    let mut lanes = [0u8; TILE_LANES];
    let mut n = 0usize;
    let mut tile_keys = [Wide128::ZERO; TILE_LANES];
    let mut tile_hashes = [0u64; TILE_LANES];
    let mut tile_valid_mask = 0u64;
    let mut any_null = false;

    if active_mask == u64::MAX && tile_len == TILE_LANES {
        for i in 0..TILE_LANES {
            lanes[i] = i as u8;
            tile_keys[i] = regs.wide_lane(kr, i);
            tile_hashes[i] = regs.lo[hr][i];
        }
        n = TILE_LANES;
        if let Some(kv) = key_valid {
            tile_valid_mask = kv;
            any_null = kv != u64::MAX;
        }
    } else {
        let mut m = active_mask;
        while m != 0 {
            let lane = m.trailing_zeros() as usize;
            lanes[n] = lane as u8;
            tile_keys[n] = regs.wide_lane(kr, lane);
            tile_hashes[n] = regs.lo[hr][lane];
            if let Some(kv) = key_valid {
                if ((kv >> lane) & 1) != 0 {
                    tile_valid_mask |= 1u64 << n;
                } else {
                    any_null = true;
                }
            }
            n += 1;
            m &= m - 1;
        }
    }

    let mut gids = [0u32; TILE_LANES];
    table.probe_groups(
        ProbeInput {
            keys: &tile_keys[..n],
            hashes: &tile_hashes[..n],
            valid_mask: any_null.then_some(tile_valid_mask),
        },
        &mut gids[..n],
        admit,
    )?;
    let ordered = active_mask == u64::MAX && tile_len == TILE_LANES;
    scatter_agg_ordered(
        &mut table.accs,
        arg_regs,
        regs,
        &lanes[..n],
        &gids[..n],
        ordered,
    );
    Ok(())
}
