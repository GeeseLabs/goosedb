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

//! Pure SoA fixed-width POD accumulators and side-effect-free relational reduction
//! primitives: [`global_reduce`], [`scatter_agg`], and [`segmented_reduce_64`].
//!
//! All inner reduction kernels operate strictly on pre-allocated bounded buffers with
//! zero `MemoryPool` calls and zero intermediate `Vector` materialization.

use crate::operators::ordering::sql_cmp_f64;
use crate::primitives::hash::DEFAULT_HASH_SEED;
use crate::primitives::hash::hash_mix64;
use crate::primitives::lane_ir::Reg;
use crate::primitives::lane_ir::TILE_LANES;
use crate::primitives::lane_ir::TileRegisterFile;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::OpenAddrTable64;
use crate::primitives::open_addr::OpenAddrTable128;
use crate::primitives::open_addr::ProbeInput;
pub use crate::primitives::scatter_agg_acc::PrimitiveAccCol;
pub use crate::primitives::scatter_agg_acc::PrimitiveAccSpec;
pub use crate::primitives::scatter_agg_acc::PrimitiveAccTable;
pub use crate::primitives::scatter_agg_acc::required_arg_lane_type;
use crate::primitives::span::Wide128;
use crate::primitives::span::Wide192;

/// Number of small-group slots eligible for 4-lane privatized scatter accumulation.
const SMALL_GROUP_LIMIT: usize = 16;

/// Side-effect-free ungrouped global reduction of one 64-lane tile into `accs` group 0.
#[inline]
pub fn global_reduce(
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    active_mask: u64,
    tile_len: usize,
) {
    if active_mask == 0 {
        return;
    }
    debug_assert!(accs.num_groups >= 1);
    let active_count = active_mask.count_ones() as u64;
    let dense_all = tile_len == TILE_LANES && active_mask == u64::MAX;

    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                counts[0] += active_count;
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires argument register").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                counts[0] += vmask.count_ones() as u64;
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s0 = 0i128;
                let mut s1 = 0i128;
                let mut s2 = 0i128;
                let mut s3 = 0i128;
                if dense_all && vmask == u64::MAX {
                    for chunk in src.as_chunks::<4>().0 {
                        s0 = s0.wrapping_add(i128::from(chunk[0] as i64));
                        s1 = s1.wrapping_add(i128::from(chunk[1] as i64));
                        s2 = s2.wrapping_add(i128::from(chunk[2] as i64));
                        s3 = s3.wrapping_add(i128::from(chunk[3] as i64));
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        s0 = s0.wrapping_add(i128::from(src[lane] as i64));
                        m &= m - 1;
                    }
                }
                let total = s0.wrapping_add(s1).wrapping_add(s2).wrapping_add(s3);
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut total = 0i128;
                if dense_all && vmask == u64::MAX {
                    for &v in src {
                        total = total.wrapping_add(i128::from(v));
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        total = total.wrapping_add(i128::from(src[lane]));
                        m &= m - 1;
                    }
                }
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut acc = sums[0];
                if dense_all && vmask == u64::MAX {
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    for i in 0..TILE_LANES {
                        narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                        mag_or |= (lo[i] as i64).unsigned_abs();
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        let (mut s0, mut s1, mut s2, mut s3) = (0i64, 0i64, 0i64, 0i64);
                        for chunk in lo.as_chunks::<4>().0 {
                            s0 += chunk[0] as i64;
                            s1 += chunk[1] as i64;
                            s2 += chunk[2] as i64;
                            s3 += chunk[3] as i64;
                        }
                        acc.add_i64(s0 + s1 + s2 + s3);
                    } else {
                        for i in 0..TILE_LANES {
                            acc.add_wide128(Wide128 {
                                lo: lo[i],
                                hi: hi[i],
                            });
                        }
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        acc.add_wide128(Wide128 {
                            lo: lo[lane],
                            hi: hi[lane],
                        });
                        m &= m - 1;
                    }
                }
                sums[0] = acc;
                has_val[0] = 1;
            }
            PrimitiveAccCol::SumF64 { sums, has_val } => {
                let r = arg.expect("SUM(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s = sums[0];
                if dense_all && vmask == u64::MAX {
                    for &bits in src {
                        s += f64::from_bits(bits);
                    }
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        s += f64::from_bits(src[lane]);
                        m &= m - 1;
                    }
                }
                sums[0] = s;
                has_val[0] = 1;
            }
            PrimitiveAccCol::AvgI64 { sums, counts } => {
                let r = arg.expect("AVG requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut total = 0i128;
                if dense_all && vmask == u64::MAX {
                    for &v in src {
                        total = total.wrapping_add(i128::from(v as i64));
                    }
                    counts[0] += TILE_LANES as u64;
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        total = total.wrapping_add(i128::from(src[lane] as i64));
                        m &= m - 1;
                    }
                    counts[0] += vmask.count_ones() as u64;
                }
                sums[0] = sums[0].wrapping_add(Wide128::from_i128(total));
            }
            PrimitiveAccCol::AvgDecimal { sums, counts, .. } => {
                let r = arg.expect("AVG(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut acc = sums[0];
                if dense_all && vmask == u64::MAX {
                    for i in 0..TILE_LANES {
                        acc.add_wide128(Wide128 {
                            lo: lo[i],
                            hi: hi[i],
                        });
                    }
                    counts[0] += TILE_LANES as u64;
                } else {
                    let mut m = vmask;
                    while m != 0 {
                        let lane = m.trailing_zeros() as usize;
                        acc.add_wide128(Wide128 {
                            lo: lo[lane],
                            hi: hi[lane],
                        });
                        m &= m - 1;
                    }
                    counts[0] += vmask.count_ones() as u64;
                }
                sums[0] = acc;
            }
            PrimitiveAccCol::AvgF64 { sums, counts } => {
                let r = arg.expect("AVG(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut s = sums[0];
                let mut m = vmask;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    s += f64::from_bits(src[lane]);
                    m &= m - 1;
                }
                sums[0] = s;
                counts[0] += vmask.count_ones() as u64;
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = src[lane] as i64;
                    if !has || if *is_min { v < cur } else { v > cur } {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = src[lane];
                    if !has || if *is_min { v < cur } else { v > cur } {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = Wide128 {
                        lo: lo[lane],
                        hi: hi[lane],
                    };
                    let better = if *is_min {
                        v.cmp_signed(cur).is_lt()
                    } else {
                        v.cmp_signed(cur).is_gt()
                    };
                    if !has || better {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
            PrimitiveAccCol::ExtremumF64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(F64) requires arg").0 as usize;
                let vmask = regs.valid[r] & active_mask;
                if vmask == 0 {
                    continue;
                }
                let src = &regs.lo[r];
                let mut m = vmask;
                let mut cur = vals[0];
                let mut has = has_val[0] != 0;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let v = f64::from_bits(src[lane]);
                    let better = if *is_min {
                        sql_cmp_f64(v, cur).is_lt()
                    } else {
                        sql_cmp_f64(v, cur).is_gt()
                    };
                    if !has || better {
                        cur = v;
                        has = true;
                    }
                    m &= m - 1;
                }
                vals[0] = cur;
                has_val[0] = u8::from(has);
            }
        }
    }
}

/// Side-effect-free grouped scatter reduction over `lanes[..count]` with matching
/// `gids[..count]` directly from a 64-lane [`TileRegisterFile`].
///
/// Uses 4-lane privatized small-group buffers when `accs.num_groups <= 16` (e.g. TPC-H Q01)
/// to avoid store-to-load forwarding stalls on repeated group IDs.
#[inline]
pub fn scatter_agg(
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    gids: &[u32],
) {
    let count = lanes.len();
    debug_assert_eq!(count, gids.len());
    if count == 0 {
        return;
    }
    let small_groups = accs.num_groups <= SMALL_GROUP_LIMIT;
    let lanes_mask = if count == TILE_LANES {
        u64::MAX
    } else {
        let mut m = 0u64;
        for &lane in lanes {
            m |= 1u64 << lane;
        }
        m
    };

    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                if small_groups {
                    const P_LANES: usize = 4;
                    let mut local = [0u64; SMALL_GROUP_LIMIT * P_LANES];
                    for (pos, &g) in gids.iter().enumerate() {
                        local[g as usize * P_LANES + (pos & 3)] += 1;
                    }
                    for (gi, cnt) in counts.iter_mut().enumerate() {
                        let base = gi * P_LANES;
                        *cnt += local[base] + local[base + 1] + local[base + 2] + local[base + 3];
                    }
                } else {
                    for &g in gids {
                        counts[g as usize] += 1;
                    }
                }
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires arg").0 as usize;
                let vmask = regs.valid[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    counts[g as usize] += (vmask >> lane) & 1;
                }
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                if (vmask & lanes_mask) == lanes_mask {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        let gi = g as usize;
                        sums[gi] =
                            sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                        has_val[gi] = 1;
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            sums[gi] =
                                sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_u64(src[lane as usize]));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                if small_groups && (vmask & lanes_mask) == lanes_mask {
                    // Check if all active lanes fit in signed 55-bit magnitudes so 4-lane
                    // privatized i64 accumulation cannot overflow inside a
                    // single 64-lane tile.
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    if count == TILE_LANES {
                        for i in 0..TILE_LANES {
                            narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                            mag_or |= (lo[i] as i64).unsigned_abs();
                        }
                    } else {
                        for &lane in lanes {
                            let l = lane as usize;
                            narrow_check |= hi[l] ^ ((lo[l] as i64) >> 63);
                            mag_or |= (lo[l] as i64).unsigned_abs();
                        }
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        const P_LANES: usize = 4;
                        let mut local = [0i64; SMALL_GROUP_LIMIT * P_LANES];
                        let mut seen = [0u8; SMALL_GROUP_LIMIT];
                        if count == TILE_LANES {
                            for (pos, &g) in gids.iter().enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[pos] as i64;
                                seen[gi] = 1;
                            }
                        } else {
                            for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[lane as usize] as i64;
                                seen[gi] = 1;
                            }
                        }
                        for gi in 0..sums.len() {
                            if seen[gi] != 0 {
                                let base = gi * P_LANES;
                                let tile_sum = local[base]
                                    + local[base + 1]
                                    + local[base + 2]
                                    + local[base + 3];
                                sums[gi].add_i64(tile_sum);
                                has_val[gi] = 1;
                            }
                        }
                    } else {
                        let mut local = [Wide192::ZERO; SMALL_GROUP_LIMIT];
                        let mut seen = [0u8; SMALL_GROUP_LIMIT];
                        for (&lane, &g) in lanes.iter().zip(gids) {
                            let gi = g as usize;
                            let l = lane as usize;
                            local[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            seen[gi] = 1;
                        }
                        for gi in 0..sums.len() {
                            if seen[gi] != 0 {
                                sums[gi].merge(local[gi]);
                                has_val[gi] = 1;
                            }
                        }
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            let l = lane as usize;
                            sums[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::SumF64 { sums, has_val } => {
                let r = arg.expect("SUM(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] += f64::from_bits(src[lane as usize]);
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::AvgI64 { sums, counts } => {
                let r = arg.expect("AVG requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] =
                            sums[gi].wrapping_add(Wide128::from_i64(src[lane as usize] as i64));
                        counts[gi] += 1;
                    }
                }
            }
            PrimitiveAccCol::AvgDecimal { sums, counts, .. } => {
                let r = arg.expect("AVG(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                if small_groups && (vmask & lanes_mask) == lanes_mask {
                    let mut narrow_check = 0i64;
                    let mut mag_or = 0u64;
                    if count == TILE_LANES {
                        for i in 0..TILE_LANES {
                            narrow_check |= hi[i] ^ ((lo[i] as i64) >> 63);
                            mag_or |= (lo[i] as i64).unsigned_abs();
                        }
                    } else {
                        for &lane in lanes {
                            let l = lane as usize;
                            narrow_check |= hi[l] ^ ((lo[l] as i64) >> 63);
                            mag_or |= (lo[l] as i64).unsigned_abs();
                        }
                    }
                    if narrow_check == 0 && mag_or < (1u64 << 55) {
                        const P_LANES: usize = 4;
                        let mut local = [0i64; SMALL_GROUP_LIMIT * P_LANES];
                        let mut cnt = [0u64; SMALL_GROUP_LIMIT];
                        if count == TILE_LANES {
                            for (pos, &g) in gids.iter().enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[pos] as i64;
                                cnt[gi] += 1;
                            }
                        } else {
                            for (pos, (&lane, &g)) in lanes.iter().zip(gids).enumerate() {
                                let gi = g as usize;
                                local[gi * P_LANES + (pos & 3)] += lo[lane as usize] as i64;
                                cnt[gi] += 1;
                            }
                        }
                        for gi in 0..sums.len() {
                            if cnt[gi] != 0 {
                                let base = gi * P_LANES;
                                let tile_sum = local[base]
                                    + local[base + 1]
                                    + local[base + 2]
                                    + local[base + 3];
                                sums[gi].add_i64(tile_sum);
                                counts[gi] += cnt[gi];
                            }
                        }
                    } else {
                        let mut local = [Wide192::ZERO; SMALL_GROUP_LIMIT];
                        let mut cnt = [0u64; SMALL_GROUP_LIMIT];
                        for (&lane, &g) in lanes.iter().zip(gids) {
                            let gi = g as usize;
                            let l = lane as usize;
                            local[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            cnt[gi] += 1;
                        }
                        for gi in 0..sums.len() {
                            if cnt[gi] != 0 {
                                sums[gi].merge(local[gi]);
                                counts[gi] += cnt[gi];
                            }
                        }
                    }
                } else {
                    for (&lane, &g) in lanes.iter().zip(gids) {
                        if ((vmask >> lane) & 1) != 0 {
                            let gi = g as usize;
                            let l = lane as usize;
                            sums[gi].add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            counts[gi] += 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::AvgF64 { sums, counts } => {
                let r = arg.expect("AVG(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        sums[gi] += f64::from_bits(src[lane as usize]);
                        counts[gi] += 1;
                    }
                }
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = src[lane as usize] as i64;
                        if has_val[gi] == 0 || if *is_min { v < vals[gi] } else { v > vals[gi] } {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = src[lane as usize];
                        if has_val[gi] == 0 || if *is_min { v < vals[gi] } else { v > vals[gi] } {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let l = lane as usize;
                        let v = Wide128 {
                            lo: lo[l],
                            hi: hi[l],
                        };
                        let better = if *is_min {
                            v.cmp_signed(vals[gi]).is_lt()
                        } else {
                            v.cmp_signed(vals[gi]).is_gt()
                        };
                        if has_val[gi] == 0 || better {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
            PrimitiveAccCol::ExtremumF64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(F64) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (&lane, &g) in lanes.iter().zip(gids) {
                    if ((vmask >> lane) & 1) != 0 {
                        let gi = g as usize;
                        let v = f64::from_bits(src[lane as usize]);
                        let better = if *is_min {
                            sql_cmp_f64(v, vals[gi]).is_lt()
                        } else {
                            sql_cmp_f64(v, vals[gi]).is_gt()
                        };
                        if has_val[gi] == 0 || better {
                            vals[gi] = v;
                            has_val[gi] = 1;
                        }
                    }
                }
            }
        }
    }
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
    accs: &mut PrimitiveAccTable,
    arg_regs: &[Option<Reg>],
    regs: &TileRegisterFile,
    lanes: &[u8],
    runs: &[SegmentedRun64],
    run_gids: &[u32],
) {
    debug_assert_eq!(runs.len(), run_gids.len());
    for (col, arg) in accs.cols.iter_mut().zip(arg_regs.iter()) {
        match col {
            PrimitiveAccCol::Count { counts, star: true } => {
                for (run, &g) in runs.iter().zip(run_gids) {
                    counts[g as usize] += u64::from(run.end - run.start);
                }
            }
            PrimitiveAccCol::Count {
                counts,
                star: false,
            } => {
                let r = arg.expect("COUNT(expr) requires arg").0 as usize;
                let vmask = regs.valid[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut c = 0u64;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        c += (vmask >> lane) & 1;
                    }
                    counts[g as usize] += c;
                }
            }
            PrimitiveAccCol::SumI64 { sums, has_val, .. } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = 0i128;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            local = local.wrapping_add(i128::from(src[lane as usize] as i64));
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_i128(local));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumU64 { sums, has_val } => {
                let r = arg.expect("SUM requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = 0i128;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            local = local.wrapping_add(i128::from(src[lane as usize]));
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi] = sums[gi].wrapping_add(Wide128::from_i128(local));
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::SumDecimal { sums, has_val, .. } => {
                let r = arg.expect("SUM(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let mut local = Wide192::ZERO;
                    let mut any = false;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let l = lane as usize;
                            local.add_wide128(Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            });
                            any = true;
                        }
                    }
                    if any {
                        let gi = g as usize;
                        sums[gi].merge(local);
                        has_val[gi] = 1;
                    }
                }
            }
            PrimitiveAccCol::ExtremumI64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let v = src[lane as usize] as i64;
                            if !has || if *is_min { v < cur } else { v > cur } {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            PrimitiveAccCol::ExtremumU64 {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX requires arg").0 as usize;
                let vmask = regs.valid[r];
                let src = &regs.lo[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let v = src[lane as usize];
                            if !has || if *is_min { v < cur } else { v > cur } {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            PrimitiveAccCol::ExtremumDecimal {
                vals,
                has_val,
                is_min,
                ..
            } => {
                let r = arg.expect("MIN/MAX(DECIMAL) requires arg").0 as usize;
                let vmask = regs.valid[r];
                let lo = &regs.lo[r];
                let hi = &regs.hi[r];
                for (run, &g) in runs.iter().zip(run_gids) {
                    let gi = g as usize;
                    let mut cur = vals[gi];
                    let mut has = has_val[gi] != 0;
                    for &lane in &lanes[run.start as usize..run.end as usize] {
                        if ((vmask >> lane) & 1) != 0 {
                            let l = lane as usize;
                            let v = Wide128 {
                                lo: lo[l],
                                hi: hi[l],
                            };
                            let better = if *is_min {
                                v.cmp_signed(cur).is_lt()
                            } else {
                                v.cmp_signed(cur).is_gt()
                            };
                            if !has || better {
                                cur = v;
                                has = true;
                            }
                        }
                    }
                    vals[gi] = cur;
                    has_val[gi] = u8::from(has);
                }
            }
            _ => unreachable!(
                "scatter_segmented_runs only called when all specs support segmented reduce"
            ),
        }
    }
}

/// Probe into existing storage first. Only distinct new groups need space.
/// On refusal, the host can replay this tile without double-counting a prefix.
/// The host admits (table bytes, accumulator capacity) before each allocation.
#[inline]
pub(super) fn probe_groups<K: Copy + Eq + Default, E>(
    table: &mut OpenAddrTable<K>,
    accs: &mut PrimitiveAccTable,
    input: ProbeInput<'_, K>,
    gids: &mut [u32],
    mut admit: impl FnMut(usize, usize) -> Result<(), E>,
) -> Result<(), E> {
    let checkpoint = table.num_groups;
    let mut offset = 0;
    loop {
        let out = table.probe_bounded(
            &input.keys[offset..],
            &input.hashes[offset..],
            input.valid_mask.map(|mask| mask >> offset),
            &mut gids[offset..],
        );
        if !out.needs_grow {
            break;
        }
        offset += out.processed;
        let bytes = table
            .approx_memory_bytes()
            .saturating_add(table.next_grow_delta_bytes());
        if let Err(err) = admit(bytes, accs.group_capacity()) {
            table.rollback_groups(checkpoint);
            return Err(err);
        }
        table.grow();
    }
    let groups = table.num_groups();
    if groups > accs.num_groups {
        if groups > accs.group_capacity()
            && let Err(err) = admit(table.approx_memory_bytes(), accs.capacity_after(groups))
        {
            table.rollback_groups(checkpoint);
            return Err(err);
        }
        accs.resize_groups(groups);
    }
    Ok(())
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
    pub nullable_direct_key: bool,
}

/// Reduce clustered runs or scatter individual lanes into a 64-bit key table.
#[inline]
pub fn ingest_tile_grouped_64<E>(
    table: &mut OpenAddrTable64,
    accs: &mut PrimitiveAccTable,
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
        nullable_direct_key,
    } = input;
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;
    let key_valid = nullable_direct_key.then_some(regs.valid[kr]);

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
        probe_groups(
            table,
            accs,
            ProbeInput {
                keys: &run_keys[..num_runs],
                hashes: &run_hashes[..num_runs],
                valid_mask: any_null.then_some(run_valid_mask),
            },
            &mut run_gids[..num_runs],
            admit,
        )?;
        scatter_segmented_runs(
            accs,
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
        probe_groups(
            table,
            accs,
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
        probe_groups(
            table,
            accs,
            ProbeInput {
                keys: &tile_keys[..n],
                hashes: &tile_hashes[..n],
                valid_mask: any_null.then_some(tile_valid_mask),
            },
            &mut gids[..n],
            admit,
        )?;
    }
    scatter_agg(accs, arg_regs, regs, &lanes[..n], &gids[..n]);
    Ok(())
}

/// Fused single-pass grouped ingestion over one 64-lane tile for `OpenAddrTable128`.
#[inline]
pub fn ingest_tile_grouped_128<E>(
    table: &mut OpenAddrTable128,
    accs: &mut PrimitiveAccTable,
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
        nullable_direct_key,
    } = input;
    if active_mask == 0 {
        return Ok(());
    }
    let kr = key_reg.0 as usize;
    let hr = hash_reg.0 as usize;
    let key_valid = nullable_direct_key.then_some(regs.valid[kr]);

    let mut lanes = [0u8; TILE_LANES];
    let mut n = 0usize;
    let mut tile_keys = [Wide128::ZERO; TILE_LANES];
    let mut tile_hashes = [0u64; TILE_LANES];
    let mut tile_valid_mask = 0u64;
    let mut any_null = false;

    if active_mask == u64::MAX && tile_len == TILE_LANES {
        for i in 0..TILE_LANES {
            lanes[i] = i as u8;
            tile_keys[i] = Wide128 {
                lo: regs.lo[kr][i],
                hi: regs.hi[kr][i],
            };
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
            tile_keys[n] = Wide128 {
                lo: regs.lo[kr][lane],
                hi: regs.hi[kr][lane],
            };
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
    probe_groups(
        table,
        accs,
        ProbeInput {
            keys: &tile_keys[..n],
            hashes: &tile_hashes[..n],
            valid_mask: any_null.then_some(tile_valid_mask),
        },
        &mut gids[..n],
        admit,
    )?;
    scatter_agg(accs, arg_regs, regs, &lanes[..n], &gids[..n]);
    Ok(())
}
