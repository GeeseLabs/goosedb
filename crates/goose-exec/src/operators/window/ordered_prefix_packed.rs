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

//! Packed single-key radix sorting and parallel prefix scans for window frames.

use std::mem::MaybeUninit;

use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::operators::window::PackedCol;
use crate::operators::window::PreparedWindow;
use crate::operators::window::frames;
use crate::operators::window::ordered_prefix::ExactAcc;
use crate::operators::window::ordered_prefix::ExactSliceSpec;
use crate::operators::window::ordered_prefix::PARALLEL_PREFIX_MIN_ROWS;
use crate::operators::window::ordered_prefix::PARALLEL_RADIX_MIN_ROWS;
use crate::operators::window::ordered_prefix::PrefixKind;
use crate::operators::window::ordered_prefix::PrefixSpec;
use crate::operators::window::ordered_prefix::ValReader;
use crate::operators::window::ordered_prefix::fill_exact_slice;
use crate::operators::window::ordered_prefix::fill_sum_i64_indexed_non_null;
use crate::operators::window::ordered_prefix::finalize_decimal;
use crate::operators::window::ordered_prefix::finalize_f64_exact;
use crate::operators::window::ordered_prefix::finalize_i64;
use crate::operators::window::ordered_prefix::finalize_u64;
use crate::pool::MorselThreadPool;

/// Uninitialized `(sort key, row)` slot of a packed sort buffer.
type PackedSlot = MaybeUninit<(u64, u32)>;

/// Builds `(packed_key, row)` pairs in parallel while tracking key bounds, sortedness, and
/// whether input row indices are already strictly ascending.
pub(crate) fn build_packed_one(
    rows: &[u32],
    col: &PackedCol<'_>,
    workers: usize,
) -> (Vec<(u64, u32)>, u64, u64, bool, bool) {
    let n = rows.len();
    let mut buf: Vec<(u64, u32)> = Vec::with_capacity(n);
    if n == 0 {
        return (buf, 0, 0, true, true);
    }
    let eff = MorselThreadPool::effective_workers(n, 16, workers);
    if eff <= 1 || n < PARALLEL_RADIX_MIN_ROWS {
        let dst = &mut buf.spare_capacity_mut()[..n];
        let first_row = rows[0];
        let first_key = col.key(first_row as usize);
        dst[0].write((first_key, first_row));
        let mut min_key = first_key;
        let mut max_key = first_key;
        let mut prev_key = first_key;
        let mut prev_row = first_row;
        let mut sorted = true;
        let mut rows_asc = true;
        for i in 1..n {
            let r = rows[i];
            let k = col.key(r as usize);
            dst[i].write((k, r));
            min_key = min_key.min(k);
            max_key = max_key.max(k);
            sorted &= prev_key < k || (prev_key == k && prev_row <= r);
            rows_asc &= prev_row < r;
            prev_key = k;
            prev_row = r;
        }
        // SAFETY: every slot in `0..n` was written above.
        unsafe { buf.set_len(n) };
        return (buf, min_key, max_key, sorted, rows_asc);
    }

    let chunk_size = n.div_ceil(eff);
    let num_chunks = n.div_ceil(chunk_size);
    let mut rem = &mut buf.spare_capacity_mut()[..n];
    let mut dst_chunks: Vec<Mutex<&mut [PackedSlot]>> = Vec::with_capacity(num_chunks);
    for ci in 0..num_chunks {
        let len = chunk_size.min(n - ci * chunk_size);
        let (head, tail) = rem.split_at_mut(len);
        dst_chunks.push(Mutex::new(head));
        rem = tail;
    }
    let stats = MorselThreadPool::global().map(num_chunks, eff, |ci| {
        let start = ci * chunk_size;
        let end = (start + chunk_size).min(n);
        let src = &rows[start..end];
        let mut dst = dst_chunks[ci].lock();
        let first_row = src[0];
        let first_key = col.key(first_row as usize);
        dst[0].write((first_key, first_row));
        let mut min_key = first_key;
        let mut max_key = first_key;
        let mut prev_key = first_key;
        let mut prev_row = first_row;
        let mut sorted = true;
        let mut rows_asc = true;
        for i in 1..src.len() {
            let r = src[i];
            let k = col.key(r as usize);
            dst[i].write((k, r));
            min_key = min_key.min(k);
            max_key = max_key.max(k);
            sorted &= prev_key < k || (prev_key == k && prev_row <= r);
            rows_asc &= prev_row < r;
            prev_key = k;
            prev_row = r;
        }
        (
            min_key, max_key, first_key, prev_key, first_row, prev_row, sorted, rows_asc,
        )
    });
    drop(dst_chunks);
    // SAFETY: disjoint chunk slices covered `0..n` and every worker wrote every slot.
    unsafe { buf.set_len(n) };

    let mut min_key = stats[0].0;
    let mut max_key = stats[0].1;
    let mut sorted = stats[0].6;
    let mut rows_asc = stats[0].7;
    for w in stats.windows(2) {
        let (_, _, _, prev_last_key, _, prev_last_row, _, _) = w[0];
        let (cmin, cmax, cur_first_key, _, cur_first_row, _, csorted, crows_asc) = w[1];
        min_key = min_key.min(cmin);
        max_key = max_key.max(cmax);
        sorted &= csorted
            && (prev_last_key < cur_first_key
                || (prev_last_key == cur_first_key && prev_last_row <= cur_first_row));
        rows_asc &= crows_asc && prev_last_row < cur_first_row;
    }
    (buf, min_key, max_key, sorted, rows_asc)
}

/// Sorts packed `(u64, u32)` pairs in ascending `(key, row)` order, reusing the shared
/// parallel SWCB MSD+LSD radix sort from [`crate::operators::sort::radix`].
pub(crate) fn radix_sort_packed(
    packed: Vec<(u64, u32)>,
    min_key: u64,
    max_key: u64,
    is_sorted: bool,
    rows_ascending: bool,
    workers: usize,
) -> Vec<(u64, u32)> {
    if packed.len() <= 1 || is_sorted || (min_key == max_key && rows_ascending) {
        return packed;
    }
    crate::operators::sort::radix::radix_sort_u64(packed, rows_ascending, workers)
}

/// Evaluates prefix-scannable window expressions directly over a sorted `&[(K, u32)]` partition
/// into `cols`, skipping `Vec<Range<usize>>` peer materialization and parallelizing exact
/// associative aggregates across `workers`.
pub(crate) fn compute_packed_prefix<K: Copy + Eq + Send + Sync>(
    packed: &[(K, u32)],
    prepared: &[PreparedWindow<'_>],
    specs: &[PrefixSpec],
    cols: &mut [frames::Column],
    workers: usize,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<(), ExecError> {
    let m = packed.len();
    if m == 0 {
        return Ok(());
    }
    for ((w, &spec), col) in prepared.iter().zip(specs).zip(cols.iter_mut()) {
        check()?;
        let reader = ValReader::from_flat(spec.kind, w.values.as_ref())
            .ok_or_else(|| ExecError::internal("Unsupported packed prefix reader"))?;
        if spec.kind.is_float() {
            let frames::Output::Double(buf) = &mut col.values else {
                unreachable!("float prefix output must be Double")
            };
            buf.reserve(m);
            let old_len = buf.len();
            let dst = &mut buf.spare_capacity_mut()[..m];
            let mut sum = 0.0f64;
            let mut count = 0i64;
            let mut valid: Option<MutableBitmap> = None;
            let mut emit = |start: usize, end: usize, s: f64, c: i64| {
                if c == 0 {
                    for slot in &mut dst[start..end] {
                        slot.write(0.0);
                    }
                    let bm = valid.get_or_insert_with(|| {
                        let mut bm = MutableBitmap::with_capacity(m);
                        if start > 0 {
                            bm.append_range(None, start);
                        }
                        bm
                    });
                    for _ in start..end {
                        bm.push(false);
                    }
                } else {
                    let v = if matches!(spec.kind, PrefixKind::AvgFloat) {
                        s / c as f64
                    } else {
                        s
                    };
                    for slot in &mut dst[start..end] {
                        slot.write(v);
                    }
                    if let Some(bm) = &mut valid {
                        bm.append_range(None, end - start);
                    }
                }
            };
            if !spec.is_range {
                for (i, &(_, row)) in packed[..m].iter().enumerate() {
                    reader.add_float(&mut sum, &mut count, row as usize);
                    emit(i, i + 1, sum, count);
                }
            } else {
                let mut pos = 0;
                while pos < m {
                    let start = pos;
                    let k = packed[start].0;
                    reader.add_float(&mut sum, &mut count, packed[start].1 as usize);
                    pos += 1;
                    while pos < m && packed[pos].0 == k {
                        reader.add_float(&mut sum, &mut count, packed[pos].1 as usize);
                        pos += 1;
                    }
                    emit(start, pos, sum, count);
                }
            }
            // SAFETY: every slot in `old_len..old_len + m` was initialized above.
            unsafe { buf.set_len(old_len + m) };
            let chunk_bm = valid.map(MutableBitmap::freeze);
            col.append_validity_chunks(&[chunk_bm], &[m]);
            continue;
        }

        let eff = MorselThreadPool::effective_workers(m, 16, workers);
        let num_chunks = if eff > 1 && m >= PARALLEL_PREFIX_MIN_ROWS {
            eff.saturating_mul(4).min(m / 4096).max(1)
        } else {
            1
        };
        let chunk_size = m.div_ceil(num_chunks);
        let active_chunks = m.div_ceil(chunk_size);
        let chunk_lens: Vec<usize> = (0..active_chunks)
            .map(|ci| chunk_size.min(m - ci * chunk_size))
            .collect();

        let (prefix_before, trailing_extra) = if active_chunks == 1 {
            (vec![ExactAcc::default()], vec![ExactAcc::default()])
        } else {
            let summaries: Vec<(ExactAcc, ExactAcc, bool)> =
                MorselThreadPool::global().map(active_chunks, eff, |ci| {
                    let start = ci * chunk_size;
                    let end = start + chunk_lens[ci];
                    let slice = &packed[start..end];
                    let first_k = slice[0].0;
                    let all_same = first_k == slice[slice.len() - 1].0;
                    let mut total = ExactAcc::default();
                    let mut leading = ExactAcc::default();
                    let mut in_leading = spec.is_range && !all_same;
                    for &(k, row) in slice {
                        if in_leading && k != first_k {
                            leading = total;
                            in_leading = false;
                        }
                        reader.add_exact(&mut total, row as usize);
                    }
                    if spec.is_range && all_same {
                        leading = total;
                    }
                    (total, leading, all_same)
                });
            let mut prefix_before = vec![ExactAcc::default(); active_chunks];
            let mut running = ExactAcc::default();
            for ci in 0..active_chunks {
                prefix_before[ci] = running;
                running.merge(summaries[ci].0);
            }
            let mut trailing_extra = vec![ExactAcc::default(); active_chunks];
            if spec.is_range {
                for ci in (0..active_chunks - 1).rev() {
                    let cur_last = packed[ci * chunk_size + chunk_lens[ci] - 1].0;
                    let next_first = packed[(ci + 1) * chunk_size].0;
                    if cur_last == next_first {
                        if summaries[ci + 1].2 {
                            let mut acc = summaries[ci + 1].0;
                            acc.merge(trailing_extra[ci + 1]);
                            trailing_extra[ci] = acc;
                        } else {
                            trailing_extra[ci] = summaries[ci + 1].1;
                        }
                    }
                }
            }
            (prefix_before, trailing_extra)
        };

        macro_rules! run_parallel_fill {
            ($buf:expr, $T:ty, $fill_chunk:expr) => {{
                $buf.reserve(m);
                let old_len = $buf.len();
                let chunk_bms = if active_chunks == 1 {
                    let dst = &mut $buf.spare_capacity_mut()[..m];
                    vec![($fill_chunk)(0, 0, m, dst)?]
                } else {
                    let mut rem = &mut $buf.spare_capacity_mut()[..m];
                    let mut dst_chunks: Vec<Mutex<&mut [MaybeUninit<$T>]>> =
                        Vec::with_capacity(active_chunks);
                    for &len in &chunk_lens {
                        let (head, tail) = rem.split_at_mut(len);
                        dst_chunks.push(Mutex::new(head));
                        rem = tail;
                    }
                    let results: Vec<exn::Result<Option<Bitmap>, ExecError>> =
                        MorselThreadPool::global().map(active_chunks, eff, |ci| {
                            check()?;
                            let start = ci * chunk_size;
                            let len = chunk_lens[ci];
                            let mut dst = dst_chunks[ci].lock();
                            ($fill_chunk)(ci, start, len, &mut dst)
                        });
                    drop(dst_chunks);
                    let mut bms = Vec::with_capacity(active_chunks);
                    for res in results {
                        bms.push(res?);
                    }
                    bms
                };
                // SAFETY: every chunk wrote all `len` slots in its disjoint slice of `0..m`.
                unsafe { $buf.set_len(old_len + m) };
                col.append_validity_chunks(&chunk_bms, &chunk_lens);
            }};
        }

        match spec.kind {
            PrefixKind::SumInt | PrefixKind::CountAll | PrefixKind::CountCol => {
                let frames::Output::Int(buf) = &mut col.values else {
                    unreachable!("int prefix output must be Int")
                };
                if matches!(spec.kind, PrefixKind::SumInt)
                    && let ValReader::I64(vals, None) = reader
                {
                    run_parallel_fill!(
                        buf,
                        i64,
                        |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i64>]| {
                            fill_sum_i64_indexed_non_null(
                                &packed[start..start + len],
                                vals,
                                spec.is_range,
                                prefix_before[ci],
                                trailing_extra[ci],
                                dst,
                            )?;
                            Ok::<_, exn::Exn<ExecError>>(None)
                        }
                    );
                } else {
                    run_parallel_fill!(
                        buf,
                        i64,
                        |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i64>]| {
                            let slice = &packed[start..start + len];
                            fill_exact_slice(
                                ExactSliceSpec {
                                    len,
                                    is_range: spec.is_range,
                                    initial: prefix_before[ci],
                                    trailing_extra: trailing_extra[ci],
                                    reader,
                                },
                                |i| slice[i].0,
                                |i| slice[i].1 as usize,
                                |acc| finalize_i64(acc, spec.kind),
                                dst,
                            )
                        }
                    );
                }
            }
            PrefixKind::SumUInt => {
                let frames::Output::UInt(buf) = &mut col.values else {
                    unreachable!("uint prefix output must be UInt")
                };
                run_parallel_fill!(
                    buf,
                    u64,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<u64>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            ExactSliceSpec {
                                len,
                                is_range: spec.is_range,
                                initial: prefix_before[ci],
                                trailing_extra: trailing_extra[ci],
                                reader,
                            },
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            finalize_u64,
                            dst,
                        )
                    }
                );
            }
            PrefixKind::AvgInt | PrefixKind::AvgDecimal { .. } => {
                let frames::Output::Double(buf) = &mut col.values else {
                    unreachable!("avg prefix output must be Double")
                };
                run_parallel_fill!(
                    buf,
                    f64,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<f64>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            ExactSliceSpec {
                                len,
                                is_range: spec.is_range,
                                initial: prefix_before[ci],
                                trailing_extra: trailing_extra[ci],
                                reader,
                            },
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            |acc| Ok(finalize_f64_exact(acc, spec.kind)),
                            dst,
                        )
                    }
                );
            }
            PrefixKind::SumDecimal { precision, .. } => {
                let frames::Output::Decimal(buf, ..) = &mut col.values else {
                    unreachable!("decimal prefix output must be Decimal")
                };
                run_parallel_fill!(
                    buf,
                    i128,
                    |ci: usize, start: usize, len: usize, dst: &mut [MaybeUninit<i128>]| {
                        let slice = &packed[start..start + len];
                        fill_exact_slice(
                            ExactSliceSpec {
                                len,
                                is_range: spec.is_range,
                                initial: prefix_before[ci],
                                trailing_extra: trailing_extra[ci],
                                reader,
                            },
                            |i| slice[i].0,
                            |i| slice[i].1 as usize,
                            |acc| finalize_decimal(acc, precision),
                            dst,
                        )
                    }
                );
            }
            PrefixKind::SumFloat | PrefixKind::AvgFloat => unreachable!(),
        }
    }
    Ok(())
}

/// Returns `true` when `rows` is the identity permutation `[0, 1, ..., rows.len() - 1]`.
pub(crate) fn is_identity_order(rows: &[u32]) -> bool {
    rows.iter().enumerate().all(|(i, &r)| r as usize == i)
}

/// Copies row indices out of a sorted packed slice in parallel for large partitions.
pub(crate) fn scatter_packed_rows<K: Copy + Send + Sync>(
    packed: &[(K, u32)],
    dst: &mut [u32],
    workers: usize,
) {
    let n = packed.len();
    let eff = MorselThreadPool::effective_workers(n, 16, workers);
    if eff <= 1 || n < PARALLEL_PREFIX_MIN_ROWS {
        for (d, &(_, r)) in dst[..n].iter_mut().zip(packed) {
            *d = r;
        }
        return;
    }
    let chunk_size = n.div_ceil(eff);
    let chunks: Vec<Mutex<&mut [u32]>> = dst[..n].chunks_mut(chunk_size).map(Mutex::new).collect();
    MorselThreadPool::global().scope(chunks.len(), &|ci| {
        let start = ci * chunk_size;
        let mut out = chunks[ci].lock();
        let src = &packed[start..start + out.len()];
        for (d, &(_, r)) in out.iter_mut().zip(src) {
            *d = r;
        }
    });
}
