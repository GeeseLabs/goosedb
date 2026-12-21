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

//! Reversed probe-side membership runtime-filter builder for semi/anti/eager-probe joins.

use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScanKeySet;
use goose_ir::Schema;
use goose_vector::BloomFilter;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::Vector;
use goose_vector::runtime_filter::RangeBlock;
use goose_vector::runtime_filter::probe_mask_for_hash;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::exchange::PreparedValue;
use crate::operators::hash_join::membership_budget;
use crate::pool::MorselThreadPool;
use crate::spill_buffer::BatchStream;

/// Build advisory membership runtime filters from a materialized left probe stream
/// to prune the opposite scan before executing the join.
#[expect(
    clippy::too_many_arguments,
    reason = "Direct operator helper decoupled from ExecutionContext"
)]
pub(crate) fn build_probe_filters(
    probe: &BatchStream,
    keys: &[(usize, String)],
    on: &[(Expr, Expr)],
    left_schema: &Schema,
    right_schema: &Schema,
    base: u64,
    is_inner: bool,
    num_drivers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
    check_cancelled: &(dyn Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RuntimeFilter>, ExecError> {
    let n = probe.num_rows();
    let mut filters = Vec::new();
    let mut filter_charge = MemoryReservation::new(memory_pool.cloned(), "RuntimeFilter");
    let selectivity = n as f64 / base.max(1) as f64;
    // An eager grouped probe already needs replayable batches, so a twofold
    // reduction can justify filtering the dimension without a new materialization.
    let ratio = if is_inner {
        2
    } else {
        crate::planner::build_side::FILTER_RATIO
    };
    if n as u64 <= base / ratio {
        for (i, name) in keys {
            let (l, r) = &on[*i];
            let dt = r.data_type(right_schema).map_err(ExecError::from)?;
            let slot = crate::planner::filter_lineage::column_index(l, left_schema);
            let budget = membership_budget(memory_pool, filter_charge.bytes());
            if let Some(slot) = slot.filter(|&slot| {
                left_schema.field(slot).data_type == dt
                    && matches!(dt, DataType::Int32 | DataType::Int64)
                    && BloomFilter::metadata_key_bytes(n, n) == 0
                    && !probe.has_disk_segments()
            }) {
                if let Some(rf) = integer_filter(
                    probe,
                    slot,
                    name,
                    &dt,
                    budget,
                    &mut filter_charge,
                    num_drivers,
                    memory_pool,
                    check_cancelled,
                )? {
                    filters.push(rf.with_selectivity(selectivity).advisory());
                }
                continue;
            }
            let scratch_bytes = n.saturating_mul(24);
            if scratch_bytes > budget {
                continue;
            }
            let mut scratch = MemoryReservation::new(memory_pool.cloned(), "RuntimeFilterScratch");
            if scratch.try_grow(scratch_bytes).is_err() {
                continue;
            }
            let mut values = Vec::with_capacity(probe.num_batches());
            let key_program = PreparedValue::new(memory_pool);
            let evaluated = probe.visit_batches(memory_pool, |batch| {
                check_cancelled()?;
                let key = if let Some(slot) = slot {
                    let column = batch.column(slot);
                    if let Vector::Dictionary(dict) = column
                        && dict.values.len() < batch.active_rows()
                    {
                        // Extract only the distinct non-null dictionary entries referenced by
                        // active rows instead of flattening duplicate rows.
                        let dict_len = dict.values.len();
                        let mut seen = vec![0u64; dict_len.div_ceil(64)];
                        let mut used = Vec::new();
                        let indices = dict.indices.as_slice();
                        for row in batch.active_indices() {
                            if dict.nulls.as_ref().is_some_and(|n| !n.is_set(row)) {
                                continue;
                            }
                            let code = indices[row] as usize;
                            if code < dict_len {
                                let bit = 1u64 << (code & 63);
                                if (seen[code >> 6] & bit) == 0 {
                                    seen[code >> 6] |= bit;
                                    used.push(code as u32);
                                }
                            }
                        }
                        dict.values.take(&used)
                    } else {
                        match batch.selection.as_ref() {
                            Some(active) if !active.is_all_selected() => {
                                column.take(&active.to_indices()).to_flat()
                            }
                            _ => column.to_flat(),
                        }
                    }
                } else {
                    key_program.eval(l, &batch.compact(), None)?.to_flat()
                };
                values.push(key);
                Ok(())
            });
            if let Err(error) = evaluated {
                if error.code == goose_ir::ErrorCode::MemoryLimitExceeded {
                    continue;
                }
                return Err(error);
            }
            if let Some(rf) = RuntimeFilter::from_key_vectors(name, &dt, &values) {
                if rf.allocated_bytes() > budget
                    || filter_charge.try_grow(rf.allocated_bytes()).is_err()
                {
                    continue;
                }
                filters.push(rf.with_selectivity(selectivity).advisory());
            }
        }
    }
    Ok(filters)
}

// Walk resident vectors twice, first for the domain and then for membership. Even
// a sparse dictionary or selection retains only its original backing allocation.
fn visit_batch_integers(batch: &RowVector, slot: usize, mut observe: impl FnMut(i64)) {
    #[inline]
    fn visit_slice<T: Copy + Into<i64>>(
        slice: &[T],
        nulls: Option<&goose_vector::Bitmap>,
        sel: Option<&goose_vector::SelectivityVector>,
        observe: &mut impl FnMut(i64),
    ) {
        match (nulls, sel) {
            (None, None) => {
                for &v in slice {
                    observe(v.into());
                }
            }
            (Some(valid), None) => {
                for row in valid.iter_set_bits() {
                    observe(slice[row].into());
                }
            }
            (None, Some(sel)) => {
                for row in sel.iter_selected() {
                    observe(slice[row].into());
                }
            }
            (Some(valid), Some(sel)) => {
                for row in sel.iter_selected() {
                    if valid.is_set(row) {
                        observe(slice[row].into());
                    }
                }
            }
        }
    }
    let column = batch.column(slot);
    match column {
        Vector::Flat(FlatVector::Int64 { values, nulls }) => {
            visit_slice(
                values.as_slice(),
                nulls.as_ref(),
                batch.selection.as_ref(),
                &mut observe,
            );
        }
        Vector::Flat(FlatVector::Int32 { values, nulls }) => {
            visit_slice(
                values.as_slice(),
                nulls.as_ref(),
                batch.selection.as_ref(),
                &mut observe,
            );
        }
        _ => {
            for value in batch
                .active_indices()
                .filter_map(|row| super::witness::integer(column, row))
            {
                observe(value);
            }
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "Direct operator helper decoupled from ExecutionContext"
)]
pub fn integer_filter(
    probe: &BatchStream,
    slot: usize,
    name: &str,
    dt: &DataType,
    budget: usize,
    charge: &mut MemoryReservation,
    num_drivers: usize,
    memory_pool: Option<&Arc<MemoryPool>>,
    check_cancelled: &(dyn Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    if budget < BloomFilter::estimated_bytes(0) {
        return Ok(None);
    }
    let n = probe.num_rows();
    let workers = num_drivers.max(1);
    let resident = probe.memory_batches();
    let parallel = resident
        .as_ref()
        .is_some_and(|b| b.len() >= 2 && n >= 16_384 && workers >= 2);

    let (min, max) = if let (true, Some(batches)) = (parallel, resident.as_ref()) {
        let extrema = MorselThreadPool::global().map(
            batches.len(),
            workers.min(batches.len()),
            |bi| -> exn::Result<(i64, i64), ExecError> {
                check_cancelled()?;
                let (mut lo, mut hi) = (i64::MAX, i64::MIN);
                visit_batch_integers(&batches[bi], slot, |v| {
                    lo = lo.min(v);
                    hi = hi.max(v);
                });
                Ok((lo, hi))
            },
        );
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        for res in extrema {
            let (blo, bhi) = res?;
            lo = lo.min(blo);
            hi = hi.max(bhi);
        }
        (lo, hi)
    } else {
        let (mut lo, mut hi) = (i64::MAX, i64::MIN);
        probe.visit_batches(memory_pool, |batch| {
            check_cancelled()?;
            visit_batch_integers(&batch, slot, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
            });
            Ok(())
        })?;
        (lo, hi)
    };
    if min > max {
        return Ok(Some(RuntimeFilter::empty(name)));
    }
    let span = i128::from(max) - i128::from(min);
    let exact = goose_vector::exact_bitset_allowed_with_budget(span, n, budget);
    let bytes = if exact {
        (span as usize + 1).div_ceil(64) * 8
    } else {
        // The mask of a blocked Bloom addresses a power-of-two word count.
        BloomFilter::estimated_bytes(n).min(1 << budget.ilog2())
    };
    if charge.try_grow(bytes).is_err() {
        return Ok(None);
    }
    let word_count = bytes / 8;
    let fill_exact = |words: &mut [u64]| -> exn::Result<(), ExecError> {
        if let (true, Some(batches)) = (parallel, resident.as_ref()) {
            let atomics = AtomicU64::from_mut_slice(words);
            let results = MorselThreadPool::global().map(
                batches.len(),
                workers.min(batches.len()),
                |bi| -> exn::Result<(), ExecError> {
                    check_cancelled()?;
                    visit_batch_integers(&batches[bi], slot, |v| {
                        let offset = v.abs_diff(min) as usize;
                        let mask = 1u64 << (offset % 64);
                        let word = &atomics[offset / 64];
                        if word.load(Ordering::Relaxed) & mask == 0 {
                            word.fetch_or(mask, Ordering::Relaxed);
                        }
                    });
                    Ok(())
                },
            );
            for res in results {
                res?;
            }
        } else {
            probe.visit_batches(memory_pool, |batch| {
                check_cancelled()?;
                visit_batch_integers(&batch, slot, |v| {
                    let offset = v.abs_diff(min) as usize;
                    words[offset / 64] |= 1u64 << (offset % 64);
                });
                Ok(())
            })?;
        }
        Ok(())
    };
    if exact {
        let mut words = vec![0u64; word_count];
        fill_exact(&mut words)?;
        return Ok(Some(RuntimeFilter::from_exchange_keys(
            &Field::new(name, dt.clone(), true),
            &ScanKeySet {
                slot,
                base: min,
                max,
                is_bloom: false,
                words: Arc::new(words),
            },
        )));
    }

    let fill_bloom = |words: &mut [u64], rb: Option<RangeBlock>| -> exn::Result<(), ExecError> {
        let mask_len = words.len() - 1;
        if let (true, Some(batches)) = (parallel, resident.as_ref()) {
            let atomics = AtomicU64::from_mut_slice(words);
            let results = MorselThreadPool::global().map(
                batches.len(),
                workers.min(batches.len()),
                |bi| -> exn::Result<(), ExecError> {
                    check_cancelled()?;
                    visit_batch_integers(&batches[bi], slot, |v| {
                        let h = goose_ir::hash::hash_u64(v as u64);
                        let (idx, mask) = if let Some(rb) = rb {
                            let Some(idx) = rb.block_index(v) else {
                                return;
                            };
                            (idx, probe_mask_for_hash(h))
                        } else {
                            ((h as usize) & mask_len, probe_mask_for_hash(h))
                        };
                        let word = &atomics[idx];
                        if word.load(Ordering::Relaxed) & mask != mask {
                            word.fetch_or(mask, Ordering::Relaxed);
                        }
                    });
                    Ok(())
                },
            );
            for res in results {
                res?;
            }
        } else {
            probe.visit_batches(memory_pool, |batch| {
                check_cancelled()?;
                visit_batch_integers(&batch, slot, |v| {
                    if let Some(rb) = rb {
                        if let Some(idx) = rb.block_index(v) {
                            let h = goose_ir::hash::hash_u64(v as u64);
                            words[idx] |= probe_mask_for_hash(h);
                        }
                    } else {
                        BloomFilter::insert_block_hash(words, goose_ir::hash::hash_u64(v as u64));
                    }
                });
                Ok(())
            })?;
        }
        Ok(())
    };

    let mut words = vec![0u64; word_count];
    if let Some(rb) = RangeBlock::try_new(min, max, word_count) {
        fill_bloom(&mut words, Some(rb))?;
        if BloomFilter::range_blocks_healthy(&words) {
            let capacity = (word_count as u64).saturating_mul(64).max(1);
            let occupied: u64 = words.iter().map(|w| u64::from(w.count_ones())).sum();
            let sel = (occupied as f64 / capacity as f64).powi(3);
            let bloom = BloomFilter::from_built_blocks(words, Some(rb));
            if let Some(rf) = RuntimeFilter::from_int_domain(name, dt, min, max, None, sel) {
                return Ok(rf.with_bloom(bloom));
            }
            return Ok(None);
        }
        words.fill(0);
    }
    fill_bloom(&mut words, None)?;
    Ok(Some(RuntimeFilter::from_exchange_keys(
        &Field::new(name, dt.clone(), true),
        &ScanKeySet {
            slot,
            base: min,
            max,
            is_bloom: true,
            words: Arc::new(words),
        },
    )))
}
