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

//! Exact runtime-filter elision and existence-only integer bitset hash-join builders.

use std::sync::Arc;

use fastant::Instant;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_vector::Bitmap;
use goose_vector::BloomFilter;
use goose_vector::EXACT_BITSET_MAX_SPAN;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::RuntimeFilterKind;
use parking_lot::Mutex;

use crate::ExecError;
use crate::FastPathSwitches;
use crate::MemoryPool;
use crate::MemoryReservation;
use crate::OperatorMetrics;
use crate::operators::hash_join::ExactRfTarget;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::build::BuildCharge;
use crate::operators::hash_join::build::BuildKeyStats;
use crate::operators::hash_join::build::KeyMemory;
use crate::operators::hash_join::build::PreparedFilter;
use crate::operators::hash_join::build::PreparedValue;
use crate::operators::hash_join::build::optional_build;
use crate::operators::hash_join::filter::IntKeyChunk;
use crate::operators::hash_join::filter::IntKeySource;
use crate::operators::hash_join::filter::fill_exact_bitset_chunks;
use crate::operators::hash_join::filter::visit_int_chunk;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::rf_memory_budget_from_pool;
use crate::pool::MorselThreadPool;

fn try_build_typed_exact_rf(
    batches: &[RowVector],
    build_key_expr: &Expr,
    join_type: JoinType,
    probe_col: (&str, &DataType),
    estimated_selectivity: f64,
    metrics: &Arc<OperatorMetrics>,
    charge: &mut MemoryReservation,
) -> exn::Result<Option<RuntimeFilter>, ExecError> {
    let (probe_col_name, probe_col_type) = probe_col;
    let start = Instant::now();
    let rows = batches.iter().map(RowVector::active_rows).sum::<usize>();
    let budget = rf_memory_budget_from_pool(charge.pool());
    if BloomFilter::estimated_bytes(rows) > budget {
        return Ok(None);
    }
    let scratch = rows.saturating_mul(16);
    let max_filter = BloomFilter::estimated_bytes(rows)
        .saturating_mul(4)
        .max(8192)
        .min(((EXACT_BITSET_MAX_SPAN as usize) + 1).div_ceil(8))
        .min(budget);
    if charge
        .try_resize(scratch.saturating_add(max_filter))
        .is_err()
    {
        return Ok(None);
    }
    let program = PreparedValue::new(charge.pool());
    let memory = KeyMemory::new(charge.pool());
    let vectors = batches
        .iter()
        .filter(|b| b.active_rows() > 0)
        .map(|b| {
            let key = memory.eval(b, || program.eval(build_key_expr, &b.compact(), None))?;
            memory
                .charge
                .lock()
                .try_grow(crate::operators::window::flatten_workspace_bytes(&key))?;
            key.try_to_flat_shared().map_err(ExecError::from_vector)
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(rf) = RuntimeFilter::from_key_vectors_with_budget(
        probe_col_name,
        probe_col_type,
        &vectors,
        budget,
    )
    .filter(RuntimeFilter::is_exact) else {
        charge.clear();
        return Ok(None);
    };
    if join_type == JoinType::Inner {
        let valid = vectors
            .iter()
            .map(|v| v.nulls().map_or(v.len(), Bitmap::count_ones))
            .sum::<usize>();
        let distinct = match &rf.kind {
            RuntimeFilterKind::Empty => 0,
            RuntimeFilterKind::Int {
                width: goose_vector::IntFilterWidth::Int64,
                membership: goose_vector::IntMembership::Exact(set),
                ..
            } => set.cardinality(),
            _ => {
                charge.clear();
                return Ok(None);
            }
        };
        if valid != distinct {
            charge.clear();
            return Ok(None);
        }
    }
    metrics.add_rows_in(rows as u64);
    metrics.add_wall_ns(start.elapsed().as_nanos() as u64);
    charge.try_resize(rf.allocated_bytes())?;
    Ok(Some(rf.with_selectivity(estimated_selectivity)))
}

pub(crate) struct ExistenceBitsetSpec<'a> {
    pub(crate) build_schema: &'a Arc<Schema>,
    pub(crate) build_key_expr: &'a Expr,
    pub(crate) join_type: JoinType,
    pub(crate) null_eq: bool,
    pub(crate) host: Option<&'a Arc<goose_ir::GlobalContext>>,
}

#[derive(Clone, Copy)]
pub(crate) struct ExistenceBitsetBudgets {
    pub(crate) drivers: usize,
    pub(crate) max_direct_bytes: usize,
    pub(crate) input_bytes: usize,
    pub(crate) flow_build_bytes: u64,
    pub(crate) rf_memory_budget: usize,
}

/// Builds an existence-only exact integer bitset lookup for residual-free `LeftSemi` /
/// `LeftAnti` joins directly from incoming build batches, bypassing `compact_batches_fast`,
/// `build_pruned_right_batch`, `concat_column_fast`, and hash bucket/chain allocation.
/// Returns `Ok(None)` when the key is not a supported integer type or its domain is too
/// sparse for a compact bitset, allowing the caller to fall back to the general hash table.
pub(crate) fn try_build_existence_int_bitset(
    batches: &[RowVector],
    spec: ExistenceBitsetSpec<'_>,
    budgets: ExistenceBitsetBudgets,
    memory_pool: &Option<Arc<MemoryPool>>,
    metrics: &Arc<OperatorMetrics>,
    reservation: &mut BuildCharge<'_>,
    t0: Instant,
) -> exn::Result<Option<HashJoinTable>, ExecError> {
    let ExistenceBitsetSpec {
        build_schema,
        build_key_expr,
        join_type,
        null_eq,
        host,
    } = spec;
    let ExistenceBitsetBudgets {
        drivers,
        max_direct_bytes,
        input_bytes,
        flow_build_bytes,
        rf_memory_budget,
    } = budgets;
    let Ok(key_dt) = build_key_expr.data_type(build_schema) else {
        return Ok(None);
    };
    if !matches!(
        key_dt,
        DataType::Int32 | DataType::Date32 | DataType::Int64 | DataType::TimestampMicros
    ) {
        return Ok(None);
    }
    let total_active: usize = batches.iter().map(RowVector::active_rows).sum();
    if total_active == 0 {
        return Ok(None);
    }

    let program = PreparedValue::new(memory_pool.as_ref());
    let memory = KeyMemory::new(memory_pool.as_ref());
    let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
        if b.active_rows() == 0 {
            return Ok(Some((None, i64::MAX, i64::MIN, 0)));
        }
        let kv = memory.eval(b, || program.eval(build_key_expr, b, b.selection.as_ref()))?;
        if kv.data_type() != key_dt {
            return Ok(None);
        }
        let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
        let chunk = IntKeyChunk::new(
            IntKeySource::Vector(&kv),
            b.selection.as_ref(),
            0..b.num_rows,
        );
        if visit_int_chunk(&chunk, false, |v| {
            lo = lo.min(v);
            hi = hi.max(v);
            cnt += 1;
            true
        })
        .is_none()
        {
            return Ok(None);
        }
        Ok(Some((Some(kv), lo, hi, cnt)))
    };

    let use_parallel_scan =
        batches.len() >= 2 && MorselThreadPool::effective_workers(total_active, 8, drivers) > 1;
    let batch_stats: Vec<BuildKeyStats> = if use_parallel_scan {
        MorselThreadPool::current().map(batches.len(), drivers.min(batches.len()), |bi| {
            eval_batch_minmax(&batches[bi])
        })
    } else {
        batches.iter().map(eval_batch_minmax).collect()
    };

    let mut eval_keys = Vec::with_capacity(batches.len());
    let mut min_k = i64::MAX;
    let mut max_k = i64::MIN;
    let mut valid_cnt = 0usize;
    for (bi, stat) in batch_stats.into_iter().enumerate() {
        let Some((kv, lo, hi, cnt)) = stat? else {
            return Ok(None);
        };
        if cnt > 0 {
            min_k = min_k.min(lo);
            max_k = max_k.max(hi);
            valid_cnt += cnt;
            eval_keys.push((
                kv.expect("non-empty batch key"),
                batches[bi].selection.clone(),
            ));
        }
    }

    let empty_batch = RowVector::empty(Arc::new(Schema::empty()));
    let placeholder_res = MemoryReservation::new(None, "Placeholder");
    let null_matches = null_eq && valid_cnt < total_active;
    if valid_cnt == 0 {
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        let index = if null_matches {
            Lookup::null_only_existence(key_dt, total_active)
        } else {
            Lookup::empty_existence(total_active)
        };
        return Ok(Some(HashJoinTable {
            build_batch: empty_batch,
            tuple_store: None,
            right_col_map: None,
            has_duplicate_keys: null_matches && total_active > 1,
            index: Some(index),
            composite_bloom: None,
            range: None,
            probe_programs: Default::default(),
            probe_pool: memory_pool.clone(),
            residual: PreparedFilter::new(memory_pool.as_ref()),
            rf_reservation: Mutex::new(MemoryReservation::new(
                memory_pool.clone(),
                "RuntimeFilter",
            )),
            rf_pool: memory_pool.clone(),
            build_key_col: None,
            matched_build: Vec::new(),
            unmatched_build: None,
            drivers,
            rf_memory_budget,
            host: host.cloned(),
            fast_paths: FastPathSwitches::default(),
            join_type,
            metrics: Arc::clone(metrics),
            _reservation: placeholder_res,
        }));
    }

    let Some(bitset_bytes) = crate::operators::hash_join::lookup::existence_bitset_bytes(
        min_k.abs_diff(max_k),
        valid_cnt,
        max_direct_bytes,
    ) else {
        return Ok(None);
    };

    reservation.resize(input_bytes.saturating_add(bitset_bytes))?;
    let parallel_fill = use_parallel_scan && eval_keys.len() >= 2 && valid_cnt >= 16_384;

    let chunks: Vec<_> = eval_keys
        .iter()
        .map(|(kv, sel)| IntKeyChunk::new(IntKeySource::Vector(kv), sel.as_ref(), 0..kv.len()))
        .collect();
    let Some(words) =
        fill_exact_bitset_chunks(&chunks, (min_k, max_k), false, false, parallel_fill, None)
    else {
        let _ = reservation.resize(input_bytes);
        return Ok(None);
    };

    if flow_build_bytes != 0 {
        metrics.add_bytes_in(flow_build_bytes);
    }
    metrics.add_rows_in(total_active as u64);
    metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
    Ok(Some(HashJoinTable {
        build_batch: empty_batch,
        tuple_store: None,
        right_col_map: None,
        has_duplicate_keys: (null_matches && total_active - valid_cnt > 1)
            || valid_cnt > words.iter().map(|w| w.count_ones() as usize).sum::<usize>(),
        index: Some(Lookup::from_int_bitset(
            min_k,
            max_k,
            key_dt,
            Arc::new(words),
            total_active,
            null_matches,
        )),
        composite_bloom: None,
        range: None,
        probe_programs: Default::default(),
        probe_pool: memory_pool.clone(),
        residual: PreparedFilter::new(memory_pool.as_ref()),
        rf_reservation: Mutex::new(MemoryReservation::new(memory_pool.clone(), "RuntimeFilter")),
        rf_pool: memory_pool.clone(),
        build_key_col: None,
        matched_build: Vec::new(),
        unmatched_build: None,
        drivers,
        rf_memory_budget,
        host: host.cloned(),
        fast_paths: FastPathSwitches::default(),
        join_type,
        metrics: Arc::clone(metrics),
        _reservation: placeholder_res,
    }))
}

impl HashJoinTable {
    #[cfg(feature = "test-utils")]
    pub fn try_build_exact_rf_only(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
        metrics: &Arc<OperatorMetrics>,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        let mut charge = MemoryReservation::new(None, "RuntimeFilter");
        Self::try_build_reserved_exact_rf(
            batches,
            build_key_expr,
            join_type,
            ExactRfTarget {
                probe_col_name,
                probe_col_type,
                estimated_selectivity,
            },
            metrics,
            &mut charge,
        )
    }

    pub fn try_build_reserved_exact_rf(
        batches: &[RowVector],
        build_key_expr: &Expr,
        join_type: JoinType,
        target: ExactRfTarget<'_>,
        metrics: &Arc<OperatorMetrics>,
        charge: &mut MemoryReservation,
    ) -> exn::Result<Option<RuntimeFilter>, ExecError> {
        let ExactRfTarget {
            probe_col_name,
            probe_col_type,
            estimated_selectivity,
        } = target;
        if matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            && matches!(
                probe_col_type,
                DataType::TimestampMicros | DataType::Decimal(..)
            )
        {
            let result = optional_build(try_build_typed_exact_rf(
                batches,
                build_key_expr,
                join_type,
                (probe_col_name, probe_col_type),
                estimated_selectivity,
                metrics,
                charge,
            ))?;
            if result.is_none() {
                charge.clear();
            }
            return Ok(result);
        }
        if !matches!(join_type, JoinType::Inner | JoinType::LeftSemi)
            || !matches!(
                probe_col_type,
                DataType::Int32 | DataType::Date32 | DataType::Int64
            )
        {
            return Ok(None);
        }

        let t0 = Instant::now();
        let total_active: usize = batches.iter().map(|b| b.active_rows()).sum();
        if total_active == 0 {
            metrics.add_rows_in(0);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let probe_is_i32 = matches!(probe_col_type, DataType::Int32 | DataType::Date32);
        let check_unique = join_type == JoinType::Inner;

        let program = PreparedValue::new(charge.pool());
        let memory = KeyMemory::new(charge.pool());
        let eval_batch_minmax = |b: &RowVector| -> BuildKeyStats {
            if b.active_rows() == 0 {
                return Ok(Some((None, i64::MAX, i64::MIN, 0)));
            }
            let kv = memory.eval(b, || program.eval(build_key_expr, b, b.selection.as_ref()))?;
            if (kv.data_type() == DataType::Date32) != (*probe_col_type == DataType::Date32)
                || !matches!(
                    kv.data_type(),
                    DataType::Int32 | DataType::Date32 | DataType::Int64
                )
            {
                return Ok(None);
            }
            let (mut lo, mut hi, mut cnt) = (i64::MAX, i64::MIN, 0usize);
            let chunk = IntKeyChunk::new(
                IntKeySource::Vector(&kv),
                b.selection.as_ref(),
                0..b.num_rows,
            );
            if visit_int_chunk(&chunk, probe_is_i32, |v| {
                lo = lo.min(v);
                hi = hi.max(v);
                cnt += 1;
                true
            })
            .is_none()
            {
                return Ok(None);
            }
            Ok(Some((Some(kv), lo, hi, cnt)))
        };

        let use_parallel = batches.len() >= 2
            && MorselThreadPool::effective_workers(
                total_active,
                8,
                MorselThreadPool::current().num_workers(),
            ) > 1;
        let batch_stats: Vec<BuildKeyStats> = if use_parallel {
            MorselThreadPool::current().map(
                batches.len(),
                MorselThreadPool::current().num_workers(),
                |bi| eval_batch_minmax(&batches[bi]),
            )
        } else {
            batches.iter().map(eval_batch_minmax).collect()
        };

        let mut eval_keys = Vec::with_capacity(batches.len());
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut valid_cnt = 0usize;
        for (bi, stat) in batch_stats.into_iter().enumerate() {
            let Some((kv, lo, hi, cnt)) = optional_build(stat)? else {
                return Ok(None);
            };
            if cnt > 0 {
                min_k = min_k.min(lo);
                max_k = max_k.max(hi);
                valid_cnt += cnt;
                eval_keys.push((
                    kv.expect("non-empty batch key"),
                    batches[bi].selection.clone(),
                ));
            }
        }

        if valid_cnt == 0 {
            metrics.add_rows_in(total_active as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Some(RuntimeFilter::empty(probe_col_name)));
        }

        let span = (max_k as i128) - (min_k as i128);
        let budget = rf_memory_budget_from_pool(charge.pool());
        if !goose_vector::exact_bitset_allowed_with_budget(span, valid_cnt, budget) {
            // A chained single-integer lookup retains a packed u64 per row
            // (Storage::DomainU64) as well as the buckets and next links.
            // Credit only valid rows and exclude key buffers and build scratch.
            let lookup_bytes = crate::operators::hash_join::hash_bucket_count(valid_cnt)
                .ok()
                .map_or(0, |slots| {
                    slots.saturating_mul(size_of::<u32>()).saturating_add(
                        valid_cnt.saturating_mul(size_of::<u32>() + size_of::<u64>()),
                    )
                });
            if (span + 1 + 63) / 64 * 8 > budget.min(lookup_bytes) as i128 {
                return Ok(None);
            }
        }

        let num_words = ((span as usize) + 1).div_ceil(64);
        if charge.try_resize(num_words.saturating_mul(8)).is_err() {
            return Ok(None);
        }
        let chunks: Vec<_> = eval_keys
            .iter()
            .map(|(kv, sel)| IntKeyChunk::new(IntKeySource::Vector(kv), sel.as_ref(), 0..kv.len()))
            .collect();
        let Some(bitset) = fill_exact_bitset_chunks(
            &chunks,
            (min_k, max_k),
            probe_is_i32,
            check_unique,
            use_parallel,
            None,
        ) else {
            charge.clear();
            return Ok(None);
        };
        let Some(rf) = RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            min_k,
            max_k,
            Some(bitset.into()),
            estimated_selectivity,
        ) else {
            charge.clear();
            return Ok(None);
        };
        metrics.add_rows_in(total_active as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Some(rf))
    }
}
