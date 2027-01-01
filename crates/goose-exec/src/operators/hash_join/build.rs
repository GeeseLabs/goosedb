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

mod payload;
mod rf;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use fastant::Instant;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::hash::TableMap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::Vector;
use parking_lot::Mutex;

use self::payload::KeyMemory;
use self::payload::RightOutputPlan;
#[cfg(feature = "test-utils")]
pub use self::payload::build_pruned_right_batch;
use self::payload::compact_batches_fast;
use self::payload::concat_column_fast;
use self::payload::concat_projected_columns_owned;
#[cfg(feature = "test-utils")]
pub use self::payload::concat_utf8_parallel;
use self::payload::deduplicated_vector_bytes;
pub use self::payload::estimate_column_concat_bytes;
use self::payload::optional_build;
#[cfg(feature = "test-utils")]
pub use self::payload::parallel_copy_slices;
use self::payload::plan_right_output_columns;
pub use self::payload::retained_key_bytes;
use self::payload::shared_string_buffer_bytes;
use self::payload::should_use_column_parallel;
use self::payload::transpose_needed_columns;
use self::rf::ExistenceBitsetBudgets;
use self::rf::ExistenceBitsetSpec;
use self::rf::try_build_existence_int_bitset;
use crate::config::FastPath;
use crate::operators::hash_join::HashJoinTable;
use crate::operators::hash_join::RF_DEFAULT_SELECTIVITY;
use crate::operators::hash_join::direct_memory_budget_for_host;
use crate::operators::hash_join::filter::IntKeyChunk;
use crate::operators::hash_join::filter::IntKeySource;
use crate::operators::hash_join::filter::visit_int_chunk;
use crate::operators::hash_join::lookup::Lookup;
use crate::operators::hash_join::rf_memory_budget_for_host;
use crate::operators::hash_join::tuple_store::TupleContainer;
use crate::operators::hash_join::tuple_store::TupleLayout;
use crate::operators::hash_join::tuple_store::estimate_tuple_container_bytes;

/// Minimum active build row count before packing a multi-column build payload into
/// `TupleContainer`. Small dimension tables (`<= 16_384` rows, including multi-batch
/// parallel scans or filtered inputs) remain columnar so downstream build-side
/// dictionary encoding and natural-key uniqueness fast paths stay active.
const TUPLE_STORE_MIN_ROWS: usize = 16_384;
use crate::config::FastPathSwitches;
use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::memory_pool::estimate_batches_bytes;
use crate::metrics::OperatorMetrics;
use crate::operators::exchange::KeyPrograms;
use crate::operators::exchange::PreparedFilter;
use crate::operators::exchange::PreparedValue;
use crate::pool::MorselThreadPool;

type BuildKeyStats = exn::Result<Option<(Option<Vector>, i64, i64, usize)>, ExecError>;

/// Configuration for building a [`HashJoinTable`] via [`HashJoinTable::build_with_spec`].
pub struct HashJoinBuildSpec<'a> {
    pub build_schema: Arc<Schema>,
    pub build_key_exprs: &'a [Expr],
    pub join_type: JoinType,
    pub right_output_indices: Option<&'a [usize]>,
    pub metrics: Arc<OperatorMetrics>,
    pub drivers: usize,
    pub memory_pool: Option<Arc<MemoryPool>>,
    pub null_equals_null: &'a [bool],
    pub fast_paths: &'a FastPathSwitches,
}

/// Probe-side column target and selectivity estimate for exact runtime-filter elision.
pub struct ExactRfTarget<'a> {
    pub probe_col_name: &'a str,
    pub probe_col_type: &'a DataType,
    pub estimated_selectivity: f64,
}

/// Caller's build-input memory reservation passed into `HashJoinTable::build_with_spec`.
///
/// Set `retained = true` when the caller keeps its own handle to `batches` (e.g., for Grace-spill
/// fallback if the in-memory build exceeds the pool limit) so transient copies and the lookup
/// table account for the pinned input buffers.
pub struct InputCharge<'a> {
    pub reservation: &'a mut MemoryReservation,
    pub retained: bool,
}

/// Borrows a collector's charge while attempting to build an index. Keeping the
/// loan reserved until success makes rollback atomic even under parallel builds.
pub(crate) struct BuildCharge<'a> {
    reservation: Option<MemoryReservation>,
    lender: Option<&'a mut MemoryReservation>,
    loan_bytes: usize,
    input_retained: bool,
}

impl<'a> BuildCharge<'a> {
    pub fn new(
        pool: Option<Arc<MemoryPool>>,
        input_charge: Option<InputCharge<'a>>,
        input_bytes: usize,
    ) -> exn::Result<Self, ExecError> {
        let mut reservation = MemoryReservation::new(pool, "HashJoinBuild");
        let (mut lender, input_retained) = match input_charge {
            Some(InputCharge {
                reservation,
                retained,
            }) => (Some(reservation), retained),
            None => (None, false),
        };
        let loan_bytes = if let Some(lender) = lender.as_deref_mut() {
            let loan = lender.bytes().min(input_bytes);
            reservation.take_charge(lender, input_bytes)?;
            loan
        } else {
            reservation.try_grow(input_bytes)?;
            0
        };
        Ok(Self {
            reservation: Some(reservation),
            lender,
            loan_bytes,
            input_retained,
        })
    }

    pub(crate) fn retains_input(&self) -> bool {
        self.input_retained
    }

    pub(crate) fn resize(&mut self, bytes: usize) -> exn::Result<(), ExecError> {
        self.reservation
            .as_mut()
            .expect("build charge")
            .try_resize(bytes.max(self.loan_bytes))
    }

    pub fn finish(mut self, bytes: usize) -> exn::Result<MemoryReservation, ExecError> {
        self.resize(bytes)?;
        self.lender = None;
        let mut reservation = self.reservation.take().expect("build charge");
        reservation.shrink(reservation.bytes().saturating_sub(bytes));
        Ok(reservation)
    }
}

impl Drop for BuildCharge<'_> {
    fn drop(&mut self) {
        if let Some(lender) = self.lender.take() {
            lender
                .take_charge(
                    self.reservation.as_mut().expect("build charge"),
                    self.loan_bytes,
                )
                .expect("restoring a held input charge cannot require new memory");
        }
    }
}

impl HashJoinTable {
    #[cfg(feature = "test-utils")]
    pub fn build(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
    ) -> exn::Result<Self, ExecError> {
        Self::build_with_drivers(
            batches,
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            MorselThreadPool::current().num_workers(),
        )
    }

    #[cfg(feature = "test-utils")]
    pub(crate) fn build_with_drivers(
        batches: Vec<RowVector>,
        build_schema: Arc<Schema>,
        build_key_exprs: &[Expr],
        join_type: JoinType,
        right_output_indices: Option<&[usize]>,
        metrics: Arc<OperatorMetrics>,
        drivers: usize,
    ) -> exn::Result<Self, ExecError> {
        let fast_paths = FastPathSwitches::default();
        Self::build_with_spec(
            batches,
            HashJoinBuildSpec {
                build_schema,
                build_key_exprs,
                join_type,
                right_output_indices,
                metrics,
                drivers,
                memory_pool: None,
                null_equals_null: &[],
                fast_paths: &fast_paths,
            },
            None,
        )
    }

    pub fn build_with_spec(
        batches: Vec<RowVector>,
        spec: HashJoinBuildSpec<'_>,
        input_charge: Option<InputCharge<'_>>,
    ) -> exn::Result<Self, ExecError> {
        let HashJoinBuildSpec {
            build_schema,
            build_key_exprs,
            join_type,
            right_output_indices,
            metrics,
            drivers,
            memory_pool,
            null_equals_null,
            fast_paths,
        } = spec;
        let memory_pool = memory_pool.map(|pool| pool.for_operator(&metrics));
        let drivers = drivers
            .max(1)
            .min(MorselThreadPool::current().num_workers());
        let t0 = Instant::now();
        if join_type.appends_subquery_value() {
            return Err(exn::Exn::new(ExecError::internal(
                "Scalar and mark joins require the subquery join executor",
            )));
        }
        let host = MemoryPool::resolve_host(memory_pool.as_ref());
        let rf_memory_budget = rf_memory_budget_for_host(memory_pool.as_ref(), host.as_deref());
        let max_direct_bytes = direct_memory_budget_for_host(memory_pool.as_ref(), host.as_deref());
        let flow_build_bytes = if crate::flow::is_active() {
            batches
                .iter()
                .map(|b| b.decoded_bytes() as u64)
                .sum::<u64>()
        } else {
            0
        };
        let input_bytes = estimate_batches_bytes(&batches);
        let mut reservation = BuildCharge::new(memory_pool.clone(), input_charge, input_bytes)?;
        if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti)
            && right_output_indices == Some(&[])
            && build_key_exprs.len() == 1
            && fast_paths.enabled(FastPath::JoinExistenceBitset)
            && let Some(table) = optional_build(try_build_existence_int_bitset(
                &batches,
                ExistenceBitsetSpec {
                    build_schema: &build_schema,
                    build_key_expr: &build_key_exprs[0],
                    join_type,
                    null_eq: null_equals_null.first().copied().unwrap_or(false),
                    host: host.as_ref(),
                },
                ExistenceBitsetBudgets {
                    drivers,
                    max_direct_bytes,
                    input_bytes,
                    flow_build_bytes,
                    rf_memory_budget,
                },
                &memory_pool,
                &metrics,
                &mut reservation,
                t0,
            ))?
        {
            let final_bytes = table.index.as_ref().map_or(0, Lookup::approx_memory_bytes);
            drop(batches);
            let final_res = reservation.finish(final_bytes)?;
            fast_paths.record(FastPath::JoinExistenceBitset);
            return Ok(Self {
                _reservation: final_res,
                fast_paths: fast_paths.clone(),
                ..table
            });
        }
        // Compaction keeps exactly the active rows. Count them first so an input
        // beyond the row-ID range fails before it is copied; a spilled partition
        // treats this overflow as a signal to split its build into chunks.
        let n = batches.iter().try_fold(0usize, |rows, batch| {
            rows.checked_add(batch.active_rows())
                .ok_or_else(|| ExecError::overflow("Hash join build row count overflow"))
        })?;
        // u32::MAX is the chain terminator and must never identify a row.
        if n > crate::operators::hash_join::EMPTY_BUCKET as usize {
            return Err(exn::Exn::new(ExecError::overflow(
                "Hash join build has too many rows for its row IDs",
            )));
        }
        let needs_compact = batches.iter().any(|b| b.selection.is_some());
        let key_ordinal = |expr: &Expr| {
            if let Expr::Column { id, .. } = expr {
                build_schema.index_of_id(*id)
            } else {
                None
            }
        };
        let build_key_col = match build_key_exprs {
            [key] => key_ordinal(key),
            _ => None,
        };
        let RightOutputPlan {
            kept_orig,
            right_col_map,
            kept_schema,
        } = plan_right_output_columns(&build_schema, right_output_indices)?;

        let needs_keys = n > 0 && join_type != JoinType::Cross;
        let key_ordinals: Vec<Option<usize>> = if needs_keys {
            build_key_exprs.iter().map(key_ordinal).collect()
        } else {
            Vec::new()
        };

        let preserves_dict_utf8 = n > 0
            && kept_orig.iter().any(|&orig| {
                build_schema.field(orig).data_type == DataType::Utf8
                    && batches
                        .iter()
                        .filter(|b| b.active_rows() > 0)
                        .all(|b| matches!(b.columns[orig], Vector::Dictionary(_)))
            });
        let has_plain_varlen_kept = n > 0
            && kept_orig
                .iter()
                .any(|&orig| match build_schema.field(orig).data_type {
                    DataType::Binary | DataType::Variant => true,
                    DataType::Utf8 => !batches
                        .iter()
                        .filter(|b| b.active_rows() > 0)
                        .all(|b| matches!(b.columns[orig], Vector::Dictionary(_))),
                    _ => false,
                });
        // Use the paged row-major TupleContainer when payload width justifies row-major
        // cache locality:
        // - Keep narrow Dictionary(Utf8) builds (<= 6 cols, no plain varlen) columnar so
        //   `concat_column_fast` preserves dictionary encoding for downstream HashAgg/Sort.
        // - Keep pure narrow fixed-width builds (<= 3 cols, no varlen) columnar where parallel
        //   primitive concat and direct array gather beat row pack/unpack.
        // - Keep small narrow varlen builds (<= 3 cols, <= 65,536 rows) columnar so build-side
        //   dictionary encoding and direct columnar gather stay active without row pack/unpack.
        const NARROW_VARLEN_COLUMNAR_MAX_ROWS: usize = 65_536;
        // Keyless probes can search the original bound columns by row ID.
        let use_tuple_store = !build_key_exprs.is_empty()
            && n > TUPLE_STORE_MIN_ROWS
            && ((kept_orig.len() >= 4
                && !(preserves_dict_utf8 && !has_plain_varlen_kept && kept_orig.len() <= 6))
                || (kept_orig.len() >= 2
                    && has_plain_varlen_kept
                    && n > NARROW_VARLEN_COLUMNAR_MAX_ROWS));

        let mut pre_eval_keys: Vec<Option<Vector>> = vec![None; key_ordinals.len()];
        let mut pre_eval_bytes = 0usize;

        let (build_batch, tuple_store_opt, extra_key_map, num_batches, mut pinned) =
            if use_tuple_store {
                // Stream input batches directly into paged row-store blocks without full-table
                // `compact_batches_fast` or columnar `concat_projected_columns_owned`.
                let non_empty: Vec<RowVector> = batches
                    .into_iter()
                    .filter(|b| b.active_rows() > 0)
                    .collect();
                let num_batches = non_empty.len();
                if needs_keys && key_ordinals.iter().any(Option::is_none) {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let pool = MorselThreadPool::current();
                    let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
                    let computed = key_ordinals
                        .iter()
                        .enumerate()
                        .filter_map(|(i, slot)| slot.is_none().then_some(i))
                        .collect::<Vec<_>>();
                    let mut seen = goose_ir::hash::TableSet::default();
                    for batch in &non_empty {
                        batch.visit_allocations(|id, _| {
                            seen.insert(id);
                        });
                    }
                    let keys = KeyPrograms::new(build_key_exprs, &build_schema)
                        .with_pool(memory_pool.as_ref());
                    for ki in computed {
                        let memory = KeyMemory::new(memory_pool.as_ref());
                        let mut parts = pool
                            .map(non_empty.len(), key_drivers, |i| {
                                let b = &non_empty[i];
                                if b.selection.is_some() {
                                    let c = b.compact();
                                    memory.eval(&c, || keys.eval_one(ki, &build_key_exprs[ki], &c))
                                } else {
                                    memory.eval(b, || keys.eval_one(ki, &build_key_exprs[ki], b))
                                }
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?;
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = parts[0].data_type();
                            let workspace = estimate_column_concat_bytes(&dt, &parts, n);
                            memory.charge.lock().try_grow(workspace)?;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(&dt, &refs, n, drivers)?
                        };
                        drop(parts);
                        let mut charge = memory.charge.into_inner();
                        let held = charge.bytes();
                        reservation
                            .reservation
                            .as_mut()
                            .expect("build charge")
                            .take_charge(&mut charge, held)?;
                        vec.visit_allocations(&mut |id, bytes| {
                            if seen.insert(id) {
                                pre_eval_bytes = pre_eval_bytes.saturating_add(bytes);
                            }
                        });
                        reservation.resize(input_bytes.saturating_add(pre_eval_bytes))?;
                        pre_eval_keys[ki] = Some(vec);
                    }
                }

                // Collect deduplicated bare-column join keys to extract alongside tuple packing.
                let mut unique_key_origs: Vec<usize> = Vec::new();
                for &ord in &key_ordinals {
                    if let Some(orig) = ord
                        && !unique_key_origs.contains(&orig)
                    {
                        unique_key_origs.push(orig);
                    }
                }

                let layout_est = TupleLayout::new(&kept_schema);
                let tuple_new_est =
                    estimate_tuple_container_bytes(&non_empty, &kept_orig, &layout_est, n, true);
                let tuple_full_est =
                    estimate_tuple_container_bytes(&non_empty, &kept_orig, &layout_est, n, false);
                let mut key_est = 0usize;
                for &orig in &unique_key_origs {
                    let col_slices: Vec<Vector> =
                        non_empty.iter().map(|b| b.columns[orig].clone()).collect();
                    key_est = key_est.saturating_add(estimate_column_concat_bytes(
                        &build_schema.field(orig).data_type,
                        &col_slices,
                        n,
                    ));
                }
                let max_batch_bytes = non_empty
                    .iter()
                    .map(RowVector::approx_memory_bytes)
                    .max()
                    .unwrap_or(0);
                let in_flight = max_batch_bytes.saturating_mul(drivers.min(num_batches));
                let pack_peak = if reservation.retains_input() {
                    // Zero-copy shared `StringBuffer`s are already charged inside `input_bytes`.
                    input_bytes
                        .saturating_add(tuple_new_est)
                        .saturating_add(key_est)
                        .saturating_add(pre_eval_bytes)
                } else {
                    input_bytes
                        .max(tuple_full_est)
                        .saturating_add(in_flight)
                        .saturating_add(key_est)
                        .saturating_add(pre_eval_bytes)
                };
                reservation.resize(pack_peak)?;

                let (tuple_store, raw_key_cols) = TupleContainer::build_from_batches(
                    non_empty,
                    &kept_orig,
                    Arc::clone(&kept_schema),
                    &unique_key_origs,
                    drivers,
                )?;

                let mut extra =
                    TableMap::with_capacity_and_hasher(unique_key_origs.len(), Default::default());
                if !unique_key_origs.is_empty() {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let key_drivers = if MorselThreadPool::effective_workers(n, 8, drivers) > 1 {
                        drivers
                    } else {
                        1
                    };
                    for (orig, mut parts) in unique_key_origs.into_iter().zip(raw_key_cols) {
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = &build_schema.field(orig).data_type;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(dt, &refs, n, key_drivers)?
                        };
                        drop(parts);
                        extra.insert(orig, vec);
                    }
                }

                // Metadata shell preserves `schema`, `columns.len()`, and `num_rows` for
                // external pipeline inspectors with zero heap allocation or input retention.
                let shell_cols = kept_schema
                    .fields
                    .iter()
                    .map(|f| Vector::new_null(f.data_type.clone(), n))
                    .collect();
                let build_batch = RowVector::new_with_rows(kept_schema, shell_cols, n)
                    .map_err(ExecError::from_vector)?;
                (
                    build_batch,
                    Some(tuple_store),
                    extra,
                    num_batches,
                    TableMap::default(),
                )
            } else {
                let compacted_extra_bytes = if needs_compact && reservation.retains_input() {
                    let est: usize = batches
                        .iter()
                        .filter(|b| b.selection.is_some())
                        .map(|b| {
                            let active = b.active_rows();
                            if b.num_rows == 0 || active == 0 {
                                0
                            } else {
                                b.approx_memory_bytes()
                                    .saturating_mul(active)
                                    .div_ceil(b.num_rows)
                            }
                        })
                        .sum();
                    reservation.resize(input_bytes.saturating_add(est))?;
                    est
                } else {
                    0
                };
                // Only original allocations can offset the Grace loan. Fresh computed
                // buffers must not hide unrelated pinned input of the same size.
                let mut pinned = TableMap::default();
                if reservation.retains_input()
                    && (build_key_exprs
                        .iter()
                        .any(|e| !matches!(e, Expr::Column { .. }))
                        || batches.iter().any(|batch| {
                            batch.columns.iter().any(|v| !matches!(v, Vector::Flat(_)))
                        }))
                {
                    for batch in &batches {
                        batch.visit_allocations(|id, bytes| {
                            pinned.insert(id, bytes);
                        });
                    }
                }
                let compacted = {
                    let _phase = goose_ir::timeline::phase("compact input");
                    compact_batches_fast(batches, drivers)
                };

                if needs_keys && key_ordinals.iter().any(Option::is_none) {
                    let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                    let pool = MorselThreadPool::current();
                    let key_drivers = MorselThreadPool::effective_workers(n, 8, drivers);
                    let computed = key_ordinals
                        .iter()
                        .enumerate()
                        .filter_map(|(i, slot)| slot.is_none().then_some(i))
                        .collect::<Vec<_>>();
                    let mut seen = goose_ir::hash::TableSet::default();
                    for batch in &compacted {
                        batch.visit_allocations(|id, _| {
                            seen.insert(id);
                        });
                    }
                    let keys = KeyPrograms::new(build_key_exprs, &build_schema)
                        .with_pool(memory_pool.as_ref());
                    let mut shared = if memory_pool.is_none()
                        && computed.len() == build_key_exprs.len()
                        && let Some(program) =
                            keys.shared_for_batches(build_key_exprs, &compacted)?
                    {
                        Some(
                            pool.map(compacted.len(), key_drivers, |i| {
                                program
                                    .eval_checked_active(&compacted[i], None)
                                    .map(Vec::into_iter)
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?,
                        )
                    } else {
                        None
                    };
                    for ki in computed {
                        let memory = KeyMemory::new(memory_pool.as_ref());
                        let mut parts = if let Some(rows) = &mut shared {
                            rows.iter_mut()
                                .map(|row| row.next().expect("one output per key"))
                                .collect()
                        } else {
                            pool.map(compacted.len(), key_drivers, |i| {
                                memory.eval(&compacted[i], || {
                                    keys.eval_one(ki, &build_key_exprs[ki], &compacted[i])
                                })
                            })
                            .into_iter()
                            .collect::<Result<Vec<_>, _>>()?
                        };
                        let vec = if parts.len() == 1 {
                            parts.pop().unwrap()
                        } else {
                            let dt = parts[0].data_type();
                            let workspace = estimate_column_concat_bytes(&dt, &parts, n);
                            memory.charge.lock().try_grow(workspace)?;
                            let refs: Vec<&Vector> = parts.iter().collect();
                            concat_column_fast(&dt, &refs, n, drivers)?
                        };
                        drop(parts);
                        let mut charge = memory.charge.into_inner();
                        let held = charge.bytes();
                        reservation
                            .reservation
                            .as_mut()
                            .expect("build charge")
                            .take_charge(&mut charge, held)?;
                        vec.visit_allocations(&mut |id, bytes| {
                            if seen.insert(id) {
                                pre_eval_bytes = pre_eval_bytes.saturating_add(bytes);
                            }
                        });
                        reservation.resize(
                            input_bytes
                                .saturating_add(compacted_extra_bytes)
                                .saturating_add(pre_eval_bytes),
                        )?;
                        pre_eval_keys[ki] = Some(vec);
                    }
                }

                let mut extra_key_cols: Vec<usize> = Vec::new();
                for &ord in &key_ordinals {
                    if let Some(orig) = ord {
                        let in_output = right_col_map
                            .as_ref()
                            .map_or(orig < build_schema.len(), |map| map[orig] != usize::MAX);
                        if !in_output && !extra_key_cols.contains(&orig) {
                            extra_key_cols.push(orig);
                        }
                    }
                }

                let num_batches = compacted.len();
                let (build_batch, extra_key_map) = if n == 0 {
                    drop(compacted);
                    (RowVector::empty(kept_schema), TableMap::default())
                } else if num_batches == 1 {
                    let single = compacted.into_iter().next().expect("single batch");
                    let build_batch = if right_col_map.is_none() {
                        single.clone()
                    } else if kept_orig.is_empty() {
                        RowVector::new_with_rows(kept_schema, vec![], n)
                            .map_err(ExecError::from_vector)?
                    } else {
                        let cols: Vec<Vector> = kept_orig
                            .iter()
                            .map(|&ci| single.columns[ci].clone())
                            .collect();
                        RowVector::new_with_rows(kept_schema, cols, n)
                            .map_err(ExecError::from_vector)?
                    };
                    let mut extra = TableMap::with_capacity_and_hasher(
                        extra_key_cols.len(),
                        Default::default(),
                    );
                    for orig in extra_key_cols {
                        extra.insert(orig, single.columns[orig].clone());
                    }
                    (build_batch, extra)
                } else {
                    let mut col_vecs = transpose_needed_columns(
                        compacted,
                        build_schema.len(),
                        &kept_orig,
                        &extra_key_cols,
                    );
                    let mut concat_bytes = 0usize;
                    let mut max_col_bytes = 0usize;
                    for &orig in kept_orig.iter().chain(extra_key_cols.iter()) {
                        let col_bytes = estimate_column_concat_bytes(
                            &build_schema.field(orig).data_type,
                            &col_vecs[orig],
                            n,
                        );
                        concat_bytes = concat_bytes.saturating_add(col_bytes);
                        max_col_bytes = max_col_bytes.max(col_bytes);
                    }
                    let use_col_parallel = !kept_orig.is_empty()
                        && should_use_column_parallel(
                            &col_vecs,
                            &kept_schema,
                            &kept_orig,
                            num_batches,
                            n,
                            drivers,
                        );
                    let concat_peak = if reservation.retains_input() {
                        let active_copy = if compacted_extra_bytes == 0 {
                            concat_bytes
                        } else if use_col_parallel {
                            compacted_extra_bytes.saturating_add(concat_bytes)
                        } else {
                            compacted_extra_bytes
                                .max(concat_bytes)
                                .saturating_add(max_col_bytes)
                        };
                        input_bytes
                            .saturating_add(active_copy)
                            .saturating_add(pre_eval_bytes)
                    } else if use_col_parallel {
                        input_bytes
                            .saturating_add(concat_bytes)
                            .saturating_add(pre_eval_bytes)
                    } else {
                        input_bytes
                            .max(concat_bytes)
                            .saturating_add(max_col_bytes)
                            .saturating_add(pre_eval_bytes)
                    };
                    reservation.resize(concat_peak)?;
                    let build_batch = {
                        let _phase = goose_ir::timeline::phase("copy build columns");
                        if kept_orig.is_empty() {
                            RowVector::new_with_rows(kept_schema, vec![], n)
                                .map_err(ExecError::from_vector)?
                        } else {
                            concat_projected_columns_owned(
                                &mut col_vecs,
                                kept_schema,
                                &kept_orig,
                                num_batches,
                                n,
                                drivers,
                            )?
                        }
                    };
                    let mut extra = TableMap::with_capacity_and_hasher(
                        extra_key_cols.len(),
                        Default::default(),
                    );
                    if !extra_key_cols.is_empty() {
                        let _keys_phase = goose_ir::timeline::phase("evaluate build keys");
                        let key_drivers = if MorselThreadPool::effective_workers(n, 8, drivers) > 1
                        {
                            drivers
                        } else {
                            1
                        };
                        for orig in extra_key_cols {
                            let dt = &build_schema.field(orig).data_type;
                            let inputs = std::mem::take(&mut col_vecs[orig]);
                            let refs: Vec<&Vector> = inputs.iter().collect();
                            let out = concat_column_fast(dt, &refs, n, key_drivers)?;
                            drop(refs);
                            drop(inputs);
                            extra.insert(orig, out);
                        }
                    }
                    drop(col_vecs);
                    (build_batch, extra)
                };
                (build_batch, None, extra_key_map, num_batches, pinned)
            };

        let matched_bytes = if crate::operators::hash_join::emits_build_after_probe(join_type) {
            n
        } else {
            0
        };
        let payload_bytes = tuple_store_opt
            .as_ref()
            .map_or_else(
                || build_batch.approx_memory_bytes(),
                TupleContainer::approx_memory_bytes,
            )
            .saturating_add(matched_bytes);
        let mut payload_ids = goose_ir::hash::TableSet::default();
        let computed_keys = pre_eval_keys.iter().any(Option::is_some);
        if let Some(tc) = &tuple_store_opt {
            tc.visit_shared_string_buffers(&mut |id, _| {
                payload_ids.insert(id);
            });
        } else if computed_keys || !pinned.is_empty() {
            build_batch.visit_allocations(|id, _| {
                payload_ids.insert(id);
            });
        }
        let mut seen = payload_ids.clone();
        let mut extra_key_bytes = 0usize;
        for key in extra_key_map.values().chain(pre_eval_keys.iter().flatten()) {
            key.visit_allocations(&mut |id, bytes| {
                if seen.insert(id) {
                    extra_key_bytes = extra_key_bytes.saturating_add(bytes);
                }
            });
        }
        // When the caller retains `batches` for Grace-spill fallback, input buffers not shared
        // with `build_batch` / `tuple_store` / `extra_key_map` remain pinned in RAM through
        // `Lookup::build_reserved`.
        let mut pinned_input_bytes = if !reservation.retains_input() {
            0
        } else if let Some(tc) = &tuple_store_opt {
            let mut shared_ids = goose_ir::hash::TableSet::default();
            let mut shared_strings = 0usize;
            tc.visit_shared_string_buffers(&mut |id, bytes| {
                if shared_ids.insert(id) {
                    shared_strings = shared_strings.saturating_add(bytes);
                }
            });
            for vec in extra_key_map.values() {
                if let Vector::Flat(
                    FlatVector::Utf8 { buffers, .. } | FlatVector::Binary { buffers, .. },
                ) = vec
                {
                    for buf in buffers.iter() {
                        buf.visit_allocation(&mut |id, bytes| {
                            if shared_ids.insert(id) {
                                shared_strings = shared_strings.saturating_add(bytes);
                            }
                        });
                    }
                }
            }
            input_bytes.saturating_sub(shared_strings)
        } else if !pinned.is_empty() {
            pinned
                .iter()
                .filter(|(id, _)| !seen.contains(*id))
                .map(|(_, bytes)| *bytes)
                .sum()
        } else if num_batches == 1 && !needs_compact {
            let reused =
                deduplicated_vector_bytes(build_batch.columns.iter().chain(extra_key_map.values()));
            input_bytes.saturating_sub(reused)
        } else {
            let shared_strings = shared_string_buffer_bytes(
                build_batch.columns.iter().chain(extra_key_map.values()),
            );
            input_bytes.saturating_sub(shared_strings)
        };
        reservation.resize(
            pinned_input_bytes
                .saturating_add(payload_bytes)
                .saturating_add(extra_key_bytes),
        )?;

        let matched_build = if crate::operators::hash_join::emits_build_after_probe(join_type) {
            crate::operators::hash_join::alloc_unmatched_flags(n, drivers)
        } else {
            Vec::new()
        };

        if !needs_keys {
            let reservation = reservation.finish(payload_bytes)?;
            if flow_build_bytes != 0 {
                metrics.add_bytes_in(flow_build_bytes);
            }
            metrics.add_rows_in(n as u64);
            metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Self {
                build_batch,
                tuple_store: tuple_store_opt,
                right_col_map,
                has_duplicate_keys: build_key_exprs.is_empty() && n > 1,
                index: None,
                composite_bloom: None,
                range: None,
                probe_programs: Default::default(),
                probe_pool: memory_pool.clone(),
                residual: PreparedFilter::new(memory_pool.as_ref()),
                rf_reservation: Mutex::new(MemoryReservation::new(
                    memory_pool.clone(),
                    "RuntimeFilter",
                )),
                rf_pool: memory_pool,
                build_key_col: None,
                matched_build,
                unmatched_build: (join_type == JoinType::RightSemi).then(|| AtomicUsize::new(n)),
                drivers,
                rf_memory_budget,
                host,
                fast_paths: fast_paths.clone(),
                join_type,
                metrics,
                _reservation: reservation,
            });
        }

        let mut build_keys = Vec::with_capacity(build_key_exprs.len());
        for (ki, ord) in key_ordinals.into_iter().enumerate() {
            if let Some(vec) = pre_eval_keys[ki].take() {
                build_keys.push(vec);
            } else {
                let orig = ord.expect("column key ordinal");
                if let Some(col) = extra_key_map.get(&orig) {
                    build_keys.push(col.clone());
                } else {
                    let slot = right_col_map.as_ref().map_or(orig, |map| map[orig]);
                    build_keys.push(build_batch.columns[slot].clone());
                }
            }
        }
        drop(extra_key_map);
        let mut shared = 0usize;
        let lookup = {
            let _phase = goose_ir::timeline::phase("construct lookup");
            let mut live = pinned_input_bytes
                .saturating_add(payload_bytes)
                .saturating_add(extra_key_bytes);
            let mut keys = Vec::with_capacity(build_keys.len());
            for key in build_keys {
                live = live.saturating_add(crate::operators::window::flatten_workspace_bytes(&key));
                reservation.resize(live)?;
                keys.push(key.try_to_flat_shared().map_err(ExecError::from_vector)?);
            }
            // Flattening can discard the key's dictionary while the caller
            // still holds it for Grace fallback. Only final allocations offset the loan.
            if !pinned.is_empty() {
                pinned.retain(|id, _| !payload_ids.contains(id));
                for key in &keys {
                    key.visit_allocations(&mut |id, _| {
                        pinned.remove(&id);
                    });
                }
                pinned_input_bytes = pinned.values().sum();
            }
            if computed_keys || tuple_store_opt.is_some() {
                for key in &keys {
                    key.visit_allocations(&mut |id, bytes| {
                        if payload_ids.remove(&id) {
                            shared = shared.saturating_add(bytes);
                        }
                    });
                }
            }
            let input_retained = reservation.retains_input();
            let reserve = |bytes: usize| {
                reservation.resize(
                    pinned_input_bytes
                        .saturating_add(payload_bytes)
                        .saturating_add(bytes.saturating_sub(shared)),
                )
            };
            // The caller retains its input only to spill it when this build does not fit.
            if input_retained {
                Lookup::build_spillable(
                    keys,
                    n,
                    drivers,
                    max_direct_bytes,
                    null_equals_null,
                    reserve,
                    fast_paths,
                )?
            } else {
                Lookup::build_reserved(
                    keys,
                    n,
                    drivers,
                    max_direct_bytes,
                    null_equals_null,
                    reserve,
                    fast_paths,
                )?
            }
        };
        let index = (!lookup.is_all_null_single_int()).then_some(lookup);
        let matchable = index.as_ref().map_or(0, Lookup::matchable_rows);
        let has_duplicate_keys = index.as_ref().is_some_and(Lookup::has_duplicate_keys);
        let unmatched_build =
            (join_type == JoinType::RightSemi).then(|| AtomicUsize::new(matchable));
        let total_table_bytes = payload_bytes.saturating_add(
            index
                .as_ref()
                .map_or(0, |i| i.approx_memory_bytes().saturating_sub(shared)),
        );
        let reservation = reservation.finish(total_table_bytes)?;
        let mut rf_reservation = MemoryReservation::new(memory_pool.clone(), "RuntimeFilter");
        let composite_bloom = if build_key_exprs.len() >= 2
            && !null_equals_null.iter().any(|&flag| flag)
            && join_type != JoinType::Cross
            && let Some(idx) = index.as_ref()
        {
            let bloom_budget = rf_memory_budget.min(
                memory_pool
                    .as_ref()
                    .map_or(usize::MAX, |p| p.available_bytes() / 4),
            );
            crate::operators::hash_join::filter::CompositeBloomFilter::try_build_from_lookup(
                idx,
                bloom_budget,
                drivers,
                &mut rf_reservation,
            )
        } else {
            None
        };
        if flow_build_bytes != 0 {
            metrics.add_bytes_in(flow_build_bytes);
        }
        metrics.add_rows_in(n as u64);
        metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Self {
            build_batch,
            tuple_store: tuple_store_opt,
            right_col_map,
            range: None,
            probe_programs: Default::default(),
            probe_pool: memory_pool.clone(),
            residual: PreparedFilter::new(memory_pool.as_ref()),
            rf_reservation: Mutex::new(rf_reservation),
            rf_pool: memory_pool,
            build_key_col,
            index,
            has_duplicate_keys,
            composite_bloom,
            matched_build,
            unmatched_build,
            drivers,
            rf_memory_budget,
            host,
            fast_paths: fast_paths.clone(),
            join_type,
            metrics,
            _reservation: reservation,
        })
    }

    /// Releases raw build key buffers no longer referenced by probe for `probe_types`
    /// (`Empty`, or `Direct`/`DomainU64`/`DomainU128` when probe types use the encoded
    /// fast path) and shrinks the pool charge. Must only be called after runtime filters
    /// for this join have been built.
    pub fn release_redundant_keys(&mut self, probe_types: &[DataType]) {
        let Some(index) = &mut self.index else {
            return;
        };
        if !index.release_redundant_keys(probe_types) {
            return;
        }
        let index_bytes = index.approx_memory_bytes();
        let next = self
            .payload_memory_bytes()
            .saturating_add(self.matched_build.len())
            .saturating_add(index_bytes);
        let cur = self._reservation.bytes();
        self._reservation.shrink(cur.saturating_sub(next));
        self._reservation.flush_slack();
    }

    /// O(1) structural check returning `(original_right_key_col, key_data_type)` when this table
    /// uses a single-integer lookup layout eligible for `Self::unique_integer_key_col`.
    pub fn single_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.single_integer_type()?;
        Some((col, dt))
    }

    /// Returns `(original_right_key_col, key_data_type)` when this table is backed by a
    /// runtime-verified unique integer key, proving every build column is
    /// functionally determined by the join key.
    pub(crate) fn unique_integer_key_col(&self) -> Option<(usize, DataType)> {
        let col = self.build_key_col?;
        let dt = self.index.as_ref()?.unique_integer_type()?;
        Some((col, dt))
    }

    #[cfg(feature = "test-utils")]
    pub fn unique_single_int_checked(&self) -> bool {
        self.index
            .as_ref()
            .is_some_and(crate::operators::hash_join::lookup::Lookup::unique_single_int_checked)
    }

    pub(crate) fn has_tuple_store(&self) -> bool {
        self.tuple_store.is_some()
    }

    /// Converts a `TupleContainer`-backed build table into columnar `build_batch` storage and
    /// clears `tuple_store`, reserving the transient peak before allocation and reconciling to
    /// steady-state `new_payload` afterwards. Returns `false` if materialization is declined
    /// (e.g. row count exceeds `u32::MAX` or memory pool budget would be exceeded).
    pub(crate) fn materialize_tuple_store_to_batch(&mut self) -> bool {
        let Some(tc) = self.tuple_store.as_ref() else {
            return true;
        };
        let n = self.build_batch.num_rows;
        let Ok(n_u32) = u32::try_from(n) else {
            return false;
        };
        let ncols = self.build_batch.columns.len();
        let old_payload = tc.approx_memory_bytes();
        // Reserve the fresh transient peak before allocating `row_ids` and `gather_columns` while
        // `tuple_store` is still live. Under `share_slabs = true`, `Utf8`/`Binary` share
        // `var_buffers` via `Arc`, while fixed/view buffers, per-column null bitmaps, and any
        // `Variant` payloads are freshly allocated.
        let fixed_est = tc.layout.fixed_bytes(n);
        let null_bitmap_est = ncols.saturating_mul(n.div_ceil(8));
        let variant_est = if tc.layout.has_variant_cols {
            old_payload.saturating_sub(fixed_est)
        } else {
            0
        };
        let transient_peak = n
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(fixed_est)
            .saturating_add(null_bitmap_est)
            .saturating_add(variant_est);
        if self._reservation.try_grow(transient_peak).is_err() {
            return false;
        }
        let slots: Vec<usize> = (0..ncols).collect();
        let row_ids: Vec<u32> = (0..n_u32).collect();
        let Ok(cols) = tc.gather_columns(&slots, &row_ids, false, true) else {
            self._reservation.shrink(transient_peak);
            return false;
        };
        drop(row_ids);
        let Ok(new_batch) = RowVector::new_with_rows(Arc::clone(&self.build_batch.schema), cols, n)
        else {
            self._reservation.shrink(transient_peak);
            return false;
        };
        let new_payload = new_batch.approx_memory_bytes();
        let held_delta = old_payload.saturating_add(transient_peak);
        if new_payload > held_delta
            && self
                ._reservation
                .try_grow(new_payload - held_delta)
                .is_err()
        {
            drop(new_batch);
            self._reservation.shrink(transient_peak);
            return false;
        }
        self.build_batch = new_batch;
        self.tuple_store = None;
        if held_delta > new_payload {
            self._reservation.shrink(held_delta - new_payload);
        }
        true
    }

    /// Materializes a single physical build column from `TupleContainer` when present.
    pub(crate) fn gather_tuple_store_column(&self, phys_col: usize) -> Option<Vector> {
        let tc = self.tuple_store.as_ref()?;
        let n = u32::try_from(self.build_batch.num_rows).ok()?;
        let row_ids: Vec<u32> = (0..n).collect();
        tc.gather_column(phys_col, &row_ids, false, true).ok()
    }

    /// Attempts to build ONLY an exact bitset (or empty) `RuntimeFilter` for an Inner or LeftSemi
    /// equijoin without allocating `buckets`, `next`, or concatenating `build_batch`.
    ///
    /// For `JoinType::Inner`, strictly verifies key uniqueness (returning `Ok(None)` immediately
    /// on any duplicate key so caller falls back to full hash table build).
    #[cfg(feature = "test-utils")]
    pub fn build_runtime_filter(
        &self,
        probe_col_name: &str,
        probe_col_type: &DataType,
        estimated_selectivity: f64,
    ) -> Option<RuntimeFilter> {
        self.build_runtime_filter_at(0, probe_col_name, probe_col_type, estimated_selectivity)
    }

    /// Builds an advisory min/max range runtime filter for a probe column constrained by a
    /// normalized residual inequality `probe_col <op> build_col` (`Lt`, `LtEq`, `Gt`, `GtEq`).
    pub fn build_residual_bound_rf(
        &self,
        build_col_idx: usize,
        op: BinaryOp,
        probe_col_name: &str,
        probe_col_type: &DataType,
    ) -> Option<RuntimeFilter> {
        if !matches!(
            self.join_type,
            JoinType::Inner | JoinType::LeftSemi | JoinType::Right | JoinType::RightSemi
        ) || !matches!(
            op,
            BinaryOp::Lt | BinaryOp::LtEq | BinaryOp::Gt | BinaryOp::GtEq
        ) {
            return None;
        }
        let phys_idx = match &self.right_col_map {
            Some(map) => *map.get(build_col_idx)?,
            None => build_col_idx,
        };
        let col_dt = self
            .build_batch
            .schema
            .fields
            .get(phys_idx)?
            .data_type
            .clone();
        let n = self.build_batch.num_rows;
        if n == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let probe_is_i32 = match (probe_col_type, &col_dt) {
            (DataType::Int32, DataType::Int32 | DataType::Int64)
            | (DataType::Date32, DataType::Date32) => true,
            (DataType::Int64, DataType::Int32 | DataType::Int64)
            | (DataType::TimestampMicros, DataType::TimestampMicros) => false,
            _ => return None,
        };

        let (min_b, max_b, valid_cnt) = if let Some(tc) = &self.tuple_store {
            tc.int_column_min_max(phys_idx)?
        } else {
            let col = self.build_batch.columns.get(phys_idx)?;
            let scan_bounds = |start: usize, end: usize| -> (i64, i64, usize) {
                let (mut min_b, mut max_b, mut cnt) = (i64::MAX, i64::MIN, 0usize);
                let chunk = IntKeyChunk::new(IntKeySource::Vector(col), None, start..end);
                visit_int_chunk(&chunk, false, |v| {
                    min_b = min_b.min(v);
                    max_b = max_b.max(v);
                    cnt += 1;
                    true
                });
                (min_b, max_b, cnt)
            };

            let bound_workers = MorselThreadPool::effective_workers(n, 8, self.drivers);
            if bound_workers > 1 {
                let chunk = n.div_ceil(bound_workers);
                let tasks = n.div_ceil(chunk);
                let parts = MorselThreadPool::current().map(tasks, bound_workers, |tid| {
                    let start = tid * chunk;
                    let end = (start + chunk).min(n);
                    scan_bounds(start, end)
                });
                parts.into_iter().fold(
                    (i64::MAX, i64::MIN, 0usize),
                    |(lo, hi, c), (plo, phi, pc)| {
                        if pc == 0 {
                            (lo, hi, c)
                        } else {
                            (lo.min(plo), hi.max(phi), c + pc)
                        }
                    },
                )
            } else {
                scan_bounds(0, n)
            }
        };

        if valid_cnt == 0 {
            return Some(RuntimeFilter::empty(probe_col_name));
        }

        let (dom_min, dom_max) = if probe_is_i32 {
            (i32::MIN as i128, i32::MAX as i128)
        } else {
            (i64::MIN as i128, i64::MAX as i128)
        };
        let (lo_128, hi_128) = match op {
            BinaryOp::Lt => (dom_min, (max_b as i128) - 1),
            BinaryOp::LtEq => (dom_min, max_b as i128),
            BinaryOp::Gt => ((min_b as i128) + 1, dom_max),
            BinaryOp::GtEq => (min_b as i128, dom_max),
            _ => return None,
        };
        let lo = lo_128.max(dom_min);
        let hi = hi_128.min(dom_max);
        if lo > hi {
            return Some(RuntimeFilter::empty(probe_col_name));
        }
        if lo == dom_min && hi == dom_max {
            return None;
        }
        RuntimeFilter::from_int_domain(
            probe_col_name,
            probe_col_type,
            lo as i64,
            hi as i64,
            None,
            RF_DEFAULT_SELECTIVITY,
        )
    }
}
