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

//! Hash-aggregation batch ingestion, adaptive partitioning, and radix scatter.

use std::sync::Arc;

use fastant::Instant;
use goose_function::hash_vector;
use goose_ir::DataType;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

use super::super::adaptive::AdaptiveState;
use super::super::adaptive::DriverAggState;
use super::super::adaptive::TARGET_LOCAL_L2_BYTES;
use super::super::adaptive::scatter_partition_rows;
use super::super::filtered;
use super::super::packed;
use super::super::shared;
use super::super::slot::ColumnarAccs;
use super::super::slot::HashAggMode;
use super::super::table::KeyColReader;
use super::super::table::ResolvedKeyVec;
use crate::config::FastPath;
use crate::error::ExecError;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::Ingest;
use crate::operators::hash_agg::exec::AdmitFlags;
use crate::operators::hash_agg::exec::DEFAULT_RADIX_FAST_ROWS;
use crate::operators::hash_agg::exec::INITIAL_PARTITIONED_FANOUT;
use crate::operators::hash_agg::exec::IngestValues;
use crate::operators::hash_agg::exec::MID_PARTITIONED_FANOUT;
use crate::operators::hash_agg::exec::PARTITIONED_EXPAND_TO_FULL_GROUPS;
use crate::operators::hash_agg::exec::PARTITIONED_EXPAND_TO_MID_GROUPS;
use crate::operators::hash_agg::exec::RadixConfig;
use crate::operators::hash_agg::exec::batch_varlen_key_bytes;
use crate::operators::hash_agg::exec::exact_new_varlen_key_bytes;
use crate::operators::hash_agg::exec::o1_varlen_key_upper_bound;
use crate::operators::hash_agg::exec::should_use_radix_scatter_with_threshold;

impl HashAggExec {
    #[cfg(feature = "test-utils")]
    pub fn ingest_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
    ) -> exn::Result<(), ExecError> {
        self.ingest_driver_batch(state, batch, None)
    }

    #[cfg(any(feature = "test-utils", feature = "bench-internals"))]
    pub fn ingest_driver_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(
            state,
            batch,
            self.mode == HashAggMode::Final,
            true,
            true,
            retained,
        )
    }

    /// Ingests a spilled partial-state batch during Phase 2 without double-counting input metrics
    /// or promoting the single-partition hash table.
    pub fn ingest_partial_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.ingest_batch_impl(state, batch, true, false, false, retained)
    }

    fn ingest_i64(
        &self,
        adaptive: &mut AdaptiveState<super::super::table::I64KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        adaptive.check_group_capacity(active_n)?;
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        match adaptive {
            AdaptiveState::Local {
                table,
                gids_buf,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                table.probe_integer_batch(flat, None, active_indices, gids_buf);
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    flat.nulls(),
                    false,
                    num_parts,
                );
                for ((table, gids), rows) in partitions.iter_mut().zip(part_gids).zip(part_rows) {
                    if !rows.is_empty() {
                        table.probe_integer_batch(flat, Some(hash_buf), rows, gids);
                        values_in.update_accs(&mut table.accs, gids, rows)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn ingest_utf8(
        &self,
        adaptive: &mut AdaptiveState<super::super::table::Utf8KeyStore>,
        key_vec: &Vector,
        active_n: usize,
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
    ) -> exn::Result<(), ExecError> {
        adaptive.check_group_capacity(active_n)?;
        let large_slab_headroom =
            super::super::table::StringArena::headroom(self.memory_pool.as_deref());
        let flat_holder;
        let flat = match key_vec {
            Vector::Flat(f) => f,
            _ => {
                flat_holder = key_vec.to_flat();
                &flat_holder
            }
        };
        let FlatVector::Utf8 { nulls, .. } = flat else {
            unreachable!()
        };
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                table.probe_utf8_batch(
                    flat,
                    super::super::table::Utf8ProbeCtx {
                        hashes: hash_buf,
                        selected: (!active_indices.is_empty()).then_some(active_indices),
                        check_nulls: true,
                        headroom: large_slab_headroom,
                        active_partitions: self.configured_drivers.max(1),
                    },
                    gids_buf,
                );
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                hash_buf.resize(num_rows, 0);
                hash_vector(key_vec, hash_buf, false);
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    nulls.as_ref(),
                    false,
                    num_parts,
                );
                for p in 0..num_parts {
                    let rows = &part_rows[p];
                    if rows.is_empty() {
                        continue;
                    }
                    let tbl = &mut partitions[p];
                    let gids = &mut part_gids[p];
                    tbl.probe_utf8_batch(
                        flat,
                        super::super::table::Utf8ProbeCtx {
                            hashes: hash_buf,
                            selected: Some(rows),
                            check_nulls: p == 0,
                            headroom: large_slab_headroom,
                            active_partitions: self
                                .configured_drivers
                                .max(1)
                                .saturating_mul(num_parts),
                        },
                        gids,
                    );
                    values_in.update_accs(&mut tbl.accs, gids, rows)?;
                }
                Ok(())
            }
        }
    }

    fn ingest_row(
        &self,
        adaptive: &mut AdaptiveState<super::super::table::RowKeyStore>,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
        values_in: &IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let active_n = if active_indices.is_empty() {
            num_rows
        } else {
            active_indices.len()
        };
        adaptive.check_group_capacity(active_n)?;
        if let AdaptiveState::Local {
            table,
            gids_buf,
            rows_seen,
            ..
        } = adaptive
            && self.fast_paths.enabled(FastPath::AggDictionaryPairs)
            && table
                .dictionary_pairs(key_vecs, active_indices, active_n, gids_buf)
                .is_some()
        {
            self.fast_paths.record(FastPath::AggDictionaryPairs);
            *rows_seen += active_n;
            return values_in.update_accs(&mut table.accs, gids_buf, active_indices);
        }
        let resolved: Vec<ResolvedKeyVec<'_>> =
            key_vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        match adaptive {
            AdaptiveState::Local {
                table,
                hash_buf,
                gids_buf,
                rows_seen,
            } => {
                *rows_seen += active_n;
                let static_layout = packed::Layout::static_fixed(&self.key_types);
                let reuse = table.keys.batch_scratch.take();
                let packed = if let Some(layout) = static_layout {
                    let batch = packed::Packed::batch_static(layout, &readers, num_rows, reuse);
                    batch.fill_hashes(hash_buf);
                    Some(batch)
                } else {
                    hash_buf.resize(num_rows, 0);
                    for (ki, kv) in key_vecs.iter().enumerate() {
                        goose_function::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                    }
                    packed::Packed::batch(
                        std::slice::from_ref(table),
                        &readers,
                        hash_buf.len(),
                        reuse,
                    )
                };
                table.keys.prepare_batch_readers(
                    &readers,
                    super::super::table::StringArena::headroom(self.memory_pool.as_deref()),
                );
                gids_buf.clear();
                gids_buf.reserve(active_n);
                if packed.is_none() {
                    table.reserve_probe_slots(retained.as_deref_mut());
                }
                table.probe_batch(
                    packed.as_ref(),
                    &readers,
                    hash_buf,
                    active_indices,
                    gids_buf,
                );
                table.keys.batch_scratch = packed;
                values_in.update_accs(&mut table.accs, gids_buf, active_indices)
            }
            AdaptiveState::Partitioned {
                partitions,
                hash_buf,
                part_rows,
                part_gids,
                rows_seen,
                ..
            } => {
                *rows_seen += active_n;
                let static_layout = packed::Layout::static_fixed(&self.key_types);
                let reuse = partitions[0].keys.batch_scratch.take();
                let packed = if let Some(layout) = static_layout {
                    let batch = packed::Packed::batch_static(layout, &readers, num_rows, reuse);
                    batch.fill_hashes(hash_buf);
                    Some(batch)
                } else {
                    hash_buf.resize(num_rows, 0);
                    for (ki, kv) in key_vecs.iter().enumerate() {
                        goose_function::hash_key_column(kv, hash_buf, ki, key_vecs.len());
                    }
                    packed::Packed::batch(partitions, &readers, hash_buf.len(), reuse)
                };
                let num_parts = partitions.len();
                scatter_partition_rows(
                    part_rows,
                    hash_buf,
                    active_indices,
                    num_rows,
                    None,
                    false,
                    num_parts,
                );
                for p in 0..num_parts {
                    if !part_rows[p].is_empty() {
                        part_gids[p].clear();
                        partitions[p].keys.prepare_batch_readers(
                            &readers,
                            super::super::table::StringArena::headroom(self.memory_pool.as_deref()),
                        );
                        if packed.is_none() {
                            partitions[p].reserve_probe_slots(retained.as_deref_mut());
                        }
                        partitions[p].probe_batch(
                            packed.as_ref(),
                            &readers,
                            hash_buf,
                            &part_rows[p],
                            &mut part_gids[p],
                        );
                        values_in.update_accs(
                            &mut partitions[p].accs,
                            &part_gids[p],
                            &part_rows[p],
                        )?;
                    }
                }
                partitions[0].keys.batch_scratch = packed;
                Ok(())
            }
        }
    }

    fn ingest_radix(
        &self,
        state: &mut DriverAggState,
        key_vecs: &[Vector],
        active_indices: &[usize],
        num_rows: usize,
        values_in: IngestValues,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let DriverAggState::Radix(stage) = state else {
            unreachable!()
        };
        let arg_vecs: Vec<Option<Vector>> = match values_in {
            IngestValues::Final(partials) => partials.into_iter().map(Some).collect(),
            IngestValues::Raw { args, .. } => args
                .into_iter()
                .map(|a| match a {
                    filtered::Argument::Ordinary(v) => v,
                    filtered::Argument::Extended {
                        selected: None,
                        value,
                        extra: None,
                        order_keys,
                    } if order_keys.is_empty() => match value {
                        filtered::Value::Column(vector) => Some(vector),
                        filtered::Value::Literal(v) => Some(Vector::new_constant(v, num_rows)),
                        filtered::Value::Compact { .. } => {
                            unreachable!("a compact argument requires a selection")
                        }
                    },
                    _ => unreachable!("unsupported radix argument"),
                })
                .collect(),
        };
        if !packed::fill_static_hashes_with_scratch(
            &self.key_types,
            key_vecs,
            &mut stage.hash_buf,
            &mut stage.packed_scratch,
        ) {
            stage.hash_buf.resize(num_rows, 0);
            for (ki, kv) in key_vecs.iter().enumerate() {
                goose_function::hash_key_column(kv, &mut stage.hash_buf, ki, key_vecs.len());
            }
        }
        stage.scatter_batch(key_vecs, &arg_vecs, active_indices, num_rows)?;
        // Bounded external aggregation can flush these raw pieces directly. An
        // eager duplicate-tail fold would build a second table before spill admission.
        if let Some(radix) = &self.radix
            && !radix.keep_for_spill
            && stage.duplicate_tail(active_indices)
        {
            let staged = std::mem::replace(state, self.new_driver_state());
            let partial = self.partial_state_schema();
            let params = shared::RadixFinalizeParams {
                pool: None,
                spill: None,
                stats: None,
                key_types: &self.key_types,
                specs: &self.agg_specs,
                radix_partitions: radix.partitions,
                num_drivers: 1,
                sink: None,
                output_schema: &partial,
                mode: &HashAggMode::Partial,
                batch_size: 1024,
            };
            let batches = shared::finalize_radix(vec![staged], &params, Vec::new())?;
            for batch in batches {
                self.ingest_partial_batch(state, &batch, retained.as_deref_mut())?;
            }
            state.promote_if_needed(self.initial_partition_count(), 0);
            state.mark_radix_decided();
        }
        Ok(())
    }

    #[inline]
    pub fn initial_partition_count(&self) -> usize {
        // DISTINCT and holistic aggregates hold per-group heap state (e.g., distinct sets):
        // keep full fanout on promotion to avoid moving sets during repartitioning or shrinking
        // Phase-2 merge parallelism.
        if self
            .agg_specs
            .iter()
            .any(|s| s.capabilities().needs_raw_spill)
        {
            return self.num_partitions;
        }
        self.num_partitions.min(INITIAL_PARTITIONED_FANOUT)
    }

    fn maybe_expand_partitions(&self, state: &mut DriverAggState) {
        let stats = match state {
            DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => Some((
                partitions.len(),
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
            )),
            _ => None,
        };
        let Some((cur_parts, groups)) = stats else {
            return;
        };
        if cur_parts >= self.num_partitions {
            return;
        }
        if self.memory_pool.as_ref().is_some_and(|p| {
            if !p.is_bounded() {
                return false;
            }
            let available = p.available_bytes();
            available < TARGET_LOCAL_L2_BYTES * 4
                || (available < p.limit_bytes() / 2 && available < state.approx_memory_bytes())
        }) {
            return;
        }
        let target = if groups >= PARTITIONED_EXPAND_TO_FULL_GROUPS {
            self.num_partitions
        } else if cur_parts < MID_PARTITIONED_FANOUT
            && self.num_partitions >= MID_PARTITIONED_FANOUT
            && groups >= PARTITIONED_EXPAND_TO_MID_GROUPS
        {
            MID_PARTITIONED_FANOUT
        } else {
            return;
        };
        state.repartition_to(target);
    }

    #[inline]
    fn is_fast_radix_candidate(radix: &RadixConfig, groups: usize, rows_seen: usize) -> bool {
        rows_seen >= DEFAULT_RADIX_FAST_ROWS
            && radix.min_decision_rows > 0
            && (groups as f64) / (rows_seen as f64) >= radix.fast_unique_ratio
    }

    pub fn radix_finalize_note(&self) -> Option<String> {
        self.radix_finalize_stats.note()
    }

    pub(in crate::operators) fn radix_finalize_stats(&self) -> &shared::RadixFinalizeStats {
        &self.radix_finalize_stats
    }

    pub(crate) fn key_types(&self) -> &[DataType] {
        &self.key_types
    }

    pub(crate) fn radix_partitions_count(&self) -> usize {
        self.radix.as_ref().map_or(0, |r| r.partitions)
    }

    pub(crate) fn supports_copartitioned_radix(&self) -> bool {
        !self.group_exprs.is_empty()
            && !self.needs_raw_spill()
            && self
                .agg_specs
                .iter()
                .all(|s| s.supports_radix_staging(false))
    }

    pub(crate) fn set_shared_radix_partitions(&mut self, partitions: usize) {
        let partitions = partitions.max(2).next_power_of_two();
        if let Some(radix) = &mut self.radix {
            radix.partitions = partitions;
        }
        self.num_partitions = self.num_partitions.min(partitions).max(1);
    }

    fn maybe_promote_or_radix(&self, state: &mut DriverAggState, final_stage: bool) {
        let Some(radix) = &self.radix else {
            state.promote_if_needed(self.initial_partition_count(), self.local_spill_threshold);
            self.maybe_expand_partitions(state);
            return;
        };
        // Step 1: exit Local once L2 budget or group threshold is exceeded (or earlier
        // under a tight memory limit if uniqueness already justifies Radix).
        let local_stats = match state {
            DriverAggState::I64(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Utf8(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            DriverAggState::Row(AdaptiveState::Local {
                table, rows_seen, ..
            }) => Some((table.num_groups, *rows_seen)),
            _ => None,
        };
        if let Some((groups, rows_seen)) = local_stats {
            let mem = state.approx_memory_bytes();
            let exceeds_local = groups > self.local_spill_threshold || mem > TARGET_LOCAL_L2_BYTES;
            let hit_budget = mem >= radix.probe_budget;
            if !exceeds_local && !hit_budget {
                return;
            }
            if rows_seen >= radix.min_decision_rows
                || hit_budget
                || Self::is_fast_radix_candidate(radix, groups, rows_seen)
            {
                if should_use_radix_scatter_with_threshold(
                    groups,
                    rows_seen,
                    radix.stage_row_bytes,
                    self.est_entry_bytes,
                    self.configured_drivers,
                    radix.min_unique_ratio,
                ) {
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let saved = match std::mem::replace(state, placeholder) {
                        DriverAggState::I64(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::I64(vec![table])
                        }
                        DriverAggState::Utf8(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::Utf8(vec![table])
                        }
                        DriverAggState::Row(AdaptiveState::Local { table, .. }) => {
                            shared::SavedLocal::Row(vec![table])
                        }
                        _ => unreachable!(),
                    };
                    self.fast_paths.record(FastPath::AggRadix);
                    *state = DriverAggState::Radix(Box::new(shared::DriverRadixStage::new(
                        saved,
                        rows_seen,
                        &self.key_types,
                        &radix.arg_types,
                        final_stage,
                        radix.partitions,
                    )));
                    return;
                }
                if !exceeds_local {
                    // Low-cardinality query under a tight pool: keep it compact in Local.
                    return;
                }
                state.force_promote(self.initial_partition_count());
                state.mark_radix_decided();
                self.maybe_expand_partitions(state);
                return;
            }
            state.force_promote(self.initial_partition_count());
        }

        // Step 2: one-shot radix decision gate inside Partitioned once enough rows
        // have been observed (or memory reaches radix_probe_budget).
        let part_stats = match state {
            DriverAggState::I64(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            DriverAggState::Utf8(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            DriverAggState::Row(AdaptiveState::Partitioned {
                partitions,
                rows_seen,
                radix_decided,
                ..
            }) if !*radix_decided => Some((
                partitions.iter().map(|t| t.num_groups).sum::<usize>(),
                *rows_seen,
            )),
            _ => None,
        };
        if let Some((groups, rows_seen)) = part_stats {
            if rows_seen < radix.min_decision_rows
                && state.approx_memory_bytes() < radix.probe_budget
                && !Self::is_fast_radix_candidate(radix, groups, rows_seen)
            {
                return;
            }
            if !should_use_radix_scatter_with_threshold(
                groups,
                rows_seen,
                radix.stage_row_bytes,
                self.est_entry_bytes,
                self.configured_drivers,
                radix.min_unique_ratio,
            ) {
                state.mark_radix_decided();
                self.maybe_expand_partitions(state);
                return;
            }
            let placeholder = DriverAggState::Global {
                accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                has_rows: false,
            };
            let saved = match std::mem::replace(state, placeholder) {
                DriverAggState::I64(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::I64(partitions)
                }
                DriverAggState::Utf8(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::Utf8(partitions)
                }
                DriverAggState::Row(AdaptiveState::Partitioned { partitions, .. }) => {
                    shared::SavedLocal::Row(partitions)
                }
                _ => unreachable!(),
            };
            self.fast_paths.record(FastPath::AggRadix);
            *state = DriverAggState::Radix(Box::new(shared::DriverRadixStage::new(
                saved,
                rows_seen,
                &self.key_types,
                &radix.arg_types,
                final_stage,
                radix.partitions,
            )));
            return;
        }

        self.maybe_expand_partitions(state);
    }

    pub fn ingest_batch_impl(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        final_stage: bool,
        record_input_metrics: bool,
        allow_promote: bool,
        retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        self.try_ingest_batch(
            state,
            batch,
            final_stage,
            record_input_metrics,
            allow_promote,
            retained,
        )?
        .complete()
    }

    pub fn try_ingest_batch(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        final_stage: bool,
        record_input_metrics: bool,
        allow_promote: bool,
        mut retained: Option<&mut MemoryReservation>,
    ) -> exn::Result<Ingest, ExecError> {
        let t0 = Instant::now();
        let active_n = batch.active_rows();
        if record_input_metrics {
            self.metrics.add_rows_in(active_n as u64);
            self.metrics.add_batches_in(1);
        }
        if active_n == 0 {
            self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
            return Ok(Ingest::Applied);
        }

        let num_keys = self.group_exprs.len();
        let key_vecs = if final_stage || self.positional_groups {
            batch.columns[..num_keys].to_vec()
        } else {
            self.eval_group_exprs(batch)?
        };
        self.check_payloads(&key_vecs, batch, "group key")?;

        // Dynamic first-batch activation of multi-column dictionary perfect hash (e.g. TPC-H Q01
        // `GROUP BY returnflag, linestatus`) BEFORE `index_budget::admit` so adaptive `SlotCredit`
        // is never borrowed for a state that transitions to `Perfect`.
        if !final_stage
            && self.perfect.allow_dynamic_dict
            && self.key_types.len() >= 2
            && matches!(
                state,
                DriverAggState::Row(AdaptiveState::Local { table, rows_seen: 0, .. })
                    if table.num_groups == 0
            )
            && let Some((spec, bound_dicts)) =
                super::super::perfect::PerfectDomainSpec::try_from_batch_dictionaries(
                    &self.key_types,
                    self.perfect.int_bounds.as_deref().unwrap_or(&[]),
                    &key_vecs,
                )
            && self.memory_pool.as_ref().is_none_or(|p| {
                let per_driver = spec.domain_size.saturating_mul(size_of::<u32>());
                let total = per_driver.saturating_mul(self.configured_drivers.max(1));
                total <= p.limit_bytes() / 4
            })
        {
            let perfect = super::super::perfect::PerfectAggState::new(
                spec,
                bound_dicts,
                Arc::clone(&self.agg_specs),
            );
            let initial_bytes = perfect.approx_memory_bytes();
            let fits = match retained.as_deref_mut() {
                Some(res) if res.pool().is_some() => res.try_resize(initial_bytes).is_ok(),
                _ => true,
            };
            if fits {
                self.perfect
                    .used
                    .store(true, std::sync::atomic::Ordering::Relaxed);
                *state = DriverAggState::Perfect(Box::new(perfect));
            }
        }

        // Pre-admit validation for `DriverAggState::Perfect`:
        // - If all active rows fit the perfect-hash domain, reserve expected growth in `retained`
        //   before mutating any group state (returning `Ingest::Denied` on memory pressure).
        // - If any row falls outside static bounds or carries a different dictionary, upgrade
        //   losslessly to `DriverAggState::Row` right here BEFORE `index_budget::admit`, so all
        //   prior groups remain safely in `*state` and any subsequent memory limit error returns
        //   `Ingest::Denied` for normal spill-and-retry without dropping accumulated groups.
        let mut perfect_prepacked = false;
        let mut precomputed_active_indices: Option<Vec<usize>> = None;
        let mut index_charge = None;
        if let DriverAggState::Perfect(perfect) = state {
            let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
            if let Some(res) = retained.as_deref_mut()
                && res.pool().is_some()
            {
                if sparse.is_some() {
                    let mut charge =
                        MemoryReservation::new(res.pool().cloned(), "HashAggRowIndices");
                    if let Err(error) = charge.try_grow(active_n.saturating_mul(size_of::<usize>()))
                    {
                        return Ok(Ingest::Denied(error));
                    }
                    index_charge = Some(charge);
                }
                if let Err(error) = perfect.reserve_probe(active_n, res) {
                    return Ok(Ingest::Denied(error));
                }
            }
            let mut active_indices = Vec::new();
            if let Some(selected) = sparse {
                active_indices.reserve_exact(active_n);
                active_indices.extend(selected.iter_selected());
            }
            match perfect.try_pack_slots(&key_vecs, &active_indices, batch.num_rows) {
                Ok(()) => {
                    if let Some(res) = retained.as_deref_mut()
                        && res.pool().is_some()
                    {
                        let target =
                            perfect.estimated_bytes_after_packed_slots(self.est_entry_bytes);
                        if let Err(error) = res.try_resize(target) {
                            perfect.release_probe(res);
                            return Ok(Ingest::Denied(error));
                        }
                    }
                    perfect_prepacked = true;
                    if sparse.is_some() {
                        precomputed_active_indices = Some(active_indices);
                    }
                }
                Err(_) => {
                    // The row path admits its own selection with the slot credit.
                    drop(active_indices);
                    index_charge = None;
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let DriverAggState::Perfect(prev) = std::mem::replace(state, placeholder)
                    else {
                        unreachable!()
                    };
                    let row_state = prev.into_row_state(self.memory_pool.as_deref())?;
                    *state = DriverAggState::Row(row_state);
                    if let Some(res) = retained.as_deref_mut()
                        && res.pool().is_some()
                        && let Err(error) = state.charge_to(res)
                    {
                        return Ok(Ingest::Denied(error));
                    }
                }
            }
        }

        let _varlen_credit =
            match self.admit_varlen_keys(state, &key_vecs, batch, retained.as_deref()) {
                Ok(credit) => credit,
                Err(error) => return Ok(Ingest::Denied(error)),
            };
        let mut credit = match super::super::index_budget::admit(
            state,
            &key_vecs,
            batch,
            retained.as_deref_mut(),
        ) {
            Ok(credit) => credit,
            Err(error) => return Ok(Ingest::Denied(error)),
        };
        let result = self.ingest_admitted(
            state,
            batch,
            &key_vecs,
            AdmitFlags {
                final_stage,
                perfect_prepacked,
                precomputed_active_indices,
            },
            retained.as_deref_mut(),
            index_charge
                .as_mut()
                .or_else(|| credit.as_mut().map(|c| &mut c.charge)),
        );
        if let Some(credit) = credit {
            credit.settle(state, retained.expect("metered index"))?;
        }
        drop(_varlen_credit);
        result?;
        if allow_promote {
            self.maybe_promote_or_radix(state, final_stage);
        }
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(Ingest::Applied)
    }

    /// Pre-admits out-of-line variable-length key payload bytes before `ingest_admitted`
    /// inserts into `StringArena` / `RowTupleStore`.
    ///
    /// - Fast-path skips per-row scanning and `SharedSlabs` locking whenever the pool has ample
    ///   headroom (`available >= limit / 2`) and an O(1) column-slab upper bound fits comfortably
    ///   inside `available / 4`.
    /// - Shares slab accounting (`SharedSlabs`) ONLY for flat `Utf8` columns eligible for zero-copy
    ///   `StringArena` adoption; non-adoptable columns (`Variant`, `Binary`, `Constant`,
    ///   `Dictionary`) are always reserved as private copy bytes.
    /// - On tight budgets, falls back to exact unseen distinct bytes so duplicate-heavy batches
    ///   never suffer false rejections while wide unique batches spill or subdivide before
    ///   allocating.
    fn admit_varlen_keys(
        &self,
        state: &DriverAggState,
        key_vecs: &[Vector],
        batch: &RowVector,
        retained: Option<&MemoryReservation>,
    ) -> exn::Result<Option<MemoryReservation>, ExecError> {
        let Some(pool) = retained.and_then(|r| r.pool().filter(|p| p.is_bounded()).cloned()) else {
            return Ok(None);
        };
        if !matches!(state, DriverAggState::Utf8(_) | DriverAggState::Row(_))
            || !self
                .key_types
                .iter()
                .any(|dt| matches!(dt, DataType::Utf8 | DataType::Binary | DataType::Variant))
        {
            return Ok(None);
        }
        let available = pool.available_bytes();
        if available >= pool.limit_bytes() / 2
            && o1_varlen_key_upper_bound(key_vecs, &self.key_types, batch.active_rows())
                <= available / 4
        {
            return Ok(None);
        }
        let (adoptable_bound, private_copy_bound) =
            batch_varlen_key_bytes(key_vecs, &self.key_types, batch);
        let upper_bound = adoptable_bound.saturating_add(private_copy_bound);
        if upper_bound == 0 {
            return Ok(None);
        }
        let mut credit = MemoryReservation::new(Some(pool.clone()), "HashAggVarlenKeys");
        // Only flat Utf8 columns can be adopted zero-copy by `StringArena` / `RowTupleStore`.
        // Variant, Binary, Constant, and Dictionary columns copy into arena storage and must
        // always be reserved as private bytes alongside any adoptable Utf8 slabs.
        let mut adoptable_slabs = crate::memory_pool::SharedSlabs::default();
        if adoptable_bound > 0 {
            for (col, dt) in key_vecs.iter().zip(&self.key_types) {
                if matches!(dt, DataType::Utf8)
                    && matches!(col, Vector::Flat(FlatVector::Utf8 { .. }))
                {
                    col.visit_allocations(&mut |id, size| {
                        adoptable_slabs.insert((id, size), size);
                    });
                }
            }
        }
        let slabs_total: usize = adoptable_slabs.values().copied().sum();
        let can_adopt = !adoptable_slabs.is_empty() && slabs_total <= available / 4;
        let fast_ok = if can_adopt {
            credit
                .resize_state(private_copy_bound, adoptable_slabs)
                .is_ok()
        } else {
            credit.try_grow(upper_bound).is_ok()
        };
        if fast_ok {
            return Ok(Some(credit));
        }
        let exact = exact_new_varlen_key_bytes(state, key_vecs, &self.key_types, batch);
        if exact > 0 {
            credit.try_grow(exact)?;
        }
        Ok(Some(credit))
    }

    fn ingest_admitted(
        &self,
        state: &mut DriverAggState,
        batch: &RowVector,
        key_vecs: &[Vector],
        flags: AdmitFlags,
        mut retained: Option<&mut MemoryReservation>,
        credit: Option<&mut MemoryReservation>,
    ) -> exn::Result<(), ExecError> {
        let AdmitFlags {
            final_stage,
            perfect_prepacked,
            precomputed_active_indices,
        } = flags;
        let active_n = batch.active_rows();
        if active_n == 0 {
            return Ok(());
        }
        // These arrays die before the driver measures its retained table. Split
        // after admitting the entire input so a rejected index never leaves a consumed prefix.
        let sparse = batch.selection.as_ref().filter(|s| !s.is_all_selected());
        let scratch_per_row = usize::from(sparse.is_some()) * size_of::<usize>()
            + usize::from(final_stage && matches!(state, DriverAggState::Global { .. }))
                * size_of::<u32>();
        let row_scratch = active_n.saturating_mul(scratch_per_row);
        let mut transient = if let Some(credit) = credit {
            let mut reserved = MemoryReservation::new(credit.pool().cloned(), "HashAggRowIndices");
            reserved.take_charge(credit, row_scratch)?;
            reserved
        } else {
            MemoryReservation::new(self.memory_pool.clone(), "HashAggRowIndices")
        };
        if let Err(error) = transient.try_resize(row_scratch) {
            if batch.num_rows <= 1 {
                return Err(error);
            }
            let mid = batch.num_rows / 2;
            for (offset, len) in [(0, mid), (mid, batch.num_rows - mid)] {
                let keys = key_vecs
                    .iter()
                    .map(|v| v.slice(offset, len))
                    .collect::<Vec<_>>();
                self.ingest_admitted(
                    state,
                    &batch.slice(offset, len),
                    &keys,
                    AdmitFlags {
                        final_stage,
                        perfect_prepacked: false,
                        precomputed_active_indices: None,
                    },
                    retained.as_deref_mut(),
                    None,
                )?;
            }
            return Ok(());
        }
        // ARG_MIN / ARG_MAX ranking scratch is optional: when the pool refuses
        // it, they update row at a time without any scratch, and only retained
        // state growth can ask the caller to spill.
        let grouped = !matches!(state, DriverAggState::Global { .. });
        let rank_args = final_stage
            || transient
                .try_grow(filtered::arg_scratch_bytes(
                    &self.agg_specs,
                    active_n,
                    grouped,
                ))
                .is_ok();
        let active_indices = if let Some(indices) = precomputed_active_indices {
            indices
        } else {
            let mut indices = Vec::new();
            if let Some(selected) = sparse {
                indices.reserve_exact(active_n);
                indices.extend(selected.iter_selected());
            }
            indices
        };

        if !final_stage
            && self.fast_paths.enabled(FastPath::AggFusedDecimal)
            && let Some(fused) = self
                .prepared_args
                .as_ref()
                .and_then(|p| p.fused_decimal_plan(&self.agg_specs))
        {
            match state {
                DriverAggState::Global { accs, has_rows } => {
                    if super::super::fused_decimal::try_update(
                        fused,
                        accs,
                        1,
                        batch,
                        None,
                        &active_indices,
                        active_n,
                    ) {
                        self.fast_paths.record(FastPath::AggFusedDecimal);
                        *has_rows = true;
                        return Ok(());
                    }
                }
                DriverAggState::Perfect(perfect) => {
                    let probed = if perfect_prepacked {
                        perfect.commit_packed_slots();
                        true
                    } else {
                        perfect
                            .try_probe_batch(key_vecs, &active_indices, batch.num_rows)
                            .is_ok()
                    };
                    if probed {
                        let num_groups = perfect.num_groups();
                        if super::super::fused_decimal::try_update(
                            fused,
                            &mut perfect.accs,
                            num_groups,
                            batch,
                            Some(perfect.gids_buf.as_slice()),
                            &active_indices,
                            active_n,
                        ) {
                            self.fast_paths.record(FastPath::AggFusedDecimal);
                            return Ok(());
                        }
                        let args = filtered::arguments_for_execution(
                            &self.agg_specs,
                            batch,
                            self.prepared_args.as_ref(),
                            true,
                        )?;
                        filtered::update_with(
                            &mut perfect.accs,
                            active_n,
                            Some(&perfect.gids_buf),
                            &active_indices,
                            &args,
                            rank_args,
                        );
                        return Ok(());
                    }
                }
                DriverAggState::Row(AdaptiveState::Local {
                    table,
                    gids_buf,
                    rows_seen,
                    ..
                }) => {
                    if table
                        .dictionary_pairs(key_vecs, &active_indices, active_n, gids_buf)
                        .is_some()
                    {
                        let num_groups = table.num_groups;
                        if super::super::fused_decimal::try_update(
                            fused,
                            &mut table.accs,
                            num_groups,
                            batch,
                            Some(gids_buf.as_slice()),
                            &active_indices,
                            active_n,
                        ) {
                            self.fast_paths.record(FastPath::AggFusedDecimal);
                            *rows_seen += active_n;
                            return Ok(());
                        }
                        let args = filtered::arguments_for_execution(
                            &self.agg_specs,
                            batch,
                            self.prepared_args.as_ref(),
                            true,
                        )?;
                        *rows_seen += active_n;
                        filtered::update_with(
                            &mut table.accs,
                            active_n,
                            Some(gids_buf),
                            &active_indices,
                            &args,
                            rank_args,
                        );
                        return Ok(());
                    }
                }
                _ => {}
            }
        }

        let num_keys = key_vecs.len();
        let raw_radix = matches!(state, DriverAggState::Radix(_));
        let values_in = if final_stage {
            IngestValues::Final(
                batch.columns[num_keys..]
                    .iter()
                    .map(|v| match v {
                        Vector::Flat(_) | Vector::Constant(_) => v.clone(),
                        _ => Vector::Flat(v.to_flat()),
                    })
                    .collect(),
            )
        } else {
            IngestValues::Raw {
                args: filtered::arguments_for_execution(
                    &self.agg_specs,
                    batch,
                    self.prepared_args.as_ref().filter(|_| match state {
                        DriverAggState::Global { accs, .. } => {
                            super::super::filtered::has_headroom(accs, active_n)
                        }
                        DriverAggState::Radix(_) => false,
                        _ => true,
                    }),
                    !raw_radix,
                )?,
                rank_args,
            }
        };
        let collapsed_key_slot: [Vector; 1];
        let mut values_in = values_in;
        let (eff_keys, eff_active_indices, eff_active_n, eff_num_rows) = if !final_stage
            && num_keys == 1
            && matches!(state, DriverAggState::I64(_) | DriverAggState::Radix(_))
            && super::super::table::integral_group_key(&self.key_types[0])
            && let IngestValues::Raw { args, rank_args } = &values_in
            && let Some((ckey, cargs, n_runs)) = super::super::run_collapse::try_collapse_i64_runs(
                &key_vecs[0],
                &self.agg_specs,
                args,
                &active_indices,
                active_n,
            ) {
            let rank_args = *rank_args;
            values_in = IngestValues::Raw {
                args: cargs,
                rank_args,
            };
            collapsed_key_slot = [ckey];
            (collapsed_key_slot.as_slice(), &[][..], n_runs, n_runs)
        } else {
            (
                key_vecs,
                active_indices.as_slice(),
                active_n,
                batch.num_rows,
            )
        };
        match state {
            DriverAggState::Global { accs, has_rows } => {
                *has_rows = true;
                let active_count = if active_indices.is_empty() {
                    batch.num_rows
                } else {
                    active_indices.len()
                };
                match &values_in {
                    IngestValues::Final(partials) => {
                        accs.merge_partials(&vec![0; active_count], &active_indices, partials)?;
                    }
                    IngestValues::Raw { args, rank_args } => {
                        filtered::update_with(
                            accs,
                            active_count,
                            None,
                            &active_indices,
                            args,
                            *rank_args,
                        );
                    }
                }
            }
            DriverAggState::I64(adaptive) => {
                self.ingest_i64(
                    adaptive,
                    &eff_keys[0],
                    eff_active_n,
                    eff_active_indices,
                    eff_num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Utf8(adaptive) => {
                self.ingest_utf8(
                    adaptive,
                    &key_vecs[0],
                    active_n,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                )?;
            }
            DriverAggState::Row(adaptive) => {
                // A metered index may grow early only against its owner's live reservation.
                // Unmetered callers can use the batch scratch without charging a pool.
                let slot_charge = retained
                    .as_deref_mut()
                    .or_else(|| self.memory_pool.is_none().then_some(&mut transient));
                self.ingest_row(
                    adaptive,
                    key_vecs,
                    &active_indices,
                    batch.num_rows,
                    &values_in,
                    slot_charge,
                )?;
            }
            DriverAggState::Perfect(perfect) => {
                if perfect_prepacked {
                    perfect.commit_packed_slots();
                    values_in.update_accs(&mut perfect.accs, &perfect.gids_buf, &active_indices)?;
                } else if perfect
                    .try_probe_batch(key_vecs, &active_indices, batch.num_rows)
                    .is_ok()
                {
                    values_in.update_accs(&mut perfect.accs, &perfect.gids_buf, &active_indices)?;
                } else {
                    // Fallback if a recursive half-split ever encounters an out-of-range row.
                    let placeholder = DriverAggState::Global {
                        accs: ColumnarAccs::new(Arc::clone(&self.agg_specs)),
                        has_rows: false,
                    };
                    let DriverAggState::Perfect(prev) = std::mem::replace(state, placeholder)
                    else {
                        unreachable!()
                    };
                    let row_state = prev.into_row_state(self.memory_pool.as_deref())?;
                    *state = DriverAggState::Row(row_state);
                    let DriverAggState::Row(adaptive) = state else {
                        unreachable!()
                    };
                    let slot_charge = retained
                        .as_deref_mut()
                        .or_else(|| self.memory_pool.is_none().then_some(&mut transient));
                    self.ingest_row(
                        adaptive,
                        key_vecs,
                        &active_indices,
                        batch.num_rows,
                        &values_in,
                        slot_charge,
                    )?;
                }
            }
            DriverAggState::Radix(_) => {
                self.ingest_radix(
                    state,
                    eff_keys,
                    eff_active_indices,
                    eff_num_rows,
                    values_in,
                    retained,
                )?;
            }
        }

        Ok(())
    }
}
