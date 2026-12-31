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

//! Hash-aggregation parallel finalization, radix merge, and output emission.

use std::sync::Arc;

use fastant::Instant;
use goose_vector::RowVector;

use crate::MemoryReservation;
use crate::error::ExecError;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::adaptive::AdaptiveState;
use crate::operators::hash_agg::adaptive::DriverAggState;
use crate::operators::hash_agg::shared;

impl HashAggExec {
    pub fn finalize_parallel(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let t0 = Instant::now();
        let batches = self.finalize_batches(driver_states, num_drivers, batch_size)?;
        if crate::flow::is_active() {
            self.metrics
                .add_output_bytes(batches.iter().map(|b| b.decoded_bytes() as u64).sum());
        }
        self.metrics
            .add_rows_out(batches.iter().map(|b| b.num_rows as u64).sum());
        self.metrics.add_batches_out(batches.len() as u64);
        self.metrics.add_wall_ns(t0.elapsed().as_nanos() as u64);
        Ok(batches)
    }

    pub(crate) fn finalize_batches(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finalize_with_sink(driver_states, num_drivers, batch_size, None)
    }

    fn finalize_radix(
        &self,
        inputs: (Vec<DriverAggState>, Vec<MemoryReservation>),
        num_drivers: usize,
        batch_size: usize,
        sink: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::memory_pool::MemoryPool>>,
        spill: Option<&crate::operators::hash_agg::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        let params = shared::RadixFinalizeParams {
            pool,
            spill,
            stats: Some(&self.radix_finalize_stats),
            key_types: &self.key_types,
            specs: &self.agg_specs,
            radix_partitions: self.radix_partitions_count(),
            num_drivers,
            sink,
            output_schema: &self.output_schema,
            mode: &self.mode,
            batch_size,
        };
        shared::finalize_radix(inputs.0, &params, inputs.1)
    }

    pub(crate) fn finalize_with_sink(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finish_groups(
            driver_states,
            num_drivers,
            batch_size,
            sink,
            self.memory_pool.as_ref(),
            None,
        )
    }

    pub fn finish_groups(
        &self,
        driver_states: Vec<DriverAggState>,
        num_drivers: usize,
        batch_size: usize,
        sink: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::MemoryPool>>,
        spill: Option<&crate::operators::hash_agg::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        self.finish_reserved_groups(
            (driver_states, Vec::new()),
            num_drivers,
            batch_size,
            sink,
            pool,
            spill,
        )
    }

    pub(crate) fn finish_reserved_groups(
        &self,
        (driver_states, charges): (Vec<DriverAggState>, Vec<MemoryReservation>),
        num_drivers: usize,
        batch_size: usize,
        sink: Option<crate::operators::hash_agg::FinalGroupSink<'_>>,
        pool: Option<&Arc<crate::MemoryPool>>,
        spill: Option<&crate::operators::hash_agg::spill::AggSpillCoordinator>,
    ) -> exn::Result<Vec<RowVector>, ExecError> {
        if self.group_exprs.is_empty() {
            // Merging a DISTINCT set into an idle driver would replay the first
            // input in hash order. Keep one initialized row even if all are idle.
            let first = driver_states
                .iter()
                .position(DriverAggState::has_groups)
                .unwrap_or(0);
            let columns = |state| match state {
                DriverAggState::Global { accs, .. } => accs,
                _ => unreachable!("expected global aggregate state"),
            };
            let mut drivers = driver_states.into_iter().skip(first);
            let mut merged = columns(drivers.next().unwrap_or_else(|| self.new_driver_state()));
            for accs in drivers.filter(DriverAggState::has_groups).map(columns) {
                merged.merge_group_from(0, &accs, 0);
            }
            let cols = merged.emit_columns(0, 1, self.mode.clone())?;
            // The output sink charges its own batch after the driver buffers retire.
            drop(merged);
            drop(charges);
            let batch = RowVector::new_with_rows(Arc::clone(&self.output_schema), cols, 1)
                .map_err(ExecError::from_vector)?;
            if let Some(consume) = sink {
                return Ok(consume(batch)?.into_iter().collect());
            }
            return Ok(vec![batch]);
        }

        if driver_states.is_empty() {
            return Ok(vec![]);
        }

        // Fast O(num_groups) direct-index merge when all drivers stayed in compatible Perfect
        // hash states and no donor spilled; otherwise losslessly convert any Perfect states to
        // Row states before merging through the standard Radix / Adaptive finalizer.
        let mut driver_states = driver_states;
        if driver_states
            .iter()
            .any(|st| matches!(st, DriverAggState::Perfect(_)))
        {
            let all_perfect = driver_states
                .iter()
                .all(|st| matches!(st, DriverAggState::Perfect(_)));
            let no_spill = spill.is_none_or(|s| !s.has_spilled());
            if all_perfect && no_spill {
                let perfects: Vec<Box<crate::operators::hash_agg::perfect::PerfectAggState>> =
                    driver_states
                        .into_iter()
                        .map(|st| match st {
                            DriverAggState::Perfect(p) => p,
                            _ => unreachable!(),
                        })
                        .collect();
                let mut iter = perfects.iter().filter(|p| p.has_groups());
                let compatible = match iter.next() {
                    None => true,
                    Some(first) => iter.all(|other| first.compatible_with(other)),
                };
                if compatible {
                    let mut non_empty: Vec<
                        Box<crate::operators::hash_agg::perfect::PerfectAggState>,
                    > = perfects.into_iter().filter(|p| p.has_groups()).collect();
                    if non_empty.is_empty() {
                        return Ok(vec![]);
                    }
                    let mut base = non_empty.swap_remove(0);
                    for other in non_empty {
                        let ok = base.merge_from(&other);
                        debug_assert!(ok);
                    }
                    return base.emit_final_batches(
                        &self.output_schema,
                        &self.mode,
                        batch_size,
                        sink,
                    );
                }
                // Incompatible dictionaries across drivers: reconstruct `driver_states` and
                // migrate losslessly to `Row`.
                driver_states = perfects.into_iter().map(DriverAggState::Perfect).collect();
            }
            let mut converted = Vec::with_capacity(driver_states.len());
            for st in driver_states {
                match st {
                    DriverAggState::Perfect(p) => {
                        let row = p.into_row_state(self.memory_pool.as_deref())?;
                        converted.push(DriverAggState::Row(row));
                    }
                    other => converted.push(other),
                }
            }
            driver_states = converted;
        }

        let out_batches = if driver_states
            .iter()
            .any(|st| matches!(st, DriverAggState::Radix(_)))
        {
            self.finalize_radix(
                (driver_states, charges),
                num_drivers,
                batch_size,
                sink,
                pool,
                spill,
            )?
        } else {
            macro_rules! finalize_variant {
                ($variant:ident) => {
                    AdaptiveState::finalize_all(
                        (
                            driver_states
                                .into_iter()
                                .map(|st| match st {
                                    DriverAggState::$variant(s) => s,
                                    _ => unreachable!(),
                                })
                                .collect(),
                            charges,
                        ),
                        self,
                        spill,
                        num_drivers,
                        batch_size,
                        sink,
                    )?
                };
            }
            match driver_states.first() {
                Some(DriverAggState::I64(_)) => finalize_variant!(I64),
                Some(DriverAggState::Utf8(_)) => finalize_variant!(Utf8),
                Some(DriverAggState::Row(_)) => finalize_variant!(Row),
                _ => unreachable!(),
            }
        };

        Ok(out_batches)
    }
}
