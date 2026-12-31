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

//! Per-driver aggregation state and its spill lifetime.
use std::sync::Arc;

use goose_ir::ErrorCode;
use goose_vector::RowVector;
use parking_lot::Mutex;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::Ingest;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillRegistration;
use crate::spill_arbiter::SpillWork;

pub struct AggregateDriver {
    exec: Arc<HashAggExec>,
    state: Result<DriverAggState, ExecError>,
    reservation: MemoryReservation,
    spill: Option<Arc<AggSpillCoordinator>>,
}

impl AggregateDriver {
    pub(crate) fn new(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            state: Ok(exec.new_driver_state()),
            exec,
            spill,
            reservation: MemoryReservation::new(pool, "HashAggExec"),
        }
    }

    /// A failed transfer can leave only a prefix on disk. Retire the
    /// remaining groups and preserve the error for all later driver calls.
    pub(crate) fn fail(&mut self, error: &ExecError) {
        self.state = Err(error.clone());
        self.reservation.clear();
    }

    pub(crate) fn check_poison(&self) -> exn::Result<(), ExecError> {
        self.state
            .as_ref()
            .map(|_| ())
            .map_err(|e| exn::Exn::new(e.clone()))
    }

    pub(crate) fn ingest(
        &mut self,
        batch: &RowVector,
        flow_bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        let _span = goose_ir::timeline::enter(|| goose_ir::timeline::Activity::Compute {
            operator: "HashAggregate",
            instance: Some(self.exec.metrics.profile_id()),
            rows: batch.active_rows(),
        });
        let _flow_op = crate::flow::enter_op(&self.exec.metrics);
        if crate::flow::is_active() {
            let bytes = flow_bytes.unwrap_or_else(|| batch.decoded_bytes() as u64);
            self.exec.metrics.add_bytes_in(bytes);
        }
        self.ingest_slice(batch, true)
    }

    fn ingest_slice(
        &mut self,
        batch: &RowVector,
        record_input: bool,
    ) -> exn::Result<(), ExecError> {
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        if let Ingest::Denied(error) = self.exec.try_ingest_batch(
            state,
            batch,
            self.exec.mode == HashAggMode::Final,
            record_input,
            true,
            Some(&mut self.reservation),
        )? {
            if self.spill.is_none() {
                return Err(error);
            }
            if state.has_groups() {
                self.spill_groups(None)?;
                return self.ingest_slice(batch, false);
            }
            if batch.num_rows <= 1 {
                return Err(error);
            }
            let mid = batch.num_rows / 2;
            self.ingest_slice(&batch.slice(0, mid), false)?;
            return self.ingest_slice(&batch.slice(mid, batch.num_rows - mid), false);
        }
        self.charge_after_ingest()
    }

    pub(crate) fn ingest_partial(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        self.exec
            .ingest_partial_batch(state, batch, Some(&mut self.reservation))?;
        self.charge_after_ingest()
    }

    fn charge_after_ingest(&mut self) -> exn::Result<(), ExecError> {
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        match state.charge_to(&mut self.reservation) {
            Err(err)
                if err.code == ErrorCode::MemoryLimitExceeded
                    && self.spill.is_some()
                    && state.has_groups() =>
            {
                return self.spill_groups(None);
            }
            Err(err) => return Err(err),
            Ok(()) => {}
        }

        // Flush sealed radix chunks below a quarter of pool headroom.
        let Some(spill) = self.spill.as_ref() else {
            return Ok(());
        };
        let Some(pool) = self.reservation.pool().filter(|p| p.is_bounded()) else {
            return Ok(());
        };
        let limit = pool.limit_bytes();
        if pool.available_bytes() >= limit / 4 {
            return Ok(());
        }
        let DriverAggState::Radix(stage) = state else {
            return Ok(());
        };
        if stage.sealed_bytes() > 0 {
            if let Err(error) = spill.spill_radix_sealed(stage) {
                self.fail(&error);
                return Err(error);
            }
            match state.charge_to(&mut self.reservation) {
                Err(err) if err.code == ErrorCode::MemoryLimitExceeded && state.has_groups() => {
                    return self.spill_groups(None);
                }
                Err(err) => return Err(err),
                Ok(()) => {}
            }
            if self
                .reservation
                .pool()
                .is_some_and(|p| p.available_bytes() >= limit / 4)
            {
                return Ok(());
            }
        }
        let spill_threshold = (limit / 16).max((4 << 20).min(limit / 4));
        if state.has_groups() && self.reservation.releasable_charge() >= spill_threshold {
            return self.spill_groups(None);
        }
        Ok(())
    }

    pub(crate) fn reclaimable_bytes(&self) -> usize {
        if self.spill.is_some() && self.state.as_ref().is_ok_and(DriverAggState::has_groups) {
            self.reservation.releasable_charge()
        } else {
            0
        }
    }

    fn spill_groups(&mut self, work: Option<&mut SpillWork>) -> exn::Result<(), ExecError> {
        let Some(spill) = &self.spill else {
            return Ok(());
        };
        let current = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        if !current.has_groups() {
            return Ok(());
        }
        let state = std::mem::replace(current, self.exec.new_driver_state());
        if let Err(error) = spill.spill_driver_state(state, &mut self.reservation, work) {
            self.fail(&error);
            return Err(error);
        }
        self.reservation.clear();
        Ok(())
    }

    pub(crate) fn spill(&mut self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let freed = self.reclaimable_bytes();
        self.spill_groups(Some(work))?;
        Ok(freed)
    }

    pub(crate) fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        self.spill_groups(None)?;
        // A failed staged write may have consumed the last copy of a group.
        if let Some(spill) = &self.spill
            && let Err(error) = spill.flush_staged()
        {
            self.fail(&error);
            return Err(error);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
        let mut state = self.state?;
        state.finish_ingest(&mut self.reservation)?;
        Ok((state, self.reservation))
    }
}

impl SpillConsumer for Mutex<AggregateDriver> {
    fn reclaimable_bytes(&self) -> usize {
        self.lock().reclaimable_bytes()
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        self.lock().spill(work)
    }
}

pub enum AggregateSink {
    Local(Box<AggregateDriver>),
    Spillable(Arc<Mutex<AggregateDriver>>, SpillRegistration),
}

impl AggregateSink {
    pub fn new(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let arbiter = spill
            .as_ref()
            .and(pool.as_ref())
            .map(|pool| &pool.spill_arbiter);
        let driver = AggregateDriver::new(exec, spill, pool.clone());
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    pub fn ingest(
        &mut self,
        batch: &RowVector,
        flow_bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(state) => state.ingest(batch, flow_bytes),
            Self::Spillable(state, _) => state.lock().ingest(batch, flow_bytes),
        }
    }

    pub fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(driver) => driver.flush_memory(),
            Self::Spillable(state, _) => state.lock().flush_memory(),
        }
    }

    pub fn finish(self) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
        let driver = match self {
            Self::Local(state) => *state,
            Self::Spillable(state, registration) => {
                drop(registration);
                Arc::into_inner(state)
                    .ok_or_else(|| {
                        ExecError::internal("Aggregate driver still referenced after detach")
                    })?
                    .into_inner()
            }
        };
        driver.finish()
    }
}
