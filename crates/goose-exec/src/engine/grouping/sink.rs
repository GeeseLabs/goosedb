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
    fn ingest(&mut self, batch: &RowVector, flow_bytes: Option<u64>) -> exn::Result<(), ExecError> {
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
        use crate::operators::hash_agg::HashAggMode;
        use crate::operators::hash_agg::Ingest;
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
        self.maybe_early_spill_radix()
    }

    /// Proactively spills buffered `DriverRadixStage` chunks when the shared memory pool
    /// drops below 25% headroom, preventing raw unstaged radix buffers from saturating host
    /// RAM before hitting the hard pool ceiling.
    fn maybe_early_spill_radix(&mut self) -> exn::Result<(), ExecError> {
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
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        let DriverAggState::Radix(stage) = state else {
            return Ok(());
        };
        if stage.sealed_bytes() > 0 {
            if let Err(error) = spill.spill_radix_sealed(stage) {
                self.state = Err((*error).clone());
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

    fn ingest_partial_batch(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        let state = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        self.exec
            .ingest_partial_batch(state, batch, Some(&mut self.reservation))?;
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
        self.maybe_early_spill_radix()
    }

    fn spill_groups(&mut self, work: Option<&mut SpillWork>) -> exn::Result<(), ExecError> {
        let spill = self.spill.as_ref().expect("registered aggregate can spill");
        let current = self.state.as_mut().map_err(|e| exn::Exn::new(e.clone()))?;
        let state = std::mem::replace(current, self.exec.new_driver_state());
        if let Err(error) = spill.spill_driver_state(state, &mut self.reservation, work) {
            self.state = Err((*error).clone());
            return Err(error);
        }
        self.reservation.clear();
        Ok(())
    }
}

impl SpillConsumer for Mutex<AggregateDriver> {
    fn reclaimable_bytes(&self) -> usize {
        let driver = self.lock();
        if driver.state.as_ref().is_ok_and(DriverAggState::has_groups) {
            driver.reservation.releasable_charge()
        } else {
            0
        }
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut driver = self.lock();
        if !driver
            .state
            .as_ref()
            .map_err(|e| exn::Exn::new(e.clone()))?
            .has_groups()
        {
            return Ok(0);
        }
        let freed = driver.reservation.releasable_charge();
        driver.spill_groups(Some(work))?;
        Ok(freed)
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
        let driver = AggregateDriver {
            state: Ok(exec.new_driver_state()),
            exec,
            spill,
            reservation: MemoryReservation::new(pool.clone(), "HashAggExec"),
        };
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    /// Creates a local `AggregateSink` without registering a `SpillRegistration` with
    /// `SpillArbiter` (used when owned inside an outer `SpillConsumer` such as `FusedAggDriver`
    /// to avoid nested `arbitration.lock()` re-entrancy).
    pub(crate) fn new_unregistered(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        let driver = AggregateDriver {
            state: Ok(exec.new_driver_state()),
            exec,
            spill,
            reservation: MemoryReservation::new(pool, "HashAggExec"),
        };
        Self::Local(Box::new(driver))
    }

    pub(crate) fn reclaimable_bytes(&self) -> usize {
        match self {
            Self::Local(driver) => {
                if driver.state.as_ref().is_ok_and(DriverAggState::has_groups) {
                    driver.reservation.releasable_charge()
                } else {
                    0
                }
            }
            Self::Spillable(state, _) => {
                let driver = state.lock();
                if driver.state.as_ref().is_ok_and(DriverAggState::has_groups) {
                    driver.reservation.releasable_charge()
                } else {
                    0
                }
            }
        }
    }

    pub(crate) fn spill_with_work(
        &mut self,
        work: &mut SpillWork,
    ) -> exn::Result<usize, ExecError> {
        match self {
            Self::Local(driver) => {
                if driver.spill.is_none()
                    || !driver
                        .state
                        .as_ref()
                        .map_err(|e| exn::Exn::new(e.clone()))?
                        .has_groups()
                {
                    return Ok(0);
                }
                let freed = driver.reservation.releasable_charge();
                driver.spill_groups(Some(work))?;
                Ok(freed)
            }
            Self::Spillable(state, _) => {
                let mut driver = state.lock();
                if driver.spill.is_none()
                    || !driver
                        .state
                        .as_ref()
                        .map_err(|e| exn::Exn::new(e.clone()))?
                        .has_groups()
                {
                    return Ok(0);
                }
                let freed = driver.reservation.releasable_charge();
                driver.spill_groups(Some(work))?;
                Ok(freed)
            }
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

    pub fn ingest_partial(&mut self, batch: &RowVector) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(state) => state.ingest_partial_batch(batch),
            Self::Spillable(state, _) => state.lock().ingest_partial_batch(batch),
        }
    }

    pub fn flush_memory(&mut self) -> exn::Result<(), ExecError> {
        match self {
            Self::Local(driver) => {
                if driver.spill.is_none() {
                    return Ok(());
                }
                if driver
                    .state
                    .as_ref()
                    .map_err(|e| exn::Exn::new(e.clone()))?
                    .has_groups()
                {
                    driver.spill_groups(None)?;
                }
                match &driver.spill {
                    Some(spill) => spill.flush_staged(),
                    None => Ok(()),
                }
            }
            Self::Spillable(state, _) => {
                let mut driver = state.lock();
                if driver
                    .state
                    .as_ref()
                    .map_err(|e| exn::Exn::new(e.clone()))?
                    .has_groups()
                {
                    driver.spill_groups(None)?;
                }
                match &driver.spill {
                    Some(spill) => spill.flush_staged(),
                    None => Ok(()),
                }
            }
        }
    }

    pub fn finish(self) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
        let mut driver = match self {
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
        let mut state = driver.state?;
        state.finish_ingest(&mut driver.reservation)?;
        Ok((state, driver.reservation))
    }
}
