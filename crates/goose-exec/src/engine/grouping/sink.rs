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
use parking_lot::MutexGuard;

use crate::error::ExecError;
use crate::memory_pool::MemoryPool;
use crate::memory_pool::MemoryReservation;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DriverAggState;
use crate::operators::hash_agg::HashAggExec;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::Ingest;
use crate::operators::hash_agg::exec::IngestSource;
use crate::operators::hash_agg::spill::AggSpillCoordinator;
use crate::primitives::pipeline::FusedAggPlan;
use crate::primitives::pipeline::PrimitiveDriverInner;
use crate::primitives::pipeline::PrimitiveMode;
use crate::spill_arbiter::CheckCancelled;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillRegistration;
use crate::spill_arbiter::SpillWork;

/// Exactly one representation owns the groups between ingestion and finish.
pub(crate) enum DriverStateKind {
    Ordinary(DriverAggState),
    Primitive(PrimitiveDriverInner),
    /// All committed groups are on disk. Readmit a table on the next input.
    Evicted,
    Failed(ExecError),
}

impl DriverStateKind {
    fn ordinary(&mut self) -> exn::Result<&mut DriverAggState, ExecError> {
        match self {
            Self::Ordinary(state) => Ok(state),
            Self::Failed(error) => Err(error.clone().into()),
            _ => unreachable!("ordinary aggregation requires ordinary state"),
        }
    }
}

pub enum AggregateOutcome {
    Ordinary(Box<DriverAggState>, MemoryReservation),
    Primitive(PrimitiveMode, MemoryReservation),
    Evicted,
}

impl AggregateOutcome {
    pub(crate) fn into_ordinary(self) -> (DriverAggState, MemoryReservation) {
        match self {
            Self::Ordinary(state, charge) => (*state, charge),
            Self::Primitive(mode, charge) => (mode.into_global(), charge),
            Self::Evicted => unreachable!("evicted driver has no resident state"),
        }
    }
}

pub struct AggregateDriver {
    pub(crate) exec: Arc<HashAggExec>,
    pub(crate) lanes: Option<Arc<FusedAggPlan>>,
    pub(crate) state: DriverStateKind,
    pub(crate) reservation: MemoryReservation,
    pub(crate) spill: Option<Arc<AggSpillCoordinator>>,
}

impl AggregateDriver {
    pub(crate) fn ordinary(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self {
            state: DriverStateKind::Ordinary(exec.new_driver_state()),
            reservation: MemoryReservation::new(pool, "HashAggExec"),
            exec,
            lanes: None,
            spill,
        }
    }

    /// A failed transfer can leave only a prefix on disk. Retire the
    /// remaining groups and preserve the error for all later driver calls.
    pub(crate) fn fail(&mut self, error: &ExecError) {
        self.state = DriverStateKind::Failed(error.clone());
        self.reservation.clear();
    }

    pub(crate) fn check_poison(&self) -> exn::Result<(), ExecError> {
        if let DriverStateKind::Failed(err) = &self.state {
            return Err(err.clone().into());
        }
        Ok(())
    }

    pub(crate) fn ingest_ordinary(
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
        let state = self.state.ordinary()?;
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

    /// Only a denied admission leaves these groups available for direct spill.
    pub(crate) fn try_merge_groups(
        &mut self,
        keys: &RowVector,
        accs: &ColumnarAccs,
        first: usize,
    ) -> exn::Result<Ingest, ExecError> {
        let state = self.state.ordinary()?;
        let outcome = self.exec.try_ingest_source(
            state,
            keys,
            IngestSource::Groups { accs, first },
            false,
            false,
            Some(&mut self.reservation),
        )?;
        if matches!(outcome, Ingest::Applied) {
            self.charge_after_ingest()?;
        }
        Ok(outcome)
    }

    fn charge_after_ingest(&mut self) -> exn::Result<(), ExecError> {
        let state = self.state.ordinary()?;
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

    fn reclaimable_bytes(&self) -> usize {
        if self.spill.is_none() {
            return 0;
        }
        match &self.state {
            DriverStateKind::Primitive(inner) => inner.reclaimable_bytes(&self.reservation),
            DriverStateKind::Ordinary(state) if state.has_groups() => {
                self.reservation.releasable_charge()
            }
            _ => 0,
        }
    }

    fn spill_groups(&mut self, work: Option<&mut SpillWork>) -> exn::Result<(), ExecError> {
        let Some(spill) = &self.spill else {
            return Ok(());
        };
        let current = self.state.ordinary()?;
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

    pub(crate) fn flush_memory(&mut self, check: CheckCancelled<'_>) -> exn::Result<(), ExecError> {
        self.check_poison()?;
        let Some(spill) = &self.spill else {
            return Ok(());
        };
        match &self.state {
            DriverStateKind::Ordinary(state) => {
                // Explicit flush has no arbiter byte cap. Poll before taking the
                // table and after every physical write, including split frames.
                if let Err(error) = check() {
                    self.fail(&error);
                    return Err(error);
                }
                let mut work = SpillWork::explicit_flush(check);
                if state.has_groups() {
                    return self.spill_groups(Some(&mut work));
                }
                // A previous local spill can still own staged rows.
                if let Err(error) = spill.flush_staged_with(Some(&mut work)) {
                    self.fail(&error);
                    return Err(error);
                }
                Ok(())
            }
            // Only a driver registered with a pool can readmit an evicted table.
            DriverStateKind::Primitive(inner)
                if self.reservation.pool().is_some() && inner.mode.has_groups() =>
            {
                self.evict(check, None)
            }
            _ => Ok(()),
        }
    }

    pub(crate) fn finish(mut self) -> exn::Result<AggregateOutcome, ExecError> {
        match self.state {
            DriverStateKind::Ordinary(mut state) => {
                state.finish_ingest(&mut self.reservation)?;
                Ok(AggregateOutcome::Ordinary(
                    Box::new(state),
                    self.reservation,
                ))
            }
            DriverStateKind::Primitive(inner) => Ok(AggregateOutcome::Primitive(
                inner.into_mode(),
                self.reservation,
            )),
            DriverStateKind::Evicted => Ok(AggregateOutcome::Evicted),
            DriverStateKind::Failed(err) => Err(err.into()),
        }
    }
}

impl SpillConsumer for Mutex<AggregateDriver> {
    fn reclaimable_bytes(&self) -> usize {
        self.lock().reclaimable_bytes()
    }

    fn spill(&self, work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut driver = self.lock();
        driver.check_poison()?;
        let freed = driver.reclaimable_bytes();
        if freed > 0 {
            if matches!(driver.state, DriverStateKind::Primitive(_)) {
                driver.evict(work.cancellation(), Some(work))?;
            } else {
                driver.spill_groups(Some(work))?;
            }
        }
        Ok(freed)
    }
}

pub enum AggregateSink {
    Local(Box<AggregateDriver>),
    Spillable(Arc<Mutex<AggregateDriver>>, SpillRegistration),
}

impl AggregateSink {
    pub fn ordinary(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        pool: Option<Arc<MemoryPool>>,
    ) -> Self {
        Self::new(exec, spill, None, pool, &|| Ok(()))
    }

    pub(crate) fn new(
        exec: Arc<HashAggExec>,
        spill: Option<Arc<AggSpillCoordinator>>,
        lanes: Option<Arc<FusedAggPlan>>,
        pool: Option<Arc<MemoryPool>>,
        check: CheckCancelled<'_>,
    ) -> Self {
        let arbiter = spill
            .as_ref()
            .and(pool.as_ref())
            .map(|pool| &pool.spill_arbiter);
        let driver = if let Some(plan) = &lanes {
            let mut reservation = MemoryReservation::new(pool.clone(), "FusedPrimitivesAgg");
            let state = match PrimitiveDriverInner::admit(
                plan,
                &mut reservation,
                spill.as_ref().map(|_| check),
            ) {
                Ok(inner) => DriverStateKind::Primitive(inner),
                // Sink construction is infallible. Surface admission failure even on empty input.
                Err(error) => {
                    reservation.clear();
                    DriverStateKind::Failed((*error).clone())
                }
            };
            AggregateDriver {
                exec,
                lanes,
                state,
                reservation,
                spill,
            }
        } else {
            AggregateDriver::ordinary(exec, spill, pool.clone())
        };
        if matches!(driver.state, DriverStateKind::Failed(_)) {
            return Self::Local(Box::new(driver));
        }
        match arbiter {
            Some(arbiter) => {
                let state = Arc::new(Mutex::new(driver));
                let registration = arbiter.register(&state);
                Self::Spillable(state, registration)
            }
            None => Self::Local(Box::new(driver)),
        }
    }

    pub(crate) fn is_fused(&self) -> bool {
        match self {
            Self::Local(driver) => driver.lanes.is_some(),
            Self::Spillable(driver, _) => driver.lock().lanes.is_some(),
        }
    }

    fn with_driver<T>(&mut self, f: impl FnOnce(&mut AggregateDriver) -> T) -> T {
        match self {
            Self::Local(driver) => f(driver),
            Self::Spillable(driver, _) => f(&mut driver.lock()),
        }
    }

    pub fn ingest_ordinary(
        &mut self,
        batch: &RowVector,
        bytes: Option<u64>,
    ) -> exn::Result<(), ExecError> {
        self.with_driver(|driver| driver.ingest_ordinary(batch, bytes))
    }

    #[cfg(feature = "test-utils")]
    pub fn ingest(&mut self, batch: RowVector, bytes: Option<u64>) -> exn::Result<(), ExecError> {
        self.ingest_with_cancel(batch, bytes, &|| {
            crate::operators::hash_agg::spill::check_cancelled(None, None)
        })
    }

    pub(crate) fn ingest_with_cancel(
        &mut self,
        batch: RowVector,
        bytes: Option<u64>,
        check: CheckCancelled<'_>,
    ) -> exn::Result<(), ExecError> {
        let mut locked;
        let mut resumed = false;
        let (driver, lanes) = match self {
            Self::Local(d) => {
                let lanes = d.lane_input(&batch)?;
                (d.as_mut(), lanes)
            }
            Self::Spillable(owner, _) => {
                locked = owner.lock();
                let lanes = locked.lane_input(&batch)?;
                if lanes.is_some() && matches!(locked.state, DriverStateKind::Evicted) {
                    let pool = locked
                        .reservation
                        .pool()
                        .cloned()
                        .expect("registered aggregate");
                    drop(locked);
                    locked = Self::resume(owner, &pool, check)?;
                    resumed = true;
                }
                (&mut *locked, lanes)
            }
        };
        driver.ingest(batch, lanes, bytes, check)?;
        // A fused predicate can reject every row after admission. The prior
        // groups are already on disk, so release this otherwise idle table.
        if resumed
            && matches!(&driver.state, DriverStateKind::Primitive(inner) if !inner.mode.has_groups())
        {
            driver.state = DriverStateKind::Evicted;
            driver.reservation.clear();
        }
        Ok(())
    }

    /// Arbitration visits every registered driver, including this one. A refused
    /// attempt releases the lock and leaves the driver evicted. Keep the successful
    /// guard through ingestion so another driver cannot evict the new table first.
    #[cold]
    fn resume<'a>(
        owner: &'a Mutex<AggregateDriver>,
        pool: &MemoryPool,
        check: CheckCancelled<'_>,
    ) -> exn::Result<MutexGuard<'a, AggregateDriver>, ExecError> {
        let admit = move || {
            let mut guard = owner.lock();
            let driver = &mut *guard;
            debug_assert!(matches!(driver.state, DriverStateKind::Evicted));
            let inner = PrimitiveDriverInner::admit(
                driver.lanes.as_deref().expect("packed driver"),
                &mut driver.reservation,
                None,
            )?;
            driver.state = DriverStateKind::Primitive(inner);
            Ok(guard)
        };
        pool.spill_arbiter
            .readmit(admit, check)
            .inspect_err(|error| {
                owner.lock().fail(error);
            })
    }

    pub fn flush_memory(&mut self, check: CheckCancelled<'_>) -> exn::Result<(), ExecError> {
        self.with_driver(|driver| driver.flush_memory(check))
    }

    pub fn finish_ordinary(self) -> exn::Result<(DriverAggState, MemoryReservation), ExecError> {
        self.finish().map(AggregateOutcome::into_ordinary)
    }

    pub fn finish(self) -> exn::Result<AggregateOutcome, ExecError> {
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
