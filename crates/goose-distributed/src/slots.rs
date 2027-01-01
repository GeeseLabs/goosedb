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

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use fastant::Instant;
use goose_exec::error::ExecError;
use goose_exec::pool::DriverUsage;
use goose_ir::ErrorCode;
use goose_ir::TenantTag;
use goose_ir::WfqClock;
use goose_vector::QueryDeadline;
use parking_lot::Condvar;
use parking_lot::Mutex;

/// Stage admission is bounded by the handler pool and `host`'s execution memory budget.
pub fn worker_capacity_for_host(
    host: &goose_ir::GlobalContext,
    drivers: usize,
    stage_memory_bytes: Option<usize>,
) -> usize {
    let transport =
        crate::transport::pool_sizes(drivers.min(host.available_parallelism().max(1))).0;
    match (
        worker_memory_budget_for_host(host, stage_memory_bytes),
        stage_memory_bytes,
    ) {
        (Some(bytes), Some(per_stage)) => transport.min((bytes / per_stage.max(1)).max(1)),
        _ => transport,
    }
}

/// Stage admission is bounded by the handler pool and the worker's execution memory budget.
pub fn worker_capacity(drivers: usize, stage_memory_bytes: Option<usize>) -> usize {
    let host = goose_exec::pool::try_active_driver_host()
        .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
    worker_capacity_for_host(&host, drivers, stage_memory_bytes)
}

pub fn worker_memory_budget_for_host(
    host: &goose_ir::GlobalContext,
    stage_memory_bytes: Option<usize>,
) -> Option<usize> {
    // Default the shared worker root pool to 80% of usable host/cgroup capacity.
    // An operator who explicitly budgets more than 80% for a single stage also opts
    // into that shared pool size, while still admitting one slot and never exceeding
    // the usable capacity.
    let capacity = host.memory_capacity_bytes()?;
    let default_budget = host.default_memory_limit_bytes()?;
    Some(default_budget.max(stage_memory_bytes.unwrap_or(0).min(capacity)))
}

#[cfg(feature = "test-utils")]
pub fn worker_memory_budget(stage_memory_bytes: Option<usize>) -> Option<usize> {
    let host = goose_exec::pool::try_active_driver_host()
        .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build());
    worker_memory_budget_for_host(&host, stage_memory_bytes)
}

pub(crate) const EVENT_HISTORY: usize = 4096;

#[derive(Clone, Copy, Debug, Eq, PartialEq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
#[repr(u8)]
pub enum SlotAction {
    Requested = 1,
    Granted = 2,
    Released = 3,
    Withdrawn = 4,

    Started = 5,
    StagePublished = 6,
    StageRetired = 7,
}

#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SlotEvent {
    pub sequence: u64,
    pub elapsed_ns: u64,
    pub ticket: u64,
    pub job: u64,
    pub stage: u64,
    pub tenant: String,
    pub action: SlotAction,
    pub occupied: usize,
    pub pending: usize,
}

#[derive(Clone, Debug, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct SlotSnapshot {
    pub occupied: usize,
    pub pending: usize,
    pub elapsed_ns: u64,
    pub capacity: usize,
    pub peak: usize,
    pub conflicts: u64,
    pub events: Vec<SlotEvent>,
    pub drivers: Vec<DriverUsage>,
    pub remote_payload_bytes: u64,
    pub remote_read_ns: u64,
    pub thread_cpu_clock: bool,
}

struct Ticket {
    demand_order: u64,
    work: (u64, u64),
    started: bool,
    tenant: TenantTag,
    granted: bool,
}

struct Tenant {
    demand: usize,
    running: usize,
    tag: TenantTag,
}

pub struct State {
    pub clock: WfqClock,
    start: Instant,
    accounted: Instant,
    tenants: BTreeMap<String, Tenant>,
    tickets: BTreeMap<u64, Ticket>,
    next_demand: u64,
    next_ticket: u64,
    pub occupied: usize,
    peak: usize,
    conflicts: u64,
    sequence: u64,
    events: VecDeque<SlotEvent>,
}

impl State {
    fn account(&mut self, now: Instant) {
        let dt = now
            .duration_since(self.accounted)
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        self.accounted = now;
        for tenant in self.tenants.values().filter(|t| t.running != 0) {
            self.clock
                .charge(&tenant.tag, dt.saturating_mul(tenant.running as u64));
        }
    }

    fn event(
        &mut self,
        now: Instant,
        ticket: u64,
        work: (u64, u64),
        tenant: &TenantTag,
        action: SlotAction,
    ) {
        self.sequence += 1;
        if self.events.len() == EVENT_HISTORY {
            self.events.pop_front();
        }
        self.events.push_back(SlotEvent {
            sequence: self.sequence,
            elapsed_ns: now.duration_since(self.start).as_nanos() as u64,
            ticket,
            job: work.0,
            stage: work.1,
            tenant: tenant.id().to_owned(),
            action,
            occupied: self.occupied,
            pending: self.tickets.len() - self.occupied,
        });
    }

    fn grant(&mut self, capacity: usize, now: Instant) {
        while self.occupied < capacity {
            let candidate = self
                .tickets
                .iter()
                .filter(|(_, t)| !t.granted)
                .min_by_key(|(id, t)| {
                    (
                        self.tenants[t.tenant.id()].running > 0,
                        self.clock.vruntime(t.tenant.id()),
                        self.tenants[t.tenant.id()].running,
                        t.demand_order,
                        **id,
                    )
                })
                .map(|(&id, t)| (id, t.tenant.clone()));
            let Some((id, tenant)) = candidate else { break };
            self.tickets.get_mut(&id).expect("selected ticket").granted = true;
            self.tenants
                .get_mut(tenant.id())
                .expect("active tenant")
                .running += 1;
            self.occupied += 1;
            self.peak = self.peak.max(self.occupied);
            self.event(
                now,
                id,
                self.tickets[&id].work,
                &tenant,
                SlotAction::Granted,
            );
        }
    }
}

/// A single allocator is shared by all incoming coordinator connections to this worker.
pub struct WorkerSlots {
    host: Arc<goose_ir::GlobalContext>,
    capacity: usize,
    pub state: Mutex<State>,
    changed: Condvar,
}

impl WorkerSlots {
    #[cfg(feature = "test-utils")]
    pub fn new(capacity: usize) -> Self {
        Self::for_host(
            goose_exec::pool::try_active_driver_host()
                .unwrap_or_else(|| goose_ir::GlobalContext::builder_from_host().build()),
            capacity,
        )
    }

    pub fn for_host(host: Arc<goose_ir::GlobalContext>, capacity: usize) -> Self {
        let now = Instant::now();
        Self {
            host,
            capacity: capacity.max(1),
            state: Mutex::new(State {
                clock: WfqClock::new(0),
                start: now,
                accounted: now,
                tenants: BTreeMap::new(),
                tickets: BTreeMap::new(),
                next_demand: 0,
                next_ticket: 0,
                occupied: 0,
                peak: 0,
                conflicts: 0,
                sequence: 0,
                events: VecDeque::new(),
            }),
            changed: Condvar::new(),
        }
    }

    pub(crate) fn has_demand(&self) -> bool {
        !self.state.lock().tenants.is_empty()
    }

    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn snapshot(&self, after: u64) -> SlotSnapshot {
        let mut state = self.state.lock();
        state.account(Instant::now());
        SlotSnapshot {
            occupied: state.occupied,
            pending: state.tickets.len() - state.occupied,
            elapsed_ns: state.accounted.duration_since(state.start).as_nanos() as u64,
            capacity: self.capacity,
            peak: state.peak,
            conflicts: state.conflicts,
            drivers: Vec::new(),
            remote_payload_bytes: 0,
            remote_read_ns: 0,
            thread_cpu_clock: self.host.thread_cpu_time_ns().is_some(),
            events: state
                .events
                .iter()
                .filter(|e| e.sequence > after)
                .cloned()
                .collect(),
        }
    }

    pub fn demand(
        self: &Arc<Self>,
        tag: TenantTag,
        work: (u64, u64),
        cancelled: Arc<AtomicBool>,
        deadline: QueryDeadline,
    ) -> Result<Arc<SlotDemand>, ExecError> {
        let mut state = self.state.lock();
        state.account(Instant::now());
        if state
            .tenants
            .get(tag.id())
            .is_some_and(|t| t.tag.weight() != tag.weight())
        {
            state.conflicts += 1;
            return Err(ExecError::new(
                ErrorCode::CasConflict,
                "Tenant has a different active worker slot weight",
            ));
        }
        state.clock.activate(&tag);
        state
            .tenants
            .entry(tag.id().to_owned())
            .or_insert_with(|| Tenant {
                demand: 0,
                running: 0,
                tag: tag.clone(),
            })
            .demand += 1;
        let order = state.next_demand;
        state.event(
            Instant::now(),
            order,
            work,
            &tag,
            SlotAction::StagePublished,
        );
        state.next_demand += 1;
        Ok(Arc::new(SlotDemand {
            order,
            work,
            slots: self.clone(),
            tag,
            cancelled,
            deadline,
        }))
    }
}

pub struct SlotDemand {
    order: u64,
    work: (u64, u64),
    slots: Arc<WorkerSlots>,
    tag: TenantTag,
    cancelled: Arc<AtomicBool>,
    deadline: QueryDeadline,
}

impl Drop for SlotDemand {
    fn drop(&mut self) {
        let mut state = self.slots.state.lock();
        state.account(Instant::now());
        let tenant = state.tenants.get_mut(self.tag.id()).expect("active demand");
        tenant.demand -= 1;
        if tenant.demand == 0 {
            state.tenants.remove(self.tag.id());
        }
        state.clock.deactivate(&self.tag);
        state.event(
            Instant::now(),
            self.order,
            self.work,
            &self.tag,
            SlotAction::StageRetired,
        );
    }
}

impl SlotDemand {
    fn check(&self) -> Result<(), ExecError> {
        if self.cancelled.load(Ordering::Acquire)
            || self.deadline.remaining_ms_for_host(&self.slots.host) == Some(0)
        {
            return Err(ExecError::new(
                ErrorCode::Cancelled,
                "Worker slot request cancelled",
            ));
        }
        Ok(())
    }

    pub fn request(self: &Arc<Self>) -> Result<SlotTicket, ExecError> {
        self.check()?;
        let mut state = self.slots.state.lock();
        let now = Instant::now();
        state.account(now);
        let id = state.next_ticket;
        state.next_ticket += 1;
        state.tickets.insert(
            id,
            Ticket {
                demand_order: self.order,
                work: self.work,
                started: false,
                tenant: self.tag.clone(),
                granted: false,
            },
        );
        state.event(now, id, self.work, &self.tag, SlotAction::Requested);
        state.grant(self.slots.capacity, now);
        self.slots.changed.notify_all();
        Ok(SlotTicket {
            id,
            demand: self.clone(),
        })
    }

    pub fn acquire(self: &Arc<Self>) -> Result<SlotTicket, ExecError> {
        let ticket = self.request()?;
        let mut state = self.slots.state.lock();
        while !state.tickets[&ticket.id].granted {
            self.check()?;
            self.slots.changed.wait_for(
                &mut state,
                self.deadline
                    .cap_for_host(&self.slots.host, Duration::from_millis(50)),
            );
        }
        self.check()?;
        ticket.start(&mut state);
        Ok(ticket)
    }
}

pub struct SlotTicket {
    demand: Arc<SlotDemand>,
    id: u64,
}

impl SlotTicket {
    pub fn granted(&self) -> bool {
        self.start(&mut self.demand.slots.state.lock())
    }

    fn start(&self, state: &mut State) -> bool {
        let entry = state.tickets.get_mut(&self.id).expect("live slot ticket");
        if !entry.granted {
            return false;
        }
        if !entry.started {
            entry.started = true;
            state.event(
                Instant::now(),
                self.id,
                self.demand.work,
                &self.demand.tag,
                SlotAction::Started,
            );
        }
        true
    }
}

impl Drop for SlotTicket {
    fn drop(&mut self) {
        let slots = &self.demand.slots;
        let mut state = slots.state.lock();
        let now = Instant::now();
        state.account(now);
        let ticket = state.tickets.remove(&self.id).expect("live slot ticket");
        if ticket.granted {
            state.occupied -= 1;
            state
                .tenants
                .get_mut(ticket.tenant.id())
                .expect("active tenant")
                .running -= 1;
        }
        state.event(
            now,
            self.id,
            ticket.work,
            &ticket.tenant,
            if ticket.granted {
                SlotAction::Released
            } else {
                SlotAction::Withdrawn
            },
        );
        state.grant(slots.capacity, now);
        slots.changed.notify_all();
    }
}
