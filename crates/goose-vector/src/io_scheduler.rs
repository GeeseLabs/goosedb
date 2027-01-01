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
use std::collections::HashMap;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::Weak;
use std::task::Poll;
use std::task::Waker;
use std::time::Duration;

use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use goose_ir::TenantWfqSnapshot;
use goose_ir::WfqClock;

use crate::IoError;
use crate::QueryDeadline;

/// How often a blocked socket, admission or disk wait checks the [`InterruptScope`] flags.
pub const INTERRUPT_POLL: Duration = Duration::from_millis(20);

thread_local! {
    static INTERRUPT: std::cell::RefCell<Vec<Arc<std::sync::atomic::AtomicBool>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

/// Makes the waits of this thread for sockets, network admission and disk admission stop
/// when any of the flags is set. Blocking calls wake every [`INTERRUPT_POLL`] to check them
/// and then fail as cancelled.
pub struct InterruptScope(usize, std::marker::PhantomData<*mut ()>);

impl InterruptScope {
    pub fn enter(flags: &[&Arc<std::sync::atomic::AtomicBool>]) -> Self {
        INTERRUPT.with_borrow_mut(|active| {
            let previous = active.len();
            active.extend(flags.iter().map(|flag| Arc::clone(flag)));
            Self(previous, std::marker::PhantomData)
        })
    }

    /// Hides the flags of every entered scope until the returned guard drops, for cleanup
    /// that must run after an interrupt, such as reporting it.
    pub fn isolate() -> InterruptIsolation {
        InterruptIsolation(
            INTERRUPT.with_borrow_mut(std::mem::take),
            std::marker::PhantomData,
        )
    }
}

impl Drop for InterruptScope {
    fn drop(&mut self) {
        INTERRUPT.with_borrow_mut(|active| active.truncate(self.0));
    }
}

/// Restores the flags that [`InterruptScope::isolate`] hid.
pub struct InterruptIsolation(
    Vec<Arc<std::sync::atomic::AtomicBool>>,
    std::marker::PhantomData<*mut ()>,
);

impl Drop for InterruptIsolation {
    fn drop(&mut self) {
        let saved = std::mem::take(&mut self.0);
        INTERRUPT.with_borrow_mut(|active| *active = saved);
    }
}

/// Whether a flag of an entered [`InterruptScope`] is set.
pub fn interrupted() -> bool {
    INTERRUPT.with_borrow(|active| {
        active
            .iter()
            .any(|flag| flag.load(std::sync::atomic::Ordering::Acquire))
    })
}

/// Whether an [`InterruptScope`] is entered on this thread.
pub fn interruptible() -> bool {
    INTERRUPT.with_borrow(|active| !active.is_empty())
}

/// A granted notification reserves its slot until the future takes it or is dropped.
pub struct WeightedIoLimiter(Mutex<State>, Arc<GlobalContext>);
/// A point-in-time host resource snapshot. Tenant costs count admitted service in bytes.
pub struct IoQueueSnapshot {
    pub capacity: usize,
    pub in_flight: usize,
    pub peak_in_flight: usize,
    pub queued: usize,
    pub wait_micros: u64,
    pub tenants: Vec<TenantWfqSnapshot>,
}

struct State {
    capacity: usize,
    peak: usize,
    wait_micros: u64,
    available: usize,
    waiting: BTreeMap<String, VecDeque<Request>>,
    in_flight: BTreeMap<String, u128>,
    clock: WfqClock,
}
struct Request {
    signal: Arc<Signal>,
    bytes: u64,
}
impl State {
    fn reserve(&mut self, id: &str, bytes: u64) {
        self.peak = self.peak.max(self.capacity - self.available);
        if let Some(cost) = self.in_flight.get_mut(id) {
            *cost += u128::from(bytes);
        } else {
            self.in_flight.insert(id.to_owned(), u128::from(bytes));
        }
    }
    fn retire(&mut self, id: &str, bytes: u64) {
        if let Some(cost) = self.in_flight.get_mut(id) {
            *cost = cost.saturating_sub(u128::from(bytes));
            if *cost == 0 {
                self.in_flight.remove(id);
            }
        }
    }

    fn release_slot(&mut self) -> Option<Arc<Signal>> {
        let Some((id, queue)) = self.waiting.iter_mut().min_by_key(|(id, _)| {
            let reserved = self.in_flight.get(id.as_str()).copied().unwrap_or(0);
            self.clock
                .vruntime(id)
                .saturating_add(reserved * 102400 / u128::from(self.clock.weight(id)))
        }) else {
            self.available += 1;
            return None;
        };
        let next = queue.pop_front()?;
        let id = id.clone();
        if queue.is_empty() {
            self.waiting.remove(&id);
        }
        self.reserve(&id, next.bytes);
        Some(next.signal)
    }
}

#[must_use]
pub struct WeightedIoPermit<'a> {
    limiter: LimiterRef<'a>,
    tenant: TenantTag,
    bytes: u64,
    service: Option<u64>,
}

enum LimiterRef<'a> {
    Borrowed(&'a WeightedIoLimiter),
    Owned(Arc<WeightedIoLimiter>),
}

struct Waiting<'a> {
    limiter: &'a WeightedIoLimiter,
    tenant: &'a TenantTag,
    notification: Arc<Signal>,
    queued_micros: i64,
    accepted: bool,
    bytes: u64,
}
impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let elapsed = self
            .limiter
            .1
            .now_unix_micros()
            .saturating_sub(self.queued_micros)
            .max(0) as u64;
        let mut state = self.limiter.0.lock().unwrap_or_else(|e| e.into_inner());
        state.wait_micros = state.wait_micros.saturating_add(elapsed);
        if self.accepted {
            return;
        }
        state.clock.deactivate(self.tenant);
        // Queued cancellation removes only the request. A notification already
        // popped by the releaser owns capacity and must hand it to the next waiter.
        if let Some(queue) = state.waiting.get_mut(self.tenant.id())
            && let Some(idx) = queue
                .iter()
                .position(|w| Arc::ptr_eq(&w.signal, &self.notification))
        {
            queue.remove(idx);
            if queue.is_empty() {
                state.waiting.remove(self.tenant.id());
            }
            return;
        }
        state.retire(self.tenant.id(), self.bytes);
        let next = state.release_slot();
        drop(state);
        if let Some(w) = next {
            w.notify();
        }
    }
}
impl WeightedIoLimiter {
    pub fn available(&self) -> usize {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).available
    }
    pub fn new(capacity: usize) -> Self {
        Self::for_host(GlobalContext::builder_from_host().build(), capacity)
    }
    pub fn for_host(host: Arc<GlobalContext>, capacity: usize) -> Self {
        Self(
            Mutex::new(State {
                capacity: capacity.max(1),
                peak: 0,
                wait_micros: 0,
                available: capacity.max(1),
                waiting: BTreeMap::new(),
                in_flight: BTreeMap::new(),
                clock: WfqClock::new(1 << 20),
            }),
            host,
        )
    }

    pub fn try_acquire(&self, tenant: &TenantTag, bytes: u64) -> Option<WeightedIoPermit<'_>> {
        let bytes = bytes.max(4096);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.available == 0 {
            return None;
        }
        state.clock.activate(tenant);
        state.available -= 1;
        state.reserve(tenant.id(), bytes);
        Some(WeightedIoPermit {
            limiter: LimiterRef::Borrowed(self),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    fn enqueue<'a>(&'a self, tenant: &'a TenantTag, bytes: u64) -> Option<Waiting<'a>> {
        let bytes = bytes.max(4096);
        {
            let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
            state.clock.activate(tenant);
            if state.available > 0 {
                state.available -= 1;
                state.reserve(tenant.id(), bytes);
                None
            } else {
                let notification = Arc::new(Signal::default());
                state
                    .waiting
                    .entry(tenant.id().into())
                    .or_default()
                    .push_back(Request {
                        signal: notification.clone(),
                        bytes,
                    });
                let queued_micros = self.1.now_unix_micros();
                Some(Waiting {
                    limiter: self,
                    tenant,
                    notification,
                    queued_micros,
                    accepted: false,
                    bytes,
                })
            }
        }
    }

    pub async fn acquire(&self, tenant: &TenantTag, bytes: u64) -> WeightedIoPermit<'_> {
        self.wait_for_slot(tenant, bytes).await;
        self.permit(tenant, bytes)
    }

    /// An HTTP response body can outlive the future that admitted its request.
    pub async fn acquire_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> WeightedIoPermit<'static> {
        self.wait_for_slot(tenant, bytes).await;
        let bytes = bytes.max(4096);
        WeightedIoPermit {
            limiter: LimiterRef::Owned(self.clone()),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        }
    }

    async fn wait_for_slot(&self, tenant: &TenantTag, bytes: u64) {
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            waiter.notification.wait().await;
            waiter.accepted = true;
        }
    }

    fn try_acquire_owned_with_reserve(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
        min_available: usize,
    ) -> Option<WeightedIoPermit<'static>> {
        let bytes = bytes.max(4096);
        let mut state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        if state.available < min_available || !state.waiting.is_empty() {
            return None;
        }
        state.clock.activate(tenant);
        state.available -= 1;
        state.reserve(tenant.id(), bytes);
        Some(WeightedIoPermit {
            limiter: LimiterRef::Owned(Arc::clone(self)),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    /// Non-blocking owned admission for speculative prefetch. Yields to any queued demand waiter
    /// and always reserves at least one slot (`available > 1`) so synchronous demand reads outside
    /// the ring (e.g. `PreadFile`, spill writers) can always make forward progress without cycles.
    pub fn try_acquire_speculative_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> Option<WeightedIoPermit<'static>> {
        self.try_acquire_owned_with_reserve(tenant, bytes, 2)
    }

    /// Non-blocking owned admission for demand batches that can retry or drain before blocking.
    pub fn try_acquire_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
    ) -> Option<WeightedIoPermit<'static>> {
        self.try_acquire_owned_with_reserve(tenant, bytes, 1)
    }

    fn wait_blocking_for_slot(
        &self,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
    ) -> exn::Result<(), IoError> {
        if deadline.remaining_ms_for_host(&self.1) == Some(0) {
            return Err(expired().into());
        }
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            waiter.notification.wait_blocking(&self.1, deadline)?;
            if deadline.remaining_ms_for_host(&self.1) == Some(0) {
                return Err(expired().into());
            }
            waiter.accepted = true;
        }
        Ok(())
    }

    /// Synchronous owned admission for kernel-asynchronous reads (e.g. `io_uring`) whose
    /// completion is reaped after submission while the permit stays pinned to the in-flight slot.
    pub fn acquire_blocking_owned(
        self: &Arc<Self>,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
    ) -> exn::Result<WeightedIoPermit<'static>, IoError> {
        let bytes = bytes.max(4096);
        self.wait_blocking_for_slot(tenant, bytes, deadline)?;
        Ok(WeightedIoPermit {
            limiter: LimiterRef::Owned(Arc::clone(self)),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        })
    }

    /// Like [`Self::acquire_blocking`], but checks `interrupted` every `poll` while queued.
    /// The request keeps its queue position between checks, and an interrupted request
    /// returns a cancellation error without a permit.
    pub fn acquire_blocking_interruptible(
        &self,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
        poll: Duration,
        interrupted: impl Fn() -> bool,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        if deadline.remaining_ms_for_host(&self.1) == Some(0) {
            return Err(expired().into());
        }
        if interrupted() {
            return Err(interrupted_error().into());
        }
        if let Some(mut waiter) = self.enqueue(tenant, bytes) {
            let poll_ms = u64::try_from(poll.as_millis()).unwrap_or(u64::MAX).max(1);
            loop {
                let slice = deadline
                    .remaining_ms_for_host(&self.1)
                    .map_or(poll_ms, |ms| ms.min(poll_ms));
                if waiter
                    .notification
                    .wait_blocking(
                        &self.1,
                        QueryDeadline::after_ms_for_host(&self.1, Some(slice)),
                    )
                    .is_ok()
                {
                    break;
                }
                if deadline.remaining_ms_for_host(&self.1) == Some(0) {
                    return Err(expired().into());
                }
                if interrupted() {
                    return Err(interrupted_error().into());
                }
            }
            // A grant can arrive together with the interrupt. Dropping the unaccepted
            // waiter hands the grant to the next request.
            if deadline.remaining_ms_for_host(&self.1) == Some(0) {
                return Err(expired().into());
            }
            if interrupted() {
                return Err(interrupted_error().into());
            }
            waiter.accepted = true;
        }
        Ok(self.permit(tenant, bytes))
    }

    /// Synchronous callers sleep only when the resource is busy.
    pub fn acquire_blocking(
        &self,
        tenant: &TenantTag,
        bytes: u64,
        deadline: QueryDeadline,
    ) -> exn::Result<WeightedIoPermit<'_>, IoError> {
        self.wait_blocking_for_slot(tenant, bytes, deadline)?;
        Ok(self.permit(tenant, bytes))
    }

    fn permit(&self, tenant: &TenantTag, bytes: u64) -> WeightedIoPermit<'_> {
        let bytes = bytes.max(4096);
        WeightedIoPermit {
            limiter: LimiterRef::Borrowed(self),
            tenant: tenant.clone(),
            bytes,
            service: Some(bytes),
        }
    }

    /// Number of granted I/O permits and cumulative charged bytes, by tenant.
    pub fn snapshot(&self) -> Vec<TenantWfqSnapshot> {
        self.statistics().tenants
    }
    pub fn statistics(&self) -> IoQueueSnapshot {
        let state = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let mut entries = state.clock.snapshot();
        for row in &mut entries {
            // A popped waiter owns its grant even before its next poll.
            row.active_refs -= state.waiting.get(&row.tenant_id).map_or(0, VecDeque::len);
        }
        let weight: u64 = entries
            .iter()
            .filter(|r| r.active_refs > 0)
            .map(|r| u64::from(r.weight))
            .sum();
        for row in &mut entries {
            row.effective_share_pct = if row.active_refs > 0 && weight != 0 {
                100.0 * f64::from(row.weight) / weight as f64
            } else {
                0.0
            };
        }
        IoQueueSnapshot {
            capacity: state.capacity,
            in_flight: state.capacity - state.available,
            peak_in_flight: state.peak,
            queued: state.waiting.values().map(VecDeque::len).sum(),
            wait_micros: state.wait_micros,
            tenants: entries,
        }
    }
}
impl Drop for WeightedIoPermit<'_> {
    fn drop(&mut self) {
        let limiter = match &self.limiter {
            LimiterRef::Owned(queue) => queue.as_ref(),
            LimiterRef::Borrowed(queue) => *queue,
        };
        let mut state = limiter.0.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(service) = self.service {
            state.clock.charge(&self.tenant, service);
        }
        state.clock.deactivate(&self.tenant);
        state.retire(self.tenant.id(), self.bytes);
        let next = state.release_slot();
        drop(state);
        if let Some(w) = next {
            w.notify();
        }
    }
}

fn interrupted_error() -> IoError {
    IoError::new(goose_ir::ErrorCode::Cancelled, "I/O admission cancelled")
}

fn expired() -> IoError {
    IoError::new(
        goose_ir::ErrorCode::Cancelled,
        "I/O admission deadline expired",
    )
}

#[derive(Default)]
struct Signal {
    state: Mutex<(bool, Option<Waker>)>,
    changed: Condvar,
}
impl Signal {
    fn notify(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.0 = true;
        let waker = state.1.take();
        drop(state);
        self.changed.notify_one();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
    async fn wait(&self) {
        std::future::poll_fn(|cx| {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.0 {
                return Poll::Ready(());
            }
            state.1 = Some(cx.waker().clone());
            Poll::Pending
        })
        .await
    }
    fn wait_blocking(
        &self,
        host: &GlobalContext,
        deadline: QueryDeadline,
    ) -> exn::Result<(), IoError> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(ms) = deadline.remaining_ms_for_host(host) {
            let (observed, _) = self
                .changed
                .wait_timeout_while(state, Duration::from_millis(ms), |s| !s.0)
                .unwrap_or_else(|e| e.into_inner());
            if !observed.0 {
                return Err(expired().into());
            }
        } else {
            drop(
                self.changed
                    .wait_while(state, |s| !s.0)
                    .unwrap_or_else(|e| e.into_inner()),
            );
        }
        Ok(())
    }
}

impl WeightedIoPermit<'_> {
    pub fn set_service(&mut self, transferred: Option<u64>) {
        self.service = transferred.map(|n| n.max(4096));
    }
}

/// Independent physical resource queues sharing the same tenant arbitration.
pub struct HostIoScheduler {
    object_capacity: usize,
    #[cfg(feature = "test-utils")]
    network_capacity: usize,
    pub catalog: WeightedIoLimiter,
    pub objects: Arc<WeightedIoLimiter>,
    pub network: WeightedIoLimiter,
    pub network_receive: WeightedIoLimiter,
    pub devices: Arc<DeviceQueues>,
}
pub struct DeviceQueues {
    host: Arc<GlobalContext>,
    disk_capacity: usize,
    disks: Mutex<HashMap<u64, Weak<WeightedIoLimiter>>>,
    spill_reserves: Mutex<HashMap<u64, Weak<WeightedIoLimiter>>>,
}

impl HostIoScheduler {
    pub const DEFAULT_CAPACITY: usize = 128;
    const OBJECT_CAPACITY_PER_CORE: usize = 16;
    const MIN_OBJECT_CAPACITY: usize = 16;
    const MAX_OBJECT_CAPACITY: usize = 4096;
    const DISK_CAPACITY_PER_CORE: usize = 4;
    const MIN_DISK_CAPACITY: usize = 4;
    const MAX_DISK_CAPACITY: usize = 512;
    const NETWORK_CAPACITY_PER_CORE: usize = 8;
    const MIN_NETWORK_CAPACITY: usize = 8;
    const MAX_NETWORK_CAPACITY: usize = 2048;

    /// High-latency object stores need wide concurrency that scales with node cores to saturate
    /// cloud NIC and S3 bandwidth (starting high on large nodes so tuning can dial downward).
    pub fn default_object_capacity(cores: usize) -> usize {
        cores
            .max(1)
            .saturating_mul(Self::OBJECT_CAPACITY_PER_CORE)
            .clamp(Self::MIN_OBJECT_CAPACITY, Self::MAX_OBJECT_CAPACITY)
    }

    /// Local disks have low latency, so their queue capacity stays tightly bounded.
    fn default_disk_capacity(cores: usize) -> usize {
        cores
            .max(1)
            .saturating_mul(Self::DISK_CAPACITY_PER_CORE)
            .clamp(Self::MIN_DISK_CAPACITY, Self::MAX_DISK_CAPACITY)
    }

    fn default_network_capacity(cores: usize) -> usize {
        cores
            .max(1)
            .saturating_mul(Self::NETWORK_CAPACITY_PER_CORE)
            .clamp(Self::MIN_NETWORK_CAPACITY, Self::MAX_NETWORK_CAPACITY)
    }

    pub fn new(objects: usize, disk: usize, network: usize) -> Self {
        Self::with_host(
            GlobalContext::builder_from_host().build(),
            objects,
            disk,
            network,
        )
    }

    fn with_host(host: Arc<GlobalContext>, objects: usize, disk: usize, network: usize) -> Self {
        let objects = objects.max(1);
        let disk = disk.max(1);
        let network = network.max(1);
        Self {
            object_capacity: objects,
            #[cfg(feature = "test-utils")]
            network_capacity: network,
            catalog: WeightedIoLimiter::for_host(Arc::clone(&host), network),
            objects: Arc::new(WeightedIoLimiter::for_host(Arc::clone(&host), objects)),
            network: WeightedIoLimiter::for_host(Arc::clone(&host), network),
            network_receive: WeightedIoLimiter::for_host(Arc::clone(&host), network),
            devices: Arc::new(DeviceQueues::for_host(host, disk)),
        }
    }

    #[cfg(feature = "test-utils")]
    pub fn for_cores(cores: usize) -> Self {
        Self::new(
            Self::default_object_capacity(cores),
            Self::default_disk_capacity(cores),
            Self::default_network_capacity(cores),
        )
    }

    pub fn for_host(host: &GlobalContext) -> Self {
        let cores = host.available_parallelism();
        let objects = host
            .env_var("GOOSE_OBJECT_IO_CONCURRENCY")
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&v| v > 0)
            .map_or_else(
                || Self::default_object_capacity(cores),
                |v| v.clamp(1, 1_048_576),
            );
        Self::with_host(
            host.fork_instance(),
            objects,
            Self::default_disk_capacity(cores),
            Self::default_network_capacity(cores),
        )
    }

    pub fn host(&self) -> &Arc<GlobalContext> {
        &self.devices.host
    }

    pub fn object_capacity(&self) -> usize {
        self.object_capacity
    }

    #[cfg(feature = "test-utils")]
    pub fn disk_capacity(&self) -> usize {
        self.devices.disk_capacity
    }

    #[cfg(feature = "test-utils")]
    pub fn network_capacity(&self) -> usize {
        self.network_capacity
    }

    pub fn current_for_host(host: &GlobalContext) -> Arc<Self> {
        host.extension_or_init(Self::for_host)
    }
}
impl DeviceQueues {
    pub fn for_host(host: Arc<GlobalContext>, capacity: usize) -> Self {
        Self {
            host,
            disk_capacity: capacity,
            disks: Default::default(),
            spill_reserves: Default::default(),
        }
    }

    fn get_or_create_queue(
        host: &Arc<GlobalContext>,
        queues: &Mutex<HashMap<u64, Weak<WeightedIoLimiter>>>,
        id: u64,
        capacity: usize,
    ) -> Arc<WeightedIoLimiter> {
        let mut map = queues.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(queue) = map.get(&id).and_then(Weak::upgrade) {
            return queue;
        }
        map.retain(|_, queue| queue.strong_count() != 0);
        let queue = Arc::new(WeightedIoLimiter::for_host(Arc::clone(host), capacity));
        map.insert(id, Arc::downgrade(&queue));
        queue
    }

    /// Slots of device `id` that only spill I/O uses, once the shared queue of the device has
    /// no free slot. Cache and scan traffic that saturates the device cannot stall a spill.
    pub fn spill_reserve(&self, id: u64) -> Arc<WeightedIoLimiter> {
        Self::get_or_create_queue(
            &self.host,
            &self.spill_reserves,
            id,
            self.spill_reserve_capacity(),
        )
    }

    /// The number of reserved spill slots per device: a quarter of its capacity, at least two.
    fn spill_reserve_capacity(&self) -> usize {
        (self.disk_capacity / 4).max(2)
    }

    pub fn active_devices(&self) -> Vec<(u64, Arc<WeightedIoLimiter>)> {
        let disks = self.disks.lock().unwrap_or_else(|e| e.into_inner());
        let mut active = disks
            .iter()
            .filter_map(|(&id, queue)| queue.upgrade().map(|q| (id, q)))
            .collect::<Vec<_>>();
        active.sort_unstable_by_key(|(id, _)| *id);
        active
    }

    pub fn disk(&self, id: u64) -> Arc<WeightedIoLimiter> {
        Self::get_or_create_queue(&self.host, &self.disks, id, self.disk_capacity)
    }
}
