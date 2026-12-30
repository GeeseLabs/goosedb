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

use std::sync::Arc;

use asyncband::semaphore::Semaphore;
use goose_ir::TenantTag;
pub use goose_vector::io_scheduler::WeightedIoLimiter;
pub use goose_vector::io_scheduler::WeightedIoPermit;
use parking_lot::Mutex;

use crate::object_store::IoRequestContext;

pub(crate) mod test_internal {
    pub enum ObjectIoPermit {
        Host(Option<HostTransfer>),
        Delegated {
            _slot: asyncband::semaphore::OwnedSemaphorePermit,
        },
    }

    pub struct HostTransfer {
        pub(crate) _slot: asyncband::semaphore::OwnedSemaphorePermit,
        pub(crate) weighted: crate::io_scheduler::WeightedIoPermit<'static>,
        pub(crate) _read_limits: [Vec<crate::io_scheduler::WeightedIoPermit<'static>>; 2],
    }

    // Opaque third-party stores may forward one already-admitted logical read to this backend.
    // The first physical HTTP attempt takes ownership of that credit, so releasing its body
    // also releases the real host slot. Subsequent attempts compete with other tenants.
    pub struct AdmittedRead {
        pub(crate) queue: std::sync::Arc<crate::io_scheduler::WeightedIoLimiter>,
        pub(crate) credit: parking_lot::Mutex<Option<HostTransfer>>,
        pub(crate) children: std::sync::Arc<asyncband::semaphore::Semaphore>,
    }
}
pub(crate) use test_internal::AdmittedRead;
pub(crate) use test_internal::HostTransfer;
pub(crate) use test_internal::ObjectIoPermit;

impl ObjectIoPermit {
    pub(crate) fn transferred(&mut self, bytes: u64) {
        if let Self::Host(Some(permit)) = self {
            permit.weighted.set_service(Some(bytes));
        }
    }
}
impl IoRequestContext {
    pub fn inherited_read(&self, queue: &WeightedIoLimiter) -> Option<Arc<AdmittedRead>> {
        self.read
            .as_ref()
            .filter(|r| std::ptr::eq(r.queue.as_ref(), queue))
            .cloned()
    }

    pub fn owns_read_credit(&self, queue: &WeightedIoLimiter) -> bool {
        self.inherited_read(queue)
            .is_some_and(|r| r.credit.lock().is_some())
    }
}

pub(crate) async fn scope_read<T>(
    mut request: Arc<IoRequestContext>,
    permit: Option<&mut ObjectIoPermit>,
    queue: &Arc<WeightedIoLimiter>,
    read: impl std::future::Future<Output = T>,
) -> T {
    let Some(ObjectIoPermit::Host(parent)) = permit else {
        return read.await;
    };
    let state = Arc::new(AdmittedRead {
        queue: queue.clone(),
        credit: Mutex::new(parent.take()),
        children: Arc::new(Semaphore::new(1)),
    });
    Arc::make_mut(&mut request).read = Some(state.clone());
    let result = request.bind(read).await;
    *parent = state.credit.lock().take();
    result
}

pub(crate) async fn acquire_wire(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
    inherited: Option<&AdmittedRead>,
    limits: &[Option<Arc<goose_vector::ReadLimiter>>; 2],
) -> ObjectIoPermit {
    let mut read_permits = [Vec::new(), Vec::new()];
    if limits.iter().any(Option::is_some) {
        // Avoid holding a wrapper's pre-granted host credit while waiting on a query cap.
        if let Some(parent) = inherited {
            drop(parent.credit.lock().take());
        }
        for (permit, limit) in read_permits.iter_mut().zip(limits) {
            if let Some(limit) = limit {
                *permit = limit.acquire_owned(tenant, estimate).await;
            }
        }
    }
    let credit = if let Some(read) = inherited {
        let _child = read.children.clone().acquire_owned(1).await;
        read.credit.lock().take()
    } else {
        None
    };
    let mut permit = match credit {
        Some(credit) => ObjectIoPermit::Host(Some(credit)),
        None => acquire_host(limiter, slots, tenant, estimate).await,
    };
    // Admission alone does not issue an attempt. The caller records service after
    // rechecking the retry window, query deadline and delegated credentials.
    if let ObjectIoPermit::Host(Some(transfer)) = &mut permit {
        transfer.weighted.set_service(None);
        transfer._read_limits = read_permits;
    }
    permit
}

async fn acquire_host(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
) -> ObjectIoPermit {
    let mut weighted = limiter.acquire_owned(tenant, estimate).await;
    weighted.set_service(None);
    let slot = slots.clone().acquire_owned(1).await;
    weighted.set_service(Some(estimate));
    ObjectIoPermit::Host(Some(HostTransfer {
        weighted,
        _read_limits: Default::default(),
        _slot: slot,
    }))
}

pub(crate) async fn acquire_transfer(
    limiter: &Arc<WeightedIoLimiter>,
    slots: &Arc<Semaphore>,
    tenant: &TenantTag,
    estimate: u64,
    request: &IoRequestContext,
) -> exn::Result<ObjectIoPermit, crate::IoError> {
    crate::object_store::before_deadline(request.deadline, async {
        if let Some(read) = request.inherited_read(limiter) {
            let slot = read.children.clone().acquire_owned(1).await;
            if read.credit.lock().is_some() {
                return Ok(ObjectIoPermit::Delegated { _slot: slot });
            }
        }
        Ok(acquire_host(limiter, slots, tenant, estimate).await)
    })
    .await
}
