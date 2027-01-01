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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::semaphore::OwnedSemaphorePermit;
use asyncband::semaphore::Semaphore;
use bytes::Bytes;

use crate::caching::CachingObjectStore;
use crate::caching::Leader;
use crate::caching::RefillMode;

// Limit optional writes independently of the number and size of running scans.
pub const MAX_REFILL_BATCHES: usize = 8;

pub struct ScanRefill {
    pub slots: Arc<Semaphore>,
    pub bytes: Arc<Semaphore>,
    pub publish: asyncband::mutex::Mutex<()>,
    batch_bytes: usize,
    waiters: Semaphore,
    closed: AtomicBool,
}

impl ScanRefill {
    pub async fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _drained = self.slots.acquire(MAX_REFILL_BATCHES).await;
    }

    pub fn new(byte_limit: usize) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(MAX_REFILL_BATCHES)),
            bytes: Arc::new(Semaphore::new(byte_limit)),
            publish: asyncband::mutex::Mutex::new(()),
            batch_bytes: byte_limit.min(4 << 20),
            waiters: Semaphore::new(64),
            closed: AtomicBool::new(false),
        }
    }
}

impl CachingObjectStore {
    /// Wait for pending scan writes to release their shared results before measuring cache hits.
    #[cfg(feature = "test-utils")]
    pub async fn wait_for_scan_refills(&self) {
        let _drained = tokio::time::timeout(
            Duration::from_secs(10),
            self.refill.slots.acquire(MAX_REFILL_BATCHES),
        )
        .await
        .expect("scan cache writes did not finish");
    }

    pub async fn publish_scan(
        &self,
        fills: impl ExactSizeIterator<Item = (Leader, Bytes)>,
        mode: RefillMode,
    ) {
        if self.fills_suspended.load(Ordering::Acquire) || self.circuit_breaker.is_open() {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            for (leader, bytes) in fills {
                leader.finish(Ok(bytes));
            }
            return;
        }
        let mut fills = fills.peekable();
        // Remote working sets that fit on disk can briefly wait for a bounded
        // publication slot. Local and oversized scans stay opportunistic.
        let waiter = matches!(mode, RefillMode::WorkingSet)
            .then(|| self.refill.waiters.try_acquire(1))
            .flatten();
        let may_wait = waiter.is_some();
        let acquire = |sem: Arc<Semaphore>, permits, deadline| async move {
            if let Some(permit) = sem.clone().try_acquire_owned(permits) {
                return Some(permit);
            }
            if may_wait {
                return tokio::time::timeout_at(deadline, sem.acquire_owned(permits))
                    .await
                    .ok();
            }
            None
        };
        let idle = Duration::from_secs(2);
        let limit = tokio::time::Instant::now() + Duration::from_secs(8);
        while let Some((_, first)) = fills.peek() {
            if self.refill.closed.load(Ordering::Acquire)
                || self.fills_suspended.load(Ordering::Acquire)
                || self.circuit_breaker.is_open()
            {
                break;
            }
            // Reserve a whole group before copying it. Competing readers otherwise
            // claim one block apiece as each disk write frees space, forcing a drain
            // per block and exhausting the admission timeout despite steady progress.
            let first_bytes = first.len();
            let capacity = if may_wait {
                self.refill.batch_bytes
            } else {
                self.refill
                    .batch_bytes
                    .min(self.refill.bytes.available_permits())
            };
            let bytes = if fills.len() == 1 {
                first_bytes
            } else {
                capacity
                    .min(fills.len().saturating_mul(self.block))
                    .max(first_bytes)
            };
            // Bound inactivity per group. Query cancellation and the scan deadline
            // independently bound the enclosing read across all its groups.
            let deadline = limit.min(tokio::time::Instant::now() + idle);
            let Some(slot) = acquire(self.refill.slots.clone(), 1, deadline).await else {
                break;
            };
            if self.refill.closed.load(Ordering::Acquire) {
                break;
            }
            let Some(credit) = acquire(self.refill.bytes.clone(), bytes, deadline).await else {
                break;
            };
            let mut charge = crate::local_io::IoMemoryCharge::new(self.io.container_memory());
            if charge.grow_to(bytes, "Object cache refill").is_err() {
                break;
            }
            let mut staged = Vec::new();
            let mut size = 0;
            while let Some((leader, bytes)) =
                fills.next_if(|(_, block)| block.len() <= credit.permits() - size)
            {
                // Short slices may retain the full coalesced origin response.
                let bytes = Bytes::copy_from_slice(&bytes);
                size += bytes.len();
                leader.finish(Ok(bytes.clone()));
                staged.push((leader, bytes));
            }
            self.write_scan_batch(staged, size, slot, credit, charge);
        }
        if fills.peek().is_some() {
            self.bypasses.fetch_add(1, Ordering::Relaxed);
            for (leader, bytes) in fills {
                leader.finish(Ok(bytes));
            }
        }
    }

    fn write_scan_batch(
        &self,
        staged: Vec<(Leader, Bytes)>,
        size: usize,
        slot: OwnedSemaphorePermit,
        credit: OwnedSemaphorePermit,
        charge: crate::local_io::IoMemoryCharge,
    ) {
        let tier = self.scan.clone();
        let refill = self.refill.clone();
        let bypasses = self.bypasses.clone();
        let circuit_breaker = self.circuit_breaker.clone();
        let fills_suspended = self.fills_suspended.clone();
        drop(
            Arc::new(crate::object_store::IoRequestContext::for_io(Arc::clone(
                &self.io,
            )))
            .spawn_io(async move {
                let _slot = slot;
                let _charge = charge;
                let _credit = credit;
                // Release the completed flights and their backing allocations before
                // returning the slot that warm close uses as its completion barrier.
                let entries = staged;
                if fills_suspended.load(Ordering::Acquire) {
                    bypasses.fetch_add(1, Ordering::Relaxed);
                    return;
                }
                let Some(_cb_permit) = circuit_breaker.try_enter() else {
                    bypasses.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                // cache2 rejects mutations during drain. Keep the group visible to
                // overlapping readers until it reaches L2 or publication is abandoned.
                let _publish = refill.publish.lock().await;
                let Ok(_disk) = tier
                    .device
                    .get()
                    .expect("open cache device")
                    .acquire_async(size as u64)
                    .await
                else {
                    bypasses.fetch_add(1, Ordering::Relaxed);
                    return;
                };
                let cache = &tier.opened.get().expect("open scan tier").0;
                let mut accepted = false;
                for (leader, bytes) in &entries {
                    if fills_suspended.load(Ordering::Acquire) || circuit_breaker.is_open() {
                        bypasses.fetch_add(1, Ordering::Relaxed);
                        break;
                    }
                    let mut result = cache.put_l2(&leader.key, bytes);
                    for _ in 0..3 {
                        if !result.as_ref().is_err_and(|e| {
                            matches!(
                                e.kind(),
                                cache2::ErrorKind::Overloaded | cache2::ErrorKind::Busy
                            )
                        }) {
                            break;
                        }
                        // Region rotation may reject the next record until the
                        // preceding writes reach disk. Retry in this bounded
                        // background task, after the triggering scan has its bytes.
                        if cache.drain().await.is_err() {
                            break;
                        }
                        result = cache.put_l2(&leader.key, bytes);
                    }
                    match result {
                        Ok(_) => {
                            circuit_breaker.record_success();
                            accepted = true;
                        }
                        Err(err) => {
                            Self::count_cache_error(&bypasses, &circuit_breaker, "put", &err)
                        }
                    }
                }
                if accepted {
                    match cache.drain().await {
                        Ok(()) => circuit_breaker.record_success(),
                        Err(err) => {
                            Self::count_cache_error(&bypasses, &circuit_breaker, "drain", &err)
                        }
                    }
                }
            }),
        );
    }
}
