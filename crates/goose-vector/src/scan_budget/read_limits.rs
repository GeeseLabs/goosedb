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
use std::num::NonZeroU32;
use std::sync::Arc;

use crate::io_scheduler::WeightedIoLimiter;

/// Limits for one query on one worker. An absent limit inherits host admission.
#[derive(
    Clone, Debug, Default, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize,
)]
pub struct ReadLimits {
    pub max_inflight: Option<NonZeroU32>,
    #[rkyv(with = goose_ir::rkyv_ext::UniqueBTreeMap)]
    pub stores: BTreeMap<String, NonZeroU32>,
}

impl ReadLimits {
    /// Combine independently configured ceilings without relaxing either authority.
    pub fn intersect(&mut self, other: Self) {
        self.max_inflight = self
            .max_inflight
            .into_iter()
            .chain(other.max_inflight)
            .min();
        for (key, limit) in other.stores {
            self.stores
                .entry(key)
                .and_modify(|old| *old = (*old).min(limit))
                .or_insert(limit);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.max_inflight.is_none() && self.stores.is_empty()
    }
}

/// Independent admission queues for a single scope, in a consistent lock order.
pub struct ReadLimiter(Vec<Arc<WeightedIoLimiter>>);

impl ReadLimiter {
    pub fn new(capacity: usize) -> Self {
        Self(vec![Arc::new(WeightedIoLimiter::new(capacity))])
    }

    fn intersect<'a>(
        limit: NonZeroU32,
        parents: impl Iterator<Item = (NonZeroU32, &'a Arc<Self>)>,
    ) -> Arc<Self> {
        let mut queues = Vec::new();
        let mut inherited = false;
        for (ceiling, parent) in parents {
            inherited |= ceiling == limit;
            crate::scan_budget::append_unique(&mut queues, &parent.0);
        }
        if !inherited {
            queues.push(Arc::new(WeightedIoLimiter::new(limit.get() as usize)));
        }
        queues.sort_unstable_by_key(Arc::as_ptr);
        Arc::new(Self(queues))
    }

    pub fn available(&self) -> usize {
        self.0
            .iter()
            .map(|q| q.available())
            .min()
            .unwrap_or_default()
    }

    pub fn try_acquire(
        &self,
        tenant: &goose_ir::TenantTag,
        bytes: u64,
    ) -> Option<Vec<crate::io_scheduler::WeightedIoPermit<'_>>> {
        self.0
            .iter()
            .map(|q| q.try_acquire(tenant, bytes))
            .collect()
    }

    pub async fn acquire_owned(
        &self,
        tenant: &goose_ir::TenantTag,
        bytes: u64,
    ) -> Vec<crate::io_scheduler::WeightedIoPermit<'static>> {
        let mut permits = Vec::with_capacity(self.0.len());
        for queue in &self.0 {
            permits.push(queue.acquire_owned(tenant, bytes).await);
        }
        permits
    }
}

pub(crate) struct ReadAdmission {
    pub(crate) limits: ReadLimits,
    query: Option<Arc<ReadLimiter>>,
    stores: BTreeMap<String, Arc<ReadLimiter>>,
}

impl ReadAdmission {
    pub(crate) fn new(limits: ReadLimits) -> Self {
        Self::inherited(limits, std::iter::empty())
    }

    pub(crate) fn inherited<'a>(
        limits: ReadLimits,
        parents: impl Iterator<Item = &'a Self> + Clone,
    ) -> Self {
        Self {
            query: limits.max_inflight.map(|n| {
                ReadLimiter::intersect(
                    n,
                    parents
                        .clone()
                        .filter_map(|p| Some((p.limits.max_inflight?, p.query.as_ref()?))),
                )
            }),
            stores: limits
                .stores
                .iter()
                .map(|(id, n)| {
                    let queues = parents
                        .clone()
                        .filter_map(|p| Some((*p.limits.stores.get(id)?, p.stores.get(id)?)));
                    (id.clone(), ReadLimiter::intersect(*n, queues))
                })
                .collect(),
            limits,
        }
    }

    pub(crate) fn for_store(&self, key: &str) -> [Option<Arc<ReadLimiter>>; 2] {
        // A throttled bucket must not reserve query-wide credits while it waits.
        [self.stores.get(key).cloned(), self.query.clone()]
    }
}

impl std::fmt::Debug for ReadAdmission {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.limits.fmt(f)
    }
}
