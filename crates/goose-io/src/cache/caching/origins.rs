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

use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::ObjectStore;

// Views with different credentials can outlive each other or share one physical meter.
// Scraping and binding views take this lock. Reading object data never does.
#[derive(Default)]
pub struct CacheOrigins(Mutex<State>);

#[derive(Default)]
struct State {
    active: HashMap<usize, Origin>,
    retired_requests: u64,
    retired_bytes: u64,
}

struct Origin {
    store: Arc<dyn ObjectStore>,
    views: usize,
    start: (u64, u64),
}

impl Origin {
    fn delta(&self) -> (u64, u64) {
        let now = self
            .store
            .metrics()
            .expect("registered physical meter")
            .lifetime_reads();
        (
            now.0.saturating_sub(self.start.0),
            now.1.saturating_sub(self.start.1),
        )
    }
}

impl CacheOrigins {
    pub fn attach(&self, store: &Arc<dyn ObjectStore>) {
        let Some(m) = store.metrics() else { return };
        let mut state = self.0.lock();
        let key = std::ptr::from_ref(m).addr();
        state
            .active
            .entry(key)
            .and_modify(|e| e.views += 1)
            .or_insert_with(|| Origin {
                store: store.clone(),
                start: m.lifetime_reads(),
                views: 1,
            });
    }

    pub fn detach(&self, store: &Arc<dyn ObjectStore>) {
        let Some(m) = store.metrics() else { return };
        let mut state = self.0.lock();
        let key = std::ptr::from_ref(m).addr();
        let origin = state.active.get_mut(&key).expect("registered cache view");
        origin.views -= 1;
        if origin.views == 0 {
            let (requests, bytes) = origin.delta();
            state.retired_requests += requests;
            state.retired_bytes += bytes;
            state.active.remove(&key);
        }
    }

    pub fn totals(&self) -> (u64, u64) {
        let state = self.0.lock();
        let mut requests = state.retired_requests;
        let mut bytes = state.retired_bytes;
        for origin in state.active.values() {
            let (r, b) = origin.delta();
            requests += r;
            bytes += b;
        }
        (requests, bytes)
    }
}
