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

//! Distributed stage dispatch policies, dynamic work-lease descriptors, cross-stage scan
//! bloom metadata, and coordinator dispatch observation hooks.

use std::sync::Arc;

pub use crate::distributed::protocol::exchange::StageScanBloom;
pub use crate::distributed::protocol::exchange::StageSplitPolicy;
pub use crate::distributed::protocol::exchange::WorkLeaseSpec;
pub use crate::distributed::protocol::exchange::WorkLeaseUnitKind;

/// Coordinator events emitted only at distributed execution and fragment boundaries.
#[derive(Debug)]
pub enum DispatchEvent<'a> {
    Started,
    LayoutRepair {
        exchange: u64,
        operator: &'static str,
        required: &'a goose_ir::Partitioning,
    },
    Restart {
        reason: &'static str,
        error: goose_ir::ErrorCode,
        remaining_workers: usize,
    },
    Fragment {
        stage: u64,
        shard: usize,
        attempt: Option<u64>,
        address: &'a str,
        replay: bool,
    },
}

#[derive(Clone, Debug)]
pub struct DispatchObserver {
    pub job: Arc<str>,
    pub emit: fn(&str, u64, DispatchEvent<'_>),
}
