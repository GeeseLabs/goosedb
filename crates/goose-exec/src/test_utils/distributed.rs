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

pub use crate::distributed::*;
pub trait WorkerNodeTestExt {
    fn state(&self) -> &std::sync::Arc<cluster::worker::WorkerState>;
}
impl WorkerNodeTestExt for WorkerNode {
    fn state(&self) -> &std::sync::Arc<cluster::worker::WorkerState> {
        &self.state
    }
}
pub mod cluster {
    pub const PREPARED_STAGE: u64 = crate::distributed::cluster::PREPARED_STAGE;
    pub use crate::distributed::cluster::stage_join::FilterKeySpec;

    pub const SHARED_EXCHANGE: u64 = crate::distributed::cluster::SHARED_EXCHANGE;
    pub use crate::distributed::cluster::context::*;
    pub use crate::distributed::cluster::*;
    pub mod aqe {
        pub use crate::distributed::cluster::aqe::*;
    }
    pub mod coordinator {
        pub use crate::distributed::cluster::coordinator::*;
        pub mod local {
            pub use crate::distributed::cluster::coordinator::local::*;
        }
        pub mod rpc {
            pub use crate::distributed::cluster::coordinator::rpc::*;
        }
    }
    pub mod exchange_stream {
        pub use crate::distributed::cluster::exchange_stream::*;
        pub mod committed {
            pub use crate::distributed::cluster::exchange_stream::committed::*;
        }
    }
    pub mod join_filter {
        pub use crate::distributed::cluster::join_filter::*;
    }
    pub mod scan_credit {
        pub use crate::distributed::cluster::scan_credit::*;
    }
    pub mod stage_dag {
        pub use crate::distributed::cluster::stage_dag::*;
    }
    pub mod stage_layout {
        pub use crate::distributed::cluster::stage_layout::*;
    }
    pub mod stage_recovery {
        pub use crate::distributed::cluster::stage_recovery::*;
    }
    pub mod worker {
        pub use crate::distributed::cluster::worker::*;
    }
}
pub mod job_registry {
    pub use crate::distributed::job_registry::*;
}
pub mod packed {
    pub use crate::distributed::packed::*;
}
pub mod protocol {
    pub use crate::distributed::protocol::*;
    pub mod buf {
        pub use crate::distributed::protocol::buf::*;
    }
    pub mod plan_codec {
        pub use crate::distributed::protocol::plan_codec::*;
    }
    pub mod wire {
        pub use crate::distributed::protocol::wire::*;
    }
}
pub mod result_stream {
    pub use crate::distributed::result_stream::*;
}
pub mod shuffle {
    use crate::distributed::shuffle::RetainFrame;
    use crate::distributed::shuffle::RetainLocal;
    pub fn transport<'a>(
        stage_limit: usize,
        pool: &'a std::sync::Arc<crate::MemoryPool>,
        retain_local: Option<&'a RetainLocal<'a>>,
        retain: Option<&'a RetainFrame<'a>>,
    ) -> ShuffleTransport<'a> {
        ShuffleTransport {
            profile: None,
            fast_paths: None,
            stage_limit,
            pool,
            retain_local,
            retain,
            producer_worker_id: 0,
            shuffle_store: None,
        }
    }

    pub use crate::distributed::shuffle::*;
}
pub mod slots {
    pub use crate::distributed::slots::*;
}
pub mod transport {
    use std::time::Duration;
    pub const MAX_SPLIT_FRAME_BYTES: usize = crate::distributed::transport::MAX_SPLIT_FRAME_BYTES;
    pub const MAX_FRAME_BYTES: usize = crate::distributed::transport::MAX_FRAME_BYTES;
    pub const CONNECT_TIMEOUT: Duration = crate::distributed::transport::CONNECT_TIMEOUT;
    pub const TRANSFER_TIMEOUT: Duration = crate::distributed::transport::TRANSFER_TIMEOUT;
    pub const FRAME_TIMEOUT: Duration = crate::distributed::transport::FRAME_TIMEOUT;

    pub use crate::distributed::transport::client::send_scan_charge;
    pub use crate::distributed::transport::*;
    pub mod client {
        pub use crate::distributed::transport::client::*;
    }
    pub mod data_server {
        pub use crate::distributed::transport::data_server::*;
    }
    pub mod framing {
        pub use crate::distributed::transport::framing::*;
    }
    pub mod listener {
        pub use crate::distributed::transport::listener::*;
    }
    pub mod reactor {
        #[cfg(unix)]
        pub use crate::distributed::transport::reactor::unix::IdleReturn;
        pub use crate::distributed::transport::reactor::*;
    }
}
use crate::distributed::partition_store::FetchChunkRequest;
use crate::distributed::partition_store::LocalFetchResponse;
use crate::distributed::partition_store::PendingConsumeReclaim;
use crate::distributed::partition_store::ShufflePartitionStore;
pub struct PendingReclaim(PendingConsumeReclaim);
pub trait StoreTestExt {
    fn try_fetch_local_non_blocking(
        &self,
        req: FetchChunkRequest,
    ) -> Result<Option<(LocalFetchResponse, Option<PendingReclaim>)>, DistributedError>;
    fn commit_consume_once_reclaim(&self, pending: PendingReclaim);
}
impl StoreTestExt for ShufflePartitionStore {
    fn try_fetch_local_non_blocking(
        &self,
        req: FetchChunkRequest,
    ) -> Result<Option<(LocalFetchResponse, Option<PendingReclaim>)>, DistributedError> {
        self.try_fetch_local_non_blocking(req)
            .map(|res| res.map(|(r, p)| (r, p.map(PendingReclaim))))
    }
    fn commit_consume_once_reclaim(&self, pending: PendingReclaim) {
        self.commit_consume_once_reclaim(pending.0)
    }
}
