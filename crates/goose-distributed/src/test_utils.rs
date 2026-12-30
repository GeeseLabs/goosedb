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

pub use crate::*;

pub mod ext {
    pub use goose_exec::test_utils::ext::*;

    pub use crate::test_utils::ChunkPayloadTestExt;
    pub use crate::test_utils::CoordinatorTestExt;
    pub use crate::test_utils::IncomingExchangeTestExt;
    pub use crate::test_utils::KeyRangeTestExt;
    pub use crate::test_utils::ReceivePoolTestExt;
    pub use crate::test_utils::StoreTestExt;
    pub use crate::test_utils::WireMessageTestExt;
    pub use crate::test_utils::WorkerNodeTestExt;
}

pub trait KeyRangeTestExt: Sized {
    const MAX_FILTER_KEYS: usize;
    const MAX_WORDS: usize;
    fn capacity(rows: Option<f64>) -> usize;
    fn insert_shared(words: &[std::sync::atomic::AtomicU64], value: i64);
    fn from_shared(
        min: i64,
        max: i64,
        mask: u64,
        words: Vec<u64>,
        observed: Option<Vec<i64>>,
    ) -> Self;
    fn insert(&mut self, value: i64, pool: Option<&std::sync::Arc<goose_exec::MemoryPool>>);
    fn merge(&mut self, other: Self, pool: Option<&std::sync::Arc<goose_exec::MemoryPool>>);
    fn into_scan_set(self, slot: usize) -> Option<goose_ir::ScanKeySet>;
    fn with_words(self, words: Vec<u64>, is_bloom: bool) -> Self;
    fn word_capacity(&self) -> usize;
}
impl KeyRangeTestExt for crate::protocol::KeyRange {
    const MAX_FILTER_KEYS: usize = Self::MAX_FILTER_KEYS;
    const MAX_WORDS: usize = Self::MAX_WORDS;
    fn capacity(rows: Option<f64>) -> usize {
        Self::capacity(rows)
    }
    fn insert_shared(words: &[std::sync::atomic::AtomicU64], value: i64) {
        Self::insert_shared(words, value)
    }
    fn from_shared(
        min: i64,
        max: i64,
        mask: u64,
        words: Vec<u64>,
        observed: Option<Vec<i64>>,
    ) -> Self {
        Self::from_shared(min, max, mask, words, observed)
    }
    fn insert(&mut self, value: i64, pool: Option<&std::sync::Arc<goose_exec::MemoryPool>>) {
        Self::insert(self, value, pool)
    }
    fn merge(&mut self, other: Self, pool: Option<&std::sync::Arc<goose_exec::MemoryPool>>) {
        Self::merge(self, other, pool)
    }
    fn into_scan_set(self, slot: usize) -> Option<goose_ir::ScanKeySet> {
        Self::into_scan_set(self, slot)
    }
    fn word_capacity(&self) -> usize {
        self.words.capacity()
    }
    fn with_words(self, words: Vec<u64>, is_bloom: bool) -> Self {
        Self {
            words,
            is_bloom,
            ..self
        }
    }
}
pub trait WireMessageTestExt: Sized {
    const RESULT_BATCH_TAG: u8;
    const FETCH_SHUFFLE_CHUNK_REPLY_TAG: u8;
    const FETCH_SHUFFLE_BATCH_REPLY_TAG: u8;
    fn stage_deadline(&self) -> goose_vector::QueryDeadline;
    fn query_deadline(&self) -> goose_vector::QueryDeadline;
    fn payload_parts(&self) -> (Vec<u8>, Vec<&[u8]>);
    fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError>;
}
impl WireMessageTestExt for crate::protocol::WireMessage {
    const RESULT_BATCH_TAG: u8 = Self::RESULT_BATCH_TAG;
    const FETCH_SHUFFLE_CHUNK_REPLY_TAG: u8 = Self::FETCH_SHUFFLE_CHUNK_REPLY_TAG;
    const FETCH_SHUFFLE_BATCH_REPLY_TAG: u8 = Self::FETCH_SHUFFLE_BATCH_REPLY_TAG;
    fn stage_deadline(&self) -> goose_vector::QueryDeadline {
        Self::stage_deadline(self)
    }
    fn query_deadline(&self) -> goose_vector::QueryDeadline {
        Self::query_deadline(self)
    }
    fn payload_parts(&self) -> (Vec<u8>, Vec<&[u8]>) {
        Self::payload_parts(self)
    }
    fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError> {
        Self::decode_owned(owner)
    }
}
pub trait ChunkPayloadTestExt: Sized {
    fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self;
}
impl ChunkPayloadTestExt for crate::protocol::ChunkPayload {
    fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        Self::from_owner(owner)
    }
}
pub trait ReceivePoolTestExt: Sized {
    fn receive_pool(&self) -> std::sync::Arc<goose_exec::MemoryPool>;
}
impl ReceivePoolTestExt for crate::DistributedGlobalContext {
    fn receive_pool(&self) -> std::sync::Arc<goose_exec::MemoryPool> {
        Self::receive_pool(self)
    }
}
pub trait IncomingExchangeTestExt {
    fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self;
}
impl IncomingExchangeTestExt for crate::protocol::IncomingExchangeSpec {
    fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self {
        Self::assigned(exchange_id, total_buckets, is_broadcast, assigned_buckets)
    }
}
pub trait CoordinatorTestExt {
    fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<crate::cluster::scan_credit::CreditJob>, DistributedError>;
}
impl CoordinatorTestExt for crate::Coordinator {
    fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<crate::cluster::scan_credit::CreditJob>, DistributedError> {
        self.register_credit_job(job_id, worker_addrs)
    }
}
pub trait WorkerNodeTestExt {
    fn state(&self) -> &std::sync::Arc<cluster::worker::WorkerState>;
}
impl WorkerNodeTestExt for WorkerNode {
    fn state(&self) -> &std::sync::Arc<cluster::worker::WorkerState> {
        &self.state
    }
}
pub mod cluster {
    pub const PREPARED_STAGE: u64 = crate::cluster::PREPARED_STAGE;
    pub use crate::cluster::stage_join::FilterKeySpec;

    pub const SHARED_EXCHANGE: u64 = crate::cluster::SHARED_EXCHANGE;
    pub use crate::cluster::context::*;
    pub use crate::cluster::*;
    pub mod aqe {
        pub use crate::cluster::aqe::*;
    }
    pub mod coordinator {
        pub use crate::cluster::coordinator::*;
        pub mod local {
            pub use crate::cluster::coordinator::local::*;
        }
        pub mod rpc {
            pub use crate::cluster::coordinator::rpc::*;
        }
    }
    pub mod exchange_stream {
        pub use crate::cluster::exchange_stream::*;
        pub mod committed {
            pub use crate::cluster::exchange_stream::committed::*;
        }
    }
    pub mod join_filter {
        pub use crate::cluster::join_filter::*;
    }
    pub mod scan_credit {
        pub use crate::cluster::scan_credit::*;
    }
    pub mod stage_dag {
        pub use crate::cluster::stage_dag::*;
    }
    pub mod stage_layout {
        pub use crate::cluster::stage_layout::*;
    }
    pub mod stage_recovery {
        pub use crate::cluster::stage_recovery::*;
    }
    pub mod worker {
        pub use crate::cluster::worker::*;
    }
}
pub mod job_registry {
    pub use crate::job_registry::*;
}
pub mod packed {
    pub use crate::packed::*;
}
pub mod protocol {
    pub use crate::protocol::*;
    pub mod buf {
        pub use crate::protocol::buf::*;
    }
    pub mod plan_codec {
        pub use crate::protocol::plan_codec::*;
    }
    pub mod wire {
        pub use crate::protocol::wire::*;
    }
}
pub mod result_stream {
    pub use crate::result_stream::*;
}
pub mod shuffle {
    use crate::shuffle::RetainFrame;
    use crate::shuffle::RetainLocal;
    pub fn transport<'a>(
        stage_limit: usize,
        pool: &'a std::sync::Arc<goose_exec::MemoryPool>,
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

    pub use crate::shuffle::*;
}
pub mod slots {
    pub use crate::slots::*;
}
pub mod transport {
    use std::time::Duration;
    pub const MAX_SPLIT_FRAME_BYTES: usize = crate::transport::MAX_SPLIT_FRAME_BYTES;
    pub const MAX_FRAME_BYTES: usize = crate::transport::MAX_FRAME_BYTES;
    pub const CONNECT_TIMEOUT: Duration = crate::transport::CONNECT_TIMEOUT;
    pub const TRANSFER_TIMEOUT: Duration = crate::transport::TRANSFER_TIMEOUT;
    pub const FRAME_TIMEOUT: Duration = crate::transport::FRAME_TIMEOUT;

    pub use crate::transport::client::send_scan_charge;
    pub use crate::transport::*;
    pub mod client {
        pub use crate::transport::client::*;
    }
    pub mod data_server {
        pub use crate::transport::data_server::*;
    }
    pub mod framing {
        pub use crate::transport::framing::*;
    }
    pub mod listener {
        pub use crate::transport::listener::*;
    }
    pub mod reactor {
        #[cfg(unix)]
        pub use crate::transport::reactor::unix::IdleReturn;
        pub use crate::transport::reactor::*;
    }
}
use crate::partition_store::FetchChunkRequest;
use crate::partition_store::LocalFetchResponse;
use crate::partition_store::PendingConsumeReclaim;
use crate::partition_store::ShufflePartitionStore;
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
