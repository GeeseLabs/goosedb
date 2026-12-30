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

use goose_ir::SortExpr;

use crate::ExecError;
use crate::ExecutionContext;
use crate::MemoryPool;
use crate::OperatorMetrics;
use crate::PhysicalPlan;
use crate::ScanTiming;
use crate::distributed::DistributedError;
use crate::distributed::DistributedGlobalContext;
use crate::distributed::protocol::BufReader;
use crate::distributed::protocol::ChunkPayload;
use crate::distributed::protocol::KeyRange;
use crate::distributed::protocol::WireMessage;
use crate::metrics::OutputSchedule;
use crate::planner::WitnessSpec;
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
    fn insert(&mut self, value: i64, pool: Option<&Arc<MemoryPool>>);
    fn merge(&mut self, other: Self, pool: Option<&Arc<MemoryPool>>);
    fn into_scan_set(self, slot: usize) -> Option<goose_ir::ScanKeySet>;
    fn with_words(self, words: Vec<u64>, is_bloom: bool) -> Self;
    fn word_capacity(&self) -> usize;
}
impl KeyRangeTestExt for KeyRange {
    const MAX_FILTER_KEYS: usize = KeyRange::MAX_FILTER_KEYS;
    const MAX_WORDS: usize = KeyRange::MAX_WORDS;
    fn capacity(rows: Option<f64>) -> usize {
        KeyRange::capacity(rows)
    }
    fn insert_shared(words: &[std::sync::atomic::AtomicU64], value: i64) {
        KeyRange::insert_shared(words, value)
    }
    fn from_shared(
        min: i64,
        max: i64,
        mask: u64,
        words: Vec<u64>,
        observed: Option<Vec<i64>>,
    ) -> Self {
        KeyRange::from_shared(min, max, mask, words, observed)
    }
    fn insert(&mut self, value: i64, pool: Option<&Arc<MemoryPool>>) {
        KeyRange::insert(self, value, pool)
    }
    fn merge(&mut self, other: Self, pool: Option<&Arc<MemoryPool>>) {
        KeyRange::merge(self, other, pool)
    }
    fn into_scan_set(self, slot: usize) -> Option<goose_ir::ScanKeySet> {
        KeyRange::into_scan_set(self, slot)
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
impl WireMessageTestExt for WireMessage {
    const RESULT_BATCH_TAG: u8 = WireMessage::RESULT_BATCH_TAG;
    const FETCH_SHUFFLE_CHUNK_REPLY_TAG: u8 = WireMessage::FETCH_SHUFFLE_CHUNK_REPLY_TAG;
    const FETCH_SHUFFLE_BATCH_REPLY_TAG: u8 = WireMessage::FETCH_SHUFFLE_BATCH_REPLY_TAG;
    fn stage_deadline(&self) -> goose_vector::QueryDeadline {
        WireMessage::stage_deadline(self)
    }
    fn query_deadline(&self) -> goose_vector::QueryDeadline {
        WireMessage::query_deadline(self)
    }
    fn payload_parts(&self) -> (Vec<u8>, Vec<&[u8]>) {
        WireMessage::payload_parts(self)
    }
    fn decode_owned(
        owner: impl AsRef<[u8]> + Send + Sync + 'static,
    ) -> exn::Result<Self, DistributedError> {
        WireMessage::decode_owned(owner)
    }
}
pub trait ChunkPayloadTestExt: Sized {
    fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self;
}
impl ChunkPayloadTestExt for ChunkPayload {
    fn from_owner(owner: impl AsRef<[u8]> + Send + Sync + 'static) -> Self {
        ChunkPayload::from_owner(owner)
    }
}
pub trait BufReaderTestExt<'a>: Sized {
    fn initial_capacity<T>(&self, len: usize) -> usize;
    fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, DistributedError>,
    ) -> exn::Result<Option<T>, DistributedError>;
}
impl<'a> BufReaderTestExt<'a> for BufReader<'a> {
    fn initial_capacity<T>(&self, len: usize) -> usize {
        BufReader::initial_capacity::<T>(self, len)
    }
    fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, DistributedError>,
    ) -> exn::Result<Option<T>, DistributedError> {
        BufReader::read_opt(self, decode)
    }
}
pub trait PhysicalPlanTestExt: Sized {
    fn produces_ordered_rows(&self) -> bool;
    fn ordered_on(&self, keys: &[SortExpr]) -> bool;
    fn require_order(self, keys: &[SortExpr]) -> Self;
}
impl PhysicalPlanTestExt for PhysicalPlan {
    fn produces_ordered_rows(&self) -> bool {
        PhysicalPlan::produces_ordered_rows(self)
    }
    fn ordered_on(&self, keys: &[SortExpr]) -> bool {
        PhysicalPlan::ordered_on(self, keys)
    }
    fn require_order(self, keys: &[SortExpr]) -> Self {
        PhysicalPlan::require_order(self, keys)
    }
}
pub trait WitnessSpecTestExt: Sized {
    fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError>;
    fn set_candidate_rows(&mut self, rows: usize);
    fn set_witness_rows(&mut self, rows: u64);
}
impl WitnessSpecTestExt for WitnessSpec {
    fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        WitnessSpec::summarize(self, plan)
    }
    fn set_candidate_rows(&mut self, rows: usize) {
        self.candidate_rows = Some(rows);
    }
    fn set_witness_rows(&mut self, rows: u64) {
        self.witness_rows = rows;
    }
}
pub trait ReceivePoolTestExt: Sized {
    fn receive_pool(&self) -> Arc<MemoryPool>;
}
impl ReceivePoolTestExt for DistributedGlobalContext {
    fn receive_pool(&self) -> Arc<MemoryPool> {
        DistributedGlobalContext::receive_pool(self)
    }
}
pub trait OperatorMetricsTestExt: Sized {
    fn new_join() -> Arc<Self>;
    fn record_scan_timing(&self, timing: &ScanTiming);
    fn record_claim_ns(&self, ns: u64);
}
impl OperatorMetricsTestExt for OperatorMetrics {
    fn new_join() -> Arc<Self> {
        OperatorMetrics::new_join()
    }
    fn record_scan_timing(&self, timing: &ScanTiming) {
        OperatorMetrics::record_scan_timing(self, timing)
    }
    fn record_claim_ns(&self, ns: u64) {
        OperatorMetrics::record_claim_ns(self, ns)
    }
}
pub trait OutputScheduleTestExt: Sized {
    fn merge(&mut self, other: &Self);
}
impl OutputScheduleTestExt for OutputSchedule {
    fn merge(&mut self, other: &Self) {
        OutputSchedule::merge(self, other)
    }
}
pub trait ExecutionContextTestExt<'a>: Sized {
    fn set_parent_cancelled(&mut self, flag: &'a std::sync::atomic::AtomicBool);
    fn check_cancelled(&self) -> exn::Result<(), ExecError>;
    fn set_cte_cache(&mut self, cache: &'a TestCteCache);
}
impl<'a> ExecutionContextTestExt<'a> for ExecutionContext<'a> {
    fn set_parent_cancelled(&mut self, flag: &'a std::sync::atomic::AtomicBool) {
        self.parent_cancelled = Some(flag);
    }
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        ExecutionContext::check_cancelled(self)
    }
    fn set_cte_cache(&mut self, cache: &'a TestCteCache) {
        self.cte_results = Some(&cache.0);
    }
}
#[derive(Default)]
pub struct TestCteCache(crate::engine::CteResults);

pub trait IncomingExchangeTestExt {
    fn assigned(
        exchange_id: u64,
        total_buckets: u16,
        is_broadcast: bool,
        assigned_buckets: Vec<u16>,
    ) -> Self;
}
impl IncomingExchangeTestExt for crate::distributed::protocol::IncomingExchangeSpec {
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
    ) -> exn::Result<Option<crate::distributed::cluster::scan_credit::CreditJob>, DistributedError>;
}
impl CoordinatorTestExt for crate::Coordinator {
    fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<crate::distributed::cluster::scan_credit::CreditJob>, DistributedError>
    {
        self.register_credit_job(job_id, worker_addrs)
    }
}
