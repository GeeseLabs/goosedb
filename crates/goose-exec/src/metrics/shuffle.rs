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

//! Additive per-exchange measurements. A shared endpoint denotes work performed
//! once for several peers, for example encoding a broadcast before fan-out.
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::hash::DefaultHasher;
use std::hash::Hash;
use std::hash::Hasher;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use parking_lot::Mutex;

#[derive(
    Clone,
    Copy,
    Debug,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    rkyv::Archive,
    rkyv::Serialize,
    rkyv::Deserialize,
)]
pub struct ShuffleEdge {
    pub exchange: u64,
    pub sender: Option<u32>,
    pub receiver: Option<u32>,
}

macro_rules! define_shuffle_metrics {
    ($($variant:ident => ($label:literal, $receiver:expr)),* $(,)?) => {
        #[derive(
            Clone,
            Copy,
            Debug,
            PartialEq,
            Eq,
            PartialOrd,
            Ord,
            rkyv::Archive,
            rkyv::Serialize,
            rkyv::Deserialize,
        )]
        #[repr(u8)]
        pub enum ShuffleMetric {
            $($variant,)*
        }

        impl ShuffleMetric {
            pub const ALL: &[Self] = &[$(Self::$variant,)*];

            /// Display each observation once, on the side that performed the work.
            pub(crate) const fn receiver_side(self) -> bool {
                match self {
                    $(Self::$variant => $receiver,)*
                }
            }

            pub const fn label(self) -> &'static str {
                match self {
                    $(Self::$variant => $label,)*
                }
            }
        }
    };
}

define_shuffle_metrics! {
    EncodedFrames => ("encoded_frames", false),
    RawBytes => ("raw_bytes", false),
    EncodedBytes => ("encoded_bytes", false),
    EncodeCpuNs => ("encode_cpu_ns", false),
    CompressCpuNs => ("compress_cpu_ns", false),
    SentFrames => ("sent_frames", false),
    SentBytes => ("sent_bytes", false),
    ReceivedFrames => ("received_frames", true),
    ReceivedBytes => ("received_bytes", true),
    SendCpuNs => ("send_cpu_ns", false),
    ReceiveCpuNs => ("receive_cpu_ns", true),
    DecodeCpuNs => ("decode_cpu_ns", true),
    CreditWaitNs => ("credit_wait_ns", false),
    InputWaitNs => ("input_wait_ns", true),
    InboxSpillBytes => ("inbox_spill_bytes", true),
    RetainedSpillBytes => ("retained_spill_bytes", false),
    UnavailableCpuSamples => ("unavailable_cpu_samples", false),
    SentWireBytes => ("sent_wire_bytes", false),
    ReceivedWireBytes => ("received_wire_bytes", true),
    PullSendCpuNs => ("pull_send_cpu_ns", false),
    PullReceiveCpuNs => ("pull_receive_cpu_ns", true),
    PullReadNs => ("pull_read_ns", true),
    ObjectGetRequests => ("object_get_requests", true),
    ObjectGetBytes => ("object_get_bytes", true),
    ObjectGetIncomplete => ("object_get_incomplete", true),
    ObjectGetNs => ("object_get_ns", true),
    ObjectGetUnder1ms => ("object_get_under_1_ms", true),
    ObjectGetUnder5ms => ("object_get_1_to_5_ms", true),
    ObjectGetUnder20ms => ("object_get_5_to_20_ms", true),
    ObjectGetUnder100ms => ("object_get_20_to_100_ms", true),
    ObjectGetUnder500ms => ("object_get_100_to_500_ms", true),
    ObjectGetSlow => ("object_get_at_least_500_ms", true),
    ObjectPutRequests => ("object_put_requests", false),
    ObjectPutBytes => ("object_put_bytes", false),
    ObjectPutIncomplete => ("object_put_incomplete", false),
    ObjectPutNs => ("object_put_ns", false),
    ObjectPutUnder1ms => ("object_put_under_1_ms", false),
    ObjectPutUnder5ms => ("object_put_1_to_5_ms", false),
    ObjectPutUnder20ms => ("object_put_5_to_20_ms", false),
    ObjectPutUnder100ms => ("object_put_20_to_100_ms", false),
    ObjectPutUnder500ms => ("object_put_100_to_500_ms", false),
    ObjectPutSlow => ("object_put_at_least_500_ms", false),
    ObjectReadWaitNs => ("object_read_wait_ns", true),
}

pub type ShuffleCounters = BTreeMap<ShuffleMetric, u64>;
// Bound both live peer handles and the ClearJob payload. Eight dense edges encode
// to less than 16 KiB of JSON even with every counter set to u64::MAX. The cap
// admits an edge to every peer of a 256-worker exchange with headroom for the
// coordinator and concurrent exchanges.
pub(crate) const MAX_PEERS: usize = 512;
const PER_EXCHANGE: usize = 8;
pub(crate) const HASH_SAMPLE: usize = 256;

fn admit<T>(edges: &BTreeMap<ShuffleEdge, T>, edge: ShuffleEdge) -> bool {
    if edges.contains_key(&edge) {
        return true;
    }
    let start = ShuffleEdge {
        exchange: edge.exchange,
        sender: None,
        receiver: None,
    };
    edges.len() < MAX_PEERS
        && edges
            .range(start..)
            .take_while(|(e, _)| e.exchange == edge.exchange)
            .take(PER_EXCHANGE)
            .count()
            < PER_EXCHANGE
}

#[derive(Default, Debug, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct OmittedEdges {
    // Keep the k smallest consistent hashes for a mergeable distinct count.
    #[rkyv(with = goose_ir::rkyv_ext::UniqueBTreeSet)]
    pub(crate) smallest: BTreeSet<u64>,
    pub(crate) approximate: bool,
}

impl OmittedEdges {
    pub(crate) fn insert(&mut self, hash: u64) {
        if self.smallest.len() < HASH_SAMPLE {
            self.smallest.insert(hash);
            return;
        }
        if self.smallest.contains(&hash) {
            return;
        }
        self.approximate = true;
        if self.smallest.last().is_some_and(|last| hash < *last) {
            self.smallest.pop_last();
            self.smallest.insert(hash);
        }
    }
    fn observe(&mut self, edge: ShuffleEdge) {
        let mut hash = DefaultHasher::new();
        edge.hash(&mut hash);
        self.insert(hash.finish());
    }
    pub fn count(&self) -> u64 {
        if self.approximate {
            let limit = self.smallest.last().copied().unwrap_or(u64::MAX).max(1);
            (((HASH_SAMPLE - 1) as f64) * u64::MAX as f64 / limit as f64).round() as u64
        } else {
            self.smallest.len() as u64
        }
    }
    pub fn is_estimate(&self) -> bool {
        self.approximate
    }
}

/// Serializes `BTreeMap<ShuffleEdge, ShuffleCounters>` as nested vecs and rejects duplicate
/// edges or metrics on decode.
struct ShuffleEdgesWire;

impl rkyv::with::ArchiveWith<BTreeMap<ShuffleEdge, ShuffleCounters>> for ShuffleEdgesWire {
    type Archived = rkyv::Archived<Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)>>;
    type Resolver = <Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)> as rkyv::Archive>::Resolver;

    fn resolve_with(
        field: &BTreeMap<ShuffleEdge, ShuffleCounters>,
        resolver: Self::Resolver,
        out: rkyv::Place<Self::Archived>,
    ) {
        rkyv::vec::ArchivedVec::resolve_from_len(field.len(), resolver, out);
    }
}

impl<S> rkyv::with::SerializeWith<BTreeMap<ShuffleEdge, ShuffleCounters>, S> for ShuffleEdgesWire
where
    S: rkyv::rancor::Fallible + rkyv::ser::Allocator + rkyv::ser::Writer + ?Sized,
{
    fn serialize_with(
        field: &BTreeMap<ShuffleEdge, ShuffleCounters>,
        serializer: &mut S,
    ) -> Result<Self::Resolver, S::Error> {
        let entries: Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)> = field
            .iter()
            .map(|(edge, counters)| (*edge, counters.iter().map(|(&m, &v)| (m, v)).collect()))
            .collect();
        rkyv::Serialize::serialize(&entries, serializer)
    }
}

impl<D>
    rkyv::with::DeserializeWith<
        rkyv::Archived<Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)>>,
        BTreeMap<ShuffleEdge, ShuffleCounters>,
        D,
    > for ShuffleEdgesWire
where
    D: rkyv::rancor::Fallible + ?Sized,
    D::Error: rkyv::rancor::Source,
{
    fn deserialize_with(
        field: &rkyv::Archived<Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)>>,
        deserializer: &mut D,
    ) -> Result<BTreeMap<ShuffleEdge, ShuffleCounters>, D::Error> {
        let entries: Vec<(ShuffleEdge, Vec<(ShuffleMetric, u64)>)> =
            rkyv::Deserialize::deserialize(field, deserializer)?;
        let mut edges = BTreeMap::new();
        for (edge, pairs) in entries {
            let mut counters = ShuffleCounters::new();
            for (metric, value) in pairs {
                if counters.insert(metric, value).is_some() {
                    return Err(<D::Error as rkyv::rancor::Source>::new(
                        goose_ir::rkyv_ext::WireDecodeError("Duplicate shuffle metric"),
                    ));
                }
            }
            if edges.insert(edge, counters).is_some() {
                return Err(<D::Error as rkyv::rancor::Source>::new(
                    goose_ir::rkyv_ext::WireDecodeError("Duplicate shuffle edge"),
                ));
            }
        }
        Ok(edges)
    }
}

#[derive(Debug, Default, Clone, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ShuffleProfile {
    #[rkyv(with = ShuffleEdgesWire)]
    pub edges: BTreeMap<ShuffleEdge, ShuffleCounters>,
    #[rkyv(with = goose_ir::rkyv_ext::UniqueBTreeMap)]
    pub omitted: ShuffleCounters,
    pub omitted_edges: OmittedEdges,
    #[rkyv(with = rkyv::with::Skip)]
    pub prior_attempt_missing: bool,
}

fn add_counts(dst: &mut ShuffleCounters, src: &ShuffleCounters) {
    for (metric, value) in src {
        let n = dst.entry(*metric).or_default();
        *n = n.saturating_add(*value);
    }
}

pub fn merge(profile: &mut ShuffleProfile, other: &ShuffleProfile) {
    for (edge, counters) in &other.edges {
        if admit(&profile.edges, *edge) {
            add_counts(profile.edges.entry(*edge).or_default(), counters);
        } else {
            profile.omitted_edges.observe(*edge);
            add_counts(&mut profile.omitted, counters);
        }
    }
    for &hash in &other.omitted_edges.smallest {
        profile.omitted_edges.insert(hash);
    }
    profile.omitted_edges.approximate |= other.omitted_edges.approximate;
    add_counts(&mut profile.omitted, &other.omitted);
    profile.prior_attempt_missing |= other.prior_attempt_missing;
}

#[derive(Default)]
struct PeerMap {
    details: BTreeMap<ShuffleEdge, PeerCounters>,
    omitted_edges: OmittedEdges,
    omitted: PeerCounters,
}

/// Peer handles are resolved per stream; observations after the detail cap
/// accumulate in the shared counter set without growing the worker reply.
#[derive(Default)]
pub(crate) struct ShuffleRecorder {
    peers: Mutex<PeerMap>,
}
pub(crate) type PeerCounters = Arc<Mutex<ShuffleCounters>>;

impl ShuffleRecorder {
    pub(crate) fn peer(&self, edge: ShuffleEdge) -> PeerCounters {
        let mut peers = self.peers.lock();
        if admit(&peers.details, edge) {
            return peers.details.entry(edge).or_default().clone();
        }
        peers.omitted_edges.observe(edge);
        peers.omitted.clone()
    }

    pub(crate) fn snapshot(&self) -> ShuffleProfile {
        let peers = self.peers.lock();
        let omitted = peers.omitted.lock().clone();
        ShuffleProfile {
            edges: peers
                .details
                .iter()
                .filter_map(|(edge, peer)| {
                    let counters = peer.lock();
                    (!counters.is_empty()).then(|| (*edge, counters.clone()))
                })
                .collect(),
            omitted,
            omitted_edges: peers.omitted_edges.clone(),
            prior_attempt_missing: false,
        }
    }
}

pub(crate) fn record(peer: &PeerCounters, values: &[(ShuffleMetric, u64)]) {
    let mut counters = peer.lock();
    for &(metric, value) in values {
        let count = counters.entry(metric).or_default();
        *count = count.saturating_add(value);
    }
}

pub(crate) fn cpu_now_for_host(host: &goose_ir::GlobalContext) -> Option<u64> {
    host.thread_cpu_time_ns()
}

pub(crate) fn cpu_now() -> Option<u64> {
    cpu_now_for_host(&crate::pool::active_driver_host())
}

pub(crate) fn cpu_delta(metric: ShuffleMetric, start: Option<u64>) -> (ShuffleMetric, u64) {
    match start.and_then(|start| cpu_now()?.checked_sub(start)) {
        Some(ns) => (metric, ns),
        None => (ShuffleMetric::UnavailableCpuSamples, 1),
    }
}

/// Distributed profiles collect exchange counters by default. A coordinator
/// can disable the collector when measuring its overhead on the same plan.
pub(crate) fn enabled_for_host(host: &goose_ir::GlobalContext) -> bool {
    host.env_var("GOOSE_SHUFFLE_PROFILE").as_deref() != Some("0")
}

pub(crate) fn enabled() -> bool {
    enabled_for_host(&crate::pool::active_driver_host())
}

pub(crate) fn observe_store(
    store: &Arc<dyn goose_vector::ShuffleStore>,
    peer: Option<PeerCounters>,
) -> Arc<dyn goose_vector::ShuffleStore> {
    let Some(peer) = peer else {
        return store.clone();
    };
    let observer = Arc::new(
        move |get: bool, bytes: u64, elapsed: std::time::Duration, success: bool| {
            let (requests, payload, duration, incomplete, buckets) = if get {
                (
                    ShuffleMetric::ObjectGetRequests,
                    ShuffleMetric::ObjectGetBytes,
                    ShuffleMetric::ObjectGetNs,
                    ShuffleMetric::ObjectGetIncomplete,
                    [
                        ShuffleMetric::ObjectGetUnder1ms,
                        ShuffleMetric::ObjectGetUnder5ms,
                        ShuffleMetric::ObjectGetUnder20ms,
                        ShuffleMetric::ObjectGetUnder100ms,
                        ShuffleMetric::ObjectGetUnder500ms,
                        ShuffleMetric::ObjectGetSlow,
                    ],
                )
            } else {
                (
                    ShuffleMetric::ObjectPutRequests,
                    ShuffleMetric::ObjectPutBytes,
                    ShuffleMetric::ObjectPutNs,
                    ShuffleMetric::ObjectPutIncomplete,
                    [
                        ShuffleMetric::ObjectPutUnder1ms,
                        ShuffleMetric::ObjectPutUnder5ms,
                        ShuffleMetric::ObjectPutUnder20ms,
                        ShuffleMetric::ObjectPutUnder100ms,
                        ShuffleMetric::ObjectPutUnder500ms,
                        ShuffleMetric::ObjectPutSlow,
                    ],
                )
            };
            let bucket = [1, 5, 20, 100, 500].partition_point(|ms| *ms <= elapsed.as_millis());
            record(
                &peer,
                &[
                    (requests, 1),
                    (payload, bytes),
                    (duration, elapsed.as_nanos() as u64),
                    (incomplete, u64::from(!success)),
                    (buckets[bucket], 1),
                ],
            );
        },
    );
    store
        .with_request_observer(observer)
        .unwrap_or_else(|| store.clone())
}

/// Process-wide atomic telemetry for the three-tier shuffle reservoir and deferred cleanup queue,
/// exposed on `/metrics`.
#[derive(Debug, Default)]
pub struct ShuffleReservoirMetrics {
    pub mem_bytes: AtomicUsize,
    pub inflight_local_slots: AtomicUsize,
    pub inflight_s3_slots: AtomicUsize,
    pub local_spill_bytes_total: AtomicU64,
    pub s3_overflow_bytes_total: AtomicU64,
    pub s3_overflow_blocks_total: AtomicU64,
    pub gate_opens_total: AtomicU64,
    pub backpressure_waits_total: AtomicU64,
    pub pending_cleanup_jobs: AtomicUsize,
    pub reconciled_cleanups_total: AtomicU64,
    pub coalesce_retries_total: AtomicU64,
}

/// Point-in-time snapshot of [`ShuffleReservoirMetrics`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShuffleReservoirMetricsSnapshot {
    pub mem_bytes: usize,
    pub inflight_local_slots: usize,
    pub inflight_s3_slots: usize,
    pub local_spill_bytes_total: u64,
    pub s3_overflow_bytes_total: u64,
    pub s3_overflow_blocks_total: u64,
    pub gate_opens_total: u64,
    pub backpressure_waits_total: u64,
    pub pending_cleanup_jobs: usize,
    pub reconciled_cleanups_total: u64,
    pub coalesce_retries_total: u64,
}

impl ShuffleReservoirMetricsSnapshot {
    /// Accumulates another host/worker snapshot into this cluster aggregate.
    pub fn merge_add(&mut self, other: &Self) {
        self.mem_bytes = self.mem_bytes.saturating_add(other.mem_bytes);
        self.inflight_local_slots = self
            .inflight_local_slots
            .saturating_add(other.inflight_local_slots);
        self.inflight_s3_slots = self
            .inflight_s3_slots
            .saturating_add(other.inflight_s3_slots);
        self.local_spill_bytes_total = self
            .local_spill_bytes_total
            .saturating_add(other.local_spill_bytes_total);
        self.s3_overflow_bytes_total = self
            .s3_overflow_bytes_total
            .saturating_add(other.s3_overflow_bytes_total);
        self.s3_overflow_blocks_total = self
            .s3_overflow_blocks_total
            .saturating_add(other.s3_overflow_blocks_total);
        self.gate_opens_total = self.gate_opens_total.saturating_add(other.gate_opens_total);
        self.backpressure_waits_total = self
            .backpressure_waits_total
            .saturating_add(other.backpressure_waits_total);
        self.pending_cleanup_jobs = self
            .pending_cleanup_jobs
            .saturating_add(other.pending_cleanup_jobs);
        self.reconciled_cleanups_total = self
            .reconciled_cleanups_total
            .saturating_add(other.reconciled_cleanups_total);
        self.coalesce_retries_total = self
            .coalesce_retries_total
            .saturating_add(other.coalesce_retries_total);
    }
}

impl ShuffleReservoirMetrics {
    pub fn snapshot(&self) -> ShuffleReservoirMetricsSnapshot {
        ShuffleReservoirMetricsSnapshot {
            mem_bytes: self.mem_bytes.load(Ordering::Relaxed),
            inflight_local_slots: self.inflight_local_slots.load(Ordering::Relaxed),
            inflight_s3_slots: self.inflight_s3_slots.load(Ordering::Relaxed),
            local_spill_bytes_total: self.local_spill_bytes_total.load(Ordering::Relaxed),
            s3_overflow_bytes_total: self.s3_overflow_bytes_total.load(Ordering::Relaxed),
            s3_overflow_blocks_total: self.s3_overflow_blocks_total.load(Ordering::Relaxed),
            gate_opens_total: self.gate_opens_total.load(Ordering::Relaxed),
            backpressure_waits_total: self.backpressure_waits_total.load(Ordering::Relaxed),
            pending_cleanup_jobs: self.pending_cleanup_jobs.load(Ordering::Relaxed),
            reconciled_cleanups_total: self.reconciled_cleanups_total.load(Ordering::Relaxed),
            coalesce_retries_total: self.coalesce_retries_total.load(Ordering::Relaxed),
        }
    }
}
