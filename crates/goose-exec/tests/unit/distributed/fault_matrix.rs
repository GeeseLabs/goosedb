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

//! Fault matrix for the packed shuffle publish/open/read lifecycle. Every injected store
//! fault must surface its typed error code and release every pool reservation.

use std::collections::HashMap;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use exn::Exn;
use goose_exec::ExecError;
use goose_exec::MemoryPool;
use goose_exec::MemoryReservation;
use goose_exec::distributed::decode_wire_chunk as decode_row_vector_chunk;
use goose_exec::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleSegmentWriter;
use goose_vector::ShuffleStore;
use goose_vector::Vector;
use goose_vector::encode_row_vector_chunk;
use parking_lot::Mutex;

use super::packed::Publisher;
use super::packed::Segment;
use super::protocol::ChunkRun;

const JOB: u64 = 41;
const ATTEMPT: u64 = 7;
const BLOCK_BYTES: usize = 512;
/// Pool headroom left while opening a segment so the index cannot be held inline.
const PAGED_HEADROOM: usize = 1024;

#[derive(Clone, Copy, Debug)]
enum Fault {
    Clean,
    WriterOpen(ErrorCode),
    WriterAppendNth(usize, ErrorCode),
    WriterFinish(ErrorCode),
    Publish(ErrorCode),
    IndexPrefix(ErrorCode),
    IndexPrefixCorruptMagic,
    IndexPrefixTruncated,
    DataRangeNth(usize, ErrorCode),
    DataRangeTruncated,
    DataRangeBitFlip,
}

impl Fault {
    fn expected(self) -> Option<ErrorCode> {
        match self {
            Fault::Clean => None,
            Fault::WriterOpen(code)
            | Fault::WriterAppendNth(_, code)
            | Fault::WriterFinish(code)
            | Fault::Publish(code)
            | Fault::IndexPrefix(code)
            | Fault::DataRangeNth(_, code) => Some(code),
            Fault::IndexPrefixCorruptMagic
            | Fault::IndexPrefixTruncated
            | Fault::DataRangeTruncated
            | Fault::DataRangeBitFlip => Some(ErrorCode::DataCorruption),
        }
    }
}

#[derive(Default)]
struct Objects {
    data: HashMap<ShuffleSegmentId, Vec<u8>>,
    index: HashMap<ShuffleSegmentId, Vec<u8>>,
    completion: HashMap<ShuffleSegmentId, Vec<u8>>,
}

/// In-memory shuffle store that injects one fault at a fixed lifecycle site.
struct FaultyShuffleStore {
    fault: Fault,
    stage_bytes: usize,
    objects: Mutex<Objects>,
    appends: AtomicUsize,
    data_reads: AtomicUsize,
    coalesced: AtomicUsize,
    fired: AtomicBool,
}

impl FaultyShuffleStore {
    fn new(fault: Fault, stage_bytes: usize) -> Arc<Self> {
        Arc::new(Self {
            fault,
            stage_bytes,
            objects: Mutex::default(),
            appends: AtomicUsize::new(0),
            data_reads: AtomicUsize::new(0),
            coalesced: AtomicUsize::new(0),
            fired: AtomicBool::new(false),
        })
    }

    fn inject(&self, code: ErrorCode, site: &str) -> Exn<IoError> {
        self.fired.store(true, Ordering::Release);
        Exn::new(IoError::new(code, format!("Injected {site} fault")))
    }

    fn corrupt(&self) {
        self.fired.store(true, Ordering::Release);
    }
}

fn missing(id: ShuffleSegmentId) -> Exn<IoError> {
    Exn::new(IoError::table_not_found(format!(
        "Missing shuffle object {id:?}"
    )))
}

struct FaultyWriter<'a> {
    store: &'a FaultyShuffleStore,
    id: ShuffleSegmentId,
    data: Vec<u8>,
}

impl ShuffleSegmentWriter for FaultyWriter<'_> {
    fn append(&mut self, data: Vec<u8>) -> exn::Result<(), IoError> {
        let nth = self.store.appends.fetch_add(1, Ordering::AcqRel);
        if let Fault::WriterAppendNth(n, code) = self.store.fault
            && nth == n
        {
            return Err(self.store.inject(code, "segment append"));
        }
        self.data.extend_from_slice(&data);
        Ok(())
    }

    fn finish(&mut self) -> exn::Result<(), IoError> {
        if let Fault::WriterFinish(code) = self.store.fault {
            return Err(self.store.inject(code, "segment finish"));
        }
        let data = std::mem::take(&mut self.data);
        self.store.objects.lock().data.insert(self.id, data);
        Ok(())
    }
}

impl ShuffleStore for FaultyShuffleStore {
    fn segment_block_bytes(&self) -> usize {
        BLOCK_BYTES
    }

    fn segment_upload_concurrency(&self) -> usize {
        2
    }

    fn segment_stage_bytes(&self) -> usize {
        self.stage_bytes
    }

    // `segment_writer_concurrent` delegates here by default, so this covers both open paths.
    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, IoError> {
        if let Fault::WriterOpen(code) = self.fault {
            return Err(self.inject(code, "segment writer open"));
        }
        Ok(Box::new(FaultyWriter {
            store: self,
            id,
            data: Vec::new(),
        }))
    }

    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), IoError> {
        if let Fault::Publish(code) = self.fault {
            return Err(self.inject(code, "publish"));
        }
        let mut objects = self.objects.lock();
        if !objects.data.contains_key(&id) {
            return Err(missing(id));
        }
        objects.index.insert(id, index);
        objects.completion.insert(id, completion);
        Ok(())
    }

    fn completion(&self, id: ShuffleSegmentId, max_bytes: usize) -> exn::Result<Vec<u8>, IoError> {
        let objects = self.objects.lock();
        let completion = objects.completion.get(&id).ok_or_else(|| missing(id))?;
        if completion.len() > max_bytes {
            return Err(Exn::new(IoError::data_corruption(
                "Shuffle completion exceeds limit",
            )));
        }
        Ok(completion.clone())
    }

    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, IoError> {
        let objects = self.objects.lock();
        let index = objects.index.get(&id).ok_or_else(|| missing(id))?;
        Ok(index.len() as u64)
    }

    fn segment_index_prefix(
        &self,
        id: ShuffleSegmentId,
        prefix_bytes: usize,
    ) -> exn::Result<(u64, Vec<u8>), IoError> {
        match self.fault {
            Fault::IndexPrefix(code) => return Err(self.inject(code, "index prefix")),
            Fault::IndexPrefixTruncated => {
                // A length below the fixed 24-byte header.
                self.corrupt();
                return Ok((16, vec![0; 16]));
            }
            _ => {}
        }
        let objects = self.objects.lock();
        let index = objects.index.get(&id).ok_or_else(|| missing(id))?;
        let mut prefix = index[..index.len().min(prefix_bytes)].to_vec();
        if matches!(self.fault, Fault::IndexPrefixCorruptMagic) {
            self.corrupt();
            prefix[0] ^= 0xff;
        }
        Ok((index.len() as u64, prefix))
    }

    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, IoError> {
        if !index {
            let nth = self.data_reads.fetch_add(1, Ordering::AcqRel);
            if let Fault::DataRangeNth(n, code) = self.fault
                && nth == n
            {
                return Err(self.inject(code, "segment range"));
            }
        }
        let objects = self.objects.lock();
        let object = if index {
            objects.index.get(&id)
        } else {
            objects.data.get(&id)
        }
        .ok_or_else(|| missing(id))?;
        let start = usize::try_from(start)
            .unwrap_or(usize::MAX)
            .min(object.len());
        let end = start.saturating_add(len).min(object.len());
        let mut bytes = object[start..end].to_vec();
        if !index {
            match self.fault {
                Fault::DataRangeTruncated if !bytes.is_empty() => {
                    self.corrupt();
                    bytes.pop();
                }
                // Every read starts at a frame boundary. Byte 7 is the high byte of the first
                // frame's u32 length prefix, which then points past the end of the chunk.
                Fault::DataRangeBitFlip if bytes.len() > 7 => {
                    self.corrupt();
                    bytes[7] ^= 0xff;
                }
                _ => {}
            }
        }
        Ok(bytes)
    }

    fn record_coalesced_ranges(&self, additional: usize) {
        self.coalesced.fetch_add(additional, Ordering::AcqRel);
    }

    fn cleanup_job(&self, job_id: u64) -> exn::Result<(), IoError> {
        let mut objects = self.objects.lock();
        objects.data.retain(|id, _| id.job != job_id);
        objects.index.retain(|id, _| id.job != job_id);
        objects.completion.retain(|id, _| id.job != job_id);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct Shape {
    buckets: u16,
    frames: u64,
}

#[derive(Debug, PartialEq, Eq)]
struct Lifecycle {
    /// Decoded row count of each frame, per bucket in sequence order.
    rows: Vec<Vec<usize>>,
    inline: bool,
    /// `(bucket, seq)` of the frame stored at data offset zero.
    first_frame: Option<(u16, u64)>,
}

fn frame_rows(bucket: u16, seq: u64) -> usize {
    1 + usize::from(bucket) + seq as usize
}

fn expected(shape: Shape, staged: bool, inline: bool) -> Lifecycle {
    Lifecycle {
        rows: (0..shape.buckets)
            .map(|bucket| {
                (0..shape.frames)
                    .map(|seq| frame_rows(bucket, seq))
                    .collect()
            })
            .collect(),
        inline,
        // Producers append in reverse bucket order. Staging sorts each run by (bucket, seq).
        first_frame: Some(if staged {
            (0, 0)
        } else {
            (shape.buckets - 1, 0)
        }),
    }
}

fn frame(schema: &Arc<Schema>, rows: usize) -> Vec<u8> {
    let column = Vector::new_constant(ScalarValue::Int64(1), rows);
    let batch = RowVector::new(schema.clone(), vec![column]).expect("valid batch");
    encode_row_vector_chunk(&[batch])
}

fn pin_all_but(pool: &Arc<MemoryPool>, headroom: usize) -> MemoryReservation {
    assert!(pool.is_bounded(), "a paged index needs a bounded pool");
    let mut pressure = MemoryReservation::new(Some(pool.clone()), "Index pressure");
    pressure
        .try_grow(pool.available_bytes().saturating_sub(headroom))
        .expect("pin pool headroom");
    pressure
}

/// Publishes `shape`, then opens the segment and reads each bucket with one coalesced read.
/// Every handle is dropped before this returns.
fn run_lifecycle(
    store: &Arc<dyn ShuffleStore>,
    pool: &Arc<MemoryPool>,
    shape: Shape,
    paged_index: bool,
) -> Result<Lifecycle, ErrorCode> {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let mut writer = Publisher::open(store, JOB, ATTEMPT, 0, usize::from(shape.buckets), pool)
        .map_err(|e| e.code)?;
    for seq in 0..shape.frames {
        for bucket in (0..shape.buckets).rev() {
            writer
                .append(bucket, seq, frame(&schema, frame_rows(bucket, seq)))
                .map_err(|e| e.code)?;
        }
    }
    writer
        .finish()
        .map_err(|e| e.code)?
        .publish(vec![1])
        .map_err(|e| e.code)?;

    let run = |bucket: u16| ChunkRun {
        attempt: ATTEMPT,
        fragment: 0,
        bucket,
        count: shape.frames,
    };
    let pressure = paged_index.then(|| pin_all_but(pool, PAGED_HEADROOM));
    let segment = Segment::open(store, JOB, run(0), pool);
    drop(pressure);
    let segment = segment.map_err(|e| e.code)?;
    let mut rows = Vec::with_capacity(usize::from(shape.buckets));
    let mut first_frame = None;
    for bucket in 0..shape.buckets {
        let ranges = (0..shape.frames)
            .map(|seq| segment.extent(run(bucket), seq))
            .collect::<exn::Result<Vec<_>, ExecError>>()
            .map_err(|e| e.code)?;
        if let Some(seq) = ranges.iter().position(|r| r.start == 0) {
            first_frame = Some((bucket, seq as u64));
        }
        let payloads = segment.read(&ranges, pool).map_err(|e| e.code)?;
        let mut counts = Vec::with_capacity(payloads.len());
        for payload in &payloads {
            let batches = decode_row_vector_chunk(payload).map_err(|e| e.code)?;
            counts.push(batches.iter().map(|b| b.num_rows).sum::<usize>());
        }
        rows.push(counts);
    }
    Ok(Lifecycle {
        rows,
        inline: segment.inline(),
        first_frame,
    })
}

#[test]
fn packed_shuffle_fault_matrix_preserves_codes_and_balances_memory() {
    const SHAPE: Shape = Shape {
        buckets: 3,
        frames: 4,
    };
    let faults = [
        Fault::Clean,
        Fault::WriterOpen(ErrorCode::Transport),
        Fault::WriterOpen(ErrorCode::AccessDenied),
        Fault::WriterAppendNth(1, ErrorCode::Transport),
        Fault::WriterAppendNth(1, ErrorCode::Cancelled),
        Fault::WriterFinish(ErrorCode::Transport),
        Fault::Publish(ErrorCode::Transport),
        Fault::Publish(ErrorCode::CasConflict),
        Fault::IndexPrefix(ErrorCode::Transport),
        Fault::IndexPrefixCorruptMagic,
        Fault::IndexPrefixTruncated,
        Fault::DataRangeNth(0, ErrorCode::Transport),
        Fault::DataRangeTruncated,
        Fault::DataRangeBitFlip,
    ];
    for stage_bytes in [0, 8192] {
        for pool_limit in [None, Some(256usize << 10)] {
            for fault in faults {
                let label = format!("stage={stage_bytes} pool={pool_limit:?} fault={fault:?}");
                let pool = pool_limit.map_or_else(MemoryPool::unbounded, MemoryPool::new);
                let store = FaultyShuffleStore::new(fault, stage_bytes);
                let dyn_store: Arc<dyn ShuffleStore> = store.clone();
                let outcome = std::panic::catch_unwind(AssertUnwindSafe(|| {
                    run_lifecycle(&dyn_store, &pool, SHAPE, false)
                }))
                .unwrap_or_else(|_| panic!("{label}: lifecycle panicked"));
                match (fault.expected(), outcome) {
                    (None, Ok(got)) => {
                        assert_eq!(got, expected(SHAPE, stage_bytes > 0, true), "{label}");
                    }
                    (Some(want), Err(got)) => assert_eq!(got, want, "{label}"),
                    (want, got) => panic!("{label}: expected {want:?}, got {got:?}"),
                }
                assert_eq!(
                    store.fired.load(Ordering::Acquire),
                    fault.expected().is_some(),
                    "{label}: injected fault site was not reached"
                );
                drop(dyn_store);
                assert_eq!(pool.reserved_bytes(), 0, "{label}: leaked reservation");
            }
        }
    }
}

#[test]
fn packed_shuffle_staging_and_coalesced_read_roundtrip_under_tight_pool() {
    const SHAPE: Shape = Shape {
        buckets: 4,
        frames: 6,
    };
    for stage_bytes in [0, 4096] {
        for paged_index in [false, true] {
            let label = format!("stage={stage_bytes} paged_index={paged_index}");
            let pool = MemoryPool::new(256 << 10);
            let store = FaultyShuffleStore::new(Fault::Clean, stage_bytes);
            let dyn_store: Arc<dyn ShuffleStore> = store.clone();
            let got = run_lifecycle(&dyn_store, &pool, SHAPE, paged_index)
                .unwrap_or_else(|code| panic!("{label}: unexpected {code:?}"));
            assert_eq!(
                got,
                expected(SHAPE, stage_bytes > 0, !paged_index),
                "{label}"
            );
            // One read per bucket serves all of its frames.
            assert_eq!(
                store.coalesced.load(Ordering::Acquire),
                usize::from(SHAPE.buckets) * (SHAPE.frames as usize - 1),
                "{label}"
            );
            assert!(pool.peak_bytes() > 0, "{label}: pool was not charged");
            assert_eq!(pool.reserved_bytes(), 0, "{label}: leaked reservation");
            dyn_store.cleanup_job(JOB).expect("cleanup");
            assert!(store.objects.lock().data.is_empty(), "{label}");
        }
    }
}
