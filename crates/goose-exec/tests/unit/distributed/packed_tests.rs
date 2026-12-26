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

use goose_exec::test_utils::ext::*;

use super::*;

#[test]
fn committed_packed_runs_select_attempt_and_keep_bucket_sequence() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let store: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    let pool = MemoryPool::unbounded();
    let run = ChunkRun {
        attempt: 12,
        fragment: 1,
        bucket: 1,
        count: 2,
    };
    assert_eq!(
        Segment::open(&store, 50, run, &pool).err().unwrap().code,
        goose_ir::ErrorCode::TableNotFound
    );
    for attempt in [11, 12] {
        let small_writer = MemoryPool::new(1 << 20);
        let mut writer = Publisher::open(&store, 50, attempt, 1, 3, &small_writer).unwrap();
        writer.append(1, 1, vec![attempt as u8; 6]).unwrap();
        writer.append(0, 0, vec![0; 4096]).unwrap();
        writer.append(1, 0, vec![0xab; 64]).unwrap();
        writer
            .finish()
            .unwrap()
            .publish(vec![attempt as u8])
            .unwrap();
    }
    let segment = Segment::open(&store, 50, run, &pool).unwrap();
    for (seq, want) in [(0, vec![0xab; 64]), (1, vec![12; 6])] {
        let extent = segment.extent(run, seq).unwrap();
        let got = segment.read(&[extent], &pool).unwrap();
        assert_eq!(&*got[0], want);
    }
    assert!(segment.extent(ChunkRun { count: 3, ..run }, 0).is_err());
    assert!(segment.extent(run, 2).is_err());
    let small = MemoryPool::new(128);
    let paged = Segment::open(&store, 50, run, &small).unwrap();
    assert!(!paged.inline());
    assert_eq!(
        paged.extent(run, 0).unwrap(),
        segment.extent(run, 0).unwrap()
    );
    let mut abandoned = Publisher::open(&store, 50, 15, 1, 3, &pool).unwrap();
    abandoned.append(0, 0, vec![3; 32]).unwrap();
    drop(abandoned.finish().unwrap());
    assert_eq!(
        Segment::open(&store, 50, ChunkRun { attempt: 15, ..run }, &pool)
            .err()
            .unwrap()
            .code,
        goose_ir::ErrorCode::TableNotFound
    );
    let large = vec![0xaf; WINDOW + 321];
    let small_writer = MemoryPool::new(1 << 20);
    let mut writer = Publisher::open(&store, 50, 16, 1, 3, &small_writer).unwrap();
    writer.append(1, 0, large.clone()).unwrap();
    writer.finish().unwrap().publish(vec![1]).unwrap();
    assert!(small_writer.peak_bytes() < 1 << 20);
    let run = ChunkRun {
        attempt: 16,
        count: 1,
        ..run
    };
    let read_pool = MemoryPool::new(64 << 20);
    let big_segment = Segment::open(&store, 50, run, &read_pool).unwrap();
    let frame = big_segment
        .read(&[big_segment.extent(run, 0).unwrap()], &read_pool)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(&*frame, large);
    drop(segment);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(50).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn segment_open_handles_large_index_beyond_prefix_and_contiguous_bucket_owners() {
    let dir =
        std::env::temp_dir().join(format!("goose-packed-large-idx-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let store: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    let pool = MemoryPool::unbounded();
    // > 6,000 entries -> index > 72 KiB > INDEX_PREFIX_BYTES (64 KiB) to exercise tail fetch.
    let mut writer = Publisher::open(&store, 51, 1, 0, 8, &pool).unwrap();
    for seq in 0..760u64 {
        for b in 0..8u16 {
            writer.append(b, seq, vec![b as u8; 8]).unwrap();
        }
    }
    writer.finish().unwrap().publish(vec![1]).unwrap();
    let run = ChunkRun {
        attempt: 1,
        fragment: 0,
        bucket: 5,
        count: 760,
    };
    let seg = Segment::open(&store, 51, run, &pool).unwrap();
    assert!(seg.inline());
    let ext = seg.extent(run, 759).unwrap();
    let got = seg.read(&[ext], &pool).unwrap();
    assert_eq!(&*got[0], &[5u8; 8]);

    // Verify OutgoingExchange assigns contiguous bucket owners when object_store is set.
    let obj = crate::distributed::protocol::ObjectStoreShuffleSpec {
        shuffle_uri: "s3://bucket/shuffle".into(),
        credentials: vec![],
    };
    let ex = crate::distributed::protocol::OutgoingExchange::for_targets(
        1,
        goose_ir::Partitioning::Hash(vec![], 16),
        vec!["w0".into(), "w1".into(), "w2".into(), "w3".into()],
        16,
        Some(obj),
        goose_exec::ShuffleWireCompression::Always,
    );
    assert_eq!(
        ex.bucket_owners,
        vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]
    );
    drop(got);
    drop(seg);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(51).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

/// Counts index range reads issued after the prefix fetch.
struct CountingStore {
    inner: Arc<dyn ShuffleStore>,
    index_reads: std::sync::atomic::AtomicUsize,
}

impl ShuffleStore for CountingStore {
    fn segment_block_bytes(&self) -> usize {
        self.inner.segment_block_bytes()
    }
    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
        self.inner.segment_writer(id)
    }
    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), goose_io::IoError> {
        self.inner.publish(id, index, completion)
    }
    fn completion(
        &self,
        id: ShuffleSegmentId,
        max_bytes: usize,
    ) -> exn::Result<Vec<u8>, goose_io::IoError> {
        self.inner.completion(id, max_bytes)
    }
    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, goose_io::IoError> {
        self.inner.segment_index_len(id)
    }
    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, goose_io::IoError> {
        if index {
            self.index_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.inner.segment_range(id, index, start, len)
    }
    fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
        self.inner.cleanup_job(job)
    }
}

#[test]
fn consumer_bucket_slice_stays_resident_when_whole_index_exceeds_budget() {
    const CONSUMERS: u16 = 32;
    const BUCKETS: u16 = 64;
    const FRAMES: u64 = 100;
    let dir = std::env::temp_dir().join(format!("goose-packed-slice-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let inner: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    let counting = Arc::new(CountingStore {
        inner: inner.clone(),
        index_reads: Default::default(),
    });
    let store: Arc<dyn ShuffleStore> = counting.clone();
    let reads = || {
        counting
            .index_reads
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    };
    let unbounded = MemoryPool::unbounded();
    let frame = |bucket: u16, seq: u64| vec![bucket as u8 ^ seq as u8; 8];
    let bucket_owners: Vec<u16> = (0..BUCKETS).map(|b| b * CONSUMERS / BUCKETS).collect();
    let mut writer =
        Publisher::open_with_owners(&store, 58, 1, 0, &bucket_owners, &unbounded).unwrap();
    for seq in 0..FRAMES {
        for bucket in 0..BUCKETS {
            writer.append(bucket, seq, frame(bucket, seq)).unwrap();
        }
    }
    writer.finish().unwrap().publish(vec![1]).unwrap();
    let full = Segment::open(&inner, 58, run(1, 0, FRAMES), &unbounded).unwrap();
    assert!(full.inline());

    // The 75 KiB index exceeds both the 64 KiB prefix and an eighth of the pool.
    let pool = MemoryPool::new(256 << 10);
    let id = id(58, run(1, 0, FRAMES));
    let prefetch = || {
        inner
            .segment_index_prefix(id, index_prefix_budget(&pool))
            .unwrap()
    };
    let (index_len, prefix) = prefetch();
    let entries = usize::from(BUCKETS) * FRAMES as usize;
    assert_eq!(
        index_len as usize,
        HEADER + (usize::from(BUCKETS) + 1) * 8 + entries * ENTRY
    );
    assert!(prefix.len() < index_len as usize);
    assert!(entries * ENTRY > pool.available_bytes() / 8);
    reads();
    let whole =
        Segment::open_with_prefix(&store, 58, run(1, 0, FRAMES), &pool, prefetch()).unwrap();
    assert!(!whole.inline());
    drop(whole);
    assert_eq!(reads(), 0);

    for (owner, prefix_reads) in [(0u16, 0), (CONSUMERS - 1, 1)] {
        let buckets: Vec<u16> = (0..BUCKETS)
            .filter(|&b| bucket_owners[usize::from(b)] == owner)
            .collect();
        let segment = Segment::open_with_prefix_for_buckets(
            &store,
            58,
            run(1, buckets[0], FRAMES),
            &pool,
            prefetch(),
            Some(&buckets),
        )
        .unwrap();
        assert!(segment.inline());
        // The consumer's slice is resident: the first owner's lies inside the prefix
        // and the last owner's needs a single tail read.
        assert_eq!(reads(), prefix_reads, "owner {owner}");
        for &bucket in &buckets {
            let ranges = (0..FRAMES)
                .map(|seq| segment.extent(run(1, bucket, FRAMES), seq).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(reads(), 0);
            for (seq, range) in (0..FRAMES).zip(&ranges) {
                assert_eq!(*range, full.extent(run(1, bucket, FRAMES), seq).unwrap());
            }
            let got = segment.read(&ranges, &pool).unwrap();
            for (seq, payload) in (0..FRAMES).zip(&got) {
                assert_eq!(&**payload, &frame(bucket, seq)[..]);
            }
        }
        // Another consumer's bucket resolves through the resident directory and a
        // single entry read.
        let other = (owner + 1) % CONSUMERS * 2;
        assert_eq!(
            segment.extent(run(1, other, FRAMES), 7).unwrap(),
            full.extent(run(1, other, FRAMES), 7).unwrap()
        );
        assert_eq!(reads(), 1);
        drop(segment);
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // A prefix that stops inside the directory needs one directory and one slice read.
    let (index_len, mut prefix) = prefetch();
    prefix.truncate(HEADER + 16);
    let buckets = [BUCKETS - 2, BUCKETS - 1];
    let segment = Segment::open_with_prefix_for_buckets(
        &store,
        58,
        run(1, buckets[0], FRAMES),
        &pool,
        (index_len, prefix),
        Some(&buckets),
    )
    .unwrap();
    assert!(segment.inline());
    assert_eq!(reads(), 2);
    assert_eq!(
        segment
            .extent(run(1, BUCKETS - 1, FRAMES), FRAMES - 1)
            .unwrap(),
        full.extent(run(1, BUCKETS - 1, FRAMES), FRAMES - 1)
            .unwrap()
    );
    assert_eq!(reads(), 0);
    drop(segment);
    assert_eq!(pool.reserved_bytes(), 0);

    // A corrupt header with `u64::MAX` buckets must fail cleanly without overflow.
    let mut corrupt_prefix = vec![0u8; HEADER];
    corrupt_prefix[..8].copy_from_slice(MAGIC);
    corrupt_prefix[16..24].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(
        Segment::open_with_prefix_for_buckets(
            &store,
            58,
            run(1, 0, FRAMES),
            &pool,
            (HEADER as u64, corrupt_prefix),
            Some(&buckets),
        )
        .is_err()
    );

    drop(full);
    assert_eq!(unbounded.reserved_bytes(), 0);
    store.cleanup_job(58).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn directory_budget_admits_eight_windows_on_large_pools() {
    assert_eq!(directory_budget(1 << 20), 64 << 10);
    assert_eq!(directory_budget(1 << 30), 8 * WINDOW);
}

struct StagedShuffleStore {
    inner: Arc<dyn ShuffleStore>,
    block_bytes: usize,
    stage_bytes: usize,
}

impl ShuffleStore for StagedShuffleStore {
    fn segment_block_bytes(&self) -> usize {
        self.block_bytes
    }
    fn segment_upload_concurrency(&self) -> usize {
        4
    }
    fn segment_stage_bytes(&self) -> usize {
        self.stage_bytes
    }
    fn segment_writer(
        &self,
        id: ShuffleSegmentId,
    ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
        self.inner.segment_writer(id)
    }
    fn publish(
        &self,
        id: ShuffleSegmentId,
        index: Vec<u8>,
        completion: Vec<u8>,
    ) -> exn::Result<(), goose_io::IoError> {
        self.inner.publish(id, index, completion)
    }
    fn completion(
        &self,
        id: ShuffleSegmentId,
        max_bytes: usize,
    ) -> exn::Result<Vec<u8>, goose_io::IoError> {
        self.inner.completion(id, max_bytes)
    }
    fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, goose_io::IoError> {
        self.inner.segment_index_len(id)
    }
    fn segment_range(
        &self,
        id: ShuffleSegmentId,
        index: bool,
        start: u64,
        len: usize,
    ) -> exn::Result<Vec<u8>, goose_io::IoError> {
        self.inner.segment_range(id, index, start, len)
    }
    fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
        self.inner.cleanup_job(job)
    }
}

#[test]
fn bucket_sorted_staging_lays_out_interleaved_chunks_contiguously() {
    let dir = std::env::temp_dir().join(format!("goose-packed-stage-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let inner: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    // The stage scales to one window per bucket owner, so the entire interleaved segment
    // (4 buckets x 4 seqs x 256 B = 4 KiB) stays staged until `finish`.
    let store: Arc<dyn ShuffleStore> = Arc::new(StagedShuffleStore {
        inner,
        block_bytes: 1024,
        stage_bytes: 8192,
    });
    let pool = MemoryPool::unbounded();
    let mut writer = Publisher::open(&store, 52, 1, 0, 4, &pool).unwrap();
    // Append chunks in interleaved round-robin order across buckets 0..4.
    for seq in 0..4u64 {
        for b in (0..4u16).rev() {
            writer
                .append(b, seq, vec![(b as u8).wrapping_mul(16) + seq as u8; 256])
                .unwrap();
        }
    }
    writer.finish().unwrap().publish(vec![1]).unwrap();

    let seg = Segment::open(
        &store,
        52,
        ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 0,
            count: 4,
        },
        &pool,
    )
    .unwrap();
    // Verify all 4 buckets are laid out contiguously in strict (bucket, seq) offset order
    // with zero inter-chunk gaps.
    let mut expected_offset = 0u64;
    for b in 0..4u16 {
        let run = ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: b,
            count: 4,
        };
        for seq in 0..4u64 {
            let ext = seg.extent(run, seq).unwrap();
            assert_eq!(ext.start, expected_offset);
            assert_eq!(ext.end, expected_offset + 256);
            let got = seg.read(&[ext], &pool).unwrap();
            assert_eq!(&*got[0], &vec![(b as u8).wrapping_mul(16) + seq as u8; 256]);
            expected_offset += 256;
        }
    }
    drop(seg);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(52).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn bucket_sorted_staging_falls_back_cleanly_under_memory_pressure() {
    let dir =
        std::env::temp_dir().join(format!("goose-packed-stage-oom-{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let inner: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    let store: Arc<dyn ShuffleStore> = Arc::new(StagedShuffleStore {
        inner,
        block_bytes: 1024,
        stage_bytes: 16 * 1024,
    });
    let pool = MemoryPool::new(128 * 1024);
    let mut writer = Publisher::open(&store, 53, 1, 0, 4, &pool).unwrap();
    // Pin almost all remaining pool headroom while writing so staging must gracefully flush
    // and stream directly instead of failing with MemoryLimitExceeded.
    let mut pressure = MemoryReservation::new(Some(pool.clone()), "pressure");
    let pin = pool.available_bytes().saturating_sub(4096);
    pressure.try_grow(pin).unwrap();
    for seq in 0..6u64 {
        for b in 0..4u16 {
            writer
                .append(b, seq, vec![b as u8 ^ seq as u8; 512])
                .unwrap();
        }
    }
    drop(pressure);
    writer.finish().unwrap().publish(vec![1]).unwrap();

    let read_pool = MemoryPool::unbounded();
    let seg = Segment::open(
        &store,
        53,
        ChunkRun {
            attempt: 1,
            fragment: 0,
            bucket: 2,
            count: 6,
        },
        &read_pool,
    )
    .unwrap();
    for seq in 0..6u64 {
        let ext = seg
            .extent(
                ChunkRun {
                    attempt: 1,
                    fragment: 0,
                    bucket: 2,
                    count: 6,
                },
                seq,
            )
            .unwrap();
        let got = seg.read(&[ext], &read_pool).unwrap();
        assert_eq!(&*got[0], &vec![2u8 ^ seq as u8; 512]);
    }
    drop(seg);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(53).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

fn staged_store(dir: &std::path::Path, stage_bytes: usize) -> Arc<dyn ShuffleStore> {
    std::fs::create_dir_all(dir).unwrap();
    let inner: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    Arc::new(StagedShuffleStore {
        inner,
        block_bytes: 1024,
        stage_bytes,
    })
}

fn run(attempt: u64, bucket: u16, count: u64) -> ChunkRun {
    ChunkRun {
        attempt,
        fragment: 0,
        bucket,
        count,
    }
}

/// Extents of every frame grouped by owner, in data-offset order.
fn owner_extents(
    segment: &Segment,
    attempt: u64,
    bucket_owners: &[u16],
    frames: u64,
) -> Vec<Vec<Range<u64>>> {
    let num_owners = usize::from(*bucket_owners.iter().max().unwrap()) + 1;
    let mut extents = vec![Vec::new(); num_owners];
    for (bucket, &owner) in bucket_owners.iter().enumerate() {
        let chunk_run = run(attempt, bucket as u16, frames);
        let slot = &mut extents[usize::from(owner)];
        for seq in 0..frames {
            slot.push(segment.extent(chunk_run, seq).unwrap());
        }
    }
    for owner in &mut extents {
        owner.sort_unstable_by_key(|r| r.start);
    }
    extents
}

/// Number of disjoint physical runs, and so of reads, that hold `extents`.
fn physical_runs(extents: &[Range<u64>]) -> usize {
    1 + extents
        .windows(2)
        .filter(|pair| pair[0].end != pair[1].start)
        .count()
}

#[test]
fn stage_limit_scales_with_consumer_owners_and_pool_headroom() {
    const REQUESTED: usize = 32 << 20;
    const BLOCK: usize = 1 << 20;
    let host = goose_ir::GlobalContext::isolated().build().enter();
    let unbounded = MemoryPool::unbounded();
    for (owners, want) in [
        (1, 32 << 20),
        (4, 32 << 20),
        (16, 128 << 20),
        (32, 256 << 20),
        (64, 256 << 20),
    ] {
        assert_eq!(
            adaptive_stage_limit(REQUESTED, owners, BLOCK, &unbounded),
            want,
            "{owners} owners"
        );
    }
    assert_eq!(adaptive_stage_limit(0, 16, BLOCK, &unbounded), 0);
    #[cfg(target_pointer_width = "64")]
    assert_eq!(
        adaptive_stage_limit(REQUESTED, 64, BLOCK, &MemoryPool::new(4 << 30)),
        512 << 20
    );

    // A bounded pool caps staging at an eighth of its limit...
    let bounded = MemoryPool::new(64 << 20);
    assert_eq!(
        adaptive_stage_limit(REQUESTED, 16, BLOCK, &bounded),
        bounded.limit_bytes() / 8
    );
    // ...and at a quarter of its current headroom.
    let mut pressure = MemoryReservation::new(Some(bounded.clone()), "pressure");
    let pin = bounded.available_bytes() - (16 << 20);
    pressure.try_grow(pin).unwrap();
    let quarter = adaptive_stage_limit(REQUESTED, 16, BLOCK, &bounded);
    assert_eq!(quarter, 4 << 20);
    drop(pressure);
    // A buffer below two upload blocks streams frames directly.
    assert_eq!(
        adaptive_stage_limit(REQUESTED, 16, BLOCK, &MemoryPool::new(8 << 20)),
        0
    );

    drop(host);
    let dir =
        std::env::temp_dir().join(format!("goose-packed-adaptive-{}", goose_io::new_run_id()));
    let bucket_owners: Vec<u16> = (0..16).collect();
    for (stage_bytes, want) in [(REQUESTED, 128 << 20), (0, 0)] {
        let store = staged_store(&dir, stage_bytes);
        let writer =
            Publisher::open_with_owners(&store, 54, 1, 0, &bucket_owners, &unbounded).unwrap();
        assert_eq!(writer.stage_limit, want, "stage={stage_bytes}");
        assert_eq!(writer.owners.len(), if want == 0 { 0 } else { 16 });
    }
    assert_eq!(unbounded.reserved_bytes(), 0);
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn largest_owner_eviction_keeps_other_consumers_staged() {
    const BUCKETS: u16 = 32;
    const ROUNDS: u64 = 24;
    const LIMIT: usize = 32 << 10;
    let dir = std::env::temp_dir().join(format!("goose-packed-evict-{}", goose_io::new_run_id()));
    let store = staged_store(&dir, 4096);
    let pool = MemoryPool::unbounded();
    let frame = |bucket: u16, seq: u64| vec![bucket as u8 ^ (seq as u8).wrapping_mul(7); 256];
    // Sixteen consumers own two buckets each. A single owner degenerates to writing
    // every staged frame at each watermark.
    let grouped: Vec<u16> = (0..BUCKETS).map(|bucket| bucket / 2).collect();
    let single = vec![0u16; usize::from(BUCKETS)];
    let mut runs = Vec::new();
    for (attempt, bucket_owners) in [(1u64, &grouped), (2, &single)] {
        let mut writer =
            Publisher::open_with_owners(&store, 55, attempt, 0, bucket_owners, &pool).unwrap();
        // Shrink the 128 MiB budget of sixteen owners so the test evicts repeatedly.
        writer.stage_limit = LIMIT;
        let mut first_eviction = None;
        for seq in 0..ROUNDS {
            for bucket in 0..BUCKETS {
                writer.append(bucket, seq, frame(bucket, seq)).unwrap();
                assert_eq!(writer.staged_bytes, writer.stage_reservation.bytes());
                let owned_bytes: usize = writer.owners.iter().map(|stage| stage.bytes).sum();
                assert_eq!(writer.staged_bytes, owned_bytes);
                assert!(writer.staged_bytes < LIMIT);
                if first_eviction.is_none() && !writer.records.is_empty() {
                    let owner = |r: &(u16, u64, u64, u32)| bucket_owners[usize::from(r.0)];
                    let flushed = owner(&writer.records[0]);
                    assert!(writer.records.iter().all(|r| owner(r) == flushed));
                    let staged = writer.owners.iter().filter(|s| s.bytes > 0).count();
                    first_eviction = Some((flushed, writer.records.len(), staged));
                }
            }
        }
        if attempt == 1 {
            // The watermark wrote only owner 0, which had received eight frames to the
            // others' six, and the other fifteen owners stayed staged.
            assert_eq!(first_eviction, Some((0, 8, 15)));
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();

        let segment = Segment::open(&store, 55, run(attempt, 0, ROUNDS), &pool).unwrap();
        for bucket in 0..BUCKETS {
            let ranges = (0..ROUNDS)
                .map(|seq| segment.extent(run(attempt, bucket, ROUNDS), seq).unwrap())
                .collect::<Vec<_>>();
            let got = segment.read(&ranges, &pool).unwrap();
            for (seq, payload) in (0..ROUNDS).zip(&got) {
                assert_eq!(&**payload, &frame(bucket, seq)[..]);
            }
        }
        let owner_runs = owner_extents(&segment, attempt, &grouped, ROUNDS)
            .iter()
            .map(|extents| physical_runs(extents.as_slice()))
            .collect::<Vec<_>>();
        runs.push(owner_runs);
    }
    // Writing every owner at each watermark splits all sixteen consumers on every
    // flush. Evicting only the largest owner lets each consumer's run keep growing.
    let (evicted, dumped) = (&runs[0], &runs[1]);
    assert!(
        evicted.iter().zip(dumped).all(|(e, d)| e < d),
        "{evicted:?} vs {dumped:?}"
    );
    assert!(
        evicted.iter().sum::<usize>() * 3 < dumped.iter().sum::<usize>() * 2,
        "{evicted:?} vs {dumped:?}"
    );
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(55).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn non_contiguous_bucket_owners_stay_contiguous_per_consumer() {
    const OWNERS: u16 = 4;
    const BUCKETS: u16 = 12;
    const FRAMES: u64 = 3;
    let dir = std::env::temp_dir().join(format!("goose-packed-owners-{}", goose_io::new_run_id()));
    let store = staged_store(&dir, 8192);
    let pool = MemoryPool::unbounded();
    let frame = |bucket: u16, seq: u64| {
        vec![(bucket as u8).wrapping_mul(16) + seq as u8; 64 + 8 * usize::from(bucket)]
    };
    let bucket_owners: Vec<u16> = (0..BUCKETS).map(|bucket| bucket % OWNERS).collect();
    let mut writer = Publisher::open_with_owners(&store, 56, 1, 0, &bucket_owners, &pool).unwrap();
    assert_eq!(writer.stage_limit, usize::from(OWNERS) * WINDOW);
    for seq in 0..FRAMES {
        for bucket in (0..BUCKETS).rev() {
            writer.append(bucket, seq, frame(bucket, seq)).unwrap();
        }
    }
    writer.finish().unwrap().publish(vec![1]).unwrap();

    let segment = Segment::open(&store, 56, run(1, 0, FRAMES), &pool).unwrap();
    // Owners follow each other in index order. Within an owner, buckets 0, 4 and 8
    // (for owner 0) are adjacent and in sequence order.
    let mut offset = 0u64;
    for owner in 0..OWNERS {
        for bucket in (owner..BUCKETS).step_by(usize::from(OWNERS)) {
            for seq in 0..FRAMES {
                let extent = segment.extent(run(1, bucket, FRAMES), seq).unwrap();
                let want = frame(bucket, seq);
                assert_eq!(extent, offset..offset + want.len() as u64);
                let got = segment.read(&[extent], &pool).unwrap();
                assert_eq!(&*got[0], &want[..]);
                offset += want.len() as u64;
            }
        }
    }
    let extents = owner_extents(&segment, 1, &bucket_owners, FRAMES);
    assert!(extents.iter().all(|owner| physical_runs(owner) == 1));
    drop(segment);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(56).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn owner_staging_evicts_under_memory_pressure_without_failing() {
    const BUCKETS: u16 = 16;
    const FRAMES: u64 = 4;
    const HEADROOM: usize = 8192;
    let dir =
        std::env::temp_dir().join(format!("goose-packed-pressure-{}", goose_io::new_run_id()));
    let store = staged_store(&dir, 4096);
    let pool = MemoryPool::new(256 << 10);
    // One frame is larger than the headroom left once every owner is evicted.
    let frame = |bucket: u16, seq: u64| {
        let len = if (bucket, seq) == (5, 2) {
            7000
        } else {
            128 + 96 * ((usize::from(bucket) * 5 + seq as usize * 3) % 13)
        };
        vec![(bucket as u8).wrapping_mul(17) ^ seq as u8; len]
    };
    let bucket_owners: Vec<u16> = (0..BUCKETS).collect();
    let mut writer = Publisher::open_with_owners(&store, 57, 1, 0, &bucket_owners, &pool).unwrap();
    // An eighth of the pool, far below the 128 MiB that sixteen owners request.
    assert_eq!(writer.stage_limit, 32 << 10);
    let mut pressure = MemoryReservation::new(Some(pool.clone()), "pressure");
    let pin = pool.available_bytes() - HEADROOM;
    pressure.try_grow(pin).unwrap();
    for seq in 0..FRAMES {
        for bucket in 0..BUCKETS {
            writer.append(bucket, seq, frame(bucket, seq)).unwrap();
            assert_eq!(writer.staged_bytes, writer.stage_reservation.bytes());
            assert!(writer.staged_bytes <= HEADROOM);
        }
    }
    // Pressure rather than the 32 KiB watermark evicted owners mid-stream, and the
    // oversized frame bypassed the drained stage.
    assert!(writer.records.len() > 1);
    assert!(writer.records.iter().any(|r| (r.0, r.1) == (5, 2)));
    assert!(writer.staged_bytes > 0);
    drop(pressure);
    writer.finish().unwrap().publish(vec![1]).unwrap();

    let read_pool = MemoryPool::unbounded();
    let segment = Segment::open(&store, 57, run(1, 0, FRAMES), &read_pool).unwrap();
    for bucket in 0..BUCKETS {
        let ranges = (0..FRAMES)
            .map(|seq| segment.extent(run(1, bucket, FRAMES), seq).unwrap())
            .collect::<Vec<_>>();
        let got = segment.read(&ranges, &read_pool).unwrap();
        for (seq, payload) in (0..FRAMES).zip(&got) {
            assert_eq!(&**payload, &frame(bucket, seq)[..]);
        }
    }
    drop(segment);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(57).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn pre_reserved_records_and_single_record_growth_survive_tight_pool() {
    const BUCKETS: u16 = 16;
    let dir = std::env::temp_dir().join(format!(
        "goose-packed-record-budget-{}",
        goose_io::new_run_id()
    ));
    let store = staged_store(&dir, 4096);
    // 2 MiB pool matches tight multi-stage spill tests where peer operators may saturate
    // remaining headroom after the writer opens.
    let pool = MemoryPool::new(2 << 20);
    let bucket_owners: Vec<u16> = (0..BUCKETS).collect();
    let mut writer = Publisher::open_with_owners(&store, 58, 1, 0, &bucket_owners, &pool).unwrap();
    let pre_cap = writer.records.capacity();
    assert!(
        pre_cap >= usize::from(BUCKETS) * 4,
        "expected pre-reserved records >= {}, got {pre_cap}",
        usize::from(BUCKETS) * 4
    );

    // Case 1: Peer stage pins 100% of remaining pool headroom (0 bytes free).
    // Writing up to `pre_cap` frames across all buckets must succeed without touching the pool.
    let mut peer = MemoryReservation::new(Some(pool.clone()), "peer_stage");
    peer.try_grow(pool.available_bytes()).unwrap();
    assert_eq!(pool.available_bytes(), 0);
    let rounds_within_cap = (pre_cap / usize::from(BUCKETS)) as u64;
    for seq in 0..rounds_within_cap {
        for bucket in 0..BUCKETS {
            writer
                .append(bucket, seq, vec![(bucket as u8) ^ (seq as u8); 128])
                .unwrap();
        }
    }
    assert_eq!(writer.records.len(), pre_cap);

    // Case 2: Past `pre_cap`, leave strictly less than a full doubling step (`target * 36`)
    // but enough for 1 record (`RECORD_CHARGE`), verifying single-record growth fallback.
    peer.shrink(RECORD_CHARGE);
    assert_eq!(pool.available_bytes(), RECORD_CHARGE);
    writer
        .append(0, rounds_within_cap, vec![0xAA; 128])
        .unwrap();
    assert_eq!(writer.records.len(), pre_cap + 1);

    // Case 3: Stage frames on owner 1, then pin 100% of remaining headroom and append a frame
    // bypassing staging on owner 0 (`charge >= stage_limit`); `write_chunk` must flush
    // owner 1's staged bytes to free headroom for its record metadata instead of failing.
    drop(peer);
    writer
        .append(1, rounds_within_cap, vec![0xBB; 512])
        .unwrap();
    assert!(writer.staged_bytes > 0);
    let mut peer2 = MemoryReservation::new(Some(pool.clone()), "peer_stage_2");
    peer2.try_grow(pool.available_bytes()).unwrap();
    assert_eq!(pool.available_bytes(), 0);
    writer
        .append(0, rounds_within_cap + 1, vec![0xCC; writer.stage_limit])
        .unwrap();
    drop(peer2);

    writer.finish().unwrap().publish(vec![1]).unwrap();
    let read_pool = MemoryPool::unbounded();
    let segment = Segment::open(&store, 58, run(1, 0, rounds_within_cap + 2), &read_pool).unwrap();
    let last_ext = segment
        .extent(run(1, 0, rounds_within_cap + 2), rounds_within_cap + 1)
        .unwrap();
    let got = segment.read(&[last_ext], &read_pool).unwrap();
    assert_eq!(got[0].len(), 256 << 10);
    assert!(got[0].iter().all(|&b| b == 0xCC));
    drop(segment);
    assert_eq!(pool.reserved_bytes(), 0);
    store.cleanup_job(58).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}

#[test]
fn two_tier_coalescing_16x16_cuts_object_store_gets_over_65_percent_with_exact_parity() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    struct TotalGetCountingStore {
        inner: Arc<dyn ShuffleStore>,
        index_gets: AtomicUsize,
        data_gets: AtomicUsize,
    }

    impl ShuffleStore for TotalGetCountingStore {
        fn segment_block_bytes(&self) -> usize {
            self.inner.segment_block_bytes()
        }
        fn segment_stage_bytes(&self) -> usize {
            self.inner.segment_stage_bytes()
        }
        fn segment_writer(
            &self,
            id: ShuffleSegmentId,
        ) -> exn::Result<Box<dyn ShuffleSegmentWriter + '_>, goose_io::IoError> {
            self.inner.segment_writer(id)
        }
        fn publish(
            &self,
            id: ShuffleSegmentId,
            index: Vec<u8>,
            completion: Vec<u8>,
        ) -> exn::Result<(), goose_io::IoError> {
            self.inner.publish(id, index, completion)
        }
        fn completion(
            &self,
            id: ShuffleSegmentId,
            max_bytes: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            self.inner.completion(id, max_bytes)
        }
        fn segment_index_len(&self, id: ShuffleSegmentId) -> exn::Result<u64, goose_io::IoError> {
            self.inner.segment_index_len(id)
        }
        fn segment_index_prefix(
            &self,
            id: ShuffleSegmentId,
            max_bytes: usize,
        ) -> exn::Result<(u64, Vec<u8>), goose_io::IoError> {
            self.index_gets.fetch_add(1, Ordering::Relaxed);
            self.inner.segment_index_prefix(id, max_bytes)
        }
        fn segment_index_prefixes(
            &self,
            requests: &[(
                ShuffleSegmentId,
                usize,
                Option<goose_vector::source::ShuffleRequestObserver>,
            )],
            max_concurrency: usize,
        ) -> exn::Result<Vec<(u64, Vec<u8>)>, goose_io::IoError> {
            self.index_gets.fetch_add(requests.len(), Ordering::Relaxed);
            self.inner.segment_index_prefixes(requests, max_concurrency)
        }
        fn segment_range(
            &self,
            id: ShuffleSegmentId,
            index: bool,
            offset: u64,
            len: usize,
        ) -> exn::Result<Vec<u8>, goose_io::IoError> {
            if index {
                self.index_gets.fetch_add(1, Ordering::Relaxed);
            } else {
                self.data_gets.fetch_add(1, Ordering::Relaxed);
            }
            self.inner.segment_range(id, index, offset, len)
        }
        fn cleanup_job(&self, job: u64) -> exn::Result<(), goose_io::IoError> {
            self.inner.cleanup_job(job)
        }
    }

    let dir = std::env::temp_dir().join(format!(
        "goose-packed-coalesce-16x16-{}",
        goose_io::new_run_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let raw_store: Arc<dyn ShuffleStore> = Arc::new(
        goose_io::shuffle_store::OpenDalShuffleStore::open(
            dir.to_str().unwrap(),
            Default::default(),
        )
        .unwrap(),
    );
    let counting = Arc::new(TotalGetCountingStore {
        inner: raw_store,
        index_gets: AtomicUsize::new(0),
        data_gets: AtomicUsize::new(0),
    });
    let store: Arc<dyn ShuffleStore> = counting.clone();
    let pool = MemoryPool::unbounded();
    let job = 77u64;
    let producers = 16usize;
    let consumers = 16usize;
    let num_buckets = 64u16;
    let bucket_owners: Vec<u16> = (0..num_buckets)
        .map(|b| ((usize::from(b) * consumers) / usize::from(num_buckets)) as u16)
        .collect();

    let mut raw_runs = Vec::new();
    let mut expected_by_consumer: Vec<Vec<(u16, Vec<u8>)>> = vec![Vec::new(); consumers];
    for p in 0..producers {
        let attempt = 100 + p as u64;
        let mut writer =
            Publisher::open_with_owners(&store, job, attempt, p, &bucket_owners, &pool).unwrap();
        for b in 0..num_buckets {
            let payload = vec![((p * 7 + usize::from(b)) % 251) as u8; 128];
            writer.append(b, 0, payload.clone()).unwrap();
            raw_runs.push(ChunkRun {
                attempt,
                fragment: p as u32,
                bucket: b,
                count: 1,
            });
            expected_by_consumer[usize::from(bucket_owners[usize::from(b)])].push((b, payload));
        }
        writer.finish().unwrap().publish(vec![1]).unwrap();
    }
    for v in &mut expected_by_consumer {
        v.sort();
    }

    // Helper simulating all 16 consumers opening every segment and reading their owned buckets.
    let read_all_consumers = |runs: &[ChunkRun]| -> Vec<Vec<(u16, Vec<u8>)>> {
        let mut actual = vec![Vec::new(); consumers];
        for (c, consumer_out) in actual.iter_mut().enumerate() {
            let my_buckets: Vec<u16> = (0..num_buckets)
                .filter(|&b| usize::from(bucket_owners[usize::from(b)]) == c)
                .collect();
            let mut by_seg: std::collections::BTreeMap<(u64, u32), Vec<ChunkRun>> =
                Default::default();
            for &r in runs {
                if my_buckets.contains(&r.bucket) {
                    by_seg.entry((r.attempt, r.fragment)).or_default().push(r);
                }
            }
            for (_, seg_runs) in by_seg {
                let seg = Segment::open(&store, job, seg_runs[0], &pool).unwrap();
                let mut exts: Vec<(u16, Range<u64>)> = Vec::new();
                for r in &seg_runs {
                    for seq in 0..r.count {
                        exts.push((r.bucket, seg.extent(*r, seq).unwrap()));
                    }
                }
                exts.sort_unstable_by_key(|(_, r)| r.start);
                let ranges: Vec<_> = exts.iter().map(|(_, r)| r.clone()).collect();
                let payloads = seg.read(&ranges, &pool).unwrap();
                for ((b, _), p) in exts.into_iter().zip(payloads) {
                    consumer_out.push((b, p.to_vec()));
                }
            }
            consumer_out.sort();
        }
        actual
    };

    // 1. Direct 16 -> 16 reads: 256 index GETs + 256 data GETs = 512 GETs.
    counting.index_gets.store(0, Ordering::Relaxed);
    counting.data_gets.store(0, Ordering::Relaxed);
    let direct_actual = read_all_consumers(&raw_runs);
    let direct_gets =
        counting.index_gets.load(Ordering::Relaxed) + counting.data_gets.load(Ordering::Relaxed);
    assert_eq!(direct_actual, expected_by_consumer);
    assert_eq!(direct_gets, 512);

    // 2. Two-tier coalesced 16 -> 4 -> 16: Tier-1 (32 GETs) + Tier-2 (128 GETs) = 160 GETs
    //    (-68.8%).
    counting.index_gets.store(0, Ordering::Relaxed);
    counting.data_gets.store(0, Ordering::Relaxed);
    let cancelled = AtomicBool::new(false);
    let groups = 4usize;
    let mut coalesced_runs = Vec::new();
    for g in 0..groups {
        let p_start = g * (producers / groups);
        let p_end = (g + 1) * (producers / groups);
        let group_runs: Vec<ChunkRun> = raw_runs
            .iter()
            .copied()
            .filter(|r| (p_start as u32..p_end as u32).contains(&r.fragment))
            .collect();
        let out = coalesce_segments(CoalesceRequest {
            store: &store,
            job,
            input_runs: &group_runs,
            output_attempt: 900,
            output_fragment: g as u32,
            num_buckets,
            bucket_owners: &bucket_owners,
            pool: &pool,
            cancelled: &cancelled,
        })
        .unwrap();
        coalesced_runs.extend(out);
    }
    let tier1_gets =
        counting.index_gets.load(Ordering::Relaxed) + counting.data_gets.load(Ordering::Relaxed);
    let coalesced_actual = read_all_consumers(&coalesced_runs);
    let total_coalesced_gets =
        counting.index_gets.load(Ordering::Relaxed) + counting.data_gets.load(Ordering::Relaxed);
    assert_eq!(coalesced_actual, expected_by_consumer);
    assert_eq!(tier1_gets, 32);
    assert_eq!(total_coalesced_gets, 160);
    assert!(
        total_coalesced_gets * 100 <= direct_gets * 35,
        "expected >=65% GET reduction: direct={direct_gets}, coalesced={total_coalesced_gets}"
    );

    store.cleanup_job(job).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
