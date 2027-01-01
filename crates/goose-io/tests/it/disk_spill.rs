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

use std::path::Path;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_io::DiskSpillRuntime;
use goose_io::IoError;
use goose_io::QuerySpillAccount;
use goose_io::QuerySpillState;
use goose_io::ReclaimOutcome;
use goose_io::ShedOutcome;
use goose_io::SpillCapacityPolicy;
#[cfg(feature = "test-utils")]
use goose_io::SpillFaultHook;
use goose_io::SpillGovernor;
use goose_io::SpillSpaceReclaimer;
use goose_io::SpillTier;
use goose_io::SpillVolumeProbe;
use goose_io::SpillVolumeSnapshot;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::GooseFrame;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

use crate::common::TestDir;

fn assert_dir_empty_or_missing(dir: &Path) {
    if !dir.exists() {
        return;
    }
    let entries: Vec<_> = std::fs::read_dir(dir)
        .unwrap()
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    assert!(
        entries.is_empty(),
        "expected spill dir {} to be empty after cleanup, found: {:?}",
        dir.display(),
        entries.iter().map(|e| e.path()).collect::<Vec<_>>()
    );
}

#[test]
fn disk_spill_runtime_lz4_compression_crc32_and_raii_cleanup() {
    let dir = TestDir::new("disk_spill");
    let spill_root = dir.path().join("spill");

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let n = 4_096usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64)).collect();
    let payloads: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "repetitive_compressible_payload_bucket_{:02}_aaaaaaaaaaaaaaaaaaaa",
                i % 16
            ))
        })
        .collect();
    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
        ],
        n,
    )
    .unwrap();
    let raw_frame_len = GooseFrame::encode_batch_aligned(&batch).len() as u64;

    {
        let rt = DiskSpillRuntime::new(spill_root.clone());
        // Lazy creation: directory must not exist until a spill file is created.
        assert!(!spill_root.exists());

        let mut writer = rt.create_spill_file("lz4_check").unwrap();
        let compressed_written = writer.write_batch(&batch).unwrap();
        assert!(
            raw_frame_len * 2 > compressed_written * 3,
            "expected > 1.5x LZ4 compression ratio: raw={raw_frame_len}, compressed={compressed_written}"
        );
        let reader = writer.finish().unwrap();
        assert_eq!(reader.num_batches(), 1);
        let restored = reader.read_batch(0).unwrap();
        assert_eq!(restored.num_rows, n);
        assert_eq!(restored.get_row(0), batch.get_row(0));
        assert_eq!(restored.get_row(n - 1), batch.get_row(n - 1));
        assert!(rt.bytes_spilled() > 0);
        assert_eq!(rt.files_created(), 1);

        // Corrupt a payload byte in the on-disk spill file -> CRC32 must detect DataCorruption.
        let run_dir = std::fs::read_dir(&spill_root)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .path();
        let spill_file = std::fs::read_dir(&run_dir)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| path.extension().and_then(|e| e.to_str()) == Some("gsf"))
            .unwrap();
        let mut bytes = std::fs::read(&spill_file).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x5A;
        std::fs::write(&spill_file, &bytes).unwrap();

        let err = reader.read_batch(0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // Verify adaptive local-disk spill stores incompressible/small batches raw (skipping LZ4
    // decompression on read) while keeping CRC32 integrity and exact roundtrip parity.
    {
        let host = goose_ir::GlobalContext::isolated().build();
        let _guard = host.enter();
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let rand_vals: Vec<ScalarValue> = (0..1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                ScalarValue::Int64(x as i64)
            })
            .collect();
        let raw_schema = Arc::new(Schema::new(vec![Field::new("r", DataType::Int64, false)]));
        let raw_batch = RowVector::new_with_rows(
            Arc::clone(&raw_schema),
            vec![Vector::from_scalars(&DataType::Int64, &rand_vals).unwrap()],
            1024,
        )
        .unwrap();
        let expected_raw_len = GooseFrame::encode_batch_aligned(&raw_batch).len() as u64;
        let raw_root = dir.path().join("spill_raw");
        let rt = DiskSpillRuntime::new(raw_root);
        let mut writer = rt.create_disk_spill_file("raw_check").unwrap();
        let written = writer.write_batch(&raw_batch).unwrap();
        assert_eq!(written, expected_raw_len);
        assert_eq!(writer.compressed_bytes(), writer.uncompressed_bytes());
        let reader = writer.finish_disk().unwrap();
        assert_eq!(reader.num_batches(), 1);
        let restored = reader.read_batch(0).unwrap();
        assert_eq!(restored, raw_batch);

        let mut bytes = std::fs::read(reader.file_path()).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x5A;
        std::fs::write(reader.file_path(), &bytes).unwrap();
        let err = reader.read_batch(0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
    }

    // Verify a 512 MiB cgroup container (spill_limit ~25.6 MiB >= 16 MiB) gets the bounded
    // 64 KiB + 64 KiB = 128 KiB async writer tier in SpillWorkspace (zero data-pool charge),
    // and gracefully steps down to 16 KiB sync once writer buffers reach spill_limit / 2.
    {
        let host = goose_ir::GlobalContext::builder_from_host()
            .cgroup_memory_limit_bytes(Some(512 << 20))
            .build();
        let _guard = host.enter();
        let container = goose_vector::ContainerMemory::current_for_host(&host)
            .expect("512 MiB container budget");
        let ws = container.spill_workspace();
        let spill_limit = ws.total_bytes();
        assert!(spill_limit >= 16 << 20);
        let data_before = container.data_active();
        let tier_root = dir.path().join("spill_tier");
        let rt = DiskSpillRuntime::new(tier_root);
        let mut writers = Vec::new();
        let first = rt.create_disk_spill_file("tier_0").unwrap();
        assert_eq!(ws.writer_bytes(), 128 << 10);
        assert_eq!(container.data_active(), data_before);
        writers.push(first);
        // When active scratch permits occupy almost all of SpillWorkspace, opening another
        // writer must step down immediately (non-blocking) to 16 KiB sync instead of waiting
        // on the condvar for the 128 KiB async tier.
        {
            let hold_bytes = spill_limit - ws.writer_bytes() - (32 << 10);
            let _permit = ws.acquire_permit(hold_bytes, "TestScratchPermit").unwrap();
            let before_under_permit = ws.writer_bytes();
            let under_permit = rt.create_disk_spill_file("tier_under_permit").unwrap();
            assert_eq!(ws.writer_bytes() - before_under_permit, 16 << 10);
            assert_eq!(container.data_active(), data_before);
            drop(under_permit);
        }
        // Open enough writers to cross spill_limit / 2 and confirm atomic step-down to 16 KiB sync.
        let async_slots = (spill_limit / 2) / (128 << 10);
        for i in 1..async_slots {
            writers.push(rt.create_disk_spill_file(&format!("tier_{i}")).unwrap());
        }
        assert!(ws.writer_bytes() <= spill_limit / 2);
        let before_stepdown = ws.writer_bytes();
        let stepped_down = rt.create_disk_spill_file("tier_stepdown").unwrap();
        assert_eq!(ws.writer_bytes() - before_stepdown, 16 << 10);
        assert_eq!(container.data_active(), data_before);
        writers.push(stepped_down);
        drop(writers);
        assert_eq!(ws.writer_bytes(), 0);
    }

    // Verify a large non-cgroup host (16 GiB RAM -> 12.8 GiB budget > 8 GiB) running under a
    // bounded 2 GiB query memory_limit routes spill writers into compact SpillWorkspace instead
    // of charging Normal 256 KiB buffers to data_active, and a tight 128 MiB query limit
    // (spill_limit = 8 MiB < 16 MiB) steps directly down to 16 KiB sync writers.
    #[cfg(target_os = "linux")]
    {
        let host = goose_ir::GlobalContext::isolated()
            .host_file("/proc/meminfo", b"MemTotal:        16777216 kB\n")
            .build();
        let _guard = host.enter();
        assert_eq!(host.cgroup_memory_limit_bytes(), None);
        let container = goose_vector::ContainerMemory::current_for_host(&host)
            .expect("16 GiB host exposes ContainerMemory");
        assert!(container.limit() > (8 << 30));
        let ws = container.spill_workspace();
        let data_before = container.data_active();
        let query_root = dir.path().join("query_limit_spill");
        let rt = DiskSpillRuntime::new(query_root);

        let _q2g = container
            .register_query_limit(2 << 30)
            .expect("2 GiB query limit registers on 16 GiB host");
        let w2g = rt.create_disk_spill_file("q2g").unwrap();
        assert_eq!(
            container.data_active(),
            data_before,
            "2 GiB query limit must route spill writer buffers into SpillWorkspace, not data_active"
        );
        assert_eq!(ws.writer_bytes(), 128 << 10);
        drop(w2g);
        assert_eq!(ws.writer_bytes(), 0);

        let _q128m = container
            .register_query_limit(128 << 20)
            .expect("128 MiB query limit registers");
        assert_eq!(container.spill_limit(), 8 << 20);
        let w128m = rt.create_disk_spill_file("q128m").unwrap();
        assert_eq!(container.data_active(), data_before);
        assert_eq!(
            ws.writer_bytes(),
            16 << 10,
            "effective spill_limit < 16 MiB must use 16 KiB sync spill writers"
        );
        drop(w128m);
        assert_eq!(ws.writer_bytes(), 0);
    }

    // RAII Drop cleanup must remove the query spill directory completely.
    assert_dir_empty_or_missing(&spill_root);
}

struct SyntheticVolumeProbe {
    device_id: u64,
    available_bytes: AtomicU64,
    total_bytes: u64,
    shares_root: bool,
    reflects_committed: bool,
}

impl SyntheticVolumeProbe {
    fn new(device_id: u64, available_bytes: u64, total_bytes: u64) -> Arc<Self> {
        Arc::new(Self {
            device_id,
            available_bytes: AtomicU64::new(available_bytes),
            total_bytes,
            shares_root: false,
            reflects_committed: false,
        })
    }

    fn set_available(&self, bytes: u64) {
        self.available_bytes.store(bytes, Ordering::SeqCst);
    }

    fn add_available(&self, delta: u64) {
        self.available_bytes.fetch_add(delta, Ordering::SeqCst);
    }
}

impl SpillVolumeProbe for SyntheticVolumeProbe {
    fn snapshot(&self, _path: &Path) -> exn::Result<Option<SpillVolumeSnapshot>, IoError> {
        Ok(Some(SpillVolumeSnapshot {
            device_id: self.device_id,
            available_bytes: self.available_bytes.load(Ordering::SeqCst),
            total_bytes: self.total_bytes,
            available_inodes: Some(10_000),
            memory_backed: false,
            shares_root: self.shares_root,
        }))
    }

    fn reflects_committed_writes(&self) -> bool {
        self.reflects_committed
    }
}

#[test]
fn reserve_floor_admits_at_most_available_minus_reserve() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(42, 100 * GIB, 100 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 20 * GIB),
        probe,
    ));
    let account = QuerySpillAccount::new("q-reserve-floor", None);
    let path = Path::new("/virtual/spill/run_1.gsf");

    let r1 = gov.reserve(42, path, &account, 50 * GIB).unwrap();
    r1.commit(50 * GIB);
    let r2 = gov.reserve(42, path, &account, 30 * GIB).unwrap();
    r2.commit(30 * GIB);

    // 80 GiB admitted; 1 extra byte would cross the 20 GiB reserve floor.
    let err = gov
        .reserve(42, path, &account, 1)
        .err()
        .expect("must reject crossing reserve floor");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);

    let snap = gov.device_snapshot(42).unwrap();
    assert_eq!(snap.committed_live_bytes, 80 * GIB);
    assert_eq!(snap.reserved_pending_bytes, 0);
    assert_eq!(account.local_live_bytes(), 80 * GIB);
    assert_eq!(account.pending_bytes(), 0);
}

#[test]
fn ambient_adaptive_reserve_anchors_at_baseline_and_never_shrinks() {
    const MIB: u64 = 1024 * 1024;
    const GIB: u64 = 1024 * MIB;
    // Constrained 16 GiB volume with only 1.6 GiB initially free (typical CI/dev tmpfs).
    // Default adaptive policy anchors fixed reserve at baseline/4 = 400 MiB (leaving 1.2 GiB).
    let probe = SyntheticVolumeProbe::new(43, 1_600 * MIB, 16 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::default().with_probe_interval(std::time::Duration::ZERO),
        Arc::clone(&probe) as Arc<dyn SpillVolumeProbe>,
    ));
    let account = QuerySpillAccount::new("q-adaptive-floor", None);
    let path = Path::new("/virtual/spill/adaptive.gsf");

    let r1 = gov.reserve(43, path, &account, 1_200 * MIB).unwrap();
    r1.commit(1_200 * MIB);

    // Crossing into the anchored 400 MiB reserve must be rejected even though default
    // policy is adaptive; the reserve never shrinks below its initial baseline anchor.
    let err = gov
        .reserve(43, path, &account, 1)
        .err()
        .expect("anchored adaptive reserve must reject crossing floor");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
}

#[test]
fn two_writers_last_extent_admits_exactly_one() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(77, 30 * GIB, 100 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 20 * GIB),
        probe,
    ));
    let account = QuerySpillAccount::new("q-race", None);
    let barrier = Arc::new(Barrier::new(2));

    let mut handles = Vec::new();
    for idx in 0..2 {
        let g = Arc::clone(&gov);
        let a = Arc::clone(&account);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let p = Path::new("/virtual/spill/race.gsf");
            b.wait();
            let res = g.reserve(77, p, &a, 10 * GIB);
            let ok = res.is_ok();
            if let Ok(r) = res {
                r.commit(10 * GIB);
            } else {
                assert_eq!(
                    res.err().unwrap().code,
                    ErrorCode::QuotaExceeded,
                    "loser {idx} must see QuotaExceeded"
                );
            }
            ok
        }));
    }
    let winners: usize = handles
        .into_iter()
        .map(|h| usize::from(h.join().unwrap()))
        .sum();
    assert_eq!(winners, 1);
    assert_eq!(
        gov.device_snapshot(77).unwrap().committed_live_bytes,
        10 * GIB
    );
    assert_eq!(gov.device_snapshot(77).unwrap().reserved_pending_bytes, 0);
}

#[test]
fn external_disk_growth_reduces_subsequent_admission() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(88, 100 * GIB, 100 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 20 * GIB),
        Arc::clone(&probe) as Arc<dyn SpillVolumeProbe>,
    ));
    let account = QuerySpillAccount::new("q-external-growth", None);
    let path = Path::new("/virtual/spill/ext.gsf");

    let r1 = gov.reserve(88, path, &account, 30 * GIB).unwrap();
    r1.commit(30 * GIB);

    // Another process consumes 40 GiB externally (available drops from 100 GiB -> 60 GiB).
    // Usable total becomes 40 GiB; with 30 GiB committed, only 10 GiB remains.
    probe.set_available(60 * GIB);
    let err = gov
        .reserve(88, path, &account, 11 * GIB)
        .err()
        .expect("must respect reduced free space");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);

    let r2 = gov.reserve(88, path, &account, 10 * GIB).unwrap();
    r2.commit(10 * GIB);
    assert_eq!(
        gov.device_snapshot(88).unwrap().committed_live_bytes,
        40 * GIB
    );
}

#[test]
fn shared_query_account_enforces_quota_across_multiple_runtimes() {
    let dir = TestDir::new("shared_account");
    let root_a = dir.path().join("a");
    let root_b = dir.path().join("b");
    let probe = SyntheticVolumeProbe::new(91, 64 << 20, 64 << 20);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 4 << 20),
        probe,
    ));
    // Quota of 12 KiB shared across two runtimes.
    let account = QuerySpillAccount::new("q-shared", Some(12 * 1024));
    let rt_a = DiskSpillRuntime::with_governor(&root_a, Arc::clone(&gov), Arc::clone(&account));
    let rt_b = DiskSpillRuntime::with_governor(&root_b, Arc::clone(&gov), Arc::clone(&account));

    let payload = vec![0xABu8; 8 * 1024];
    let mut w_a = rt_a.create_disk_spill_file("op_a").unwrap();
    w_a.write_wire_chunk(&payload).unwrap();
    let r_a = w_a.finish_disk().unwrap();
    assert_eq!(account.local_live_bytes(), 8 * 1024);

    // Second runtime trying to spill 8 KiB exceeds the 12 KiB shared query quota.
    let mut w_b = rt_b.create_disk_spill_file("op_b").unwrap();
    let err = w_b
        .write_wire_chunk(&payload)
        .expect_err("shared query quota must reject");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    assert_eq!(account.pending_bytes(), 0);
    drop(w_b);

    // Dropping runtime A's reader frees its 8 KiB so runtime B can proceed.
    drop(r_a);
    assert_eq!(account.local_live_bytes(), 0);
    let mut w_b2 = rt_b.create_disk_spill_file("op_b2").unwrap();
    w_b2.write_wire_chunk(&payload).unwrap();
    let r_b2 = w_b2.finish_disk().unwrap();
    assert_eq!(r_b2.read_wire_chunk(0).unwrap(), payload);
    drop(r_b2);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
}

#[test]
fn reclaimer_suspends_reclaims_and_resumes_under_pressure() {
    const MIB: u64 = 1024 * 1024;
    struct MockReclaimer {
        probe: Arc<SyntheticVolumeProbe>,
        reclaimable: AtomicU64,
        suspend_calls: AtomicUsize,
        reclaim_calls: AtomicUsize,
        resume_calls: AtomicUsize,
    }
    impl SpillSpaceReclaimer for MockReclaimer {
        fn suspend_fills(&self, _device_id: u64) {
            self.suspend_calls.fetch_add(1, Ordering::SeqCst);
        }
        fn reclaim(
            &self,
            _device_id: u64,
            target_bytes: u64,
        ) -> exn::Result<ReclaimOutcome, IoError> {
            self.reclaim_calls.fetch_add(1, Ordering::SeqCst);
            let avail = self.reclaimable.swap(0, Ordering::SeqCst);
            let freed = avail.min(target_bytes.max(avail));
            self.probe.add_available(freed);
            Ok(ReclaimOutcome {
                reclaimed_bytes: freed,
                still_pinned_bytes: 0,
            })
        }
        fn resume_fills(&self, _device_id: u64) {
            self.resume_calls.fetch_add(1, Ordering::SeqCst);
        }
    }

    let probe = SyntheticVolumeProbe::new(55, 20 * MIB, 100 * MIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 10 * MIB),
        Arc::clone(&probe) as Arc<dyn SpillVolumeProbe>,
    ));
    let reclaimer = Arc::new(MockReclaimer {
        probe: Arc::clone(&probe),
        reclaimable: AtomicU64::new(30 * MIB),
        suspend_calls: AtomicUsize::new(0),
        reclaim_calls: AtomicUsize::new(0),
        resume_calls: AtomicUsize::new(0),
    });
    gov.register_reclaimer(Arc::clone(&reclaimer) as Arc<dyn SpillSpaceReclaimer>);

    let account = QuerySpillAccount::new("q-reclaim", None);
    let path = Path::new("/virtual/spill/reclaim.gsf");

    // Only 10 MiB usable initially; requesting 15 MiB triggers suspend + reclaim (+30 MiB) and
    // succeeds.
    let r = gov.reserve(55, path, &account, 15 * MIB).unwrap();
    r.commit(15 * MIB);
    assert_eq!(reclaimer.suspend_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reclaimer.reclaim_calls.load(Ordering::SeqCst), 1);
    assert_eq!(reclaimer.resume_calls.load(Ordering::SeqCst), 0);

    // Releasing the file drops utilization to 0% (< 65% hysteresis) and resumes fills.
    gov.release_file(55, path, &account, 15 * MIB, Ok(()));
    assert_eq!(reclaimer.resume_calls.load(Ordering::SeqCst), 1);
}

#[cfg(unix)]
#[test]
fn orphan_lease_recovery_preserves_live_and_unrelated_directories() {
    let dir = TestDir::new("orphan_lease");
    let root = dir.path().join("spill");
    let live = DiskSpillRuntime::new(&root);
    let file = live.create_disk_spill_file("live").unwrap();

    // Abandoned directory with a valid run-id pattern and no active flock lease.
    let abandoned = root.join(format!(".goose-spill-{}", goose_io::new_run_id()));
    std::fs::create_dir(&abandoned).unwrap();
    std::fs::write(abandoned.join(".goose-spill-owner"), []).unwrap();
    std::fs::write(abandoned.join("stale_1.gsf"), b"abandoned").unwrap();

    // Unrecognized directory name must never be touched.
    let unrelated = root.join(".goose-spill-user-backup");
    std::fs::create_dir(&unrelated).unwrap();

    DiskSpillRuntime::reclaim_orphans(&root).unwrap();

    assert!(file.file_path().is_file(), "live spill file must remain");
    assert!(!abandoned.exists(), "abandoned spill dir must be removed");
    assert!(unrelated.is_dir(), "unrelated dir must remain");

    drop(file);
    drop(live);
}

#[test]
fn async_multi_file_concurrent_write_and_abort_reconciles_accounting() {
    let dir = TestDir::new("async_multi_file");
    let root = dir.path().join("spill");
    let probe = SyntheticVolumeProbe::new(101, 512 << 20, 512 << 20);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 16 << 20),
        probe,
    ));
    let account = QuerySpillAccount::new("q-async-multi", None);
    let rt = DiskSpillRuntime::with_governor(&root, Arc::clone(&gov), Arc::clone(&account));

    let mut handles = Vec::new();
    for worker in 0..8usize {
        let rt_clone = rt.clone();
        handles.push(std::thread::spawn(move || {
            let mut writer = rt_clone
                .create_disk_spill_file(&format!("part_{worker}"))
                .unwrap();
            let mut expected = Vec::new();
            // Write 8 * 128 KiB = 1 MiB per file to exercise multiple double-buffered async
            // flushes.
            for chunk_idx in 0..8u8 {
                let mut payload = vec![0u8; 128 * 1024];
                for (i, b) in payload.iter_mut().enumerate() {
                    *b = ((i as u8).wrapping_mul(31)) ^ (worker as u8).wrapping_mul(17) ^ chunk_idx;
                }
                writer.write_wire_chunk(&payload).unwrap();
                expected.push(payload);
            }
            if worker % 2 == 0 {
                let reader = writer.finish_disk().unwrap();
                assert_eq!(reader.num_batches(), expected.len());
                for (idx, exp) in expected.iter().enumerate() {
                    assert_eq!(reader.read_wire_chunk(idx).unwrap(), *exp);
                }
                drop(reader);
            } else {
                // Abort mid-flight without calling finish_disk().
                drop(writer);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    let snap = gov.device_snapshot(101).unwrap();
    assert_eq!(snap.committed_live_bytes, 0);
    assert_eq!(snap.reserved_pending_bytes, 0);
    assert_eq!(snap.cleanup_pending_bytes, 0);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
    assert_eq!(account.cleanup_pending_bytes(), 0);
    assert_eq!(rt.live_bytes(), 0);
    drop(rt);
    assert_dir_empty_or_missing(&root);
}

#[cfg(feature = "test-utils")]
#[test]
fn partial_write_enospc_leaves_no_visible_record_and_reconciles() {
    struct PartialWriteEnospc {
        fail_at_offset: u64,
    }
    impl SpillFaultHook for PartialWriteEnospc {
        fn before_write(
            &self,
            _path: &Path,
            offset: u64,
            len: usize,
        ) -> std::io::Result<Option<usize>> {
            if offset >= self.fail_at_offset {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected ENOSPC mid-write",
                ));
            }
            let remaining = (self.fail_at_offset - offset) as usize;
            if len > remaining {
                Ok(Some(remaining))
            } else {
                Ok(None)
            }
        }
    }

    let dir = TestDir::new("partial_write_enospc");
    let root = dir.path().join("spill");
    let probe = SyntheticVolumeProbe::new(201, 256 << 20, 256 << 20);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 16 << 20),
        probe,
    ));
    gov.set_fault_hook(Some(Arc::new(PartialWriteEnospc {
        fail_at_offset: 1337,
    })));
    let account = QuerySpillAccount::new("q-partial-enospc", None);
    let rt = DiskSpillRuntime::with_governor(&root, Arc::clone(&gov), Arc::clone(&account));

    let mut writer = rt.create_disk_spill_file("partial").unwrap();
    let path = writer.file_path().to_path_buf();
    let payload = vec![0x5Au8; 300 * 1024];
    let write_res = writer.write_wire_chunk(&payload);
    // Whether the error surfaces immediately or during finish_disk, finish_disk MUST fail
    // and never produce a readable reader with an incomplete record.
    let err = match write_res {
        Err(err) => {
            // Even if a caller ignores write_wire_chunk's error and calls finish_disk,
            // the latched error prevents returning a readable run.
            let finish_err = writer
                .finish_disk()
                .err()
                .expect("finish_disk after partial write failure must fail");
            assert_eq!(finish_err.code, ErrorCode::QuotaExceeded);
            err
        }
        Ok(_) => writer
            .finish_disk()
            .err()
            .expect("finish_disk must surface injected ENOSPC"),
    };
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    assert!(!path.exists(), "failed partial spill file must be unlinked");

    let snap = gov.device_snapshot(201).unwrap();
    assert_eq!(snap.committed_live_bytes, 0);
    assert_eq!(snap.reserved_pending_bytes, 0);
    assert_eq!(snap.cleanup_pending_bytes, 0);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
    drop(rt);
    assert_dir_empty_or_missing(&root);
}

#[cfg(feature = "test-utils")]
#[test]
fn flush_enospc_fails_finish_and_exposes_no_readable_run() {
    struct FlushEnospc;
    impl SpillFaultHook for FlushEnospc {
        fn before_flush(&self, _path: &Path) -> std::io::Result<()> {
            Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected ENOSPC on flush",
            ))
        }
    }

    let dir = TestDir::new("flush_enospc");
    let root = dir.path().join("spill");
    let probe = SyntheticVolumeProbe::new(202, 256 << 20, 256 << 20);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 16 << 20),
        probe,
    ));
    gov.set_fault_hook(Some(Arc::new(FlushEnospc)));
    let account = QuerySpillAccount::new("q-flush-enospc", None);
    let rt = DiskSpillRuntime::with_governor(&root, Arc::clone(&gov), Arc::clone(&account));

    // Cover both inline (< 128 KiB) and async-submitted (2 * 128 KiB) flush ENOSPC paths.
    for (tag, chunks) in [
        ("flush_inline", vec![8192usize]),
        ("flush_async", vec![128 * 1024, 128 * 1024]),
    ] {
        let mut writer = rt.create_disk_spill_file(tag).unwrap();
        let path = writer.file_path().to_path_buf();
        for size in chunks {
            writer.write_wire_chunk(&vec![0xCDu8; size]).unwrap();
        }
        let err = writer
            .finish_disk()
            .err()
            .expect("finish_disk must fail on flush ENOSPC");
        assert_eq!(err.code, ErrorCode::QuotaExceeded);
        assert!(!path.exists(), "failed flush spill file must be unlinked");
    }

    let snap = gov.device_snapshot(202).unwrap();
    assert_eq!(snap.committed_live_bytes, 0);
    assert_eq!(snap.reserved_pending_bytes, 0);
    assert_eq!(snap.cleanup_pending_bytes, 0);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
    drop(rt);
    assert_dir_empty_or_missing(&root);
}

#[cfg(feature = "test-utils")]
#[test]
fn unlink_eio_retains_accounting_until_reconciliation() {
    struct FailFirstUnlink {
        fail_next: AtomicBool,
    }
    impl SpillFaultHook for FailFirstUnlink {
        fn before_unlink(&self, _path: &Path) -> std::io::Result<()> {
            if self.fail_next.load(Ordering::SeqCst) {
                Err(std::io::Error::other("injected EIO on unlink"))
            } else {
                Ok(())
            }
        }
    }

    let dir = TestDir::new("unlink_eio");
    let root = dir.path().join("spill");
    let probe = SyntheticVolumeProbe::new(203, 256 << 20, 256 << 20);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 16 << 20),
        probe,
    ));
    let hook = Arc::new(FailFirstUnlink {
        fail_next: AtomicBool::new(true),
    });
    gov.set_fault_hook(Some(Arc::clone(&hook) as Arc<dyn SpillFaultHook>));
    let account = QuerySpillAccount::new("q-unlink-eio", None);
    let rt = DiskSpillRuntime::with_governor(&root, Arc::clone(&gov), Arc::clone(&account));

    let payload = vec![0xEFu8; 16 * 1024];
    let mut writer = rt.create_disk_spill_file("unlink_fail").unwrap();
    writer.write_wire_chunk(&payload).unwrap();
    let reader = writer.finish_disk().unwrap();
    let path = reader.file_path().to_path_buf();
    assert_eq!(
        gov.device_snapshot(203).unwrap().committed_live_bytes,
        16 * 1024
    );

    // First drop fails unlink -> bytes stay accounted in cleanup_pending!
    drop(reader);
    assert!(path.exists(), "file must remain on disk while unlink fails");
    let snap = gov.device_snapshot(203).unwrap();
    assert_eq!(snap.committed_live_bytes, 0);
    assert_eq!(snap.cleanup_pending_bytes, 16 * 1024);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.cleanup_pending_bytes(), 16 * 1024);

    // Reconcile while fault still active must retain cleanup_pending accounting.
    assert_eq!(gov.reconcile_cleanup(), 0);
    assert_eq!(
        gov.device_snapshot(203).unwrap().cleanup_pending_bytes,
        16 * 1024
    );

    // Clear fault and reconcile -> file removed and accounting reaches zero.
    hook.fail_next.store(false, Ordering::SeqCst);
    assert_eq!(gov.reconcile_cleanup(), 1);
    assert!(
        !path.exists(),
        "reconcile_cleanup must remove deferred file"
    );
    let snap = gov.device_snapshot(203).unwrap();
    assert_eq!(snap.committed_live_bytes, 0);
    assert_eq!(snap.reserved_pending_bytes, 0);
    assert_eq!(snap.cleanup_pending_bytes, 0);
    assert_eq!(account.cleanup_pending_bytes(), 0);

    drop(rt);
    assert_dir_empty_or_missing(&root);
}

#[test]
fn heavy_vs_small_sheds_largest_reclaimable_victim_and_spares_others() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(301, 200 * GIB, 200 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 20 * GIB),
        probe,
    ));
    let path = Path::new("/virtual/spill/shed.gsf");

    let q_heavy =
        QuerySpillAccount::new_scoped("q-heavy", 1, None, Arc::new(AtomicBool::new(false)));
    let q_mid = QuerySpillAccount::new_scoped("q-mid", 1, None, Arc::new(AtomicBool::new(false)));
    let q_small =
        QuerySpillAccount::new_scoped("q-small", 1, None, Arc::new(AtomicBool::new(false)));
    gov.register_query(&q_small);
    gov.register_query(&q_mid);
    gov.register_query(&q_heavy);

    gov.reserve(301, path, &q_heavy, 80 * GIB)
        .unwrap()
        .commit(80 * GIB);
    gov.reserve(301, path, &q_mid, 15 * GIB)
        .unwrap()
        .commit(15 * GIB);
    gov.reserve(301, path, &q_small, 5 * GIB)
        .unwrap()
        .commit(5 * GIB);

    let outcome = gov.shed_heaviest_victim(SpillTier::Local, "local volume critical");
    let ShedOutcome::Shed(victim) = outcome else {
        panic!("expected ShedOutcome::Shed, got {outcome:?}");
    };
    assert_eq!(victim.query_id, "q-heavy");
    assert_eq!(victim.generation, 1);
    assert_eq!(victim.reclaimable_bytes, 80 * GIB);
    assert_eq!(victim.error.code, ErrorCode::QuotaExceeded);
    assert_eq!(q_heavy.state(), QuerySpillState::Shedding);
    assert!(q_heavy.cancelled_flag().load(Ordering::Acquire));

    // Victim's new allocations are frozen immediately.
    let err = gov
        .reserve(301, path, &q_heavy, 4096)
        .err()
        .expect("shed victim must reject new allocations");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);

    // Smaller queries remain completely untouched and active.
    assert_eq!(q_mid.state(), QuerySpillState::Running);
    assert!(!q_mid.cancelled_flag().load(Ordering::Acquire));
    assert_eq!(q_small.state(), QuerySpillState::Running);
    assert!(!q_small.cancelled_flag().load(Ordering::Acquire));
}

#[test]
fn simultaneous_quota_crossing_sheds_single_victim_once() {
    const GIB: u64 = 1024 * 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(302, 200 * GIB, 200 * GIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 20 * GIB),
        probe,
    ));
    let path = Path::new("/virtual/spill/concurrent_shed.gsf");

    let q1 = QuerySpillAccount::new_scoped("q-1", 7, None, Arc::new(AtomicBool::new(false)));
    let q2 = QuerySpillAccount::new_scoped("q-2", 7, None, Arc::new(AtomicBool::new(false)));
    gov.register_query(&q1);
    gov.register_query(&q2);
    gov.reserve(302, path, &q1, 40 * GIB)
        .unwrap()
        .commit(40 * GIB);
    gov.reserve(302, path, &q2, 10 * GIB)
        .unwrap()
        .commit(10 * GIB);

    let barrier = Arc::new(Barrier::new(3));
    let mut handles = Vec::new();
    for _ in 0..3 {
        let g = Arc::clone(&gov);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b.wait();
            g.shed_heaviest_victim(SpillTier::Local, "simultaneous pressure")
        }));
    }
    let outcomes: Vec<ShedOutcome> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let shed_count = outcomes
        .iter()
        .filter(|o| matches!(o, ShedOutcome::Shed(v) if v.query_id == "q-1"))
        .count();
    let already_count = outcomes
        .iter()
        .filter(|o| matches!(o, ShedOutcome::AlreadyShedding { query_id, .. } if query_id == "q-1"))
        .count();
    assert_eq!(shed_count, 1, "exactly one caller must shed q-1");
    assert_eq!(
        already_count, 2,
        "concurrent callers must observe AlreadyShedding"
    );
    // Second query q-2 must NOT be cascaded while q-1 is shedding.
    assert_eq!(q2.state(), QuerySpillState::Running);

    // After q-1 drains and unregisters, a subsequent pressure event can select q-2.
    gov.unregister_query(&q1);
    match gov.shed_heaviest_victim(SpillTier::Local, "post-drain pressure") {
        ShedOutcome::Shed(v) => assert_eq!(v.query_id, "q-2"),
        other => panic!("expected q-2 after q-1 drained, got {other:?}"),
    }
}

#[test]
fn late_completion_after_cancel_and_tie_breaking_are_deterministic() {
    const MIB: u64 = 1024 * 1024;
    let probe = SyntheticVolumeProbe::new(303, 512 * MIB, 512 * MIB);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 16 * MIB),
        probe,
    ));
    let path = Path::new("/virtual/spill/tie.gsf");

    // Equal live bytes (10 MiB); q-b has higher pending bytes -> q-b selected first.
    let q_a = QuerySpillAccount::new_scoped("q-a", 2, None, Arc::new(AtomicBool::new(false)));
    let q_b = QuerySpillAccount::new_scoped("q-b", 2, None, Arc::new(AtomicBool::new(false)));
    let q_c = QuerySpillAccount::new_scoped("q-c", 2, None, Arc::new(AtomicBool::new(false)));
    gov.register_query(&q_c);
    gov.register_query(&q_b);
    gov.register_query(&q_a);

    gov.reserve(303, path, &q_a, 10 * MIB)
        .unwrap()
        .commit(10 * MIB);
    gov.reserve(303, path, &q_b, 10 * MIB)
        .unwrap()
        .commit(10 * MIB);
    gov.reserve(303, path, &q_c, 10 * MIB)
        .unwrap()
        .commit(10 * MIB);
    let _pending_b = gov.reserve(303, path, &q_b, 2 * MIB).unwrap();

    match gov.shed_heaviest_victim(SpillTier::Local, "tie break pending") {
        ShedOutcome::Shed(v) => assert_eq!(v.query_id, "q-b"),
        other => panic!("expected q-b (higher pending), got {other:?}"),
    }
    // Generation fence rejects stale publication (gen 1 != gen 2) and shed account (gen 2).
    assert_eq!(q_a.check_active(1).unwrap_err().code, ErrorCode::Cancelled);
    assert!(q_a.check_active(2).is_ok());
    assert_eq!(
        q_b.check_active(2).unwrap_err().code,
        ErrorCode::QuotaExceeded
    );

    // After q-b unregisters, q-a vs q-c tie on both live & pending -> lexicographically smaller q-a
    // wins.
    gov.unregister_query(&q_b);
    match gov.shed_heaviest_victim(SpillTier::Local, "tie break id") {
        ShedOutcome::Shed(v) => assert_eq!(v.query_id, "q-a"),
        other => panic!("expected q-a (lexicographic tie-break), got {other:?}"),
    }
}
