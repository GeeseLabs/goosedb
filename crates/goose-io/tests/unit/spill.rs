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

use std::io::Seek;
use std::io::SeekFrom;
use std::io::Write;
use std::sync::Arc;

use goose_io::test_utils::spill::*;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;

#[test]
fn compressed_shuffle_chunk_is_spilled_byte_for_byte() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let disk = DiskSpillRuntime::new(&root);
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)])),
        vec![Vector::new_constant(
            ScalarValue::Utf8("x".repeat(16_384)),
            1,
        )],
    )
    .unwrap();
    struct TestLz4Compression;
    impl goose_vector::WireChunkCompression for TestLz4Compression {
        fn compress(&self, raw: &[u8]) -> Option<Vec<u8>> {
            Some(lz4_flex::block::compress(raw))
        }

        fn decompress(
            &self,
            src: &[u8],
            uncompressed_len: usize,
        ) -> exn::Result<Vec<u8>, goose_vector::VectorError> {
            let mut out = vec![0u8; uncompressed_len];
            self.decompress_into(src, &mut out)?;
            Ok(out)
        }

        fn decompress_into(
            &self,
            src: &[u8],
            dst: &mut [u8],
        ) -> exn::Result<(), goose_vector::VectorError> {
            lz4_flex::block::decompress_into(src, dst)
                .map(|_| ())
                .map_err(|e| goose_vector::VectorError::data_corruption(e.to_string()).into())
        }
    }
    let mut encoder = goose_vector::RowVectorChunkEncoder::default();
    encoder.try_push(&batch).unwrap();
    let bytes = encoder.finish_with_compression(Some(&TestLz4Compression));
    assert!(bytes.len() < 1024);
    let mut writer = disk.create_disk_spill_file("inbox").unwrap();
    assert_eq!(writer.write_wire_chunk(&bytes).unwrap(), bytes.len() as u64);
    let reader = writer.finish_disk().unwrap();
    assert_eq!(std::fs::read(reader.file_path()).unwrap(), bytes);
    assert_eq!(reader.read_wire_chunk(0).unwrap(), bytes);
    assert_eq!(reader.read_working_bytes(0), Some(bytes.len()));
    drop(reader);
    drop(disk);
    std::fs::remove_dir(root).unwrap();
}

#[cfg(unix)]
#[test]
fn recovery_reclaims_abandoned_queries_and_preserves_live_owners() {
    let root = std::env::temp_dir().join(goose_io::new_run_id());
    let live = DiskSpillRuntime::new(&root);
    let file = live.create_disk_spill_file("live").unwrap();
    let abandoned = root.join(format!("{SPILL_DIR_PREFIX}{}", goose_io::new_run_id()));
    std::fs::create_dir(&abandoned).unwrap();
    std::fs::write(abandoned.join(".goose-spill-owner"), []).unwrap();
    std::fs::write(abandoned.join("run_1.gsf"), b"orphan").unwrap();
    std::fs::create_dir(root.join(".goose-spill-backup")).unwrap();
    DiskSpillRuntime::reclaim_orphans(&root).unwrap();
    assert!(file.file_path().is_file());
    assert!(!abandoned.exists());
    assert!(root.join(".goose-spill-backup").is_dir());
    drop(file);
    drop(live);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn bounded_writer_splits_selected_dictionary_without_losing_order() {
    // 5 MiB cgroup -> 4 MiB container budget -> 256 KiB dedicated SpillWorkspace
    // (240 KiB scratch after 16 KiB compact writer buffer): forces the selected
    // dictionary batch to subdivide while fitting the atomic constant batch.
    let context = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(5 << 20))
        .build();
    let _guard = context.enter();
    let root = std::env::temp_dir().join(format!("goose_split_writer_{}", std::process::id()));
    let rt = DiskSpillRuntime::new(&root);
    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let distinct: Vec<_> = (0..1000)
        .map(|i| ScalarValue::Utf8(format!("{i}{}", "a".repeat(1024))))
        .collect();
    let dictionary = Vector::from_scalars(&DataType::Utf8, &distinct).unwrap();
    // A slice has fewer rows than the dictionary, so the frame encoder
    // materializes the referenced values. Exercise composed dictionary values.
    let inner = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_slice(&(0..1000).map(|i| i % 1000).collect::<Vec<_>>()),
        dictionary,
        None,
    )
    .unwrap();
    let indices: Vec<_> = (0..600u32).map(|i| i % 7).collect();
    let col = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_slice(&indices),
        inner,
        None,
    )
    .unwrap();
    let selection = goose_vector::SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(
        &(0..600).map(|i| i % 2 == 1).collect::<Vec<_>>(),
    ));
    let batch = RowVector::new(schema.clone(), vec![col])
        .unwrap()
        .with_selection(selection);
    let mut writer = rt.create_disk_spill_file("selected").unwrap();
    assert!(writer.write_batch(&batch).is_err());
    writer.write_streaming_batch(&batch).unwrap();
    let constant = RowVector::new(
        schema.clone(),
        vec![Vector::new_constant(
            ScalarValue::Utf8("wide".repeat(8192)),
            4_096,
        )],
    )
    .unwrap();
    writer.write_batch(&constant).unwrap();
    let reader = writer.finish_disk().unwrap();
    let last = reader.num_batches() - 1;
    assert!(last > 1);
    let parts = (0..last)
        .map(|i| reader.read_batch(i).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(RowVector::concat(schema, &parts).unwrap(), batch.compact());
    // Random access still returns one complete batch for one atomic append.
    assert_eq!(reader.read_batch(last).unwrap(), constant);
    drop(reader);
    drop(rt);
    std::fs::remove_dir_all(root).unwrap();
}

#[test]
fn lz4_spill_roundtrip_compression_crc_and_raii_cleanup() {
    let root = std::env::temp_dir().join(format!("goose_disk_spill_unit_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let query_dir_path;
    {
        let rt = DiskSpillRuntime::new(&root);
        query_dir_path = rt.query_dir().to_path_buf();
        // Lazy creation: directory does not exist until first spill file.
        assert!(!query_dir_path.exists());

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let ids: Vec<ScalarValue> = (0..2_000_i64).map(ScalarValue::Int64).collect();
        let strs: Vec<ScalarValue> = (0..2_000_i64)
            .map(|i| {
                ScalarValue::Utf8(format!(
                    "repeated_analytical_region_segment_value_{:03}",
                    i % 16
                ))
            })
            .collect();
        let batch = RowVector::new(
            schema,
            vec![
                Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                Vector::from_scalars(&DataType::Utf8, &strs).unwrap(),
            ],
        )
        .unwrap();

        let mut writer = rt.create_disk_spill_file("sort_run").unwrap();
        let written = writer.write_batch(&batch).unwrap();
        assert!(written > 0);
        assert!(
            writer.uncompressed_bytes() as f64 / writer.compressed_bytes().max(1) as f64 > 1.5,
            "expected LZ4 compression ratio > 1.5x, uncompressed={}, compressed={}",
            writer.uncompressed_bytes(),
            writer.compressed_bytes()
        );
        let reader = writer.finish_disk().unwrap();
        assert_eq!(reader.num_batches(), 1);
        let decoded = reader.read_batch(0).unwrap();
        assert_eq!(decoded, batch);
        assert_eq!(rt.files_created(), 1);
        assert_eq!(rt.bytes_spilled(), written);

        // Corrupt a byte on disk and verify CRC32 catches it with DataCorruption.
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(reader.file_path())
            .unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        let mut b = [0u8; 1];
        std::io::Read::read_exact(&mut f, &mut b).unwrap();
        b[0] ^= 0xFF;
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&b).unwrap();
        f.flush().unwrap();

        let err = reader.read_batch(0).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption);
        assert!(err.message.contains("CRC32"));
    }
    // RAII Drop cleanup removed the query spill directory completely!
    assert!(
        !query_dir_path.exists(),
        "RAII Drop must remove {}",
        query_dir_path.display()
    );
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn live_bytes_tracks_open_spill_files_and_drops_to_zero() {
    let root = std::env::temp_dir().join(format!("goose_spill_live_{}", goose_io::new_run_id()));
    let rt = DiskSpillRuntime::new(&root);
    assert_eq!(rt.live_bytes(), 0);

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids: Vec<ScalarValue> = (0..512).map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Int64, &ids).unwrap()],
    )
    .unwrap();

    let mut w1 = rt.create_disk_spill_file("run_a").unwrap();
    let b1 = w1.write_batch(&batch).unwrap();
    assert_eq!(rt.live_bytes(), b1);
    let r1 = w1.finish_disk().unwrap();
    assert_eq!(rt.live_bytes(), b1);

    let mut w2 = rt.create_disk_spill_file("run_b").unwrap();
    let b2 = w2.write_batch(&batch).unwrap();
    assert_eq!(rt.live_bytes(), b1 + b2);
    let r2 = w2.finish_disk().unwrap();
    assert_eq!(rt.live_bytes(), b1 + b2);
    assert_eq!(rt.bytes_spilled(), b1 + b2);

    drop(r1);
    assert_eq!(rt.live_bytes(), b2);
    assert_eq!(rt.bytes_spilled(), b1 + b2);

    drop(r2);
    assert_eq!(rt.live_bytes(), 0);
    assert_eq!(rt.bytes_spilled(), b1 + b2);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn coalesced_wire_chunks_read_into_zero_copy_spans_and_verify_crc32() {
    let root = std::env::temp_dir().join(format!("goose_spill_wire_{}", goose_io::new_run_id()));
    let rt = DiskSpillRuntime::new(&root);
    let mut w = rt.create_disk_spill_file("exchange").unwrap();
    let payloads: Vec<Vec<u8>> = (0..6u8).map(|i| vec![i.wrapping_mul(37); 4096]).collect();
    for p in &payloads {
        w.write_wire_chunk(p).unwrap();
    }
    let r = w.finish_disk().unwrap();
    assert_eq!(rt.files_created(), 1);
    let spans = r.read_wire_chunks(&[0, 1, 2, 3, 4, 5]).unwrap();
    assert_eq!(
        spans.len(),
        1,
        "contiguous chunks should coalesce into 1 read"
    );
    assert_eq!(spans[0].ranges.len(), 6);
    for (i, range) in spans[0].ranges.iter().enumerate() {
        assert_eq!(&spans[0].bytes[range.clone()], payloads[i].as_slice());
    }
    // Corrupt a byte inside chunk 3 and verify CRC32 fails the coalesced read.
    let mut f = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(r.file_path())
        .unwrap();
    f.seek(SeekFrom::Start(4096 * 3 + 17)).unwrap();
    f.write_all(&[0xFF]).unwrap();
    f.flush().unwrap();
    let err = r.read_wire_chunks(&[2, 3, 4]).err().expect("corrupt chunk");
    assert_eq!(err.code, ErrorCode::DataCorruption);
    drop(r);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn governor_clears_pressure_without_reclaimers_on_unlink_cancel_and_reserve() {
    use std::path::Path;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use goose_io::QuerySpillAccount;
    use goose_io::SpillCapacityPolicy;
    use goose_io::SpillGovernor;
    use goose_io::SpillPressureState;
    use goose_io::SpillVolumeProbe;
    use goose_io::SpillVolumeSnapshot;

    struct StaticProbe {
        available: AtomicU64,
        reflects_committed: bool,
    }

    impl SpillVolumeProbe for StaticProbe {
        fn snapshot(
            &self,
            _path: &Path,
        ) -> exn::Result<Option<SpillVolumeSnapshot>, goose_io::IoError> {
            Ok(Some(SpillVolumeSnapshot {
                device_id: 401,
                available_bytes: self.available.load(Ordering::Acquire),
                total_bytes: 1_000_000,
                available_inodes: Some(10_000),
                memory_backed: false,
                shares_root: false,
            }))
        }

        fn reflects_committed_writes(&self) -> bool {
            self.reflects_committed
        }
    }

    let probe = Arc::new(StaticProbe {
        available: AtomicU64::new(100_000),
        reflects_committed: false,
    });
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(Some(100_000), 0),
        probe,
    ));
    let account = QuerySpillAccount::new("q-no-reclaimer", None);
    let path = std::env::temp_dir().join("no_reclaimer_spill.gsf");

    // Push utilization to 95% (Overflow) with zero reclaimers registered (`fills_suspended ==
    // false`).
    let res = gov.reserve(401, &path, &account, 95_000).unwrap();
    res.commit(95_000);
    assert_eq!(gov.device_pressure(401), SpillPressureState::Overflow);
    assert_eq!(gov.pressure_for_path(&path), SpillPressureState::Overflow);

    // Unlink 100% of spill files: pressure must drop back to Normal even without reclaimers.
    gov.release_file(401, &path, &account, 95_000, Ok(()));
    assert_eq!(gov.device_pressure(401), SpillPressureState::Normal);
    assert_eq!(gov.pressure_for_path(&path), SpillPressureState::Normal);

    // Cancelling a high-utilization reservation must also clear pressure back to Normal.
    let pending = gov.reserve(401, &path, &account, 92_000).unwrap();
    assert_eq!(gov.device_pressure(401), SpillPressureState::Overflow);
    drop(pending);
    assert_eq!(gov.device_pressure(401), SpillPressureState::Normal);

    // Hitting Critical and then admitting a low-utilization reservation resets pressure to Normal.
    let err = gov.reserve(401, &path, &account, 100_000);
    assert!(err.is_ok());
    let reject = gov.reserve(401, &path, &account, 10_000);
    assert!(reject.is_err());
    drop(err.unwrap());
    let small = gov.reserve(401, &path, &account, 10_000).unwrap();
    assert_eq!(gov.device_pressure(401), SpillPressureState::Normal);
    drop(small);
}

#[test]
fn governor_resumes_fills_under_reflecting_probe_after_hitting_reserve() {
    use std::path::Path;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_io::QuerySpillAccount;
    use goose_io::ReclaimOutcome;
    use goose_io::SpillCapacityPolicy;
    use goose_io::SpillGovernor;
    use goose_io::SpillPressureState;
    use goose_io::SpillSpaceReclaimer;
    use goose_io::SpillVolumeProbe;
    use goose_io::SpillVolumeSnapshot;

    struct OsLikeProbe {
        available: AtomicU64,
    }

    impl SpillVolumeProbe for OsLikeProbe {
        fn snapshot(
            &self,
            _path: &Path,
        ) -> exn::Result<Option<SpillVolumeSnapshot>, goose_io::IoError> {
            Ok(Some(SpillVolumeSnapshot {
                device_id: 402,
                available_bytes: self.available.load(Ordering::Acquire),
                total_bytes: 1_000_000,
                available_inodes: Some(10_000),
                memory_backed: false,
                shares_root: false,
            }))
        }

        fn reflects_committed_writes(&self) -> bool {
            true
        }
    }

    struct TrackingReclaimer {
        suspended: AtomicBool,
        resumes: AtomicUsize,
    }

    impl SpillSpaceReclaimer for TrackingReclaimer {
        fn suspend_fills(&self, _device_id: u64) {
            self.suspended.store(true, Ordering::Release);
        }

        fn reclaim(
            &self,
            _device_id: u64,
            _target_bytes: u64,
        ) -> exn::Result<ReclaimOutcome, goose_io::IoError> {
            Ok(ReclaimOutcome::default())
        }

        fn resume_fills(&self, _device_id: u64) {
            self.suspended.store(false, Ordering::Release);
            self.resumes.fetch_add(1, Ordering::AcqRel);
        }
    }

    // Reserve = 200_000, initial available = 1_000_000 -> effective budget = 800_000.
    let probe = Arc::new(OsLikeProbe {
        available: AtomicU64::new(1_000_000),
    });
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(None, 200_000),
        Arc::clone(&probe) as Arc<dyn SpillVolumeProbe>,
    ));
    let reclaimer = Arc::new(TrackingReclaimer {
        suspended: AtomicBool::new(false),
        resumes: AtomicUsize::new(0),
    });
    gov.register_reclaimer(Arc::clone(&reclaimer) as Arc<dyn SpillSpaceReclaimer>);
    let account = QuerySpillAccount::new("q-os-reflect", None);
    let path = std::env::temp_dir().join("os_reflect_spill.gsf");

    // Commit 800_000 bytes and reflect the physical write in the OS-like probe (`available ==
    // reserve`).
    let res = gov.reserve(402, &path, &account, 800_000).unwrap();
    res.commit(800_000);
    probe.available.store(200_000, Ordering::Release);

    // Trigger Critical pressure + suspended fills when disk is at the reserve floor.
    let err = gov
        .reserve(402, &path, &account, 10_000)
        .err()
        .expect("must reject at reserve floor");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    assert!(reclaimer.suspended.load(Ordering::Acquire));
    assert_eq!(gov.device_pressure(402), SpillPressureState::Critical);
    assert!(gov.device_snapshot(402).unwrap().fills_suspended);

    // Unlink the 800_000-byte file: OS frees blocks back to 1_000_000 before `release_file`.
    probe.available.store(1_000_000, Ordering::Release);
    gov.release_file(402, &path, &account, 800_000, Ok(()));

    assert!(
        !reclaimer.suspended.load(Ordering::Acquire),
        "reclaimer fills must resume once OS-reflected spill space is freed"
    );
    assert_eq!(reclaimer.resumes.load(Ordering::Acquire), 1);
    assert_eq!(gov.device_pressure(402), SpillPressureState::Normal);
    assert!(!gov.device_snapshot(402).unwrap().fills_suspended);
    assert_eq!(gov.pressure_for_path(&path), SpillPressureState::Normal);
}

#[test]
fn disk_spill_writer_fences_quota_exceeded_without_poisoning_finish_disk() {
    use std::path::Path;

    use goose_io::QuerySpillAccount;
    use goose_io::SpillCapacityPolicy;
    use goose_io::SpillGovernor;
    use goose_io::SpillVolumeProbe;
    use goose_io::SpillVolumeSnapshot;

    struct FixedProbe;
    impl SpillVolumeProbe for FixedProbe {
        fn snapshot(
            &self,
            _path: &Path,
        ) -> exn::Result<Option<SpillVolumeSnapshot>, goose_io::IoError> {
            Ok(Some(SpillVolumeSnapshot {
                device_id: 403,
                available_bytes: 512 * 1024,
                total_bytes: 1024 * 1024,
                available_inodes: Some(10_000),
                memory_backed: false,
                shares_root: false,
            }))
        }

        fn reflects_committed_writes(&self) -> bool {
            false
        }
    }

    let context = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(5 << 20))
        .build();
    let _guard = context.enter();
    let root = std::env::temp_dir().join(format!("goose_quota_fence_{}", goose_io::new_run_id()));

    let schema = Arc::new(Schema::new(vec![Field::new(
        "payload",
        DataType::Utf8,
        false,
    )]));
    let distinct: Vec<_> = (0..1000)
        .map(|i| ScalarValue::Utf8(format!("{i}{}", "a".repeat(1024))))
        .collect();
    let dictionary = Vector::from_scalars(&DataType::Utf8, &distinct).unwrap();
    let inner = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_slice(&(0..1000).map(|i| i % 1000).collect::<Vec<_>>()),
        dictionary,
        None,
    )
    .unwrap();
    let indices: Vec<_> = (0..600u32).map(|i| i % 7).collect();
    let col = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_slice(&indices),
        inner,
        None,
    )
    .unwrap();
    let selection = goose_vector::SelectivityVector::from_bitmap(goose_vector::Bitmap::from_bools(
        &(0..600).map(|i| i % 2 == 1).collect::<Vec<_>>(),
    ));
    let batch = RowVector::new(schema, vec![col])
        .unwrap()
        .with_selection(selection);

    // Measure how much one streaming subdivision batch takes, then cap right between
    // sub-batch 0 and the full batch so `emitted_blocks > 0` before `QuotaExceeded`.
    let probe_rt = DiskSpillRuntime::new(root.join("probe"));
    let mut probe_writer = probe_rt.create_disk_spill_file("probe").unwrap();
    let full_bytes = probe_writer.write_streaming_batch(&batch).unwrap();
    let probe_reader = probe_writer.finish_disk().unwrap();
    assert!(probe_reader.num_batches() >= 2);
    drop(probe_reader);
    drop(probe_rt);

    let cap = (full_bytes / 2).max(1);
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(Some(cap), 0),
        Arc::new(FixedProbe),
    ));
    let account = QuerySpillAccount::new("q-quota-fence", None);
    let rt = DiskSpillRuntime::with_governor(root.join("actual"), gov, account);
    let mut writer = rt.create_disk_spill_file("fenced").unwrap();
    let err = writer
        .write_streaming_batch(&batch)
        .expect_err("second sub-batch must hit local quota");
    assert_eq!(err.code, ErrorCode::QuotaExceeded);

    // Subsequent appends on the same local writer are fenced with QuotaExceeded.
    let second_err = writer
        .write_wire_chunk(b"tiny")
        .expect_err("fenced local writer must reject further appends");
    assert_eq!(second_err.code, ErrorCode::QuotaExceeded);

    // Finishing the local writer must succeed and expose all already-committed sub-batches.
    let reader = writer
        .finish_disk()
        .expect("finish_disk must seal committed sub-batches");
    assert!(reader.num_batches() >= 1);
    let mut rows = 0;
    for idx in 0..reader.num_batches() {
        rows += reader.read_batch(idx).unwrap().active_rows();
    }
    assert!(rows > 0 && rows < batch.active_rows());
    drop(reader);
    drop(rt);
    let _ = std::fs::remove_dir_all(&root);
}

#[test]
fn explicit_host_disk_spill_and_governor_bypass_ambient_context() {
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    use goose_io::DiskSpillRuntime;
    use goose_io::IoGlobalContext;
    use goose_io::QuerySpillAccount;
    use goose_io::SpillCapacityPolicy;
    use goose_io::SpillGovernor;
    use goose_io::SpillVolumeProbe;
    use goose_io::SpillVolumeSnapshot;
    use goose_ir::runtime::Clock;

    struct ManualClock(AtomicU64);
    impl Clock for ManualClock {
        fn now_ns(&self) -> u64 {
            self.0.load(Ordering::Acquire)
        }
    }

    struct CountingProbe {
        calls: AtomicU64,
    }
    impl SpillVolumeProbe for CountingProbe {
        fn snapshot(
            &self,
            _path: &std::path::Path,
        ) -> exn::Result<Option<SpillVolumeSnapshot>, goose_io::IoError> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            Ok(Some(SpillVolumeSnapshot {
                device_id: 909,
                total_bytes: 16 << 20,
                available_bytes: 16 << 20,
                available_inodes: Some(1024),
                memory_backed: false,
                shares_root: false,
            }))
        }
    }

    let ambient = goose_ir::GlobalContext::isolated()
        .unix_micros(1_000_000)
        .cgroup_memory_limit_bytes(None)
        .build();
    let _ambient_guard = ambient.enter();

    let explicit_clock = Arc::new(ManualClock(AtomicU64::new(10_000_000_000)));
    let explicit_host = goose_ir::GlobalContext::isolated()
        .unix_micros(9_000_000)
        .monotonic_clock(Arc::clone(&explicit_clock) as Arc<dyn Clock>)
        .cgroup_memory_limit_bytes(Some(128 << 20))
        .build();
    let probe = Arc::new(CountingProbe {
        calls: AtomicU64::new(0),
    });
    let gov = Arc::new(SpillGovernor::new_for_host(
        Arc::clone(&explicit_host),
        SpillCapacityPolicy::explicit(Some(8 << 20), 0)
            .with_probe_interval(std::time::Duration::from_secs(5)),
        Arc::clone(&probe) as Arc<dyn SpillVolumeProbe>,
    ));
    let explicit_io = IoGlobalContext::of(&explicit_host);

    let root =
        std::env::temp_dir().join(format!("goose_explicit_spill_{}", goose_io::new_run_id()));
    let account = QuerySpillAccount::new("q-explicit-host", None);
    let rt = DiskSpillRuntime::with_governor_for_host(
        Arc::clone(&explicit_host),
        explicit_io,
        &root,
        Arc::clone(&gov),
        Arc::clone(&account),
    );
    // Run ID embeds explicit_host's 9s wall clock (9_000_000_000 ns = 0x218711a00), never ambient's
    // 1s.
    let dir_name = rt.query_dir().file_name().unwrap().to_string_lossy();
    assert!(
        dir_name.contains("-218711a00-"),
        "expected explicit host timestamp in spill dir name, got {dir_name}"
    );

    let mut writer = rt.create_disk_spill_file("part").unwrap();
    writer.write_wire_chunk(b"explicit-host-spill").unwrap();
    let probes_after_first = probe.calls.load(Ordering::Acquire);
    // Within the 5s interval on explicit_clock, a second reservation does not re-probe.
    let r1 = gov.reserve(909, rt.query_dir(), &account, 64).unwrap();
    r1.commit(0);
    assert_eq!(probe.calls.load(Ordering::Acquire), probes_after_first);

    // Advancing explicit_clock past 5s triggers a fresh probe even though ambient never moved.
    explicit_clock.0.fetch_add(6_000_000_000, Ordering::AcqRel);
    let r2 = gov.reserve(909, rt.query_dir(), &account, 64).unwrap();
    r2.commit(0);
    assert_eq!(probe.calls.load(Ordering::Acquire), probes_after_first + 1);

    let reader = writer.finish_disk().unwrap();
    assert_eq!(reader.read_wire_chunk(0).unwrap(), b"explicit-host-spill");
    drop(reader);
    drop(rt);
    let _ = std::fs::remove_dir_all(&root);
}
