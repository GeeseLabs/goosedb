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
use std::path::Path;
use std::sync::Arc;
use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_io::DiskSpillRuntime;
use goose_io::IoError;
use goose_io::ObjectStoreSpillRuntime;
use goose_io::QuerySpillAccount;
use goose_io::RemoteSpillBackend;
use goose_io::RemoteSpillUpload;
use goose_io::SpillCapacityPolicy;
use goose_io::SpillGovernor;
use goose_io::SpillUploadPolicy;
use goose_io::SpillVolumeProbe;
use goose_io::SpillVolumeSnapshot;
use goose_io::TieredSpillRuntime;
use goose_io::credentials::StorageCredentials;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SinkRuntime;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillRuntime;
use goose_vector::Vector;
use parking_lot::Mutex;

use crate::common::TestDir;

#[derive(Default)]
struct SimulatedStoreState {
    objects: HashMap<String, Vec<u8>>,
    aborted_keys: Vec<String>,
    completed_uploads: usize,
    active_uploads: usize,
    peak_active_uploads: usize,
    part_fail_budget: HashMap<usize, usize>,
    cancel_after_part: Option<(usize, Arc<AtomicBool>)>,
    truncate_reads_by: usize,
    reject_deletes: bool,
}

#[derive(Default)]
struct SimulatedSpillBackend {
    pause_next_upload: Mutex<Option<Arc<Barrier>>>,
    state: Arc<Mutex<SimulatedStoreState>>,
}

impl SimulatedSpillBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    fn object_keys(&self) -> Vec<String> {
        self.state.lock().objects.keys().cloned().collect()
    }

    fn corrupt_byte(&self, key: &str, offset: usize) {
        let mut st = self.state.lock();
        let data = st.objects.get_mut(key).expect("stored remote object");
        data[offset] ^= 0x5A;
    }

    fn set_part_failures(&self, part_index: usize, count: usize) {
        self.state.lock().part_fail_budget.insert(part_index, count);
    }

    fn set_cancel_after_part(&self, part_index: usize, flag: Arc<AtomicBool>) {
        self.state.lock().cancel_after_part = Some((part_index, flag));
    }

    fn set_truncate_reads_by(&self, bytes: usize) {
        self.state.lock().truncate_reads_by = bytes;
    }

    fn set_reject_deletes(&self, reject: bool) {
        self.state.lock().reject_deletes = reject;
    }

    fn aborted_count(&self) -> usize {
        self.state.lock().aborted_keys.len()
    }

    fn peak_active_uploads(&self) -> usize {
        self.state.lock().peak_active_uploads
    }
}

struct SimulatedUpload {
    key: String,
    state: Arc<Mutex<SimulatedStoreState>>,
    buf: Vec<u8>,
    part_index: usize,
    closed: bool,
}

impl RemoteSpillUpload for SimulatedUpload {
    fn write_part(&mut self, bytes: Bytes) -> exn::Result<(), IoError> {
        let mut st = self.state.lock();
        if let Some(remaining) = st.part_fail_budget.get_mut(&self.part_index)
            && *remaining > 0
        {
            *remaining -= 1;
            exn::bail!(IoError::transport(format!(
                "injected transient part {} failure",
                self.part_index
            )));
        }
        self.buf.extend_from_slice(&bytes);
        let written_part = self.part_index;
        self.part_index += 1;
        if let Some((target_part, ref flag)) = st.cancel_after_part
            && written_part == target_part
        {
            flag.store(true, Ordering::Release);
        }
        Ok(())
    }

    fn complete(mut self: Box<Self>) -> exn::Result<(), IoError> {
        self.closed = true;
        let mut st = self.state.lock();
        st.active_uploads = st.active_uploads.saturating_sub(1);
        st.completed_uploads += 1;
        st.objects
            .insert(self.key.clone(), std::mem::take(&mut self.buf));
        Ok(())
    }

    fn abort(mut self: Box<Self>) {
        if !self.closed {
            self.closed = true;
            let mut st = self.state.lock();
            st.active_uploads = st.active_uploads.saturating_sub(1);
            st.aborted_keys.push(self.key.clone());
        }
    }
}

impl Drop for SimulatedUpload {
    fn drop(&mut self) {
        if !self.closed {
            self.closed = true;
            let mut st = self.state.lock();
            st.active_uploads = st.active_uploads.saturating_sub(1);
            st.aborted_keys.push(self.key.clone());
        }
    }
}

impl RemoteSpillBackend for SimulatedSpillBackend {
    fn start_upload(
        &self,
        key: &str,
        _part_bytes: usize,
    ) -> exn::Result<Box<dyn RemoteSpillUpload>, IoError> {
        let pause = self.pause_next_upload.lock().take();
        if let Some(gate) = pause {
            gate.wait();
            gate.wait();
        }
        let mut st = self.state.lock();
        st.active_uploads += 1;
        st.peak_active_uploads = st.peak_active_uploads.max(st.active_uploads);
        Ok(Box::new(SimulatedUpload {
            key: key.to_owned(),
            state: Arc::clone(&self.state),
            buf: Vec::new(),
            part_index: 0,
            closed: false,
        }))
    }

    fn read_range(&self, key: &str, offset: u64, len: usize) -> exn::Result<Bytes, IoError> {
        let st = self.state.lock();
        let Some(data) = st.objects.get(key) else {
            exn::bail!(IoError::table_not_found(format!(
                "Simulated remote object '{key}' not found"
            )));
        };
        let start = usize::try_from(offset).unwrap_or(data.len());
        let end = start.saturating_add(len).min(data.len());
        let mut slice = &data[start.min(data.len())..end];
        if st.truncate_reads_by > 0 && slice.len() > st.truncate_reads_by {
            slice = &slice[..slice.len() - st.truncate_reads_by];
        }
        Ok(Bytes::copy_from_slice(slice))
    }

    fn delete_object(&self, key: &str) -> exn::Result<(), IoError> {
        let mut st = self.state.lock();
        if st.reject_deletes {
            exn::bail!(IoError::transport(format!(
                "injected delete failure for '{key}'"
            )));
        }
        st.objects.remove(key);
        Ok(())
    }
}

struct FixedVolumeProbe {
    device_id: u64,
    available_bytes: u64,
    total_bytes: u64,
}

impl SpillVolumeProbe for FixedVolumeProbe {
    fn snapshot(&self, _path: &Path) -> exn::Result<Option<SpillVolumeSnapshot>, IoError> {
        Ok(Some(SpillVolumeSnapshot {
            device_id: self.device_id,
            available_bytes: self.available_bytes,
            total_bytes: self.total_bytes,
            available_inodes: Some(10_000),
            memory_backed: false,
            shares_root: false,
        }))
    }

    fn reflects_committed_writes(&self) -> bool {
        false
    }
}

fn make_test_batch(base: i64, rows: usize) -> RowVector {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let ids: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Int64(base + i as i64))
        .collect();
    let payloads: Vec<ScalarValue> = (0..rows)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "row_{:06}_payload_{:04}_{:x}",
                base + i as i64,
                i % 97,
                (base as u64).wrapping_mul(31).wrapping_add(i as u64)
            ))
        })
        .collect();
    RowVector::new_with_rows(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &payloads).unwrap(),
        ],
        rows,
    )
    .unwrap()
}

#[test]
fn diskless_roundtrip_batches_and_wire_chunks_with_no_local_writes() {
    let backend = SimulatedSpillBackend::new();
    let account = QuerySpillAccount::new("q-diskless", None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/scratch",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy {
            part_bytes: 32 * 1024,
            max_worker_uploads: 4,
            max_query_uploads: 2,
            max_workspace_bytes: 128 * 1024,
            max_part_retries: 2,
        },
        None,
    );
    let tiered = TieredSpillRuntime::new(None, Some(remote));

    let batches: Vec<RowVector> = (0..5).map(|i| make_test_batch(i * 1000, 512)).collect();
    let mut writer = tiered.create_spill_file("sort_run").unwrap();
    for batch in &batches {
        writer.write_batch(batch).unwrap();
    }
    let reader = writer.finish().unwrap();
    assert_eq!(reader.num_batches(), batches.len());
    for (idx, expected) in batches.iter().enumerate() {
        assert_eq!(reader.read_batch(idx).unwrap(), *expected);
    }
    assert!(tiered.bytes_spilled() > 0);
    assert!(account.remote_live_bytes() > 0);
    assert_eq!(account.local_live_bytes(), 0);
    assert!(!backend.object_keys().is_empty());

    // Also test coalesced opaque wire chunks on the same diskless runtime.
    let mut wire_writer = tiered.create_spill_file("exchange").unwrap();
    let payloads: Vec<Vec<u8>> = (0..6u8)
        .map(|i| vec![i.wrapping_mul(29); 6 * 1024])
        .collect();
    for p in &payloads {
        wire_writer.write_wire_chunk(p).unwrap();
    }
    let wire_reader = wire_writer.finish().unwrap();
    let spans = wire_reader.read_wire_chunks(&[0, 1, 2, 3, 4, 5]).unwrap();
    let mut recovered = Vec::new();
    for span in spans {
        for range in span.ranges {
            recovered.push(span.bytes[range].to_vec());
        }
    }
    assert_eq!(recovered, payloads);

    drop(reader);
    drop(wire_reader);
    assert!(backend.object_keys().is_empty());
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
    assert_eq!(tiered.live_bytes(), 0);
}

#[test]
fn overflow_mid_partition_seals_local_and_continues_remotely_without_row_loss() {
    let dir = TestDir::new("tiered_overflow");
    let local_root = dir.path().join("local_spill");
    // Cap local disk to 48 KiB so early batches land locally and remaining batches overflow.
    let probe = Arc::new(FixedVolumeProbe {
        device_id: 301,
        available_bytes: 48 * 1024,
        total_bytes: 1024 * 1024,
    });
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(Some(48 * 1024), 0),
        probe,
    ));
    let account = QuerySpillAccount::new("q-tiered-overflow", None);
    let local =
        DiskSpillRuntime::with_governor(&local_root, Arc::clone(&gov), Arc::clone(&account));
    let backend = SimulatedSpillBackend::new();
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/overflow",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy {
            part_bytes: 32 * 1024,
            ..SpillUploadPolicy::default()
        },
        None,
    );
    let tiered = TieredSpillRuntime::new(Some(local), Some(remote));

    let batches: Vec<RowVector> = (0..12).map(|i| make_test_batch(i * 500, 500)).collect();
    let mut writer = tiered.create_tiered_spill_file("partition_0").unwrap();
    for batch in &batches {
        writer.write_batch(batch).unwrap();
    }
    let reader = writer.finish_tiered().unwrap();
    assert!(
        reader.local_segment_count() >= 1,
        "early batches must stay in local segment"
    );
    assert!(
        reader.remote_segment_count() >= 1,
        "overflow batches must spill to remote segment"
    );
    assert_eq!(reader.num_batches(), batches.len());
    for (idx, expected) in batches.iter().enumerate() {
        let actual = reader.read_batch(idx).unwrap();
        assert_eq!(
            actual, *expected,
            "batch {idx} mismatch across tier boundary"
        );
    }
    assert!(account.local_live_bytes() > 0);
    assert!(account.remote_live_bytes() > 0);

    drop(reader);
    assert_eq!(account.local_live_bytes(), 0);
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
    assert_eq!(gov.device_snapshot(301).unwrap().committed_live_bytes, 0);
    assert!(backend.object_keys().is_empty());
}

#[test]
fn multipart_part_failure_retries_within_bound_and_aborts_on_exhaustion() {
    let backend = SimulatedSpillBackend::new();
    let account = QuerySpillAccount::new("q-part-retry", None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/parts",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy {
            part_bytes: 16 * 1024,
            max_worker_uploads: 4,
            max_query_uploads: 2,
            max_workspace_bytes: 256 * 1024,
            max_part_retries: 2,
        },
        None,
    );

    // 1. Fail part 1 twice (= max_part_retries): bounded retry succeeds!
    backend.set_part_failures(1, 2);
    let payload = vec![0x42u8; 40 * 1024]; // spans 3 parts (16 KiB + 16 KiB + 8 KiB)
    let mut w_ok = remote.create_object_spill_file("retry_ok").unwrap();
    w_ok.write_wire_chunk(&payload).unwrap();
    let r_ok = w_ok.finish_object().unwrap();
    assert_eq!(r_ok.read_wire_chunk(0).unwrap(), payload);
    assert_eq!(backend.aborted_count(), 0);
    drop(r_ok);

    // 2. Fail part 1 three times (> max_part_retries=2): must abort and publish no object!
    backend.set_part_failures(1, 3);
    let mut w_fail = remote.create_object_spill_file("retry_exhausted").unwrap();
    let err = w_fail
        .write_wire_chunk(&payload)
        .expect_err("permanent part failure must fail");
    assert_eq!(err.code, ErrorCode::Transport);
    let finish_err = w_fail
        .finish_object()
        .err()
        .expect("finish after failed upload must fail");
    assert_eq!(finish_err.code, ErrorCode::Transport);
    assert_eq!(backend.aborted_count(), 1);
    assert!(backend.object_keys().is_empty());
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
}

#[test]
fn cancel_before_complete_aborts_upload_and_publishes_no_readable_object() {
    let backend = SimulatedSpillBackend::new();
    let cancelled = Arc::new(AtomicBool::new(false));
    // Trigger cancellation right after the last part (part 1 of a 2-part upload) finishes,
    // immediately before `complete()`.
    backend.set_cancel_after_part(1, Arc::clone(&cancelled));

    let account = QuerySpillAccount::new("q-cancel-upload", None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/cancel",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy {
            part_bytes: 16 * 1024,
            max_worker_uploads: 4,
            max_query_uploads: 2,
            max_workspace_bytes: 256 * 1024,
            max_part_retries: 1,
        },
        Some(Arc::clone(&cancelled)),
    );

    let payload = vec![0x99u8; 24 * 1024]; // 2 parts: 16 KiB + 8 KiB
    let mut writer = remote.create_object_spill_file("cancel_me").unwrap();
    let err = writer
        .write_wire_chunk(&payload)
        .expect_err("cancellation before complete must abort upload");
    assert_eq!(err.code, ErrorCode::Cancelled);
    assert_eq!(backend.aborted_count(), 1);
    assert!(
        backend.object_keys().is_empty(),
        "cancelled upload must never publish a readable object"
    );
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
}

#[test]
fn remote_range_truncated_and_crc_mismatch_return_data_corruption() {
    let backend = SimulatedSpillBackend::new();
    let account = QuerySpillAccount::new("q-corrupt", None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/corrupt",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        account,
        SpillUploadPolicy::default(),
        None,
    );

    let batch = make_test_batch(0, 256);
    let mut w = remote.create_object_spill_file("check_integrity").unwrap();
    w.write_batch(&batch).unwrap();
    let reader = w.finish_object().unwrap();
    assert_eq!(reader.read_batch(0).unwrap(), batch);

    // 1. Truncated range response -> DataCorruption.
    backend.set_truncate_reads_by(7);
    let err = reader.read_batch(0).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    backend.set_truncate_reads_by(0);

    // 2. Corrupted byte in remote object -> CRC32 mismatch -> DataCorruption.
    let key = reader.segment_keys()[0].to_owned();
    backend.corrupt_byte(&key, 0);
    let err = reader.read_batch(0).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);
    assert!(err.message.contains("CRC32"));
}

#[test]
fn cleanup_temporarily_unavailable_defers_and_reconciles_on_recovery() {
    let backend = SimulatedSpillBackend::new();
    let account = QuerySpillAccount::new("q-cleanup", None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/cleanup",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy::default(),
        None,
    );

    let payload = vec![0x77u8; 20 * 1024];
    let mut w = remote.create_object_spill_file("deferred_del").unwrap();
    w.write_wire_chunk(&payload).unwrap();
    let reader = w.finish_object().unwrap();
    assert_eq!(backend.object_keys().len(), 1);
    assert_eq!(account.remote_live_bytes(), 20 * 1024);

    // Reject deletes when reader drops -> object stays pending cleanup.
    backend.set_reject_deletes(true);
    drop(reader);
    assert_eq!(backend.object_keys().len(), 1);
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.cleanup_pending_bytes(), 20 * 1024);
    assert_eq!(remote.upload_stats().pending_cleanup_objects, 1);

    // Reconcile while still failing retains pending cleanup.
    assert_eq!(remote.reconcile_cleanup(), 0);
    assert_eq!(account.cleanup_pending_bytes(), 20 * 1024);

    // Backend recovers -> reconcile_cleanup deletes object and zeros cleanup_pending_bytes.
    backend.set_reject_deletes(false);
    assert_eq!(remote.reconcile_cleanup(), 1);
    assert!(backend.object_keys().is_empty());
    assert_eq!(account.cleanup_pending_bytes(), 0);
    assert_eq!(remote.upload_stats().pending_cleanup_objects, 0);
}

#[test]
fn many_partition_budget_bounds_physical_uploaders_and_workspace_memory() {
    let backend = SimulatedSpillBackend::new();
    let account = QuerySpillAccount::new("q-many-partitions", None);
    let policy = SpillUploadPolicy {
        part_bytes: 16 * 1024,
        max_worker_uploads: 4,
        max_query_uploads: 2,
        max_workspace_bytes: 128 * 1024,
        max_part_retries: 1,
    };
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/many",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        policy,
        None,
    );

    // Hold 200 logical partition writers open concurrently!
    let mut writers = Vec::with_capacity(200);
    for p in 0..200usize {
        writers.push(remote.create_object_spill_file(&format!("p_{p}")).unwrap());
    }

    // Write across all 200 open writers from 8 concurrent threads.
    let writer_chunks: Vec<Vec<(usize, goose_io::test_utils::spill::ObjectSpillFileWriter)>> = {
        let mut buckets: Vec<Vec<_>> = (0..8).map(|_| Vec::new()).collect();
        for (idx, w) in writers.into_iter().enumerate() {
            buckets[idx % 8].push((idx, w));
        }
        buckets
    };

    let verified = Arc::new(AtomicUsize::new(0));
    let mut handles = Vec::new();
    for bucket in writer_chunks {
        let verified_ref = Arc::clone(&verified);
        handles.push(std::thread::spawn(move || {
            for (part_id, mut writer) in bucket {
                let mut expected = Vec::new();
                for seq in 0..3u8 {
                    let payload = vec![((part_id as u8).wrapping_mul(13)) ^ seq; 4 * 1024];
                    writer.write_wire_chunk(&payload).unwrap();
                    expected.push(payload);
                }
                let reader = writer.finish_object().unwrap();
                for (i, exp) in expected.iter().enumerate() {
                    assert_eq!(reader.read_wire_chunk(i).unwrap(), *exp);
                }
                drop(reader);
                verified_ref.fetch_add(1, Ordering::Relaxed);
            }
        }));
    }
    for h in handles {
        h.join().unwrap();
    }

    assert_eq!(verified.load(Ordering::Relaxed), 200);
    let stats = remote.upload_stats();
    assert!(
        stats.peak_active_uploads <= policy.max_query_uploads,
        "peak active query uploads {} exceeded bound {}",
        stats.peak_active_uploads,
        policy.max_query_uploads
    );
    assert!(
        backend.peak_active_uploads() <= policy.max_query_uploads,
        "backend peak concurrent uploads {} exceeded bound {}",
        backend.peak_active_uploads(),
        policy.max_query_uploads
    );
    // Peak workspace stays bounded independently of the 200 open logical partitions
    // (<= max_workspace_bytes + max_query_uploads * single direct upload chunk).
    let upper_bound = policy.max_workspace_bytes + policy.max_query_uploads * policy.part_bytes;
    assert!(
        stats.peak_workspace_bytes <= upper_bound,
        "peak workspace {} exceeded bound {}",
        stats.peak_workspace_bytes,
        upper_bound
    );
    assert_eq!(stats.current_workspace_bytes, 0);
    assert!(backend.object_keys().is_empty());
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.pending_bytes(), 0);
}

#[test]
fn opendal_file_uri_remote_and_tiered_spill_roundtrip() {
    let dir = TestDir::new("opendal_spill_fs");
    let remote_dir = dir.path().join("remote_store");
    std::fs::create_dir_all(&remote_dir).unwrap();
    let normalized = remote_dir.to_string_lossy().replace('\\', "/");
    let remote_uri = if normalized.starts_with('/') {
        format!("file://{normalized}")
    } else {
        format!("file:///{normalized}")
    };
    let account = QuerySpillAccount::new("q-opendal-fs", None);
    let runtime = ObjectStoreSpillRuntime::open(
        &remote_uri,
        StorageCredentials::default(),
        Arc::clone(&account),
    )
    .unwrap();

    let batch = make_test_batch(100, 1024);
    let mut writer = runtime.create_object_spill_file("fs_remote").unwrap();
    let written = writer.write_batch(&batch).unwrap();
    assert!(written > 0);
    let reader = writer.finish_object().unwrap();
    assert_eq!(reader.num_batches(), 1);
    assert_eq!(reader.read_batch(0).unwrap(), batch);
    assert_eq!(account.remote_live_bytes(), written);

    let key = reader.segment_keys()[0].to_owned();
    let backend =
        goose_io::OpenDalSpillBackend::open(&remote_uri, StorageCredentials::default()).unwrap();
    goose_io::run_io(async move {
        assert!(backend.delete_object(&key).is_err());
        drop(reader);
    });
    assert_eq!(account.cleanup_pending_bytes(), written);
    assert_eq!(runtime.upload_stats().pending_cleanup_objects, 1);
    assert_eq!(runtime.reconcile_cleanup(), 1);
    assert_eq!(account.remote_live_bytes(), 0);
    assert_eq!(account.cleanup_pending_bytes(), 0);
}

#[test]
fn host_retains_failed_io_thread_cleanup_after_runtime_drop() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _scope = host.enter();
    let io = goose_io::IoGlobalContext::of(&host);
    let backend = SimulatedSpillBackend::new();
    let account = io.spill_governor().open_query(None);
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/cleanup",
        backend.clone(),
        account.clone(),
        Default::default(),
        None,
    );
    let mut writer = remote.create_object_spill_file("cleanup").unwrap();
    writer.write_wire_chunk(&[1; 1024]).unwrap();
    let reader = writer.finish_object().unwrap();
    backend.set_reject_deletes(true);
    goose_io::run_io(async move { drop(reader) });
    assert_eq!(remote.upload_stats().pending_cleanup_objects, 1);
    assert_eq!(io.spill_governor().reconcile_cleanup(), 0);
    drop(remote);
    assert_eq!(account.cleanup_pending_bytes(), 1024);
    assert_eq!(backend.object_keys().len(), 1);
    backend.set_reject_deletes(false);
    io.spill_governor().drain_cleanup();
    assert!(backend.object_keys().is_empty());
    assert_eq!(account.total_accounted_bytes(), 0);
}

#[test]
fn query_cancellation_interrupts_both_upload_waits_before_the_holder_releases() {
    for max_query_uploads in [1, 2] {
        let cancel = Arc::new(AtomicBool::new(false));
        let governor = SpillGovernor::default().with_query_quota(8192);
        let budget = goose_vector::ScanByteBudget::tracked_with_cancellation_for_host(
            goose_ir::GlobalContext::current(),
            None,
            Some(cancel.clone()),
        );
        let account = {
            let _scope = budget.enter();
            governor.open_query(None)
        };
        assert_ne!(account.query_id(), "anonymous");
        assert_eq!(account.quota_bytes(), Some(8192));
        let backend = SimulatedSpillBackend::new();
        let gate = Arc::new(Barrier::new(2));
        *backend.pause_next_upload.lock() = Some(gate.clone());
        let remote = ObjectStoreSpillRuntime::with_backend(
            "s3://sim-bucket/slots",
            backend,
            account.clone(),
            SpillUploadPolicy {
                part_bytes: 4096,
                max_worker_uploads: 1,
                max_query_uploads,
                ..Default::default()
            },
            None,
        );
        std::thread::scope(|scope| {
            let write = || {
                let mut w = remote.create_object_spill_file("slots").unwrap();
                w.write_wire_chunk(&[1; 4096]).unwrap_err().code
            };
            let holder = scope.spawn(write);
            gate.wait();
            let waiter = scope.spawn(write);
            while remote.upload_stats().waiting_uploads == 0 {
                std::thread::yield_now();
            }
            cancel.store(true, Ordering::Release);
            let code = waiter.join().unwrap();
            gate.wait();
            assert_eq!(code, ErrorCode::Cancelled);
            assert_eq!(holder.join().unwrap(), ErrorCode::Cancelled);
        });
        assert_eq!(remote.upload_stats().active_uploads, 0);
        assert_eq!(account.total_accounted_bytes(), 0);
    }
}

#[test]
fn shared_provider_binds_quota_and_cancel_at_open() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _scope = host.enter();
    let governor = Arc::new(SpillGovernor::default().with_query_quota(32));
    host.set_extension(Arc::new(
        goose_io::IoGlobalContext::default().with_spill_governor(governor),
    ));
    let dir = TestDir::new("provider_spill");
    let provider = goose_lakehouse::IoStorageProvider::default()
        .with_remote_spill_uri(Some(format!("file://{}", dir.path().display())));
    let cancel = Arc::new(AtomicBool::new(false));
    let budget = goose_vector::ScanByteBudget::tracked_with_cancellation_for_host(
        goose_ir::GlobalContext::current(),
        None,
        Some(cancel.clone()),
    );
    budget.set_distributed_execution_id(42);
    let runtime = {
        let _scope = budget.enter();
        provider.open_spill_runtime().unwrap().unwrap()
    };
    let mut writer = runtime.create_spill_file("scoped").unwrap();
    let err = writer.write_wire_chunk(&[1; 33]).unwrap_err();
    assert_eq!(err.code, ErrorCode::QuotaExceeded);
    assert!(err.message.contains("default/42"));
    cancel.store(true, Ordering::Release);
    assert_eq!(
        runtime.create_spill_file("late").err().unwrap().code,
        ErrorCode::Cancelled
    );
    let next = provider.open_spill_runtime().unwrap().unwrap();
    next.create_spill_file("fresh")
        .unwrap()
        .write_wire_chunk(&[1; 32])
        .unwrap();
}

#[test]
fn tiered_streaming_subdivision_quota_exceeded_seals_local_and_overflows_tail_remotely() {
    let context = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(5 << 20))
        .build();
    let _guard = context.enter();
    let dir = TestDir::new("tiered_streaming_quota_failover");
    let local_root = dir.path().join("local");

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
    let batch = RowVector::new(Arc::clone(&schema), vec![col])
        .unwrap()
        .with_selection(selection);

    // Measure full subdivided local footprint, then set local cap to half so sub-batch 0
    // commits locally (`emitted_blocks > 0`) and a later sub-batch hits `QuotaExceeded`.
    let measure_rt = DiskSpillRuntime::new(dir.path().join("measure"));
    let mut measure_writer = measure_rt.create_disk_spill_file("measure").unwrap();
    let full_bytes = measure_writer.write_streaming_batch(&batch).unwrap();
    let measure_reader = measure_writer.finish_disk().unwrap();
    assert!(measure_reader.num_batches() >= 2);
    drop(measure_reader);
    drop(measure_rt);

    let local_cap = (full_bytes / 2).max(1);
    let probe = Arc::new(FixedVolumeProbe {
        device_id: 309,
        available_bytes: local_cap,
        total_bytes: 1024 * 1024,
    });
    let gov = Arc::new(SpillGovernor::with_probe(
        SpillCapacityPolicy::explicit(Some(local_cap), 0),
        probe,
    ));
    let account = QuerySpillAccount::new("q-tiered-subdivision-failover", None);
    let local =
        DiskSpillRuntime::with_governor(&local_root, Arc::clone(&gov), Arc::clone(&account));
    let backend = SimulatedSpillBackend::new();
    let remote = ObjectStoreSpillRuntime::with_backend(
        "s3://sim-bucket/subdivision-failover",
        Arc::clone(&backend) as Arc<dyn RemoteSpillBackend>,
        Arc::clone(&account),
        SpillUploadPolicy {
            part_bytes: 32 * 1024,
            max_worker_uploads: 4,
            max_query_uploads: 2,
            max_workspace_bytes: 256 * 1024,
            max_part_retries: 1,
        },
        None,
    );
    let tiered = TieredSpillRuntime::new(Some(local), Some(remote));

    let mut writer = tiered.create_tiered_spill_file("sort_run").unwrap();
    let written = writer
        .write_streaming_batch(&batch)
        .expect("mid-subdivision QuotaExceeded must seamlessly overflow to remote");
    assert!(written > 0);
    let reader = writer.finish_tiered().unwrap();
    assert_eq!(reader.local_segment_count(), 1);
    assert_eq!(reader.remote_segment_count(), 1);

    let parts: Vec<RowVector> = (0..reader.num_batches())
        .map(|i| reader.read_batch(i).unwrap())
        .collect();
    assert_eq!(RowVector::concat(schema, &parts).unwrap(), batch.compact());
    drop(reader);
    assert!(backend.object_keys().is_empty());
}
