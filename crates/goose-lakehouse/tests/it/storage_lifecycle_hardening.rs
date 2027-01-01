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

use std::fs;
use std::sync::Arc;

use goose_io::AvroTableSource;
use goose_io::DiskSpillRuntime;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::TextTableSource;
use goose_io::test_utils::prefetch::MorselPrefetchHub;
use goose_io::test_utils::prefetch::RgPrefetchPlan;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::VariantValue;
use goose_lakehouse::goose_db::GooseFile;
use goose_vector::ContainerMemory;
use goose_vector::RowVector;
use goose_vector::ScanByteBudget;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillWriterCharge;
use goose_vector::Vector;
use goose_vector::check_trace_quiescent;

fn assert_released(host: &GlobalContext) {
    let pool = ContainerMemory::current_for_host(host).unwrap();
    assert_eq!(pool.data_active(), 0, "data pool leaked bytes");
    let ws = pool.spill_workspace();
    assert_eq!(ws.writer_bytes(), 0, "spill writer buffer leaked bytes");
    assert_eq!(
        ws.active_scratch_bytes(),
        0,
        "spill scratch permit leaked bytes"
    );
    assert_eq!(ws.waiter_count(), 0, "spill workspace left queued waiters");
    // Verify the full data pool can be reserved cleanly.
    let data_limit = pool.data_limit();
    pool.try_reserve(data_limit, "check released data memory")
        .unwrap();
    pool.release(data_limit);
}

#[test]
fn spill_owners_release_buffers_and_file_charges() {
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(2 << 20))
        .build();
    let _scope = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let runtime = DiskSpillRuntime::new(dir.path());
    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Vector::new_constant(ScalarValue::Int64(42), 64)],
    )
    .unwrap();
    for truncate in [false, true] {
        let mut writer = runtime.create_disk_spill_file("rows").unwrap();
        writer.write_batch(&batch).unwrap();
        let reader = writer.finish_disk().unwrap();
        assert!(runtime.account().total_accounted_bytes() > 0);
        assert_eq!(reader.read_batch(0).unwrap(), batch);
        if truncate {
            fs::write(reader.file_path(), []).unwrap();
            assert!(reader.read_batch(0).is_err());
        } else {
            assert_eq!(reader.read_batch(0).unwrap(), batch);
        }
        drop(reader);
        assert_eq!(runtime.account().total_accounted_bytes(), 0);
        assert_released(&host);
    }
    let mut writer = runtime.create_disk_spill_file("abandoned").unwrap();
    writer.write_batch(&batch).unwrap();
    let pool = ContainerMemory::current_for_host(&host).unwrap();
    let ws = pool.spill_workspace();
    assert!(ws.writer_bytes() > 0);
    drop(writer);
    assert_eq!(runtime.account().total_accounted_bytes(), 0);
    assert_released(&host);
    // Fill the entire dedicated spill workspace with writer buffers; opening another writer fails.
    let mut pressure = SpillWriterCharge::new(Some(Arc::clone(&ws)));
    pressure.grow_to(ws.total_bytes(), "pressure").unwrap();
    let denied = runtime.create_disk_spill_file("denied");
    assert_eq!(denied.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
    drop(pressure);
    assert_released(&host);
}

#[test]
fn prefetch_releases_on_last_owner_and_failed_demand() {
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(2 << 20))
        .build();
    let _scope = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("column");
    fs::write(&path, [7; 64]).unwrap();
    let budget = ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), Some(256));
    let _scan = budget.enter();
    let store = Arc::new(SimulatedObjectStore::new(Default::default()));
    for size in [32, 64, 1 << 21, 65] {
        let plan = RgPrefetchPlan {
            file_key: path.to_string_lossy().into_owned(),
            file_len: size as u64,
            cols: vec![(0, 0, size)],
            morsel_count: 1,
            ..Default::default()
        };
        let hub = MorselPrefetchHub::start(store.clone(), Default::default(), vec![plan]);
        let ticket = hub.new_ticket(0);
        let result = ticket.get_chunks();
        if size == 32 {
            ticket.release();
        }
        drop(ticket);
        drop(hub);
        if size <= 64 {
            let chunks = result.unwrap();
            assert_eq!(budget.prefetch_resident_bytes(), size as u64);
            assert_eq!(chunks[&0].data().as_ref(), &[7; 64][..size]);
        } else if size > 1 << 20 {
            assert_eq!(result.err().unwrap().code, ErrorCode::MemoryLimitExceeded);
        } else {
            assert!(result.is_err());
        }
        assert_eq!(budget.prefetch_resident_bytes(), 0);
        assert_released(&host);
    }
}

#[test]
fn malformed_inputs_fail_without_retaining_memory() {
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(2 << 20))
        .build();
    let _scope = host.enter();
    let dir = tempfile::tempdir().unwrap();
    let file = |name: &str, bytes: &[u8]| {
        let path = dir.path().join(name);
        fs::write(&path, bytes).unwrap();
        path
    };
    let native = file("bad.goose", b"GOOSEDB1\0\0");
    assert!(GooseFile::open_location(native.to_str().unwrap(), Default::default()).is_err());
    assert_released(&host);
    for bytes in [
        b"PAR1".as_slice(),
        b"PAR1\xff\xff\xff\xffPAR1",
        b"PAR1\0\0\0\0FAIL",
    ] {
        assert!(ParquetTableSource::from_bytes("bad", bytes.into()).is_err());
        assert_released(&host);
    }
    let avro = file("bad.avro", b"Obj\x01\x02\x16avro.schema");
    assert!(
        AvroTableSource::open_locations(
            "bad",
            vec![avro.to_string_lossy().into_owned()],
            Default::default(),
            false
        )
        .is_err()
    );
    assert_released(&host);
    let csv = file("bad.csv", b"id,txt\n1,ok\n2,\"never closed\n3,x\n");
    assert!(TextTableSource::open_paths("bad", vec![csv]).is_err());
    assert_released(&host);
    for json in ["[1]", r#"{"id":1}"#] {
        let mut data = goose_ir::variant::parse_json(json)
            .unwrap()
            .as_bytes()
            .to_vec();
        let trailer = data.len() - 16;
        data[trailer..trailer + 4].fill(0xff);
        assert!(VariantValue::from_bytes(&data).is_err());
        assert_released(&host);
    }
}

#[test]
fn concurrent_metered_spill_encoders_survive_tight_container_workspace() {
    // 16 MiB cgroup -> 12.8 MiB ContainerMemory budget -> ~800 KiB spill_workspace reserve.
    // Fill the entire normal operator budget, open 16 writers (16 * 16 KiB = 256 KiB),
    // and have 4 threads concurrently encode wide-string streaming batches whose combined
    // worst-case encode bounds exceed the remaining ~544 KiB workspace.
    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(16 << 20))
        .build();
    let _scope = host.enter();
    let pool = ContainerMemory::current_for_host(&host).unwrap();
    let ws = pool.spill_workspace();
    ws.enable_trace();
    let operator_fill = pool.data_limit();
    pool.try_reserve(operator_fill, "saturated operator")
        .unwrap();
    assert_eq!(pool.data_active(), operator_fill);

    // Place spill files under CARGO_TARGET_TMPDIR when available so the test uses
    // disk-backed storage even in container environments where `/tmp` is tmpfs.
    let dir = match option_env!("CARGO_TARGET_TMPDIR") {
        Some(base) => {
            fs::create_dir_all(base).unwrap();
            tempfile::tempdir_in(base).unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    };
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let idle_writers: Vec<_> = (0..12)
        .map(|i| {
            runtime
                .create_disk_spill_file(&format!("idle_{i}"))
                .unwrap()
        })
        .collect();

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let rows = 512usize;
    let keys: Vec<ScalarValue> = (0..rows)
        .map(|i| ScalarValue::Utf8(format!("key_{i:06}_{}", "x".repeat(180))))
        .collect();
    let vals: Vec<ScalarValue> = (0..rows).map(|i| ScalarValue::Int64(i as i64)).collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Utf8, &keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();

    let active_writers: Vec<_> = (0..4)
        .map(|i| {
            runtime
                .create_disk_spill_file(&format!("active_{i}"))
                .unwrap()
        })
        .collect();
    let barrier = Arc::new(std::sync::Barrier::new(active_writers.len()));
    let readers: Vec<_> = std::thread::scope(|scope| {
        active_writers
            .into_iter()
            .map(|mut writer| {
                let host = Arc::clone(&host);
                let barrier = Arc::clone(&barrier);
                let batch = batch.clone();
                scope.spawn(move || {
                    let _guard = host.enter();
                    barrier.wait();
                    for _ in 0..3 {
                        writer.write_streaming_batch(&batch).unwrap();
                    }
                    writer.finish_disk().unwrap()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect()
    });

    for reader in &readers {
        let mut decoded_rows = 0usize;
        for idx in 0..reader.num_batches() {
            decoded_rows += reader.read_batch(idx).unwrap().num_rows;
        }
        assert_eq!(decoded_rows, rows * 3);
    }
    // Data pool must remain strictly untouched (0 delta) throughout concurrent spilling.
    assert_eq!(pool.data_active(), operator_fill);
    drop(readers);
    drop(idle_writers);
    assert_eq!(pool.data_active(), operator_fill);
    check_trace_quiescent(&ws.take_trace()).unwrap();
    pool.release(operator_fill);
    assert_eq!(runtime.account().total_accounted_bytes(), 0);
    assert_released(&host);
}

#[cfg(target_os = "linux")]
#[test]
fn large_non_cgroup_host_keeps_128kib_async_spill_and_steps_down_to_compact_workspace_when_saturated()
 {
    // 16 GiB non-cgroup host -> 12.8 GiB ContainerMemory (> 8 GiB threshold).
    let host = GlobalContext::isolated()
        .host_file("/proc/meminfo", b"MemTotal:        16777216 kB\n")
        .build();
    let _scope = host.enter();
    assert_eq!(host.cgroup_memory_limit_bytes(), None);

    let pool = ContainerMemory::current_for_host(&host).unwrap();
    assert!(pool.limit() > (8 << 30));
    let ws = pool.spill_workspace();
    ws.enable_trace();

    let dir = match option_env!("CARGO_TARGET_TMPDIR") {
        Some(base) => {
            fs::create_dir_all(base).unwrap();
            tempfile::tempdir_in(base).unwrap()
        }
        None => tempfile::tempdir().unwrap(),
    };
    let runtime = DiskSpillRuntime::new(dir.path());

    // 1. With available data-pool headroom, large non-cgroup hosts keep the 128 KiB async spill
    //    writer charged to the data pool rather than SpillWorkspace.
    let mut async_writer = runtime.create_disk_spill_file("large_async").unwrap();
    assert!(
        async_writer.retained_bytes() >= (128 << 10),
        "expected 128 KiB async writer buffer, got {}",
        async_writer.retained_bytes()
    );
    assert_eq!(pool.data_active(), 128 << 10);
    assert_eq!(ws.writer_bytes(), 0);

    let batch = RowVector::new(
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![Vector::new_constant(ScalarValue::Int64(7), 128)],
    )
    .unwrap();
    async_writer.write_streaming_batch(&batch).unwrap();
    let reader = async_writer.finish_disk().unwrap();
    assert_eq!(reader.read_batch(0).unwrap(), batch);
    drop(reader);
    assert_eq!(pool.data_active(), 0);

    // 2. When the data pool is 100% saturated, opening a spill writer gracefully steps down to the
    //    16 KiB synchronous compact writer charged to SpillWorkspace (0 data pool delta).
    let data_limit = pool.data_limit();
    pool.try_reserve(data_limit, "saturate data pool").unwrap();
    let mut compact_writer = runtime.create_disk_spill_file("fallback_compact").unwrap();
    assert_eq!(pool.data_active(), data_limit);
    assert_eq!(ws.writer_bytes(), 16 << 10);
    assert_eq!(compact_writer.retained_bytes(), 16 << 10);
    compact_writer.write_streaming_batch(&batch).unwrap();
    let reader = compact_writer.finish_disk().unwrap();
    assert_eq!(reader.read_batch(0).unwrap(), batch);
    drop(reader);
    assert_eq!(pool.data_active(), data_limit);
    check_trace_quiescent(&ws.take_trace()).unwrap();

    pool.release(data_limit);
    assert_eq!(runtime.account().total_accounted_bytes(), 0);
    assert_released(&host);
}

#[test]
fn build_http_client_falls_back_to_empty_trust_store_and_keeps_https_fail_closed() {
    use std::io::Read;
    use std::io::Write;
    use std::net::TcpListener;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    let http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let http_addr = http_listener.local_addr().unwrap();
    let http_server = std::thread::spawn(move || {
        let (mut stream, _) = http_listener.accept().unwrap();
        let mut req = [0u8; 512];
        let _ = stream.read(&mut req);
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    });

    // Force attempt 0 (`configure().build()`) to fail so `build_http_client` exercises its
    // `.tls_certs_only(empty)` fallback branch on attempt 1.
    let attempts = AtomicUsize::new(0);
    let client = goose_io::build_http_client(|| {
        let n = attempts.fetch_add(1, Ordering::Relaxed);
        let builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(5));
        if n == 0 {
            builder
                .tls_version_min(reqwest::tls::Version::TLS_1_3)
                .tls_version_max(reqwest::tls::Version::TLS_1_2)
        } else {
            builder
        }
    })
    .unwrap();
    assert_eq!(attempts.load(Ordering::Relaxed), 2);

    // 1. Plain http:// must succeed through the fallback client.
    let http_client = client.clone();
    let body = goose_io::run_io(async move {
        http_client
            .get(format!("http://{http_addr}/ping"))
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap()
    });
    assert_eq!(body, "ok");
    http_server.join().unwrap();

    // 2. https:// must remain strictly fail-closed (never accept unverified TLS).
    let tls_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let tls_server = std::thread::spawn(move || {
        let (mut stream, _) = tls_listener.accept().unwrap();
        let mut buf = [0u8; 512];
        let _ = stream.read(&mut buf);
        // Send an invalid/non-trusted reply and close; a fail-closed TLS client must reject it.
        let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    });
    let https_res =
        goose_io::run_io(
            async move { client.get(format!("https://{tls_addr}/ping")).send().await },
        );
    assert!(
        https_res.is_err(),
        "fallback HTTP client with empty trust store must reject https:// requests"
    );
    tls_server.join().unwrap();
}
