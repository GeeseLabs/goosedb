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

use goose_io::IoGlobalContext;
use goose_io::test_utils::local_io::*;
use goose_ir::ErrorCode;
use goose_ir::TenantTag;
use goose_vector::QueryDeadline;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;

#[test]
fn scheduled_file_creation_and_commit_wait_before_mutating_the_destination() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let scheduler = Arc::new(goose_vector::io_scheduler::HostIoScheduler::new(1, 1, 1));
    host.set_extension(scheduler);
    let _host = host.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let target = dir.join("current");
    let staged = dir.join("staged");
    std::fs::write(&target, b"previous").unwrap();
    std::fs::write(&staged, b"replacement").unwrap();
    let device = Device::for_parent(&target).unwrap();
    {
        let _slot = device.acquire(1).unwrap();
        let _deadline = QueryDeadline::after_ms(Some(50)).enter();
        let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
            "n",
            goose_ir::DataType::Int64,
            false,
        )]);
        let writer =
            goose_io::AdaptiveParquetWriter::new(&target, &schema, Default::default()).unwrap();
        assert_eq!(writer.finish().err().unwrap().code, ErrorCode::Cancelled);
        let err = AdmittedFile::write_file(&target, b"partial").unwrap_err();
        assert_eq!(
            goose_io::local_access_error(&target, err).code,
            ErrorCode::Cancelled
        );
        assert_eq!(
            goose_lakehouse::test_utils::iceberg::writer::move_file(&staged, &target)
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
        assert_eq!(std::fs::read(&target).unwrap(), b"previous");
        assert!(staged.exists());
    }
    goose_lakehouse::test_utils::iceberg::writer::move_file(&staged, &target).unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"replacement");
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn replace_file_is_durable_and_never_exposes_a_partial_file() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let target = dir.join("version-hint.text");
    AdmittedFile::replace_file(&target, b"1").unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"1");
    AdmittedFile::replace_file(&target, b"22").unwrap();
    assert_eq!(std::fs::read(&target).unwrap(), b"22");
    // A replacement that cannot start leaves no temporary file behind.
    assert!(AdmittedFile::replace_file(&dir.join("missing").join("file"), b"x").is_err());
    let names: Vec<_> = std::fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(names, [std::ffi::OsString::from("version-hint.text")]);
    AdmittedFile::write_file(&dir.join("manifest.avro"), b"avro").unwrap();
    sync_file(&dir.join("manifest.avro")).unwrap();
    sync_parent_dir(&dir.join("manifest.avro")).unwrap();
    assert!(sibling_temp_path(std::path::Path::new("/")).is_err());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cached_local_handles_charge_each_request_to_its_own_tenant() {
    use goose_io::ObjectStore;
    use goose_io::object_store::IoRequestContext;
    use goose_io::object_store::run_io_with_request;

    let host = goose_ir::GlobalContext::builder_from_host().build();
    host.set_extension(Arc::new(IoGlobalContext::default()));
    let _host = host.enter();
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"abc").unwrap();
    let device = Device::for_file(&file.as_file().metadata().unwrap());
    let store = Arc::new(goose_io::LocalFileStore::default());
    for id in ["one", "two", "one"] {
        let store = store.clone();
        let key = file.path().to_str().unwrap().to_owned();
        let request = IoRequestContext::capture().with_tenant(TenantTag::new(id, 50).unwrap());
        let bytes =
            run_io_with_request(request, async move { store.get_range(&key, 1, 1).await }).unwrap();
        assert_eq!(&bytes[..], b"b");
    }
    let rows = device.shared.snapshot();
    for (id, count) in [("one", 2), ("two", 1)] {
        let row = rows.iter().find(|row| row.tenant_id == id).unwrap();
        assert_eq!((row.completed_ops, row.active_refs), (count, 0));
    }
}

#[test]
fn independent_spill_and_pread_handles_compete_on_the_same_device() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(IoGlobalContext::default().with_local_io_concurrency(1));
    host.set_extension(io);
    let _host = host.enter();
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&path).unwrap();
    let source = path.join("input");
    std::fs::write(&source, b"input").unwrap();
    let device = Device::for_file(&std::fs::metadata(&source).unwrap());
    let tag = TenantTag::new("disk", 100).unwrap();
    let reader = goose_io::PreadFile::open(&source)
        .unwrap()
        .with_tenant(tag.clone());
    let account = IoGlobalContext::of(&host)
        .spill_governor()
        .open_query_for_tenant(&tag, None);
    assert!(account.query_id().starts_with("disk/"));
    let runtime = goose_io::DiskSpillRuntime::new_with_account(&path, account);
    let mut writer = runtime.create_disk_spill_file("quota").unwrap();
    let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]));
    let batch = goose_vector::RowVector::new(
        schema,
        vec![goose_vector::Vector::new_constant(
            goose_ir::ScalarValue::Int64(7),
            3,
        )],
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let run = writer.finish_disk().unwrap();
    let mut another = runtime.create_disk_spill_file("fails").unwrap();
    another.write_batch(&batch).unwrap();
    let failed_path = another.file_path().to_owned();
    assert!(
        device
            .shared
            .snapshot()
            .iter()
            .any(|s| s.tenant_id == tag.id() && s.completed_ops > 0)
    );
    let spill_device = Device::for_spill_file(&std::fs::metadata(&source).unwrap());
    let reserve = spill_device.spill.clone().unwrap();
    {
        let _occupied = device.acquire(1).unwrap();
        {
            let _deadline = QueryDeadline::after_ms(Some(25)).enter();
            assert_eq!(
                reader.read_exact_at(0, &mut [0; 1]).unwrap_err().code,
                ErrorCode::Cancelled
            );
        }
        // Spill I/O keeps going on the reserved spill slots while other traffic holds
        // every shared slot of the device.
        assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
        // With the reserve full too, spill I/O waits like any other.
        let _reserved: Vec<_> = std::iter::from_fn(|| reserve.try_acquire(&tag, 1)).collect();
        let _deadline = QueryDeadline::after_ms(Some(25)).enter();
        assert_eq!(run.read_batch(0).unwrap_err().code, ErrorCode::Cancelled);
        assert_eq!(
            another.finish_disk().err().unwrap().code,
            ErrorCode::Cancelled
        );
    }
    assert!(!failed_path.exists());
    assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
    let mut buf = [0; 5];
    reader.read_exact_at(0, &mut buf).unwrap();
    assert_eq!(&buf, b"input");
    assert!(device.shared.snapshot().iter().all(|s| s.active_refs == 0));
    assert!(reserve.snapshot().iter().all(|s| s.active_refs == 0));
    drop(run);
    drop(runtime);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn a_queued_spill_read_stops_when_its_scope_is_interrupted() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(IoGlobalContext::default().with_local_io_concurrency(1));
    host.set_extension(io);
    let _host = host.enter();
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&path).unwrap();
    let runtime = goose_io::DiskSpillRuntime::new(&path);
    let mut writer = runtime.create_disk_spill_file("interrupt").unwrap();
    let schema = Arc::new(goose_ir::Schema::new(vec![goose_ir::Field::new(
        "n",
        goose_ir::DataType::Int64,
        false,
    )]));
    let batch = goose_vector::RowVector::new(
        schema,
        vec![goose_vector::Vector::new_constant(
            goose_ir::ScalarValue::Int64(7),
            3,
        )],
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let run = writer.finish_disk().unwrap();
    let device = Device::for_spill_file(&std::fs::metadata(&path).unwrap());
    let reserve = device.spill.clone().unwrap();
    let tenant = TenantTag::default();
    // Every shared and reserved slot is held, and nothing bounds the wait but the scope.
    let shared: Vec<_> = std::iter::from_fn(|| device.shared.try_acquire(&tenant, 1)).collect();
    let reserved: Vec<_> = std::iter::from_fn(|| reserve.try_acquire(&tenant, 1)).collect();
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    /// Interrupts the reader and frees the slots when the test ends or fails, so the
    /// scope can always join the reader.
    struct Release<T>(Arc<std::sync::atomic::AtomicBool>, Option<T>);
    impl<T> Drop for Release<T> {
        fn drop(&mut self) {
            self.0.store(true, std::sync::atomic::Ordering::Release);
            self.1.take();
        }
    }
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::scope(|scope| {
        let release = Release(Arc::clone(&stop), Some((shared, reserved)));
        let host = host.clone();
        let (run, flag) = (&run, Arc::clone(&stop));
        scope.spawn(move || {
            let _host = host.enter();
            let _scope = goose_vector::io_scheduler::InterruptScope::enter(&[&flag]);
            let _ = tx.send(run.read_batch(0).map(|batch| batch.num_rows));
        });
        let until = fastant::Instant::now() + std::time::Duration::from_secs(30);
        while reserve.statistics().queued == 0 {
            assert!(fastant::Instant::now() < until, "the read never queued");
            std::thread::yield_now();
        }
        stop.store(true, std::sync::atomic::Ordering::Release);
        let read = rx.recv_timeout(std::time::Duration::from_secs(30));
        drop(release);
        let error = read
            .expect("an interrupted spill read must stop waiting")
            .expect_err("the read was interrupted");
        assert_eq!(error.code, ErrorCode::Cancelled);
    });
    assert_eq!(run.read_batch(0).unwrap().num_rows, 3);
    drop(run);
    drop(runtime);
    std::fs::remove_dir_all(path).unwrap();
}

#[test]
fn local_access_error_permission_denied_is_internal_with_local_path() {
    let path = std::path::Path::new("/var/lib/goose/secret-file.parquet");
    let err = goose_io::local_access_error(
        path,
        std::io::Error::new(std::io::ErrorKind::PermissionDenied, "permission denied"),
    );
    assert_eq!(err.code, ErrorCode::Internal);
    assert!(
        err.message.contains("secret-file.parquet"),
        "{}",
        err.message
    );
}
