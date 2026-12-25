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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_io::shuffle_store::*;
use goose_io::test_utils::global::IoGlobalContextTestExt;
use goose_io::test_utils::object_store::ObjectStoreMetricsTestExt;
use goose_io::test_utils::shuffle_store::*;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use goose_vector::QueryDeadline;
use goose_vector::ShuffleSegmentId;
use goose_vector::ShuffleStore;
use goose_vector::SinkRuntime;

#[test]
fn ineligible_read_does_not_hold_the_host_hedge_permit() {
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let store = OpenDalShuffleStore::open("/tmp/shuffle", Default::default()).unwrap();
    let under_quota = store.hedge_permit(19);
    assert!(under_quota.is_none());
    io.shuffle_metrics
        .hedge_cooldown_until_ms_ref()
        .store(u64::MAX, Ordering::Relaxed);
    let cooling = store.hedge_permit(20);
    assert!(cooling.is_none());
    io.shuffle_metrics
        .hedge_cooldown_until_ms_ref()
        .store(0, Ordering::Relaxed);
    let occupied = io.io_semaphore_ref().try_acquire(1).unwrap();
    assert!(store.hedge_permit(20).is_none());
    drop(occupied);
    let hedge = store.hedge_permit(20).unwrap();
    assert!(store.hedge_permit(40).is_none());
    drop(hedge);
    assert!(store.hedge_permit(20).is_none());
    assert!(store.hedge_permit(40).is_some());
}

#[test]
fn query_shuffle_shares_host_slots_and_settles_reads_without_a_stat() {
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let tag = TenantTag::new("shuffle", 100).unwrap();
    let _tenant = tag.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let flag = Arc::new(AtomicBool::new(false));
    let store = goose_io::IoStorageProvider::default()
        .open_shuffle_store(dir.to_str().unwrap(), vec![], Some(flag.clone()))
        .unwrap()
        .unwrap();
    let payload = vec![21; 12288];
    let id = ShuffleSegmentId {
        job: 1,
        attempt: 2,
        fragment: 4,
    };
    let mut writer = store.segment_writer(id).unwrap();
    {
        let slots = goose_io::prefetch::global_io_semaphore();
        let _slot = slots.try_acquire(1).unwrap();
        let _deadline = QueryDeadline::after_ms(Some(25)).enter();
        assert_eq!(
            writer.append(payload.clone()).unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert!(
            io.weighted_io
                .snapshot()
                .iter()
                .all(|s| s.active_refs == 0 && s.completed_ops == 0)
        );
    }
    writer.append(payload.clone()).unwrap();
    writer.finish().unwrap();
    flag.store(true, Ordering::Release);
    assert_eq!(
        store.publish(id, vec![19; 24], vec![42]).unwrap_err().code,
        ErrorCode::Cancelled
    );
    flag.store(false, Ordering::Release);
    assert_eq!(
        store.completion(id, 128).unwrap_err().code,
        ErrorCode::TableNotFound
    );
    store.publish(id, vec![19; 24], vec![42]).unwrap();
    assert_eq!(store.completion(id, 128).unwrap(), [42]);
    assert_eq!(
        store.completion(id, 0).unwrap_err().code,
        ErrorCode::DataCorruption
    );
    assert_eq!(store.segment_index_len(id).unwrap(), 24);
    assert_eq!(
        store.segment_range(id, false, 0, payload.len()).unwrap(),
        payload
    );
    let snapshot = io.weighted_io.snapshot();
    let row = snapshot.iter().find(|s| s.tenant_id == "shuffle").unwrap();
    assert_eq!(row.active_refs, 0);
    assert!(row.total_cost >= 2 * 12288);
    assert_eq!(io.io_semaphore_ref().available_permits(), 1);
    flag.store(true, Ordering::Release);
    assert_eq!(
        store.segment_range(id, false, 0, 1).unwrap_err().code,
        ErrorCode::Cancelled
    );
    {
        let _expired = QueryDeadline::after_ms(Some(0)).enter();
        store.cleanup_job(1).unwrap();
    }
    assert!(!dir.join("job_1").exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cancel_job_interrupts_an_inflight_object_read_and_releases_its_permit() {
    use std::io::BufRead;
    use std::net::TcpListener;
    let host = GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("http://{}/shuffle", listener.local_addr().unwrap());
    let cancelled = Arc::new(AtomicBool::new(false));
    let store = goose_io::IoStorageProvider::default()
        .open_shuffle_store(&uri, vec![], Some(cancelled.clone()))
        .unwrap()
        .unwrap();
    let reader = std::thread::spawn(move || {
        let _host = host.enter();
        let _deadline = QueryDeadline::after_ms(Some(3000)).enter();
        store
            .segment_range(
                ShuffleSegmentId {
                    job: 1,
                    attempt: 2,
                    fragment: 0,
                },
                false,
                0,
                1,
            )
            .unwrap_err()
            .to_string()
    });
    listener.set_nonblocking(true).unwrap();
    let start = fastant::Instant::now();
    let connection = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e)
                if e.kind() == std::io::ErrorKind::WouldBlock
                    && start.elapsed() < Duration::from_secs(3) =>
            {
                std::thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("shuffle request did not reach backend: {e}"),
        }
    };
    // Accepted sockets can inherit the listener's nonblocking mode on macOS.
    connection.set_nonblocking(false).unwrap();
    connection
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut line = String::new();
    std::io::BufReader::new(&connection)
        .read_line(&mut line)
        .unwrap();
    assert!(line.starts_with("GET "));
    assert_eq!(io.io_semaphore_ref().available_permits(), 0);
    cancelled.store(true, Ordering::Release);
    // Keep the peer socket open; cancellation must wake a stalled backend call.
    assert!(
        reader
            .join()
            .unwrap()
            .contains("Object shuffle job cancelled")
    );
    assert_eq!(io.io_semaphore_ref().available_permits(), 1);
    assert!(io.weighted_io.snapshot().iter().all(|s| s.active_refs == 0));
}

#[test]
fn s3_express_uri_omits_hash_entropy_prefix_and_prefix_read_handles_small_and_large() {
    assert!(is_s3_express_uri(
        "s3://my-bucket--use1-az4--x-s3/shuffle/root"
    ));
    assert!(is_s3_express_uri("s3a://bucket--apne1-az1--x-s3"));
    assert!(!is_s3_express_uri("s3://standard-bucket/shuffle"));
    assert!(!is_s3_express_uri("oss://oss-bucket/shuffle"));

    let dir = std::env::temp_dir().join(format!(
        "goose-shuffle-prefix-test-{}",
        goose_io::new_run_id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let store = OpenDalShuffleStore::open(dir.to_str().unwrap(), Default::default()).unwrap();
    let id_small = ShuffleSegmentId {
        job: 7,
        attempt: 1,
        fragment: 0,
    };
    let small_index = vec![0x42u8; 512];
    store
        .publish(id_small, small_index.clone(), vec![1, 2, 3])
        .unwrap();
    let (len, prefix) = store.segment_index_prefix(id_small, 64 << 10).unwrap();
    assert_eq!(len, 512);
    assert_eq!(prefix, small_index);

    let id_large = ShuffleSegmentId {
        job: 7,
        attempt: 2,
        fragment: 0,
    };
    let large_index: Vec<u8> = (0..(80 << 10)).map(|i| (i % 251) as u8).collect();
    store
        .publish(id_large, large_index.clone(), vec![9, 8, 7])
        .unwrap();
    let (len, prefix) = store.segment_index_prefix(id_large, 64 << 10).unwrap();
    assert_eq!(len as usize, large_index.len());
    assert_eq!(prefix.len(), 64 << 10);
    assert_eq!(prefix, large_index[..64 << 10]);
    let tail = store
        .segment_range(
            id_large,
            true,
            prefix.len() as u64,
            large_index.len() - prefix.len(),
        )
        .unwrap();
    assert_eq!(tail, large_index[64 << 10..]);

    store.cleanup_job(7).unwrap();
    let _ = std::fs::remove_dir_all(dir);
}
