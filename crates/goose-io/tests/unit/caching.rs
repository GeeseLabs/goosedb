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
use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use bytes::Bytes;
use cache2::ErrorKind as CacheErrorKind;
use cache2::FillControlOptions;
use cache2::ReadAdmission;
use fastant::Instant;
use goose_io::BoxFuture;
use goose_io::ByteRange;
use goose_io::CoalesceOptions;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::object_store::LocalFileStore;
use goose_io::object_store::ObjectReadMetadata;
use goose_io::object_store::file_version;
use goose_io::test_utils::global::IoGlobalContextTestExt;
use goose_io::test_utils::object_store::JoinAllResults;
use goose_io::test_utils::pread::PreadFileTestExt;
use goose_ir::ErrorCode;

use crate::replace_with_matching_times;
#[tokio::test]
async fn followers_observe_the_typed_error_from_their_cache_fill() {
    struct DeniedStore {
        started: ManualResetEvent,
        proceed: ManualResetEvent,
        requests: AtomicU64,
    }
    impl ObjectStore for DeniedStore {
        fn version<'a>(
            &'a self,
            _: &'a str,
        ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
            Box::pin(async { Ok(Some((2, 1))) })
        }
        fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            Box::pin(async { Ok(2) })
        }
        fn get_range<'a>(
            &'a self,
            _: &'a str,
            _: u64,
            _: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            Box::pin(async {
                self.requests.fetch_add(1, Ordering::Relaxed);
                self.started.set();
                self.proceed.wait().await;
                Err(IoError::access_denied("fixture denied the read").into())
            })
        }
    }

    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let settings = CacheSettings {
        cache_disk_bytes: 64 << 20,
        cache_memory_bytes: 128 << 20,
        cache_l1_bytes: 2 << 20,
        ..Default::default()
    };
    let inner = Arc::new(DeniedStore {
        started: Default::default(),
        proceed: Default::default(),
        requests: 0.into(),
    });
    let cache = Arc::new(
        CachingObjectStore::open(&dir, &settings, inner.clone())
            .await
            .unwrap(),
    );
    let read = |cache: Arc<CachingObjectStore>| async move {
        cache.get_range("fixture", 0, 2).await.unwrap_err()
    };
    let leader = tokio::spawn(read(cache.clone()));
    inner.started.wait().await;
    let follower = tokio::spawn(read(cache.clone()));
    let enrolled = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        loop {
            if cache
                .flights_ref()
                .lock()
                .values()
                .any(|flight| Arc::strong_count(flight) > 3)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    inner.proceed.set();
    enrolled.unwrap();
    for request in [leader, follower] {
        let error = request.await.unwrap();
        assert_eq!(error.code, ErrorCode::AccessDenied);
        assert_eq!(error.message, "fixture denied the read");
    }
    assert_eq!(inner.requests.load(Ordering::Relaxed), 1);
    cache.close_warm().await.unwrap();
    drop(cache);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn cache_defaults_fit_small_container_budgets() {
    for mib in [8, 32, 64, 96, 128, 256, 512] {
        let limit = mib << 20;
        let settings = CacheSettings::for_container(Some(limit));
        settings.validate().unwrap();
        assert!(settings.cache_memory_bytes <= limit / 4);
        if mib >= 96 {
            assert!(settings.cache_memory_bytes > 0);
        }
    }
    let host_16g = CacheSettings::for_container(Some(16 << 30));
    assert_eq!(host_16g.cache_memory_bytes, 2 << 30);
    assert_eq!(host_16g.cache_l1_bytes, 768 << 20);
    assert_eq!(host_16g.cache_disk_bytes, CacheSettings::AUTO_DISK_BYTES);

    let host_64g = CacheSettings::for_container(Some(64 << 30));
    assert_eq!(host_64g.cache_memory_bytes, 8 << 30);
    assert_eq!(host_64g.cache_l1_bytes, 3 << 30);
    let nvme_300g = goose_io::SpillVolumeSnapshot {
        device_id: 1,
        total_bytes: 300 << 30,
        available_bytes: 280 << 30,
        available_inodes: None,
        memory_backed: false,
        shares_root: false,
    };
    let (hot_64g, scan_64g) = configs_for_volume(&host_64g, nvme_300g, 16).unwrap();
    assert_eq!(hot_64g.runtime().l1_capacity_bytes, 3 << 30);
    assert!(
        scan_64g.runtime().l1_capacity_bytes >= 2 << 30,
        "64 GiB worker scan L1 should receive multi-GiB hot-block budget, got {}",
        scan_64g.runtime().l1_capacity_bytes
    );
    assert!(
        hot_64g.runtime().l1_capacity_bytes + scan_64g.runtime().l1_capacity_bytes >= 5 << 30,
        "combined L1 should occupy the majority of the 8 GiB cache memory budget"
    );
    assert!(
        hot_64g.runtime().managed_memory_limit_bytes
            + scan_64g.runtime().managed_memory_limit_bytes
            <= host_64g.cache_memory_bytes
    );
    assert!(
        hot_64g.minimum_memory_bytes() + scan_64g.minimum_memory_bytes()
            <= host_64g.cache_memory_bytes
    );

    let host_128g = CacheSettings::for_container(Some(128 << 30));
    assert_eq!(host_128g.cache_memory_bytes, 16 << 30);
    assert_eq!(host_128g.cache_l1_bytes, 6 << 30);

    // Unknown-host (`None`) default keeps L1 conservative so struct-update overrides lowering
    // only `cache_memory_bytes` (e.g. `96 MiB`) still leave room for both tiers' L2 overhead.
    let unknown_host = CacheSettings::for_container(None);
    assert_eq!(unknown_host.cache_memory_bytes, 256 << 20);
    assert_eq!(unknown_host.cache_l1_bytes, 32 << 20);
    let compact_override = CacheSettings {
        cache_disk_bytes: 128 << 20,
        cache_memory_bytes: 96 << 20,
        ..unknown_host
    };
    let (hot_compact, scan_compact) = compact_override.configs_for(16).unwrap();
    assert!(
        hot_compact.minimum_memory_bytes() + scan_compact.minimum_memory_bytes()
            <= compact_override.cache_memory_bytes
    );
}

#[test]
fn automatic_cache_reserves_spill_space_and_fits_the_volume() {
    let settings = CacheSettings::for_container(Some(128 << 30));
    let volume = goose_io::SpillVolumeSnapshot {
        device_id: 1,
        total_bytes: 8 << 40,
        available_bytes: 6 << 40,
        available_inodes: None,
        memory_backed: false,
        shares_root: false,
    };
    let (hot, scan) = configs_for_volume(&settings, volume, 64).unwrap();
    let reserve = goose_io::SpillCapacityPolicy::default().reserve_headroom(&volume);
    let disk = hot.storage().peak_disk_bytes() + scan.storage().peak_disk_bytes();
    assert!(disk > 2 << 40 && disk <= (volume.available_bytes - reserve) / 2);

    let small = goose_io::SpillVolumeSnapshot {
        total_bytes: 4 << 30,
        available_bytes: 512 << 20,
        shares_root: true,
        ..volume
    };
    let (hot, scan) = configs_for_volume(&settings, small, 1).unwrap();
    let reserve = goose_io::SpillCapacityPolicy::default().reserve_headroom(&small);
    assert!(
        hot.storage().peak_disk_bytes() + scan.storage().peak_disk_bytes()
            <= (small.available_bytes - reserve) / 2
    );
    let tiny = CacheSettings::for_container(Some(128 << 20));
    let (hot, scan) = configs_for_volume(&tiny, volume, 64).unwrap();
    assert!(hot.minimum_memory_bytes() + scan.minimum_memory_bytes() <= tiny.cache_memory_bytes);
}

#[test]
fn cache_worker_counts_follow_core_and_memory_limits() {
    for (cores, expected) in [(1, 1), (256, 64)] {
        let (hot, scan) = sized_settings(32 << 30, 8 << 30)
            .configs_for(cores)
            .unwrap();
        for tier in [hot, scan] {
            let cache2::IoEngineOptions::Posix(io) = tier.runtime().io_engine else {
                panic!("expected POSIX I/O workers");
            };
            assert_eq!(io.read_workers, expected);
            assert!(io.write_workers <= cores);
        }
    }
}

#[test]
fn disk_read_wait_is_selected_by_tier_even_without_an_l1() {
    for l1 in [0, 2 << 20] {
        let settings = CacheSettings {
            cache_l1_bytes: l1,
            ..test_cache_settings()
        };
        let (hot, scan) = settings.configs().unwrap();
        for (tier, timeout) in [
            (hot, Duration::from_millis(200)),
            (scan, Duration::from_secs(1)),
        ] {
            assert_eq!(
                tier.runtime().read_admission,
                ReadAdmission::Wait {
                    timeout,
                    max_waiters: Some(1024),
                }
            );
        }
    }
}

#[tokio::test]
async fn overloaded_metadata_blocks_count_one_origin_batch() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let page = 128 << 10;
    let settings = CacheSettings {
        cache_memory_bytes: 32 << 20,
        cache_l1_bytes: 0,
        ..test_cache_settings()
    };
    inner.length.store(2 * page as u64, Ordering::Relaxed);
    let store = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    let object = "s3://fixture/metadata";
    let hint = CacheHint::HotMetadata;
    let ranges = [ByteRange::new(0, 1), ByteRange::new(page as u64, 1)];
    let expected = vec![Bytes::from_static(&[1]), Bytes::from_static(&[1])];
    assert_eq!(
        store
            .read(object, &ranges, Default::default(), hint, None)
            .await
            .unwrap(),
        expected
    );
    let cache = store.hot_ref().open().await.unwrap();
    cache.drain().await.unwrap();
    assert_eq!(store.stats().unwrap().metadata_read_admission_fallbacks, 0);

    // With no L1, each live value holds a separate cache2 disk-read buffer.
    let key = store.block_keys(object, Some("fixture-grant"), 1, hint)(0);
    let mut held = Vec::new();
    loop {
        match cache.get(&key).await {
            Ok(Some(value)) => {
                held.push(value);
                assert!(held.len() <= settings.cache_memory_bytes / page);
            }
            Err(error) if error.kind() == CacheErrorKind::Overloaded => break,
            result => panic!("expected a resident metadata block, got {result:?}"),
        }
    }
    let before = store.stats().unwrap();
    assert_eq!(
        store
            .read(object, &ranges, Default::default(), hint, None)
            .await
            .unwrap(),
        expected
    );
    let after = store.stats().unwrap();
    assert_eq!(after.l2_read_overloads - before.l2_read_overloads, 2);
    assert_eq!(after.metadata_read_admission_fallbacks, 1);
    assert_eq!(after.scan_read_admission_fallbacks, 0);
    drop(held);
    store.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cancelled_first_waiter_still_publishes_the_cold_tier() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let (config, _) = test_cache_settings().configs().unwrap();
    let tier = Arc::new(LazyTier::new(
        goose_io::IoGlobalContext::of(&goose_ir::GlobalContext::current()),
        dir.join("cold.cache"),
        config,
    ));
    // Poll through spawning the open, then drop the only waiter. Publication
    // must finish even if every caller goes away before the first disk read.
    {
        let mut first = std::pin::pin!(tier.open());
        let waker = std::task::Waker::noop();
        let _ = first
            .as_mut()
            .poll(&mut std::task::Context::from_waker(waker));
    }
    {
        let _guard = tier.opening.lock().await;
        assert!(tier.opened.get().is_some());
    }
    let (a, b) = tokio::join!(tier.open(), tier.open());
    assert!(std::ptr::eq(a.unwrap(), b.unwrap()));
    tier.close_warm().await.unwrap();
    drop(tier);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cache_refills_a_block_whose_length_does_not_match_its_version() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let settings = CacheSettings {
        cache_disk_bytes: 64 << 20,
        cache_memory_bytes: 128 << 20,
        cache_l1_bytes: 2 << 20,
        ..Default::default()
    };
    let inner = Arc::new(LocalFileStore::default());
    let cache = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("values");
    std::fs::write(&path, b"abcdef").unwrap();
    let key = path.to_str().unwrap();
    let (_, version) = file_version(&path).unwrap();
    let cache_key = cache.block_keys(key, None, version, CacheHint::HotMetadata)(0);
    let hot = cache.hot_ref().open().await.unwrap();
    hot.put(&cache_key, b"x").unwrap();
    assert_eq!(hot.get(&cache_key).await.unwrap().unwrap().as_ref(), b"x");
    let data = cache
        .get_with_hint(key, 2, 2, CacheHint::HotMetadata)
        .await
        .unwrap();
    assert_eq!(data.as_ref(), b"cd");
    // The bad entry must force a full-block refetch. A busy cache can
    // independently bypass the best-effort write of that fresh block.
    let origin = inner.metrics_ref().snapshot();
    assert_eq!(origin.get_requests, 1);
    assert_eq!(origin.bytes_transferred, 6);
    assert!(cache.bypasses_ref().load(Ordering::Relaxed) >= 1);
    cache.close_warm().await.unwrap();
    drop(cache);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_store_checks_credential_policy_before_metadata_access() {
    let credentials = goose_io::credentials::StorageCredentials::default()
        .with_location_policy(goose_io::LocationPolicy::confined(Vec::new()));
    let store = goose_io::open_store_for_location("values", credentials).unwrap();
    let error = goose_io::run_io(async move { store.file_len("values").await }).unwrap_err();
    assert_eq!(error.code, ErrorCode::AccessDenied);
}

use goose_io::caching::*;
use goose_io::test_utils::caching::MAX_REFILL_BATCHES;
use goose_io::test_utils::caching::*;

#[cfg(any(unix, windows))]
#[test]
fn path_and_handle_versions_agree_across_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("original");
    let replacement = dir.path().join("replacement");
    std::fs::write(&path, b"abc").unwrap();
    std::fs::write(&replacement, b"def").unwrap();
    let check = || {
        let version = file_version(&path).unwrap();
        let handle = File::open(&path).unwrap();
        assert_eq!(file_handle_version(&handle).unwrap(), version);
        assert_eq!(regular_file_version(&path), Some(version));
        assert_eq!(regular_file_handle_version(&handle), Some(version));
        assert_eq!(
            goose_io::PreadFile::open(&path).unwrap().version().unwrap(),
            version
        );
        version
    };
    let original = check();
    replace_with_matching_times(&path, &replacement);
    assert_ne!(original, check());
}
#[tokio::test]
async fn oversized_local_prefetch_uses_fresh_authorized_ranges() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let source = dir.join("data");
    std::fs::write(&source, b"abcdefgh").unwrap();
    let store = LocalFileStore::with_policy(goose_io::LocalPathPolicy::Confined {
        roots: vec![dir.canonicalize().unwrap()],
    });
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), Arc::new(store))
        .await
        .unwrap();
    let capacity = cache.scan_ref().config.storage().capacity_bytes();
    let key = source.to_str().unwrap();
    let ranges = [ByteRange::new(4, 2), ByteRange::new(1, 3)];
    let read = |key, bytes| cache.get_prefetch_ranges(key, &ranges, Default::default(), bytes);
    let first = read(key, capacity + 1).await.unwrap();
    assert_eq!((&first[0][..], &first[1][..]), (&b"ef"[..], &b"bcd"[..]));
    std::fs::write(&source, b"ABCDEFGH").unwrap();
    assert_eq!(&read(key, capacity + 1).await.unwrap()[1][..], b"BCD");
    assert!(read("/", capacity + 1).await.is_err());
    assert!(cache.scan_ref().opened.get().is_none());
    assert_eq!(&read(key, capacity).await.unwrap()[0][..], b"EF");
    assert!(cache.scan_ref().opened.get().is_some());
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn oversized_remote_prefetch_reuses_hits_and_leaves_misses_unadmitted() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let settings = test_cache_settings();
    let cache = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/scan";
    let block = settings.cache_block_bytes;
    inner.length.store(2 * block as u64, Ordering::Relaxed);
    cache.get_range(key, 0, 1).await.unwrap();
    let ranges = [ByteRange::new(0, 1), ByteRange::new(block as u64, 1)];
    for _ in 0..2 {
        let bytes = cache
            .get_prefetch_ranges(
                key,
                &ranges,
                Default::default(),
                cache.scan_ref().config.storage().capacity_bytes() + 1,
            )
            .await
            .unwrap();
        assert_eq!(
            bytes,
            vec![Bytes::from_static(&[1]), Bytes::from_static(&[1])]
        );
    }
    cache.get_range(key, 0, 1).await.unwrap();
    assert_eq!(inner.gets.load(Ordering::Relaxed), 3);
    assert_eq!(inner.read_bytes.load(Ordering::Relaxed), block as u64 + 2);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn off_owner_scan_reads_owner_hits_without_filling_cold_blocks() {
    let context = goose_ir::GlobalContext::isolated().build();
    let _global = context.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes as u64;
    inner.length.store(2 * block, Ordering::Relaxed);
    let owner = Arc::new(
        CachingObjectStore::open(&dir, &settings, inner.clone())
            .await
            .unwrap(),
    );
    install_process_cache(owner.clone()).unwrap();
    let replay = wrap_stage_cache(inner.clone(), true);
    let key = "s3://fixture/data";
    owner.get_range(key, 0, 1).await.unwrap();
    let both = [ByteRange::new(0, 1), ByteRange::new(block, 1)];
    for expected in 2..=3 {
        assert_eq!(
            replay
                .get_prefetch_ranges(key, &both, Default::default(), 2 * block)
                .await
                .unwrap(),
            vec![Bytes::from_static(&[1]), Bytes::from_static(&[1])]
        );
        assert_eq!(inner.gets.load(Ordering::Relaxed), expected);
    }
    replay.get_range(key, block, 1).await.unwrap();
    owner.get_range(key, block, 1).await.unwrap();
    assert_eq!(inner.gets.load(Ordering::Relaxed), 5);
    replay.get_range(key, block, 1).await.unwrap();
    assert_eq!(inner.gets.load(Ordering::Relaxed), 5);
    assert_eq!(inner.read_bytes.load(Ordering::Relaxed), 2 * block + 3);
    close_process_cache().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn stalled_scan_publication_releases_readers_and_warm_close_waits_for_it() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let settings = test_cache_settings();
    let cache = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    cache.scan_ref().open().await.unwrap();
    let publish = cache.refill_ref().publish.lock().await;
    for _ in 0..2 {
        let bytes = tokio::time::timeout(Duration::from_secs(1), cache.get_range("scan", 0, 1))
            .await
            .expect("read waited for disk publication")
            .unwrap();
        assert_eq!(bytes.as_ref(), &[1]);
    }
    assert_eq!(inner.gets.load(Ordering::Relaxed), 1);
    {
        let mut close = std::pin::pin!(cache.close_warm());
        assert!(
            std::future::poll_fn(|cx| std::task::Poll::Ready(close.as_mut().poll(cx).is_pending()))
                .await
        );
        drop(publish);
        close.await.unwrap();
    }
    drop(cache);
    let warm = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    assert_eq!(warm.get_range("scan", 0, 1).await.unwrap().as_ref(), &[1]);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 1);
    warm.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn remote_working_set_prefetch_survives_rotation_and_honors_scan_deadline() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes;
    let length = (48 * block) as u64;
    let inner = Arc::new(ProbeStore::new(true));
    inner.length.store(length, Ordering::Relaxed);
    let cache = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    let ranges = [ByteRange::new(0, length as usize)];
    let read = || cache.get_prefetch_ranges("scan", &ranges, Default::default(), length);
    cache.scan_ref().open().await.unwrap();
    let stalled = cache.refill_ref().slots.acquire(MAX_REFILL_BATCHES).await;
    {
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(30)).enter();
        assert_eq!(read().await.unwrap_err().code, ErrorCode::Cancelled);
    }
    assert!(cache.flights_ref().lock().is_empty());
    drop(stalled);
    // A working-set fill waits for credits for its group, even when one
    // cache block is free. Fragmented optional writes still use that credit.
    let publish = cache.refill_ref().publish.lock().await;
    let held = cache
        .refill_ref()
        .bytes
        .acquire(cache.refill_ref().bytes.available_permits() - block)
        .await;
    let wait_for_group = async {
        while cache.refill_ref().slots.available_permits() == MAX_REFILL_BATCHES {
            tokio::task::yield_now().await;
        }
        assert!(
            cache
                .flights_ref()
                .lock()
                .values()
                .all(|flight| flight.result.get().is_none())
        );
        drop((held, publish));
    };
    let (data, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(read(), wait_for_group)
    })
    .await
    .unwrap();
    assert_eq!(data.unwrap()[0].len(), length as usize);
    cache.wait_for_scan_refills().await;
    let cold = inner.gets.load(Ordering::Relaxed);
    for _ in 0..2 {
        let data = read().await.unwrap();
        assert_eq!(data[0].len(), length as usize);
        assert!(data[0].iter().all(|&b| b == 1));
        assert_eq!(inner.gets.load(Ordering::Relaxed), cold);
    }
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn full_refill_queue_bounds_retained_blocks_without_delaying_misses() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes;
    inner.length.store(2 * block as u64, Ordering::Relaxed);
    let cache = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    let publish = cache.refill_ref().publish.lock().await;
    let bytes = cache
        .refill_ref()
        .bytes
        .acquire(cache.refill_ref().bytes.available_permits() - block)
        .await;
    let slots = cache
        .refill_ref()
        .slots
        .acquire(MAX_REFILL_BATCHES - 1)
        .await;
    cache.get_range("scan", 0, 2 * block).await.unwrap();
    assert_eq!(cache.refill_ref().bytes.available_permits(), 0);
    assert_eq!(cache.refill_ref().slots.available_permits(), 0);
    assert_eq!(cache.flights_ref().lock().len(), 1);
    let gets = inner.gets.load(Ordering::Relaxed);
    cache.get_range("scan", 0, 1).await.unwrap();
    cache.get_range("scan", block as u64, 1).await.unwrap();
    assert_eq!(inner.gets.load(Ordering::Relaxed), gets + 1);
    assert_eq!(cache.flights_ref().lock().len(), 1);
    drop((publish, slots, bytes));
    cache.close_warm().await.unwrap();
    assert!(cache.flights_ref().lock().is_empty());
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sparse_holes_singleflight_admission_and_warm_recovery() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let settings = CacheSettings {
        cache_disk_bytes: 64 << 20,
        cache_memory_bytes: 128 << 20,
        cache_l1_bytes: 2 << 20,
        ..Default::default()
    };
    let inner = Arc::new(LocalFileStore::default());
    let cache = Arc::new(
        CachingObjectStore::open(&dir, &settings, inner.clone())
            .await
            .unwrap(),
    );
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("data");
    let key = path.to_string_lossy().into_owned();
    let block = settings.cache_block_bytes;
    let mut bytes = vec![0; block * 144];
    for (i, c) in bytes.chunks_mut(block).enumerate() {
        c.fill(i as u8)
    }
    std::fs::write(&path, &bytes).unwrap();
    let spans = [
        ByteRange::new(11, 17),
        ByteRange::new((block * 2 + 4) as u64, 8),
    ];
    let got = cache
        .get_ranges_coalesced(&key, &spans, Default::default())
        .await
        .unwrap();
    assert_eq!(got[1].as_ref(), &[2; 8]);
    assert_eq!(
        inner.metrics_ref().snapshot().bytes_transferred,
        2 * block as u64
    );
    assert_eq!(inner.metrics_ref().snapshot().get_requests, 2);
    assert_eq!(
        cache
            .get_range(&key, 8, 3 * block - 16)
            .await
            .unwrap()
            .as_ref(),
        &bytes[8..3 * block - 8]
    );
    assert_eq!(
        inner.metrics_ref().snapshot().bytes_transferred,
        3 * block as u64
    );
    // All readers can reuse the completed flight while the disk write waits.
    let publish = cache.refill_ref().publish.lock().await;
    let reads = (0..16)
        .map(|_| cache.get_range(&key, (5 * block) as u64, 8))
        .collect();
    for result in JoinAllResults::new(reads).await.unwrap() {
        assert_eq!(result.as_ref(), &[5; 8]);
    }
    drop(publish);
    cache.wait_for_scan_refills().await;
    assert_eq!(
        inner.metrics_ref().snapshot().get_requests,
        4,
        "cache counters: {:?}",
        cache.stats()
    );
    cache
        .get_with_hint(&key, 8, 19, CacheHint::HotMetadata)
        .await
        .unwrap();
    for start in [8, 40, 72, 104] {
        assert_eq!(
            cache
                .get_range(&key, (start * block) as u64, 32 * block)
                .await
                .unwrap()
                .as_ref(),
            &bytes[start * block..(start + 32) * block]
        );
        cache.wait_for_scan_refills().await;
    }
    // Sequentially publish well above L1 capacity across every L1 shard, then reread
    // those scan blocks. The second pass must actually hit disk while the footer stays hot.
    for i in 8..136 {
        cache.get_range(&key, (i * block) as u64, 11).await.unwrap();
    }
    cache.wait_for_scan_refills().await;
    let primed = cache.stats().unwrap();
    for i in 8..136 {
        cache.get_range(&key, (i * block) as u64, 11).await.unwrap();
    }
    let before = cache.stats().unwrap();
    assert!((before.l2_hits - primed.l2_hits) * block as u64 > settings.cache_l1_bytes as u64);
    assert_eq!(before.l1_hits, primed.l1_hits);
    cache
        .get_with_hint(&key, 8, 19, CacheHint::HotMetadata)
        .await
        .unwrap();
    let after = cache.stats().unwrap();
    assert_eq!(after.l1_hits, before.l1_hits + 1);
    assert!(after.managed_memory_bytes <= settings.cache_memory_bytes);
    assert!(after.peak_disk_bytes <= settings.cache_disk_bytes);
    cache.close_warm().await.unwrap();
    drop(cache);
    let warm = CachingObjectStore::open(&dir, &settings, inner.clone())
        .await
        .unwrap();
    assert_eq!(warm.stats().unwrap().startup_mode, "Unopened");
    let count = inner.metrics_ref().snapshot().get_requests;
    warm.get_range(&key, 0, 8).await.unwrap();
    assert_eq!(warm.stats().unwrap().startup_mode, "Warm");
    assert_eq!(inner.metrics_ref().snapshot().get_requests, count);
    assert_eq!(warm.stats().unwrap().l2_hits, 1);
    warm.close_warm().await.unwrap();
    drop(warm);
    std::fs::remove_dir_all(dir).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn versioned_simulator_merges_concurrent_misses_and_replaces_cached_ranges() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(goose_io::SimulatedObjectStore::new(
        goose_io::SimulatedObjectStoreConfig {
            ttfb_ms: 40.0,
            enable_cache: true,
            ..Default::default()
        },
    ));
    let settings = CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 2 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    };
    let store = Arc::new(
        CachingObjectStore::open(&dir, &settings, inner.clone())
            .await
            .unwrap(),
    );
    std::fs::create_dir_all(&dir).unwrap();
    let p = dir.join("data");
    let key = p.to_string_lossy().into_owned();
    std::fs::write(&p, vec![7; settings.cache_block_bytes]).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    let gate = Arc::new(ManualResetEvent::default());
    for _ in 0..16 {
        let (s, k, gate) = (store.clone(), key.clone(), gate.clone());
        tasks.spawn(async move {
            gate.wait().await;
            s.get_range(&k, 17, 9).await.unwrap()
        });
    }
    gate.set();
    while let Some(b) = tasks.join_next().await {
        assert_eq!(b.unwrap().as_ref(), &[7; 9]);
    }
    assert_eq!(inner.metrics().unwrap().snapshot().get_requests, 1);
    let replacement = dir.join("replacement");
    std::fs::write(&replacement, vec![8; settings.cache_block_bytes]).unwrap();
    std::fs::rename(replacement, &p).unwrap();
    assert_eq!(
        store.get_range(&key, 17, 9).await.unwrap().as_ref(),
        &[8; 9]
    );
    assert_eq!(inner.metrics().unwrap().snapshot().get_requests, 2);
    store.close_warm().await.unwrap();
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}
struct ProbeStore {
    payload: Option<Bytes>,
    replace_after_first_get: bool,
    read_gate: Option<(ManualResetEvent, ManualResetEvent)>,
    read_bytes: AtomicU64,
    heads: AtomicU64,
    gets: AtomicU64,
    version: AtomicU64,
    length: AtomicU64,
    authorizations: AtomicU64,
    denied: AtomicBool,
    expire_on_head: AtomicBool,
    head_transport: AtomicBool,
    head_missing: AtomicBool,
    versioned: bool,
}

impl ProbeStore {
    fn new(versioned: bool) -> Self {
        Self {
            payload: None,
            replace_after_first_get: false,
            read_gate: None,
            read_bytes: 0.into(),
            heads: 0.into(),
            gets: 0.into(),
            version: 1.into(),
            length: 16.into(),
            authorizations: 0.into(),
            denied: AtomicBool::new(false),
            expire_on_head: AtomicBool::new(false),
            head_transport: AtomicBool::new(false),
            head_missing: AtomicBool::new(false),
            versioned,
        }
    }
}

impl ObjectStore for ProbeStore {
    fn authorize_read(&self, _: &str) -> exn::Result<(), IoError> {
        if self.denied.load(Ordering::Relaxed) {
            exn::bail!(IoError::auth_required("fixture token expired"));
        }
        Ok(())
    }

    fn authorized_cache_namespace(&self, key: &str) -> exn::Result<Option<String>, IoError> {
        self.authorizations.fetch_add(1, Ordering::Relaxed);
        self.authorize_read(key)?;
        Ok(Some("fixture-grant".to_owned()))
    }

    fn cache_namespace(&self, _: &str) -> Option<String> {
        panic!("cache keys must use the namespace returned by authorization")
    }

    fn version_lease_ttl(&self, _: &str) -> Option<Duration> {
        Some(Duration::from_secs(10))
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let meta = self.file_metadata(key).await?;
            Ok(meta.version.map(|version| (meta.length, version)))
        })
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move { self.file_metadata(key).await.map(|meta| meta.length) })
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        Box::pin(async move {
            self.heads.fetch_add(1, Ordering::Relaxed);
            if self.expire_on_head.load(Ordering::Relaxed) {
                self.denied.store(true, Ordering::Relaxed);
            }
            if self.head_transport.load(Ordering::Relaxed) {
                exn::bail!(IoError::transport("origin HEAD unavailable"));
            }
            if self.head_missing.load(Ordering::Relaxed) {
                exn::bail!(IoError::table_not_found(key));
            }
            Ok(ObjectReadMetadata {
                length: self.length.load(Ordering::Relaxed),
                version: self.versioned.then(|| self.version.load(Ordering::Relaxed)),
            })
        })
    }

    fn get_range<'a>(
        &'a self,
        _: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let get = self.gets.fetch_add(1, Ordering::Relaxed);
            self.read_bytes.fetch_add(len as u64, Ordering::Relaxed);
            if let Some((started, proceed)) = &self.read_gate {
                started.set();
                proceed.wait().await;
                return Ok(Bytes::from(
                    (0..len)
                        .map(|i| (start + i as u64) as u8)
                        .collect::<Vec<_>>(),
                ));
            }
            if let Some(payload) = &self.payload {
                return Ok(payload.slice(start as usize..start as usize + len));
            }
            let version = self.version.load(Ordering::Relaxed);
            if self.replace_after_first_get && get == 0 {
                self.version.store(version + 1, Ordering::Relaxed);
            }
            Ok(Bytes::from(vec![version as u8; len]))
        })
    }
}

fn test_cache_settings() -> CacheSettings {
    CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 2 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    }
}

#[tokio::test]
async fn iceberg_puffin_reads_once_and_reuses_cached_bytes_across_vectors() {
    use goose_io::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
    use goose_io::iceberg::deletion_vector::write_puffin_deletion_vectors;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("vectors.puffin");
    let vectors =
        write_puffin_deletion_vectors(&path, 1, 1, &[("a".into(), vec![3]), ("b".into(), vec![9])])
            .unwrap();
    let bytes = std::fs::read(path).unwrap();
    let origin = Arc::new(ProbeStore {
        length: (bytes.len() as u64).into(),
        payload: Some(bytes.into()),
        ..ProbeStore::new(true)
    });
    let requests = || {
        (
            origin.heads.load(Ordering::Relaxed),
            origin.gets.load(Ordering::Relaxed),
        )
    };
    let read = |store: Arc<dyn ObjectStore>, i: usize| {
        let v = &vectors[i];
        read_puffin_deletion_vector_from_store(
            &store,
            "s3://fixture/vectors.puffin",
            v.content_offset,
            v.content_size_in_bytes,
        )
        .map(|bitmap| bitmap.iter().collect::<Vec<_>>())
    };
    assert_eq!(read(origin.clone(), 0).unwrap(), [3]);
    assert_eq!(requests(), (1, 1));

    let cache = Arc::new(
        CachingObjectStore::open(dir.path(), &test_cache_settings(), origin.clone())
            .await
            .unwrap(),
    );
    assert_eq!(read(cache.clone(), 0).unwrap(), [3]);
    let cold = requests();
    assert_eq!(read(cache.clone(), 1).unwrap(), [9]);
    assert_eq!(read(cache.clone(), 0).unwrap(), [3]);
    assert_eq!(requests(), cold);
    origin.denied.store(true, Ordering::Relaxed);
    assert_eq!(
        read(cache.clone(), 0).unwrap_err().code,
        ErrorCode::AuthRequired
    );
    cache.close_warm().await.unwrap();
}

#[tokio::test]
async fn warm_cache_bypasses_busy_origin_and_missing_blocks_obey_host_admission() {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let hot = "s3://fixture/hot";
    let cold = "s3://fixture/cold";
    let warm = cache
        .get_with_hint(hot, 0, 1, CacheHint::HotMetadata)
        .await
        .unwrap();
    cache.file_len(cold).await.unwrap();
    let gets = inner.gets.load(Ordering::Relaxed);
    {
        let _slot = io.io_semaphore_ref().try_acquire(1).unwrap();
        let _deadline = goose_vector::QueryDeadline::after_ms(Some(100)).enter();
        assert_eq!(
            cache
                .get_with_hint(hot, 0, 1, CacheHint::HotMetadata)
                .await
                .unwrap(),
            warm
        );
        assert_eq!(
            cache
                .get_with_hint(cold, 0, 1, CacheHint::HotMetadata)
                .await
                .unwrap_err()
                .code,
            ErrorCode::Cancelled
        );
        assert_eq!(inner.gets.load(Ordering::Relaxed), gets);
    }
    assert_eq!(
        cache
            .get_with_hint(cold, 0, 1, CacheHint::HotMetadata)
            .await
            .unwrap(),
        warm
    );
    assert_eq!(inner.gets.load(Ordering::Relaxed), gets + 1);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn version_lease_overflow_evicts_exactly_the_oldest_half() {
    let base = Instant::now();
    let key = |i: u64| LeaseKey {
        location: format!("s3://fixture/{i}"),
        identity: [0; 32],
    };
    // Six leases share the oldest timestamp, so ties decide most of the evicted half.
    let mut entries: HashMap<_, _> = (0..10u64)
        .map(|i| {
            let lease = VersionLease {
                published: base + Duration::from_nanos(i.saturating_sub(5)),
                ttl: Duration::from_secs(60),
                metadata: ObjectReadMetadata {
                    length: 1,
                    version: Some(1),
                },
            };
            (key(i), lease)
        })
        .collect();
    evict_oldest_half(&mut entries);
    assert_eq!(entries.len(), 5);
    assert!((6..10).all(|i| entries.contains_key(&key(i))));
    assert_eq!((0..6).filter(|&i| entries.contains_key(&key(i))).count(), 1);
}

#[tokio::test]
async fn cache_version_leases_share_heads_but_check_auth_and_invalidation() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let store = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/path/item";
    assert_eq!(store.file_len(key).await.unwrap(), 16);
    assert_eq!(inner.heads.load(Ordering::Relaxed), 1);
    assert!(!dir.exists());
    let view = store.with_inner(inner.clone());
    for _ in 0..4 {
        assert_eq!(
            view.get_with_hint(key, 0, 1, CacheHint::HotMetadata)
                .await
                .unwrap()[0],
            1
        );
    }
    // One HEAD to establish the lease, then fresh probes on both sides of the fill.
    assert_eq!(inner.heads.load(Ordering::Relaxed), 3);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 1);
    assert!(dir.join("metadata.cache").exists());
    assert!(!dir.join("blocks.cache").exists());
    inner.denied.store(true, Ordering::Relaxed);
    assert_eq!(
        view.file_len(key).await.unwrap_err().code,
        ErrorCode::AuthRequired
    );
    assert_eq!(
        view.get_with_hint(key, 0, 1, CacheHint::HotMetadata)
            .await
            .unwrap_err()
            .code,
        ErrorCode::AuthRequired
    );
    assert_eq!(inner.heads.load(Ordering::Relaxed), 3);
    inner.denied.store(false, Ordering::Relaxed);
    let unrelated = "s3://fixture/pathology/item";
    view.file_len(unrelated).await.unwrap();
    assert_eq!(inner.heads.load(Ordering::Relaxed), 4);
    inner.version.store(2, Ordering::Relaxed);
    store.invalidate_version_prefix("s3://fixture/path/");
    view.file_len(unrelated).await.unwrap();
    assert_eq!(inner.heads.load(Ordering::Relaxed), 4);
    assert_eq!(
        view.get_with_hint(key, 0, 1, CacheHint::HotMetadata)
            .await
            .unwrap()[0],
        2
    );
    assert_eq!(inner.heads.load(Ordering::Relaxed), 6);
    store.invalidate_version(key);
    view.file_len(key).await.unwrap();
    assert_eq!(inner.heads.load(Ordering::Relaxed), 7);
    store.close_warm().await.unwrap();
    drop(view);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cache_refreshes_lease_once_when_a_range_extends_past_the_old_length() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/growing";
    assert_eq!(cache.file_len(key).await.unwrap(), 16);
    inner.length.store(32, Ordering::Relaxed);
    inner.version.store(2, Ordering::Relaxed);
    assert_eq!(
        cache
            .get_with_hint(key, 18, 2, CacheHint::HotMetadata)
            .await
            .unwrap()
            .as_ref(),
        &[2, 2]
    );
    assert_eq!(cache.file_len(key).await.unwrap(), 32);
    // Initial HEAD, refreshed HEAD, and a fresh post-fill HEAD.
    assert_eq!(inner.heads.load(Ordering::Relaxed), 3);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 1);

    inner.length.store(64, Ordering::Relaxed);
    inner.head_transport.store(true, Ordering::Relaxed);
    assert_eq!(cache.get_range(key, 48, 1).await.unwrap().as_ref(), &[2]);
    assert_eq!(inner.heads.load(Ordering::Relaxed), 4);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 2);

    inner.head_transport.store(false, Ordering::Relaxed);
    cache.file_len(key).await.unwrap();
    inner.head_missing.store(true, Ordering::Relaxed);
    let err = cache.get_range(key, 80, 1).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::TableNotFound);
    assert_eq!(inner.heads.load(Ordering::Relaxed), 6);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 2);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cache_reads_same_length_goose_generations_without_reusing_a_lease() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/db.GooSE?tag=fixture";
    for version in [1, 2] {
        inner.version.store(version, Ordering::Relaxed);
        assert_eq!(
            cache
                .get_with_hint(key, 0, 1, CacheHint::HotMetadata)
                .await
                .unwrap()[0],
            version as u8
        );
    }
    // A fresh probe and a post-fill probe for the first generation. The second read
    // finds the first generation's block, and its confirming probe sends it to the origin.
    assert_eq!(inner.heads.load(Ordering::Relaxed), 3);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 2);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cached_goose_reads_probe_once_for_hits_and_bracket_fills() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    inner.length.store(1 << 20, Ordering::Relaxed);
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/table/data/00000-0-fixture.goose";
    let read = |offset: u64| {
        let cache = &cache;
        async move {
            cache
                .get_with_hint(key, offset, 4, CacheHint::HotMetadata)
                .await
                .unwrap()
        }
    };
    let counts = || {
        (
            inner.heads.load(Ordering::Relaxed),
            inner.gets.load(Ordering::Relaxed),
        )
    };
    // The first read has no prior observation: a probe on each side of the fill.
    assert_eq!(read(0).await.as_ref(), &[1; 4]);
    assert_eq!(counts(), (2, 1));
    // Flush the asynchronous append shard so the fill is visible as a cache hit.
    cache.hot_ref().open().await.unwrap().drain().await.unwrap();
    // A cached block needs one confirming probe and no range read.
    assert_eq!(read(0).await.as_ref(), &[1; 4]);
    assert_eq!(counts(), (3, 1));
    // A missing block needs one range read and a probe on each side.
    assert_eq!(read(512 << 10).await.as_ref(), &[1; 4]);
    assert_eq!(counts(), (5, 2));
    cache.hot_ref().open().await.unwrap().drain().await.unwrap();
    // A changed object is read from the origin, and its new version is cached next time.
    inner.version.store(2, Ordering::Relaxed);
    assert_eq!(read(0).await.as_ref(), &[2; 4]);
    assert_eq!(counts(), (6, 3));
    assert_eq!(read(0).await.as_ref(), &[2; 4]);
    assert_eq!(counts(), (8, 4));
    // Flush the new version's fill before the confirming cached read.
    cache.hot_ref().open().await.unwrap().drain().await.unwrap();
    assert_eq!(read(0).await.as_ref(), &[2; 4]);
    assert_eq!(counts(), (9, 4));
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cache_keeps_one_authorized_namespace_for_all_blocks_of_a_read() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let inner = Arc::new(ProbeStore::new(true));
    inner.length.store(1 << 20, Ordering::Relaxed);
    inner.expire_on_head.store(true, Ordering::Relaxed);
    let cache = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/namespace";
    let range = cache
        .get_with_hint(key, 0, 256 << 10, CacheHint::HotMetadata)
        .await
        .unwrap();
    assert_eq!(range.len(), 256 << 10);
    assert!(range.iter().all(|&byte| byte == 1));
    assert_eq!(inner.authorizations.load(Ordering::Relaxed), 1);
    assert_eq!(
        cache
            .get_with_hint(key, 0, 1, CacheHint::HotMetadata)
            .await
            .unwrap_err()
            .code,
        ErrorCode::AuthRequired
    );
    assert_eq!(inner.authorizations.load(Ordering::Relaxed), 2);
    assert_eq!(inner.heads.load(Ordering::Relaxed), 2);

    let anonymous = CachingObjectStore::lease_key(key, None);
    let explicit = CachingObjectStore::lease_key(key, Some(""));
    assert_ne!(anonymous.identity, explicit.identity);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn cache_unversioned_and_transport_head_reads_leave_tiers_unopened() {
    for versioned in [true, false] {
        let dir = std::env::temp_dir().join(goose_io::new_run_id());
        let inner = Arc::new(ProbeStore::new(versioned));
        inner.head_transport.store(versioned, Ordering::Relaxed);
        let store = CachingObjectStore::open(&dir, &test_cache_settings(), inner.clone())
            .await
            .unwrap();
        for _ in 0..2 {
            assert_eq!(
                store.get_range("fixture", 0, 2).await.unwrap().as_ref(),
                &[1, 1]
            );
        }
        assert_eq!(inner.heads.load(Ordering::Relaxed), 2);
        assert_eq!(inner.gets.load(Ordering::Relaxed), 2);
        let stats = store.stats().unwrap();
        assert_eq!(stats.peak_disk_bytes, 0);
        assert_eq!(stats.startup_mode, "Unopened");
        store.close_warm().await.unwrap();
        assert!(!dir.exists());
    }
}

#[tokio::test]
async fn opendal_mutations_invalidate_the_installed_cache_lease() {
    let context = goose_ir::GlobalContext::isolated().build();
    let _global = context.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let cache_dir = dir.join("cache");
    let target = dir.join("mutable-object");
    std::fs::create_dir_all(&dir).unwrap();
    let key = target.to_str().unwrap();
    let probe = Arc::new(ProbeStore::new(true));
    let cache = Arc::new(
        CachingObjectStore::open(&cache_dir, &test_cache_settings(), probe.clone())
            .await
            .unwrap(),
    );
    install_process_cache(cache.clone()).unwrap();
    let writer = goose_io::OpenDalObjectStore::new();
    cache.file_len(key).await.unwrap();
    cache.file_len(key).await.unwrap();
    assert_eq!(probe.heads.load(Ordering::Relaxed), 1);
    writer
        .write_all(key, Bytes::from_static(b"new"))
        .await
        .unwrap();
    cache.file_len(key).await.unwrap();
    assert_eq!(probe.heads.load(Ordering::Relaxed), 2);
    writer.delete_object(key).await.unwrap();
    cache.file_len(key).await.unwrap();
    assert_eq!(probe.heads.load(Ordering::Relaxed), 3);
    goose_io::caching::close_process_cache().await.unwrap();
    assert!(!cache_dir.exists());
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn impossible_budgets() {
    assert!(
        CacheSettings {
            cache_disk_bytes: 4096,
            ..Default::default()
        }
        .configs()
        .is_err()
    );
    assert!(
        CacheSettings {
            cache_memory_bytes: 4096,
            ..Default::default()
        }
        .configs()
        .is_err()
    );
}

#[test]
fn transient_cache_error_classification() {
    assert!(is_transient_cache_error(CacheErrorKind::Overloaded));
    assert!(is_transient_cache_error(CacheErrorKind::Busy));
    assert!(is_transient_cache_error(CacheErrorKind::ResourceExhausted));
    assert!(!is_transient_cache_error(CacheErrorKind::CorruptData));
    assert!(!is_transient_cache_error(CacheErrorKind::Io));
    assert!(!is_transient_cache_error(CacheErrorKind::InvalidInput));
    assert!(!is_transient_cache_error(CacheErrorKind::Unavailable));
}

#[tokio::test]
async fn local_file_store_records_io_wait_ns_for_range_and_pinned_reads() {
    let dir = std::env::temp_dir().join(format!("goose_local_io_wait_{}", goose_io::new_run_id()));
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("data.bin");
    std::fs::write(&file, vec![42u8; 64 * 1024]).unwrap();
    let key = file.to_str().unwrap();
    let store = LocalFileStore::default();
    let metrics = store.metrics().unwrap();

    let chunk = store.get_range(key, 0, 4096).await.unwrap();
    assert_eq!(chunk.len(), 4096);
    let snap = metrics.snapshot();
    assert_eq!(snap.get_requests, 1);
    assert_eq!(snap.bytes_transferred, 4096);
    assert!(snap.io_wait_ns > 0, "get_range must record io_wait_ns");

    metrics.reset();
    let meta = store.file_metadata(key).await.unwrap();
    let ranges = [ByteRange::new(0, 4096), ByteRange::new(16384, 4096)];
    let chunks = store
        .get_ranges_pinned_with_hint(
            key,
            &ranges,
            CoalesceOptions::default(),
            CacheHint::ScanColumn,
            meta,
        )
        .await
        .unwrap();
    assert_eq!(chunks.len(), 2);
    let snap = metrics.snapshot();
    assert!(snap.get_requests >= 1);
    assert!(snap.bytes_transferred >= 8192);
    assert!(
        snap.io_wait_ns > 0,
        "get_ranges_pinned_with_hint must record io_wait_ns"
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn bypass_coalesces_spans_without_publishing_partial_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes;
    let inner = Arc::new(LocalFileStore::default());
    let cache = CachingObjectStore::open(dir.path(), &settings, inner.clone())
        .await
        .unwrap();
    let path = dir.path().join("data");
    let key = path.to_string_lossy();
    let bytes: Vec<u8> = (0..(block * 2 + 43)).map(|i| (i % 251) as u8).collect();
    std::fs::write(&path, &bytes).unwrap();
    let ranges = [
        ByteRange::new(block as u64 + 3, 9),
        ByteRange::new(block as u64 - 3, 8),
        ByteRange::new(block as u64 - 9, 4),
        ByteRange::new(0, 0),
        ByteRange::new(2 * block as u64 + 36, 7),
    ];
    for _ in 0..2 {
        let got = cache
            .read_cached(
                &key,
                &ranges,
                CoalesceOptions {
                    max_gap_bytes: 0,
                    ..Default::default()
                },
                CacheHint::ScanColumn,
                None,
                RefillMode::Bypass,
            )
            .await
            .unwrap();
        for (r, data) in ranges.iter().zip(&got) {
            assert_eq!(
                &data[..],
                &bytes[r.start as usize..r.end().unwrap() as usize]
            );
        }
    }
    assert_eq!(
        inner.metrics_ref().snapshot().bytes_transferred,
        2 * (9 + 12 + 7)
    );
    let full = cache.get_range(&key, 0, block).await.unwrap();
    assert_eq!(full.as_ref(), &bytes[..block]);
    assert_eq!(
        inner.metrics_ref().snapshot().bytes_transferred,
        56 + block as u64
    );
    cache.close_warm().await.unwrap();
}

#[tokio::test]
async fn bypass_flight_serves_covered_followers_and_rereads_other_offsets() {
    let dir = tempfile::tempdir().unwrap();
    let settings = test_cache_settings();
    let inner = Arc::new(ProbeStore {
        read_gate: Some(Default::default()),
        ..ProbeStore::new(true)
    });
    let cache = CachingObjectStore::open(dir.path(), &settings, inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/data";
    let (started, proceed) = inner.read_gate.as_ref().unwrap();
    let ranges = [ByteRange::new(4, 4)];
    let leader = cache.get_prefetch_ranges(key, &ranges, Default::default(), u64::MAX);
    let cache_ref = &cache;
    let follow = |offset, len| async move {
        started.wait().await;
        cache_ref.get_range(key, offset, len).await.unwrap()
    };
    let release = async {
        // The map, the leader and its waiter hold three references. Let all
        // three followers join that flight before completing the origin GET.
        while !cache
            .flights_ref()
            .lock()
            .values()
            .any(|f| Arc::strong_count(f) == 6)
        {
            tokio::task::yield_now().await;
        }
        proceed.set();
    };
    let (result, inside, left, right, ()) = tokio::time::timeout(Duration::from_secs(5), async {
        tokio::join!(leader, follow(5, 2), follow(3, 3), follow(6, 4), release)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap()[0].as_ref(), &[4, 5, 6, 7]);
    assert_eq!(inside.as_ref(), &[5, 6]);
    assert_eq!(left.as_ref(), &[3, 4, 5]);
    assert_eq!(right.as_ref(), &[6, 7, 8, 9]);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 3);
    assert_eq!(inner.read_bytes.load(Ordering::Relaxed), 4 + 3 + 4);
    assert!(cache.flights_ref().lock().is_empty());
    cache.close_warm().await.unwrap();
}

#[tokio::test]
async fn sparse_fill_rejects_replacement_even_if_the_leased_version_returns() {
    let dir = tempfile::tempdir().unwrap();
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes as u64;
    let inner = Arc::new(ProbeStore {
        replace_after_first_get: true,
        length: (3 * block).into(),
        ..ProbeStore::new(true)
    });
    let cache = CachingObjectStore::open(dir.path(), &settings, inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/data";
    cache.file_len(key).await.unwrap();
    // A read of version 0 restores version 1 before the second GET and final probe.
    inner.version.store(0, Ordering::Relaxed);
    let result = cache
        .get_ranges_coalesced(
            key,
            &[ByteRange::new(0, 1), ByteRange::new(2 * block, 1)],
            Default::default(),
        )
        .await;
    assert_eq!(result.unwrap_err().code, ErrorCode::CasConflict);
    assert_eq!(inner.gets.load(Ordering::Relaxed), 0);
    cache.close_warm().await.unwrap();
}

#[tokio::test]
async fn wider_follower_rejects_version_change_between_fallback_gets() {
    let dir = tempfile::tempdir().unwrap();
    let settings = test_cache_settings();
    let block = settings.cache_block_bytes as u64;
    let inner = Arc::new(ProbeStore {
        replace_after_first_get: true,
        length: (2 * block).into(),
        ..ProbeStore::new(true)
    });
    let cache = CachingObjectStore::open(dir.path(), &settings, inner.clone())
        .await
        .unwrap();
    let key = "s3://fixture/data";
    // Both flights have finished, but their leaders still own the entries.
    // The first result starts one byte too late for the follower.
    let keys = cache.block_keys(key, Some("fixture-grant"), 1, CacheHint::ScanColumn);
    let leaders = [0, 1].map(|i| {
        let leader = Leader {
            key: keys(i),
            flight: Arc::new(Flight {
                ready: Default::default(),
                result: OnceLock::new(),
            }),
            table: cache.flights_ref().clone(),
        };
        cache
            .flights_ref()
            .lock()
            .insert(leader.key.clone(), leader.flight.clone());
        leader.finish_at(4, Ok(Bytes::from_static(&[1; 4])));
        leader
    });
    let result = cache
        .get_ranges_coalesced(
            key,
            &[ByteRange::new(3, 3), ByteRange::new(block + 4, 2)],
            CoalesceOptions {
                max_gap_bytes: 0,
                ..Default::default()
            },
        )
        .await;
    assert_eq!(inner.gets.load(Ordering::Relaxed), 2);
    assert_eq!(result.unwrap_err().code, ErrorCode::CasConflict);
    drop(leaders);
    cache.close_warm().await.unwrap();
}

fn sized_settings(disk: u64, memory: usize) -> CacheSettings {
    CacheSettings {
        cache_dir: None,
        cache_dir_detected: false,
        cache_disk_bytes: disk,
        cache_memory_bytes: memory,
        cache_l1_bytes: memory / 8,
        cache_block_bytes: 256 << 10,
    }
}

#[test]
fn cache_geometry_scales_from_small_to_multi_terabyte_disks() {
    const GIB: u64 = 1 << 30;
    for (disk, memory) in [
        (32 << 20, 96 << 20),
        (64 << 20, 128 << 20),
        (GIB, 256 << 20),
        (100 * GIB, 2 << 30),
        (1000 * GIB, 2 << 30),
        (3000 * GIB, 2 << 30),
        (3500 * GIB, 2 << 30),
        (16 << 40, 8 << 30),
        (64 << 40, 16 << 30),
    ] {
        let settings = sized_settings(disk, memory);
        settings.validate().unwrap();
        let hot_disk = (disk / 8).clamp(MIN_HOT_DISK_BYTES, MAX_HOT_DISK_BYTES);
        for parallelism in [1, 8, 256] {
            let (hot, scan) = settings.configs_for(parallelism).unwrap();
            for (tier, budget, block) in [
                (&hot, hot_disk, 128 << 10),
                (&scan, disk - hot_disk, 256 << 10),
            ] {
                let storage = tier.storage();
                let region = storage.region_size_bytes();
                let regions = u64::from(storage.region_count());
                // Regions start at 1 MiB and fall back to two blocks only for memory.
                let smallest = 2 * block;
                let start = smallest.max(1 << 20);
                assert!(region.is_power_of_two() && region.is_multiple_of(block));
                assert!((smallest..=MAX_REGION_BYTES).contains(&region));
                assert!((2..=MAX_CACHE_REGIONS).contains(&regions));
                assert!(storage.peak_disk_bytes() <= budget);
                // A Region grows only while the budget still spans the target count, and
                // shrinks below that size only when the memory budget requires it.
                let preferred = region_bytes(budget, block);
                assert!(region <= preferred);
                assert!(preferred == start || budget / (preferred / 2) > TARGET_CACHE_REGIONS);
                assert!(
                    region < preferred
                        || region == MAX_REGION_BYTES
                        || regions <= TARGET_CACHE_REGIONS
                );
                let shards = u64::from(tier.runtime().append_shards);
                assert!(shards == 1 || shards * REGIONS_PER_APPEND_SHARD <= regions);
            }
        }
    }
}

#[test]
fn small_caches_keep_compact_regions() {
    for disk in [32 << 20, 64 << 20, 1 << 30] {
        let (hot, scan) = sized_settings(disk, 128 << 20).configs_for(256).unwrap();
        for tier in [hot, scan] {
            assert_eq!(tier.storage().region_size_bytes(), 1 << 20);
            assert!(tier.storage().region_count() >= 3);
        }
    }
}

#[test]
fn multi_terabyte_caches_cap_metadata_and_use_parallel_appends() {
    const GIB: u64 = 1 << 30;
    let settings = sized_settings(3000 * GIB, 2 << 30);
    let (hot, scan) = settings.configs_for(256).unwrap();
    // The metadata tier is capped instead of taking an eighth of the volume.
    assert!(hot.storage().peak_disk_bytes() <= 16 * GIB);
    assert!(scan.storage().capacity_bytes() >= 2900 * GIB);
    assert_eq!(scan.storage().region_size_bytes(), MAX_REGION_BYTES);
    for tier in [&hot, &scan] {
        let runtime = tier.runtime();
        assert!(runtime.append_shards > 1);
        let cache2::IoEngineOptions::Posix(io) = runtime.io_engine else {
            panic!("expected POSIX I/O workers");
        };
        assert!(io.read_workers > 4);
        assert!(io.write_workers >= runtime.append_shards as usize);
        let FillControlOptions::Adaptive(limits) = runtime.fill_control else {
            panic!("expected adaptive fill control");
        };
        assert_eq!(
            limits.max_bytes_per_second,
            FILL_BYTES_PER_SECOND_PER_SHARD * u64::from(runtime.append_shards)
        );
    }
    // One host thread keeps the single-writer topology.
    let (hot, scan) = settings.configs_for(1).unwrap();
    assert_eq!(hot.runtime().append_shards, 1);
    assert_eq!(scan.runtime().append_shards, 1);
}

#[test]
fn many_core_topology_falls_back_within_small_budgets() {
    for mib in [96, 128, 256, 512] {
        let settings = CacheSettings::for_container(Some(mib << 20));
        let (hot, scan) = settings.configs_for(256).unwrap();
        assert!(
            hot.minimum_memory_bytes() + scan.minimum_memory_bytes() <= settings.cache_memory_bytes
        );
    }
    // A multi-terabyte volume with a small memory budget drops to fewer append shards.
    let (_, scan) = sized_settings(3500 << 30, 1 << 30)
        .configs_for(256)
        .unwrap();
    assert!(scan.runtime().append_shards < MAX_APPEND_SHARDS);
}

#[test]
fn large_disks_with_little_memory_fall_back_to_smaller_regions() {
    const GIB: u64 = 1 << 30;
    let settings = CacheSettings {
        cache_dir: None,
        cache_dir_detected: false,
        cache_disk_bytes: 1200 * GIB,
        cache_memory_bytes: 256 << 20,
        cache_l1_bytes: 32 << 20,
        cache_block_bytes: 4 << 20,
    };
    settings.validate().unwrap();
    let hot_disk = MAX_HOT_DISK_BYTES;
    let overhead = (256 << 20) - (32 << 20);
    let scan_settings = CacheSettings {
        cache_disk_bytes: 1200 * GIB - hot_disk,
        cache_memory_bytes: overhead - overhead / 2,
        cache_l1_bytes: 0,
        ..settings.clone()
    };
    let preferred = region_bytes(scan_settings.cache_disk_bytes, 4 << 20);
    assert_eq!(preferred, MAX_REGION_BYTES);
    // The preferred Region size does not fit the scan tier's memory budget.
    assert!(
        scan_settings
            .config_with_region(Duration::from_secs(1), 1, preferred)
            .is_err()
    );
    for parallelism in [1, 8, 256] {
        let (hot, scan) = settings.configs_for(parallelism).unwrap();
        let region = scan.storage().region_size_bytes();
        assert!(region < preferred && region >= 8 << 20, "{region}");
        assert!(region.is_power_of_two());
        assert!(scan.storage().peak_disk_bytes() <= scan_settings.cache_disk_bytes);
        assert!(
            hot.minimum_memory_bytes() + scan.minimum_memory_bytes() <= settings.cache_memory_bytes
        );
    }
}

#[test]
fn non_default_block_sizes_keep_regions_aligned() {
    const GIB: u64 = 1 << 30;
    for block in [4096usize, 64 << 10, 1 << 20, 4 << 20, 16 << 20] {
        // The recovery index grows with the block count, so 4 KiB blocks on large disks
        // need more memory than these budgets; that case is reported as an error.
        for disk in [256 << 20, 10 * GIB, 100 * GIB] {
            let settings = CacheSettings {
                cache_dir: None,
                cache_dir_detected: false,
                cache_disk_bytes: disk,
                cache_memory_bytes: 4 << 30,
                cache_l1_bytes: 512 << 20,
                cache_block_bytes: block,
            };
            let (hot, scan) = settings.configs_for(64).unwrap();
            for (tier, page) in [(&hot, block.min(128 << 10)), (&scan, block)] {
                let region = tier.storage().region_size_bytes();
                assert!(region.is_power_of_two());
                assert!(region >= 2 * page as u64, "{block} {disk}");
                assert!(
                    region == MAX_REGION_BYTES || region >= 1 << 20,
                    "{block} {disk}"
                );
                assert!(region <= MAX_REGION_BYTES);
                assert!(u64::from(tier.storage().region_count()) <= MAX_CACHE_REGIONS);
            }
        }
    }
    for block in [0usize, 3000, 2048, 32 << 20, (1 << 20) + 4096] {
        let settings = CacheSettings {
            cache_block_bytes: block,
            ..sized_settings(1 << 30, 256 << 20)
        };
        assert!(settings.configs_for(8).is_err(), "{block}");
    }
}

#[test]
fn the_smallest_disk_budget_is_a_sharp_boundary() {
    const MIB: u64 = 1 << 20;
    let fits = |disk: u64| sized_settings(disk, 128 << 20).configs_for(8).is_ok();
    // Two-block Regions let budgets between whole MiB build, so search in 64 KiB steps.
    let step = 64 << 10;
    let smallest = (1..=1024).map(|n| n * step).find(|&disk| fits(disk));
    let mut smallest = smallest.expect("a small disk budget builds");
    let mut lo = smallest - step;
    while smallest - lo > 1 {
        let mid = lo + (smallest - lo) / 2;
        if fits(mid) {
            smallest = mid;
        } else {
            lo = mid;
        }
    }
    // The metadata tier alone needs its minimum, and every larger budget also builds.
    assert!(smallest > MIN_HOT_DISK_BYTES);
    assert!(!fits(smallest - 1));
    for disk in (smallest..smallest + 64 * MIB).step_by(MIB as usize / 4) {
        assert!(fits(disk), "{disk}");
    }
    assert_eq!(region_bytes(0, 4096), 1 << 20);
    assert_eq!(region_bytes(u64::MAX, 4096), MAX_REGION_BYTES);
    assert_eq!(region_bytes(u64::MAX, 16 << 20), MAX_REGION_BYTES);
}

#[test]
fn extreme_budgets_and_host_sizes_do_not_panic() {
    for disk in [1u64 << 50, 1 << 60, u64::MAX / 2] {
        let settings = sized_settings(disk, 64 << 30);
        if let Ok((hot, scan)) = settings.configs_for(1024) {
            for tier in [&hot, &scan] {
                assert!(u64::from(tier.storage().region_count()) <= MAX_CACHE_REGIONS);
            }
            assert!(hot.storage().peak_disk_bytes() <= MAX_HOT_DISK_BYTES);
            assert_eq!(scan.storage().region_size_bytes(), MAX_REGION_BYTES);
        }
    }
    for parallelism in [0, 1, usize::MAX] {
        let (hot, scan) = sized_settings(1 << 40, 4 << 30)
            .configs_for(parallelism)
            .unwrap();
        for tier in [hot, scan] {
            let runtime = tier.runtime();
            assert!((1..=MAX_APPEND_SHARDS).contains(&runtime.append_shards));
            let cache2::IoEngineOptions::Posix(io) = runtime.io_engine else {
                panic!("expected POSIX I/O workers");
            };
            assert!(
                (1..=(runtime.managed_memory_limit_bytes / (16 << 20)).max(1))
                    .contains(&io.read_workers)
            );
        }
    }
}

/// The least memory, to 64 KiB, with which `build` succeeds, if it does with 64 GiB.
fn least_memory(build: impl Fn(usize) -> bool) -> Option<usize> {
    let (mut lo, mut hi) = (0usize, 64usize << 30);
    if !build(hi) {
        return None;
    }
    while hi - lo > 64 << 10 {
        let mid = lo + (hi - lo) / 2;
        if build(mid) {
            hi = mid;
        } else {
            lo = mid;
        }
    }
    Some(hi)
}

#[test]
fn constrained_memory_falls_back_to_two_block_regions() {
    const GIB: u64 = 1 << 30;
    let wait = Duration::from_secs(1);
    // On small disks the Region buffers dominate the memory a tier needs, so the least
    // memory that builds a tier at all builds two-block Regions. On a 3000 GiB volume
    // per-Region metadata dominates instead; the fallback still reaches two blocks.
    for (disk, block, two_blocks) in [
        (8 << 20, 256 << 10, true),
        (8 << 20, 128 << 10, true),
        (64 << 20, 256 << 10, true),
        (64 << 20, 128 << 10, true),
        (3000 * GIB - MAX_HOT_DISK_BYTES, 256 << 10, false),
        (MAX_HOT_DISK_BYTES, 128 << 10, false),
    ] {
        let tier = |memory: usize| CacheSettings {
            cache_dir: None,
            cache_dir_detected: false,
            cache_disk_bytes: disk,
            cache_memory_bytes: memory,
            cache_l1_bytes: 0,
            cache_block_bytes: block,
        };
        let floor = 2 * block as u64;
        let memory = least_memory(|memory| tier(memory).config_with_region(wait, 1, floor).is_ok())
            .expect("two-block Regions build");
        let config = tier(memory)
            .config(wait, 1)
            .expect("the fallback reaches two blocks");
        let region = config.storage().region_size_bytes();
        assert!(
            region >= floor && region.is_power_of_two(),
            "{disk} {block}"
        );
        // The fallback takes the largest Region that fits, starting from the preferred one.
        let preferred = region_bytes(disk, block as u64);
        assert!(preferred >= 1 << 20);
        let mut larger = region * 2;
        while larger <= preferred {
            assert!(
                tier(memory).config_with_region(wait, 1, larger).is_err(),
                "{disk} {block} {larger}"
            );
            larger *= 2;
        }
        if two_blocks {
            assert_eq!(region, floor, "{disk} {block}");
        }
    }
}

/// Opens a cache whose tiers are shaped for a host with `parallelism` threads.
fn open_shaped(
    dir: &Path,
    settings: &CacheSettings,
    parallelism: usize,
    inner: Arc<LocalFileStore>,
) -> CachingObjectStore {
    let host = goose_ir::GlobalContext::isolated()
        .parallelism(parallelism)
        .build();
    let configs = settings.configs_for(parallelism).unwrap();
    CachingObjectStore::open_configured(host, dir, settings, configs, inner).unwrap()
}

/// Reads every block of `key` through the scan tier and a footer through the metadata
/// tier, checking each against `bytes`.
async fn read_all_blocks(cache: &CachingObjectStore, key: &str, bytes: &[u8], block: usize) {
    for (i, expected) in bytes.chunks(block).enumerate() {
        let got = cache
            .get_range(key, (i * block) as u64, expected.len())
            .await
            .unwrap();
        assert_eq!(got.as_ref(), expected, "block {i}");
        // One block at a time, so no fill is dropped for want of refill capacity.
        cache.wait_for_scan_refills().await;
    }
    let footer = cache
        .get_with_hint(key, bytes.len() as u64 - 64, 64, CacheHint::HotMetadata)
        .await
        .unwrap();
    assert_eq!(footer.as_ref(), &bytes[bytes.len() - 64..]);
    cache.wait_for_scan_refills().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn enlarged_regions_and_several_append_shards_survive_warm_reopen_and_geometry_changes() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("data");
    let key = path.to_string_lossy().into_owned();
    let shaped = |block: usize| CacheSettings {
        cache_dir: None,
        cache_dir_detected: false,
        cache_disk_bytes: 96 << 20,
        cache_memory_bytes: 192 << 20,
        cache_l1_bytes: 24 << 20,
        cache_block_bytes: block,
    };
    let first = shaped(1 << 20);
    let mut bytes = vec![0; 12 << 20];
    for (i, chunk) in bytes.chunks_mut(first.cache_block_bytes).enumerate() {
        chunk.fill(i as u8 + 1);
    }
    std::fs::write(&path, &bytes).unwrap();
    // The scan tier writes Regions of two 1 MiB blocks through several append shards.
    let (_, scan) = first.configs_for(64).unwrap();
    assert_eq!(scan.storage().region_size_bytes(), 2 << 20);
    assert!(scan.runtime().append_shards > 1, "{:?}", scan.runtime());
    let inner = Arc::new(LocalFileStore::default());

    let cache = open_shaped(&dir, &first, 64, inner.clone());
    read_all_blocks(&cache, &key, &bytes, first.cache_block_bytes).await;
    let fetched = inner.metrics_ref().snapshot().get_requests;
    assert!(fetched > 0);
    cache.close_warm().await.unwrap();
    drop(cache);

    // The same geometry reopens warm: every block is served from disk.
    let warm = open_shaped(&dir, &first, 64, inner.clone());
    read_all_blocks(&warm, &key, &bytes, first.cache_block_bytes).await;
    assert_eq!(inner.metrics_ref().snapshot().get_requests, fetched);
    let stats = warm.stats().unwrap();
    assert_eq!(stats.startup_mode, "Warm");
    assert!(stats.l2_hits >= 12, "{stats:?}");
    warm.close_warm().await.unwrap();
    drop(warm);

    // Larger blocks and fewer threads change both Region size and append shards. The old
    // files are reformatted instead of failing the open or serving stale geometry.
    let second = shaped(2 << 20);
    let (_, scan) = second.configs_for(32).unwrap();
    assert_eq!(scan.storage().region_size_bytes(), 4 << 20);
    let changed = open_shaped(&dir, &second, 32, inner.clone());
    read_all_blocks(&changed, &key, &bytes, second.cache_block_bytes).await;
    let refetched = inner.metrics_ref().snapshot().get_requests;
    assert!(refetched > fetched, "a changed geometry starts cold");
    changed.close_warm().await.unwrap();
    drop(changed);

    // The new geometry is itself warm on the next open.
    let warm = open_shaped(&dir, &second, 32, inner.clone());
    read_all_blocks(&warm, &key, &bytes, second.cache_block_bytes).await;
    assert_eq!(inner.metrics_ref().snapshot().get_requests, refetched);
    assert_eq!(warm.stats().unwrap().startup_mode, "Warm");
    warm.close_warm().await.unwrap();
    drop(warm);
    std::fs::remove_dir_all(dir).unwrap();
}

mod origins_tests {
    use std::sync::Arc;

    use goose_io::LocalFileStore;
    use goose_io::ObjectStore;
    use goose_io::test_utils::caching::origins::*;
    use goose_io::test_utils::object_store::ObjectStoreMetricsTestExt;

    #[test]
    fn shared_meter_survives_parallel_reads_resets_and_last_detach() {
        let store: Arc<dyn ObjectStore> = Arc::new(LocalFileStore::default());
        let meter = store.metrics().unwrap();
        let origins = CacheOrigins::default();
        meter.record_timed_get(7, fastant::Instant::now());
        origins.attach(&store);
        origins.attach(&store);
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| {
                    for _ in 0..100 {
                        meter.record_timed_get(11, fastant::Instant::now());
                    }
                });
            }
            scope.spawn(|| meter.reset());
        });
        origins.detach(&store);
        assert_eq!(origins.totals(), (400, 4400));
        meter.record_timed_get(23, fastant::Instant::now());
        origins.detach(&store);
        meter.reset();
        origins.attach(&store);
        assert_eq!(origins.totals(), (401, 4423));
        origins.detach(&store);
    }
}
