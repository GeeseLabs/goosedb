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
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use bytes::Bytes;
use goose_io::BoxFuture;
use goose_io::ByteRange;
use goose_io::CacheSettings;
use goose_io::CoalesceOptions;
use goose_io::IoError;
use goose_io::ObjectStore;
use goose_io::SpillSpaceReclaimer;
use goose_io::caching::CacheHint;
use goose_io::caching::CachingObjectStore;
use goose_io::caching::close_process_cache;
use goose_io::caching::install_process_cache;
use goose_io::websocket::WsRole;
use goose_io::websocket::WsStream;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use tempfile::TempDir;

struct MemoryOrigin {
    data: Bytes,
    version: u64,
    gets: AtomicU64,
}

impl MemoryOrigin {
    fn new(data: Vec<u8>) -> Self {
        Self {
            data: Bytes::from(data),
            version: 42,
            gets: AtomicU64::new(0),
        }
    }
}

impl ObjectStore for MemoryOrigin {
    fn version<'a>(
        &'a self,
        _key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        let len = self.data.len() as u64;
        let ver = self.version;
        Box::pin(async move { Ok(Some((len, ver))) })
    }

    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = self.data.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let s = start as usize;
        let slice = self.data.slice(s..s + len);
        Box::pin(async move { Ok(slice) })
    }

    fn get_ranges_coalesced_with_hint<'a>(
        &'a self,
        _key: &'a str,
        ranges: &'a [ByteRange],
        _opts: CoalesceOptions,
        _hint: CacheHint,
    ) -> BoxFuture<'a, exn::Result<Vec<Bytes>, IoError>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        let out = ranges
            .iter()
            .map(|r| {
                let s = r.start as usize;
                self.data.slice(s..s + r.len)
            })
            .collect();
        Box::pin(async move { Ok(out) })
    }
}

fn compact_cache_settings() -> CacheSettings {
    CacheSettings {
        cache_dir: None,
        cache_dir_detected: false,
        cache_disk_bytes: 32 << 20,
        cache_memory_bytes: 64 << 20,
        cache_l1_bytes: 8 << 20,
        cache_block_bytes: 128 << 10,
    }
}

#[tokio::test]
async fn cache_open_failure_bypasses_to_origin_and_trips_circuit_breaker() {
    let tmp = TempDir::new().unwrap();
    // Create a regular file where the cache directory should live so `DirBuilder::create` fails
    // even when `cache_dir_detected == false` (explicit scratch/cache path on a broken volume).
    let blocker = tmp.path().join("blocked_cache_dir");
    std::fs::write(&blocker, b"not-a-directory").unwrap();

    let origin = Arc::new(MemoryOrigin::new(vec![0xAB; 4096]));
    let settings = compact_cache_settings();
    assert!(!settings.cache_dir_detected);

    let sim = goose_ir::runtime::SimRuntime::from_seed(7);
    let ctx = GlobalContext::builder_from_host()
        .simulation(Arc::clone(&sim))
        .build();
    ctx.scope(async move {
        let store = CachingObjectStore::open(&blocker, &settings, origin.clone())
            .await
            .unwrap()
            .with_circuit_breaker(2, Duration::from_secs(30));

        // Read 1: open fails -> transparently bypasses to origin, increments disk_errors to 1.
        let b1 = store
            .get_with_hint("obj/a", 0, 1024, CacheHint::HotMetadata)
            .await
            .expect("cache open failure must transparently fall back to origin");
        assert_eq!(b1.as_ref(), &vec![0xAB; 1024][..]);
        let s1 = store.stats().unwrap();
        assert_eq!(s1.disk_errors, 1);
        assert_eq!(s1.circuit_breaker_trips, 0);
        assert!(!s1.circuit_breaker_open);
        assert!(s1.bypasses >= 1);

        // Read 2: second consecutive open failure trips the circuit breaker open.
        let b2 = store
            .get_with_hint("obj/a", 0, 1024, CacheHint::HotMetadata)
            .await
            .expect("second open failure must also bypass to origin");
        assert_eq!(b2.as_ref(), &vec![0xAB; 1024][..]);
        let s2 = store.stats().unwrap();
        assert_eq!(s2.disk_errors, 2);
        assert_eq!(s2.circuit_breaker_trips, 1);
        assert!(s2.circuit_breaker_open);
        assert!(store.is_circuit_breaker_open());

        // Read 3 while circuit breaker is open: short-circuits directly to origin without retrying
        // open.
        let b3 = store
            .get_with_hint("obj/a", 0, 1024, CacheHint::HotMetadata)
            .await
            .expect("open circuit breaker must bypass to origin");
        assert_eq!(b3.as_ref(), &vec![0xAB; 1024][..]);
        let s3 = store.stats().unwrap();
        assert_eq!(
            s3.disk_errors, 2,
            "open circuit breaker must not re-attempt failing disk open during cooldown"
        );
        assert!(s3.bypasses > s2.bypasses);
        assert_eq!(origin.gets.load(Ordering::Relaxed), 3);

        // Advancing virtual clock past cooldown allows one half-open probe; a single failure on
        // that probe immediately re-opens the breaker for another full cooldown window.
        sim.advance_to(31_000_000_000);
        assert!(!store.is_circuit_breaker_open());
        let b4 = store
            .get_with_hint("obj/a", 0, 1024, CacheHint::HotMetadata)
            .await
            .expect("failed half-open probe must still bypass to origin");
        assert_eq!(b4.as_ref(), &vec![0xAB; 1024][..]);
        let s4 = store.stats().unwrap();
        assert_eq!(s4.disk_errors, 3);
        assert_eq!(
            s4.circuit_breaker_trips, 2,
            "failed half-open probe must immediately re-open the breaker without waiting for full threshold"
        );
        assert!(store.is_circuit_breaker_open());

        // Read 5 during the re-opened cooldown short-circuits without touching disk again.
        let b5 = store
            .get_with_hint("obj/a", 0, 1024, CacheHint::HotMetadata)
            .await
            .unwrap();
        assert_eq!(b5.as_ref(), &vec![0xAB; 1024][..]);
        assert_eq!(store.stats().unwrap().disk_errors, 3);
    })
    .await;
}

#[tokio::test]
async fn cache_spill_space_reclaimer_suspends_and_resumes_fills() {
    let tmp = TempDir::new().unwrap();
    let cache_dir = tmp.path().join("cache");
    let origin = Arc::new(MemoryOrigin::new(vec![0xCD; 8192]));
    let settings = compact_cache_settings();

    let ctx = GlobalContext::builder_from_host().build();
    ctx.scope(async move {
        let store = Arc::new(
            CachingObjectStore::open(&cache_dir, &settings, origin.clone())
                .await
                .unwrap()
                .with_device_id(777),
        );
        install_process_cache(Arc::clone(&store)).unwrap();

        // Unrelated device pressure must not suspend fills on device 777.
        store.suspend_fills(888);
        assert!(!store.fills_suspended());

        // Matching device pressure suspends cache fills while keeping origin reads working.
        store.suspend_fills(777);
        assert!(store.fills_suspended());
        assert!(store.stats().unwrap().fills_suspended);

        let r1 = store
            .get_with_hint("obj/reclaim", 0, 2048, CacheHint::HotMetadata)
            .await
            .unwrap();
        assert_eq!(r1.len(), 2048);
        let r2 = store
            .get_with_hint("obj/reclaim", 0, 2048, CacheHint::HotMetadata)
            .await
            .unwrap();
        assert_eq!(r2.len(), 2048);
        assert_eq!(
            origin.gets.load(Ordering::Relaxed),
            2,
            "suspended fills must bypass writing to cache so second read still goes to origin"
        );

        let outcome = store.reclaim(777, 1024).unwrap();
        assert_eq!(outcome.reclaimed_bytes, 0);

        // Resuming fills restores normal cache population.
        store.resume_fills(777);
        assert!(!store.fills_suspended());
        let _ = store
            .get_with_hint("obj/reclaim", 0, 2048, CacheHint::HotMetadata)
            .await
            .unwrap();
        let gets_after_fill = origin.gets.load(Ordering::Relaxed);
        let r4 = store
            .get_with_hint("obj/reclaim", 0, 2048, CacheHint::HotMetadata)
            .await
            .unwrap();
        assert_eq!(r4.as_ref(), &vec![0xCD; 2048][..]);
        assert_eq!(
            origin.gets.load(Ordering::Relaxed),
            gets_after_fill,
            "resumed fills must populate cache and serve subsequent reads from cache"
        );

        close_process_cache().await.unwrap();
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn ws_read_message_timeout_detects_silent_half_open_peer() {
    let (_peer, local) = tokio::io::duplex(1024);
    let mut ws = WsStream::new(local, WsRole::Client, Vec::new());
    let err = ws
        .read_message_timeout(64 * 1024, Duration::from_secs(30))
        .await
        .expect_err("silent peer must trigger WebSocket read timeout");
    assert_eq!(err.code, ErrorCode::Timeout);
}
