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

use std::io;
use std::io::BufRead;
use std::io::Read;
use std::io::Seek;
use std::io::SeekFrom;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use arrow_array::ArrayRef;
use arrow_array::Int64Array;
use arrow_array::RecordBatch;
use bytes::Bytes;
use goose_io::BoxFuture;
use goose_io::ByteRange;
use goose_io::CacheHint;
use goose_io::CacheSettings;
use goose_io::CachingObjectStore;
use goose_io::IoError;
use goose_io::LocationPolicy;
use goose_io::ObjectReadMetadata;
use goose_io::ObjectStore;
use goose_io::credentials::StorageCredentials;
use goose_io::test_utils::cached_reader::*;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_lakehouse::secrets::SecretRegistry;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;
use parquet::arrow::ArrowWriter;
use parquet::errors::ParquetError;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::FileReader;
use parquet::file::reader::Length;
use parquet::file::reader::SerializedFileReader;

struct ProbeStore {
    data: Bytes,
    heads: AtomicUsize,
    gets: AtomicUsize,
    auth_checks: AtomicUsize,
    deny: bool,
    short: bool,
    stall: bool,
    version: AtomicU64,
    change_version_on_get: bool,
    context: Option<Arc<GlobalContext>>,
}

impl Default for ProbeStore {
    fn default() -> Self {
        Self {
            data: Bytes::from_static(b"abcdef"),
            heads: 0.into(),
            gets: 0.into(),
            auth_checks: 0.into(),
            deny: false,
            short: false,
            stall: false,
            version: 7.into(),
            change_version_on_get: false,
            context: None,
        }
    }
}

impl ObjectStore for ProbeStore {
    fn authorize_read(&self, _: &str) -> exn::Result<(), IoError> {
        self.auth_checks.fetch_add(1, Ordering::Relaxed);
        if self.deny {
            exn::bail!(IoError::access_denied("Read denied by fixture"));
        }
        Ok(())
    }

    fn version_lease_ttl(&self, _: &str) -> Option<Duration> {
        Some(Duration::from_secs(60))
    }

    fn version<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, u64)>, IoError>> {
        Box::pin(async move {
            let length = self.file_len(key).await?;
            Ok(Some((length, self.version.load(Ordering::Relaxed))))
        })
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async move {
            self.authorize_read(key)?;
            self.heads.fetch_add(1, Ordering::Relaxed);
            Ok(self.data.len() as u64)
        })
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            self.authorize_read(key)?;
            self.gets.fetch_add(1, Ordering::Relaxed);
            if self.change_version_on_get {
                self.version.fetch_add(1, Ordering::Relaxed);
            }
            tokio::task::yield_now().await;
            if let Some(context) = &self.context {
                assert!(Arc::ptr_eq(context, &GlobalContext::current()));
            }
            if self.stall {
                std::future::pending::<()>().await;
            }
            let start = start as usize;
            let end = start
                + if self.short {
                    len.saturating_sub(1)
                } else {
                    len
                };
            if end > self.data.len() {
                exn::bail!(IoError::transport("Fixture cannot satisfy range"));
            }
            Ok(self.data.slice(start..end))
        })
    }
}

#[test]
fn synchronous_metadata_and_reads_share_a_success_counter() {
    let store = Arc::new(ProbeStore::default());
    let counter = Arc::new(AtomicU64::new(5));
    let reader =
        CachedObjectReader::new(store.clone(), "fixture").with_shared_bytes_read(counter.clone());
    assert_eq!(store.heads.load(Ordering::Relaxed), 0);
    assert_eq!(reader.file_len_sync().unwrap(), 6);
    assert_eq!(reader.version_sync().unwrap(), Some((6, 7)));
    assert_eq!(
        reader.file_metadata_sync().unwrap(),
        ObjectReadMetadata {
            length: 6,
            version: Some(7),
        }
    );
    let ranges = [
        ByteRange::new(3, 2),
        ByteRange::new(u64::MAX, 0),
        ByteRange::new(0, 2),
        ByteRange::new(3, 2),
    ];
    assert_eq!(
        reader.read_ranges_sync(&ranges).unwrap(),
        [b"de".as_slice(), b"", b"ab", b"de"].map(Bytes::from_static)
    );
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    assert_eq!(reader.clone().read_all_sync().unwrap(), "abcdef");
    assert_eq!(reader.bytes_read(), 17);
    assert_eq!(counter.load(Ordering::Relaxed), 17);
}

#[test]
fn zero_reads_authorize_and_invalid_requests_leave_counters_unchanged() {
    let store = Arc::new(ProbeStore {
        deny: true,
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "fixture");
    for result in [
        reader.read_range_sync(u64::MAX, 0).map(|_| ()),
        reader.read_ranges_sync(&[]).map(|_| ()),
        reader
            .read_ranges_sync(&[ByteRange::new(u64::MAX, 0)])
            .map(|_| ()),
    ] {
        assert_eq!(result.unwrap_err().code, ErrorCode::AccessDenied);
    }
    assert_eq!(store.auth_checks.load(Ordering::Relaxed), 3);
    assert_eq!(
        reader.read_range_sync(u64::MAX, 1).unwrap_err().code,
        ErrorCode::Overflow
    );
    assert_eq!(
        reader
            .read_ranges_sync(&[ByteRange::new(0, usize::MAX), ByteRange::new(0, 1)])
            .unwrap_err()
            .code,
        ErrorCode::Overflow
    );
    assert_eq!(reader.bytes_read(), 0);
    assert_eq!(store.gets.load(Ordering::Relaxed), 0);
    assert_eq!(store.heads.load(Ordering::Relaxed), 0);
}

#[test]
fn zero_byte_object_read_uses_metadata_and_authorization_without_a_get() {
    let store = Arc::new(ProbeStore {
        data: Bytes::new(),
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "empty");
    assert!(reader.read_all_sync().unwrap().is_empty());
    assert_eq!(store.heads.load(Ordering::Relaxed), 1);
    assert_eq!(store.gets.load(Ordering::Relaxed), 0);
    assert_eq!(reader.bytes_read(), 0);
}

#[test]
fn short_reads_and_full_read_caps_do_not_count_successful_bytes() {
    let store = Arc::new(ProbeStore {
        short: true,
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "fixture").with_read_options(ReadOptions {
        max_read_all_bytes: Some(5),
        ..Default::default()
    });
    assert_eq!(
        reader.read_all_sync().unwrap_err().code,
        ErrorCode::InvalidSql
    );
    assert_eq!(store.heads.load(Ordering::Relaxed), 1);
    assert_eq!(store.gets.load(Ordering::Relaxed), 0);
    assert_eq!(
        reader.read_range_sync(0, 3).unwrap_err().code,
        ErrorCode::Transport
    );
    assert_eq!(
        reader
            .read_ranges_sync(&[ByteRange::new(0, 2), ByteRange::new(3, 1)])
            .unwrap_err()
            .code,
        ErrorCode::Transport
    );
    assert_eq!(reader.bytes_read(), 0);
}

#[tokio::test]
async fn async_captures_caller_context_and_budget_before_poll() {
    let context = GlobalContext::isolated().build();
    let store = Arc::new(ProbeStore {
        context: Some(context.clone()),
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "fixture");
    let budget = ScanByteBudget::new(Some(2));
    let deferred = {
        let _context = context.enter();
        let _budget = budget.enter();
        reader.read_range(0, 2)
    };
    assert_eq!(deferred.await.unwrap(), "ab");
    assert_eq!(budget.remaining(), Some(0));
    let denied = {
        let _context = context.enter();
        let _budget = budget.enter();
        reader.read_all()
    };
    assert_eq!(denied.await.unwrap_err().code, ErrorCode::QuotaExceeded);
    assert_eq!(store.heads.load(Ordering::Relaxed), 1);
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn current_thread_sync_bridge_inherits_runtime_context_and_budget() {
    let context = GlobalContext::isolated().build();
    let store = Arc::new(ProbeStore {
        context: Some(context.clone()),
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "fixture");
    let _context = context.enter();
    let ambient = ScanByteBudget::new(Some(1));
    let _budget = ambient.enter();
    assert_eq!(reader.read_range_sync(1, 1).unwrap(), "b");
    assert_eq!(ambient.remaining(), Some(0));
    assert_eq!(
        reader.read_range_sync(0, 1).unwrap_err().code,
        ErrorCode::QuotaExceeded
    );
    let explicit = ScanByteBudget::new(Some(3));
    let reader = reader.with_scan_byte_budget(explicit.clone());
    assert_eq!(reader.read_range_sync(2, 3).unwrap(), "cde");
    assert_eq!(explicit.remaining(), Some(0));
    let reader = reader.without_scan_byte_budget();
    assert_eq!(reader.read_all_sync().unwrap(), "abcdef");
    assert_eq!(reader.bytes_read(), 10);
    assert_eq!(store.gets.load(Ordering::Relaxed), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_thread_runtime_supports_sync_and_async_variants() {
    let reader = CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture");
    assert_eq!(reader.file_len().await.unwrap(), 6);
    assert_eq!(reader.version().await.unwrap(), Some((6, 7)));
    assert_eq!(reader.file_metadata().await.unwrap().length, 6);
    let pair = [ByteRange::new(2, 2), ByteRange::new(0, 1)];
    assert_eq!(
        reader.read_ranges(&pair).await.unwrap(),
        vec![Bytes::from_static(b"cd"), Bytes::from_static(b"a")]
    );
    assert_eq!(reader.read_range_sync(1, 3).unwrap(), "bcd");
}

#[tokio::test]
async fn expired_and_inflight_deadlines_cancel_reads() {
    let store = Arc::new(ProbeStore {
        stall: true,
        ..Default::default()
    });
    let reader = CachedObjectReader::new(store.clone(), "fixture");
    let budget = ScanByteBudget::new(Some(5));
    let context = GlobalContext::isolated().unix_micros(10).build();
    let deferred = {
        let _context = context.enter();
        let _budget = budget.enter();
        let _deadline = QueryDeadline::after_ms(Some(0)).enter();
        assert_eq!(
            reader.read_range_sync(u64::MAX, 1).unwrap_err().code,
            ErrorCode::Overflow
        );
        assert_eq!(
            reader.read_range_sync(0, 0).unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert_eq!(
            reader.file_len_sync().unwrap_err().code,
            ErrorCode::Cancelled
        );
        let pinned = reader.clone().with_pinned_metadata(ObjectReadMetadata {
            length: 6,
            version: Some(7),
        });
        assert_eq!(
            pinned.file_len_sync().unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert_eq!(
            pinned.version_sync().unwrap_err().code,
            ErrorCode::Cancelled
        );
        assert_eq!(
            pinned.file_metadata_sync().unwrap_err().code,
            ErrorCode::Cancelled
        );
        reader.read_range(0, 1)
    };
    assert_eq!(deferred.await.unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!(budget.remaining(), Some(5));
    assert_eq!(store.gets.load(Ordering::Relaxed), 0);
    assert_eq!(store.heads.load(Ordering::Relaxed), 0);
    assert_eq!(store.auth_checks.load(Ordering::Relaxed), 0);
    let stalled = {
        let _context = context.enter();
        let _budget = budget.enter();
        let _deadline = QueryDeadline::after_ms(Some(20)).enter();
        reader.read_range(0, 2)
    };
    assert_eq!(stalled.await.unwrap_err().code, ErrorCode::Cancelled);
    assert_eq!(budget.remaining(), Some(3));
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    assert_eq!(reader.bytes_read(), 0);
}

#[test]
fn stream_seeks_and_preserves_typed_budget_errors() {
    let store = Arc::new(ProbeStore::default());
    let budget = ScanByteBudget::new(Some(4));
    let reader = CachedObjectReader::new(store.clone(), "fixture")
        .with_scan_byte_budget(budget.clone())
        .with_read_options(ReadOptions {
            stream_buffer_bytes: 3,
            ..Default::default()
        });
    let mut stream = reader.stream().unwrap();
    assert_eq!(
        stream.seek(SeekFrom::Current(-1)).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(stream.fill_buf().unwrap(), b"abc");
    stream.consume(1);
    assert_eq!(stream.seek(SeekFrom::Current(1)).unwrap(), 2);
    assert_eq!(stream.fill_buf().unwrap(), b"c");
    assert_eq!(stream.stream_position().unwrap(), 2);
    assert_eq!(stream.seek(SeekFrom::End(-2)).unwrap(), 4);
    assert_eq!(stream.fill_buf().unwrap(), b"e");
    let mut byte = [0];
    stream.read_exact(&mut byte).unwrap();
    assert_eq!(byte, *b"e");
    let error = stream.read(&mut byte).unwrap_err();
    assert_eq!(
        error
            .get_ref()
            .unwrap()
            .downcast_ref::<IoError>()
            .unwrap()
            .code,
        ErrorCode::QuotaExceeded
    );
    assert_eq!(store.gets.load(Ordering::Relaxed), 2);
    assert_eq!(reader.bytes_read(), 4);
    assert_eq!(budget.remaining(), Some(0));
    assert_eq!(stream.seek(SeekFrom::Start(12)).unwrap(), 12);
    assert_eq!(stream.read(&mut byte).unwrap(), 0);
}

#[test]
fn ambient_budget_survives_reader_creation_and_refreshes_for_an_active_query() {
    let captured = ScanByteBudget::new(Some(2));
    let reader = {
        let _budget = captured.enter();
        CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture")
    };
    assert_eq!(reader.read_range_sync(0, 1).unwrap(), "a");
    let active = ScanByteBudget::new(Some(3));
    let (mut stream, chunks) = {
        let _budget = active.enter();
        (reader.stream().unwrap(), reader.chunk_reader().unwrap())
    };
    assert_eq!(chunks.get_bytes(4, 2).unwrap(), "ef");
    assert_eq!(stream.fill_buf().unwrap(), b"a");
    assert_eq!(active.remaining(), Some(0));
    assert_eq!(captured.remaining(), Some(1));
    assert_eq!(reader.read_range_sync(1, 1).unwrap(), "b");
    assert_eq!(captured.remaining(), Some(0));
}

#[test]
fn unlimited_query_overrides_exhausted_captured_budget_and_refreshes_streams() {
    let tight = ScanByteBudget::new(Some(1));
    let reader = {
        let _scope = tight.enter();
        let reader = CachedObjectReader::new(Arc::new(ProbeStore::default()), "fixture");
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    assert!(ScanByteBudget::current_entered().is_none());
                    assert_eq!(reader.read_range_sync(0, 1).unwrap(), "a");
                    assert_eq!(
                        reader.read_range_sync(0, 1).unwrap_err().code,
                        ErrorCode::QuotaExceeded
                    );
                })
                .join()
                .unwrap();
        });
        reader
    };
    assert_eq!(tight.remaining(), Some(0));
    let (mut stream, chunk) = {
        let _scope = ScanByteBudget::new(None).enter();
        assert!(ScanByteBudget::current_entered().is_some());
        assert_eq!(reader.read_all_sync().unwrap(), "abcdef");
        (reader.stream().unwrap(), reader.chunk_reader().unwrap())
    };
    std::thread::scope(|scope| {
        scope
            .spawn(move || {
                assert_eq!(stream.fill_buf().unwrap(), b"abcdef");
                assert_eq!(chunk.get_bytes(1, 2).unwrap(), "bc");
            })
            .join()
            .unwrap();
    });
    assert_eq!(
        reader.read_all_sync().unwrap_err().code,
        ErrorCode::QuotaExceeded
    );
}

#[test]
fn streams_and_chunks_reject_same_length_local_replacements() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("source");
    let replacement = dir.join("new");
    std::fs::write(&file, b"abcdef").unwrap();
    let reader = CachedObjectReader::open(file.to_str().unwrap(), Default::default())
        .unwrap()
        .with_read_options(ReadOptions {
            stream_buffer_bytes: 2,
            ..Default::default()
        });
    let mut stream = reader.stream().unwrap();
    let chunk = reader.chunk_reader().unwrap();
    assert_eq!(stream.fill_buf().unwrap(), b"ab");
    stream.consume(2);
    assert_eq!(chunk.get_bytes(0, 2).unwrap(), "ab");
    std::fs::write(&replacement, b"123456").unwrap();
    crate::replace_with_matching_times(&file, &replacement);
    let stream_failure = stream.fill_buf().unwrap_err();
    let ParquetError::External(chunk_failure) = chunk.get_bytes(2, 2).unwrap_err() else {
        panic!("expected a typed chunk error");
    };
    assert_eq!(
        stream_failure
            .get_ref()
            .unwrap()
            .downcast_ref::<IoError>()
            .unwrap()
            .code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        chunk_failure.downcast_ref::<IoError>().unwrap().code,
        ErrorCode::CasConflict
    );
    assert_eq!(reader.read_all_sync().unwrap(), "123456");
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn pinned_cache_fill_rejects_version_changes_without_unpinned_fallback() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let store = Arc::new(ProbeStore {
        change_version_on_get: true,
        ..Default::default()
    });
    let cache = Arc::new(
        CachingObjectStore::open(&dir, &cache_settings(), store.clone())
            .await
            .unwrap(),
    );
    let reader = CachedObjectReader::new(cache.clone(), "fixture");
    let metadata = reader.file_metadata().await.unwrap();
    let reader = reader.with_pinned_metadata(metadata);
    assert_eq!(
        reader.read_all().await.unwrap_err().code,
        ErrorCode::CasConflict
    );
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    assert_eq!(
        reader.read_range(0, 1).await.unwrap_err().code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        reader.read_range(5, 2).await.unwrap_err().code,
        ErrorCode::CasConflict
    );
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    assert!(reader.read_range(6, 0).await.unwrap().is_empty());
    assert_eq!(
        reader.read_range(7, 0).await.unwrap_err().code,
        ErrorCode::CasConflict
    );
    assert_eq!(
        reader
            .read_ranges(&[ByteRange::new(0, 1), ByteRange::new(7, 0)])
            .await
            .unwrap_err()
            .code,
        ErrorCode::CasConflict
    );
    drop(reader);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn coalesced_hints_open_separate_cache_tiers_and_full_reads_reuse_the_lease() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    let store = Arc::new(ProbeStore::default());
    let cache = Arc::new(
        CachingObjectStore::open(&dir, &cache_settings(), store.clone())
            .await
            .unwrap(),
    );
    let reader = CachedObjectReader::new(cache.clone(), "fixture");
    assert!(reader.read_range(u64::MAX, 0).await.unwrap().is_empty());
    assert_eq!(cache.stats().unwrap().startup_mode, "Unopened");
    assert_eq!(store.heads.load(Ordering::Relaxed), 0);
    let ranges = [ByteRange::new(2, 1), ByteRange::new(0, 2)];
    for _ in 0..2 {
        assert_eq!(
            reader
                .read_ranges_with_hint(&ranges, CacheHint::HotMetadata)
                .await
                .unwrap(),
            vec![Bytes::from_static(b"c"), Bytes::from_static(b"ab")]
        );
    }
    assert!(dir.join("metadata.cache").exists());
    assert!(!dir.join("blocks.cache").exists());
    assert_eq!(store.gets.load(Ordering::Relaxed), 1);
    // The cache verifies the stable version once after each origin fill.
    assert_eq!(store.heads.load(Ordering::Relaxed), 2);
    for _ in 0..2 {
        assert_eq!(reader.read_all().await.unwrap(), "abcdef");
    }
    assert!(dir.join("blocks.cache").exists());
    assert_eq!(store.gets.load(Ordering::Relaxed), 2);
    // Pinned fills check the origin before and after the GET, then lease the metadata.
    assert_eq!(store.heads.load(Ordering::Relaxed), 4);
    assert_eq!(reader.bytes_read(), 18);
    cache.close_warm().await.unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn local_public_constructor_leaves_process_cache_unopened() {
    let context = GlobalContext::isolated().build();
    let _context = context.enter();
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir(&dir).unwrap();
    let local = dir.join("fixture");
    std::fs::write(&local, b"local").unwrap();
    let cache_dir = dir.join("cache");
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let _host = host.enter();
    let cache = Arc::new(
        CachingObjectStore::open_for_host(
            Arc::clone(&host),
            &cache_dir,
            &cache_settings(),
            Arc::new(ProbeStore::default()),
        )
        .await
        .unwrap(),
    );
    let io = goose_io::IoGlobalContext::of(&host);
    goose_io::caching::install_process_cache_in(&io, cache.clone()).unwrap();
    let reader = goose_lakehouse::open_cached_reader_with_secrets(
        local.to_str().unwrap(),
        &SecretRegistry::default(),
        &LocationPolicy::confined(vec![dir.canonicalize().unwrap()]),
        true,
    )
    .unwrap();
    assert_eq!(reader.read_all().await.unwrap(), "local");
    let (len, version) = reader.version().await.unwrap().unwrap();
    assert_eq!(
        reader.file_metadata().await.unwrap(),
        ObjectReadMetadata {
            length: len,
            version: Some(version)
        }
    );
    assert_eq!(reader.bytes_read(), 5);
    let stats = cache.stats().unwrap();
    assert_eq!(stats.startup_mode, "Unopened");
    assert_eq!(stats.peak_disk_bytes, 0);
    assert!(!cache_dir.exists());
    goose_io::caching::close_process_cache_in(&io)
        .await
        .unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

fn cache_settings() -> CacheSettings {
    CacheSettings {
        cache_disk_bytes: 32 << 20,
        cache_l1_bytes: 2 << 20,
        cache_memory_bytes: 96 << 20,
        ..Default::default()
    }
}

#[test]
fn constructor_checks_location_and_debug_redacts() {
    let confined = LocationPolicy::confined(Vec::new());
    for denied in ["http://127.0.0.1/object", "/outside/root"] {
        let credentials = StorageCredentials::default().with_location_policy(confined.clone());
        assert_eq!(
            CachedObjectReader::open(denied, credentials)
                .unwrap_err()
                .code,
            ErrorCode::AccessDenied
        );
    }
    let reader = CachedObjectReader::new(
        Arc::new(ProbeStore::default()),
        "https://fixture-user:fixture-password@example.test/path?fixture-query#fixture-fragment",
    );
    let debug = format!("{reader:?}");
    assert!(debug.contains("https://example.test/path"));
    assert!(!debug.contains("fixture-"));
    assert!(
        CachedObjectReader::open(
            "https://example.test/object?signature=fixture",
            StorageCredentials::default()
        )
        .is_ok()
    );
}

#[test]
fn parquet_can_decode_with_the_cached_chunk_reader() {
    let batch = RecordBatch::try_from_iter([(
        "value",
        Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
    )])
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let data = Bytes::from(writer.into_inner().unwrap());
    let reader = CachedObjectReader::new(
        Arc::new(ProbeStore {
            data: data.clone(),
            ..Default::default()
        }),
        "fixture",
    );
    let chunks = reader.chunk_reader().unwrap();
    assert_eq!(chunks.len(), data.len() as u64);
    assert_eq!(chunks.get_bytes(0, 4).unwrap(), "PAR1");
    assert!(matches!(
        chunks.get_bytes(chunks.len(), 1),
        Err(ParquetError::EOF(_))
    ));
    let parquet = SerializedFileReader::new(chunks).unwrap();
    assert_eq!(parquet.metadata().file_metadata().num_rows(), 3);
    assert_eq!(parquet.get_row_iter(None).unwrap().count(), 3);
}
