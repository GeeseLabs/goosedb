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

use std::io::Read;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::task::Context;
use std::task::Poll;
use std::time::Duration;

use goose_io::IoError;
use goose_io::load_parquet_metadata_from_store;
use goose_io::object_store::*;
use goose_io::test_utils::global::IoGlobalContextTestExt;
use goose_io::test_utils::object_store::AsyncTokenBucket;
use goose_io::test_utils::object_store::*;
use goose_io::test_utils::parquet_reader::load_parquet_metadata_from_store_with_len;
use goose_ir::ErrorCode;
use goose_parquet::metadata::PARQUET_FOOTER_PREFETCH_BYTES;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::reader::FileReader;
use parquet::file::reader::SerializedFileReader;

use crate::unit::request_log;

struct MemObjectStore {
    data: Bytes,
    metrics: ObjectStoreMetrics,
}

impl ObjectStore for MemObjectStore {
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
        let data = self.data.clone();
        Box::pin(async move {
            self.metrics.get_requests.fetch_add(1, Ordering::Relaxed);
            self.metrics
                .bytes_requested
                .fetch_add(len as u64, Ordering::Relaxed);
            self.metrics
                .bytes_transferred
                .fetch_add(len as u64, Ordering::Relaxed);
            let s = start as usize;
            let e = s + len;
            if e > data.len() {
                exn::bail!(IoError::transport("out of bounds"));
            }
            Ok(data.slice(s..e))
        })
    }

    fn metrics(&self) -> Option<&ObjectStoreMetrics> {
        Some(&self.metrics)
    }
}

#[test]
fn small_column_header_and_body_share_one_exact_range() {
    let store = Arc::new(MemObjectStore {
        data: Bytes::from_static(b"0123456789abcdef"),
        metrics: ObjectStoreMetrics::default(),
    });
    let reader = goose_io::CachedChunkReader::new(
        goose_io::CachedObjectReader::new(store.clone(), "test").without_scan_byte_budget(),
        16,
    )
    .with_small_chunks([ByteRange::new(3, 5)].into_iter());
    let mut header = [0; 1];
    reader.get_read(3).unwrap().read_exact(&mut header).unwrap();
    assert_eq!(&header, b"3");
    assert_eq!(reader.clone().get_bytes(4, 4).unwrap().as_ref(), b"4567");
    assert_eq!(store.metrics.get_requests.load(Ordering::Relaxed), 1);
    assert_eq!(store.metrics.bytes_transferred.load(Ordering::Relaxed), 5);
    assert_eq!(reader.get_bytes(7, 3).unwrap().as_ref(), b"789");
    let mut tail = Vec::new();
    reader.get_read(7).unwrap().read_to_end(&mut tail).unwrap();
    assert_eq!(tail, b"789abcdef");
}

struct ShortReadStore {
    len: u64,
}

impl ObjectStore for ShortReadStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(self.len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move { Ok(Bytes::from(vec![0; len.saturating_sub(1)])) })
    }
}

#[test]
fn short_stripes_and_footers_return_errors() {
    let store: Arc<dyn ObjectStore> = Arc::new(ShortReadStore { len: 128 });
    let key = "virtual.parquet";
    for stripe_size_bytes in [0, 16] {
        assert!(
            io_runtime()
                .block_on(store.get_ranges_coalesced(
                    key,
                    &[ByteRange::new(0, 64)],
                    CoalesceOptions {
                        stripe_size_bytes,
                        ..Default::default()
                    },
                ))
                .is_err()
        );
    }
    assert!(load_parquet_metadata_from_store(&store, key).is_err());
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: Bytes::from_static(b"PAR1\x20\x00\x00\x00PAR1"),
        metrics: ObjectStoreMetrics::new(),
    });
    let error = load_parquet_metadata_from_store(&store, key).unwrap_err();
    assert!(error.message.contains("exceeds file size"), "{error}");
}

#[test]
fn valid_footer_larger_than_the_initial_tail_is_read_in_two_ranges() {
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let metadata_value = "x".repeat(100_000);
    let properties = Arc::new(
        WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue::new(
                "large".into(),
                metadata_value.clone(),
            )]))
            .build(),
    );
    let data = SerializedFileWriter::new(Vec::new(), schema, properties)
        .unwrap()
        .into_inner()
        .unwrap();
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.into(),
        metrics: ObjectStoreMetrics::new(),
    });
    let (_, metadata) = load_parquet_metadata_from_store(&store, "large.parquet").unwrap();
    let entries = metadata.file_metadata().key_value_metadata().unwrap();
    assert_eq!(entries[0].value.as_deref(), Some(metadata_value.as_str()));
    assert_eq!(store.metrics().unwrap().snapshot().get_requests, 2);
}

#[test]
fn cancelled_request_preserves_live_metrics_across_reset() {
    use std::task::Context;
    use std::task::Waker;

    let store = SimulatedObjectStore::new(SimulatedObjectStoreConfig {
        ttfb_ms: 60_000.0,
        enable_cache: false,
        ..Default::default()
    });
    let metrics = store.metrics().unwrap();
    io_runtime().block_on(async {
        let mut read = store.get_range("virtual.parquet", 0, 32);
        assert!(
            read.as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(metrics.snapshot().inflight_current, 1);
        assert_eq!(metrics.snapshot().bytes_transferred, 0);

        metrics.reset();
        assert_eq!(metrics.snapshot().inflight_current, 1);
        drop(read);
        assert_eq!(metrics.snapshot().inflight_current, 0);
        assert_eq!(metrics.snapshot().bytes_transferred, 0);

        let limiter = AsyncTokenBucket::new(1.0);
        let mut next = std::pin::pin!(limiter.transfer(1));
        {
            let mut transfer = std::pin::pin!(limiter.transfer(60_000_000));
            assert!(
                transfer
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            let mut middle = std::pin::pin!(limiter.transfer(60_000_000));
            assert!(
                middle
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            assert!(
                next.as_mut()
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
        }
        tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
    });
}

#[test]
fn test_plan_coalesced_spans_edges() {
    let opts = CoalesceOptions {
        max_gap_bytes: 100,
        max_coalesced_bytes: 500,
        stripe_size_bytes: 250,
    };

    // Empty input
    let (spans, req, savings) = plan_coalesced_spans(&[], opts).unwrap();
    assert!(spans.is_empty());
    assert_eq!(req, 0);
    assert_eq!(savings, 0);

    // Zero-length only
    let (spans, req, savings) =
        plan_coalesced_spans(&[ByteRange::new(10, 0), ByteRange::new(20, 0)], opts).unwrap();
    assert!(spans.is_empty());
    assert_eq!(req, 0);
    assert_eq!(savings, 0);

    // Unsorted + duplicate + adjacent + gap split + max_coalesced cap + oversized single range
    let ranges = vec![
        ByteRange::new(2000, 700), // idx 0: oversized (> 500), preserved intact
        ByteRange::new(150, 100),  // idx 1: [150..250) merges with [0..100) (gap=50 <= 100)
        ByteRange::new(0, 100),    // idx 2: [0..100)
        ByteRange::new(150, 100),  // idx 3: duplicate of idx 1
        ByteRange::new(500, 100),  // idx 4: gap=250 > 100 -> new span [500..600)
        ByteRange::new(650, 400),  // idx 5: gap=50 <= 100, but 1050-500=550 > 500 -> split!
        ByteRange::new(10, 0),     // idx 6: zero-len
    ];
    let (spans, req, savings) = plan_coalesced_spans(&ranges, opts).unwrap();
    assert_eq!(req, 700 + 100 + 100 + 100 + 100 + 400);
    assert_eq!(spans.len(), 4);
    assert_eq!((spans[0].start, spans[0].end), (0, 250));
    assert_eq!((spans[1].start, spans[1].end), (500, 600));
    assert_eq!((spans[2].start, spans[2].end), (650, 1050));
    assert_eq!((spans[3].start, spans[3].end), (2000, 2700));
    // 6 non-empty ranges merged into 4 spans => 2 saved
    assert_eq!(savings, 2);

    // Verify striping splits the oversized 700-byte span into 250 + 250 + 200
    let stripes = split_span_stripes(2000, 2700, 250);
    assert_eq!(stripes, vec![(2000, 250), (2250, 250), (2500, 200)]);
}

#[test]
fn test_default_trait_get_ranges_coalesced_and_striping_fidelity() {
    let payload: Vec<u8> = (0..4096usize)
        .map(|i| ((i * 31 + 7) & 0xff) as u8)
        .collect();
    let store = MemObjectStore {
        data: Bytes::from(payload.clone()),
        metrics: ObjectStoreMetrics::new(),
    };
    let opts = CoalesceOptions {
        max_gap_bytes: 64,
        max_coalesced_bytes: 1024,
        stripe_size_bytes: 256,
    };
    let ranges = vec![
        ByteRange::new(300, 400), // merges with [0..260) -> [0..700), striped across 3 stripes!
        ByteRange::new(2000, 0),  // zero-len
        ByteRange::new(0, 260),   // starts at 0, straddles stripe 0/1 boundary at 256!
        ByteRange::new(300, 400), // duplicate
        ByteRange::new(1500, 600), // separate span [1500..2100), striped across 3 stripes!
    ];
    let out = io_runtime()
        .block_on(store.get_ranges_coalesced("mem", &ranges, opts))
        .unwrap();
    assert_eq!(out.len(), ranges.len());
    for (r, buf) in ranges.iter().zip(out.iter()) {
        let expected = &payload[r.start as usize..(r.start as usize + r.len)];
        assert_eq!(buf.as_ref(), expected);
    }
    let snap = store.metrics.snapshot();
    assert_eq!(snap.coalesced_ranges, 2); // 4 non-empty -> 2 spans
    assert_eq!(snap.striped_subrequests, 6); // 3 stripes + 3 stripes
    assert_eq!(snap.get_requests, 6);
}

#[test]
fn delegated_ranges_reuse_one_host_slot_without_double_charging() {
    struct Forward(goose_io::OpenDalObjectStore);
    impl ObjectStore for Forward {
        fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
            self.0.file_len(key)
        }
        fn get_range<'a>(
            &'a self,
            key: &'a str,
            start: u64,
            len: usize,
        ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
            self.0.get_range(key, start, len)
        }
    }
    let host = goose_ir::GlobalContext::builder_from_host().build();
    let io = Arc::new(goose_io::IoGlobalContext::default().with_io_concurrency(1));
    host.set_extension(io.clone());
    let _host = host.enter();
    let tenant = goose_ir::TenantTag::new("decorator", 1).unwrap();
    let _deadline = goose_vector::QueryDeadline::after_ms(Some(2000)).enter();
    let request = IoRequestContext::capture().with_tenant(tenant);
    let path = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::write(&path, b"abcdefghijklmnop").unwrap();
    let store = Arc::new(Forward(goose_io::OpenDalObjectStore::new()));
    let ranges = [ByteRange::new(0, 2), ByteRange::new(10, 2)];
    let data = {
        let io = Arc::clone(&io);
        let store = Arc::clone(&store);
        let key = path.to_str().unwrap().to_owned();
        run_io_with_request(request, async move {
            io.read(
                store.as_ref(),
                4,
                store.get_ranges_coalesced(
                    &key,
                    &ranges,
                    CoalesceOptions {
                        max_gap_bytes: 0,
                        ..Default::default()
                    },
                ),
            )
            .await
        })
        .unwrap()
    };
    assert_eq!(data, [Bytes::from_static(b"ab"), Bytes::from_static(b"kl")]);
    assert_eq!(store.0.metrics().unwrap().snapshot().get_requests, 2);
    assert_eq!(
        io.weighted_io
            .snapshot()
            .into_iter()
            .find(|row| row.tenant_id == "decorator")
            .unwrap()
            .completed_ops,
        1
    );
    assert_eq!(io.io_semaphore_ref().available_permits(), 1);
    std::fs::remove_file(path).unwrap();
}

#[tokio::test]
async fn sibling_reads_keep_separate_budgets_across_yields_and_stripes() {
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), b"abcdef").unwrap();
    let key = file.path().to_str().unwrap();
    let store = LocalFileStore::default();
    let read = async |len| {
        let budget = goose_vector::ScanByteBudget::tracked_for_host(
            goose_ir::GlobalContext::current(),
            None,
        );
        let ranges = [ByteRange::new(0, len)];
        query_read(&budget, Default::default(), async {
            tokio::task::yield_now().await;
            store
                .get_ranges_coalesced(
                    key,
                    &ranges,
                    CoalesceOptions {
                        stripe_size_bytes: 1,
                        ..Default::default()
                    },
                )
                .await
        })
        .await
        .unwrap();
        budget.s3_bytes_read()
    };
    assert_eq!(tokio::join!(read(2), read(5)), (2, 5));
}

#[tokio::test]
async fn cancelling_one_scan_drops_its_read_and_releases_the_slot() {
    use asyncband::semaphore::Semaphore;
    let flag = Arc::<AtomicBool>::default();
    let budget = goose_vector::ScanByteBudget::tracked_with_cancellation_for_host(
        goose_ir::GlobalContext::current(),
        None,
        Some(flag.clone()),
    );
    let slot = Semaphore::new(1);
    let held = slot.acquire(1).await;
    let deadline = goose_vector::QueryDeadline::default();
    let stage = budget.with_stage_limit(Some(1024));
    let read = query_read(&stage, deadline, async move {
        let _permit = held;
        std::future::pending::<exn::Result<(), IoError>>().await
    });
    tokio::pin!(read);
    tokio::select! {
        result = &mut read => panic!("read finished before cancellation: {result:?}"),
        () = tokio::task::yield_now() => {}
    }
    assert_eq!(slot.available_permits(), 0);
    flag.store(true, Ordering::Release);
    let error = tokio::time::timeout(Duration::from_secs(1), read)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(slot.available_permits(), 1);
    assert!(
        query_read(&budget, deadline, async { Ok(()) })
            .await
            .is_err()
    );
    let independent =
        goose_vector::ScanByteBudget::tracked_for_host(goose_ir::GlobalContext::current(), None);
    query_read(&independent, deadline, async {
        let _permit = slot.acquire(1).await;
        Ok(())
    })
    .await
    .unwrap();
}

/// Writes a small but not tiny Parquet object so length tests have room above and below.
fn write_rows(schema: Arc<parquet::schema::types::Type>) -> Vec<u8> {
    use parquet::file::writer::SerializedFileWriter;

    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    while let Some(mut column) = group.next_column().unwrap() {
        let values: Vec<i32> = (0..2_000).collect();
        column
            .typed::<parquet::data_type::Int32Type>()
            .write_batch(&values, None, None)
            .unwrap();
        column.close().unwrap();
    }
    group.close().unwrap();
    writer.into_inner().unwrap()
}

/// Counts size probes (`file_len`) so a test can assert when a known length was used.
struct StatCountingStore {
    inner: Arc<dyn ObjectStore>,
    stats: Arc<AtomicU64>,
    gets: Arc<AtomicU64>,
}

impl ObjectStore for StatCountingStore {
    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.stats.fetch_add(1, Ordering::Relaxed);
        self.inner.file_len(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        self.gets.fetch_add(1, Ordering::Relaxed);
        self.inner.get_range(key, start, len)
    }
}

#[test]
fn a_known_length_skips_the_size_probe_and_an_unknown_one_probes_once() {
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let data = write_rows(schema);
    let len = data.len() as u64;
    let inner: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.into(),
        metrics: ObjectStoreMetrics::new(),
    });

    // Known length: read the footer from the recorded size, no probe.
    let stats = Arc::new(AtomicU64::new(0));
    let gets = Arc::new(AtomicU64::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(StatCountingStore {
        inner: Arc::clone(&inner),
        stats: Arc::clone(&stats),
        gets: Arc::clone(&gets),
    });
    let (file_len, _) =
        load_parquet_metadata_from_store_with_len(&store, "known.parquet", Some(len)).unwrap();
    assert_eq!(file_len, len);
    assert_eq!(
        stats.load(Ordering::Relaxed),
        0,
        "a known length must not probe the object"
    );
    assert_eq!(gets.load(Ordering::Relaxed), 1);

    // No recorded length (a manifest that stores 0 maps to None) means one probe.
    let stats = Arc::new(AtomicU64::new(0));
    let store: Arc<dyn ObjectStore> = Arc::new(StatCountingStore {
        inner,
        stats: Arc::clone(&stats),
        gets: Arc::new(AtomicU64::new(0)),
    });
    let (file_len, _) =
        load_parquet_metadata_from_store_with_len(&store, "known.parquet", None).unwrap();
    assert_eq!(file_len, len);
    assert_eq!(
        stats.load(Ordering::Relaxed),
        1,
        "an unknown length probes once"
    );
}

#[test]
fn a_recorded_length_that_disagrees_with_the_object_is_reported() {
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let data: Bytes = write_rows(schema).into();
    let actual = data.len() as u64;
    let store: Arc<dyn ObjectStore> = Arc::new(MemObjectStore {
        data: data.clone(),
        metrics: ObjectStoreMetrics::new(),
    });

    assert!(
        actual > 512,
        "the fixture must be large enough to shorten: {actual}"
    );

    // Too small: the footer window starts past the real end of the file, so the
    // magic check fails. That is a corruption report about the bytes.
    let error =
        load_parquet_metadata_from_store_with_len(&store, "stale.parquet", Some(actual - 100))
            .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::DataCorruption,
        "{}",
        error.message
    );
    assert!(
        error.message.contains("does not match the recorded length"),
        "{}",
        error.message
    );
    assert!(error.message.contains("stale.parquet"), "{}", error.message);

    // Too large: the range read runs past the object. Keeping Transport keeps
    // the retry policy intact; the message still points at the recorded length.
    let error =
        load_parquet_metadata_from_store_with_len(&store, "stale.parquet", Some(actual + 512))
            .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Transport,
        "{}",
        error.message
    );
    assert!(
        error.message.contains("recorded length"),
        "{}",
        error.message
    );
    assert!(
        error.message.contains(&(actual + 512).to_string()),
        "{}",
        error.message
    );
    assert!(error.message.contains("stale.parquet"), "{}", error.message);
}

/// Fails every range read with the error it was built from.
struct FailingStore {
    error: IoError,
}

impl ObjectStore for FailingStore {
    fn file_len<'a>(&'a self, _key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(4096) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        _start: u64,
        _len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        let error = self.error.clone();
        Box::pin(async move { Err(exn::Exn::new(error)) })
    }
}

#[test]
fn a_cancelled_read_keeps_its_code_when_a_length_was_recorded() {
    let store: Arc<dyn ObjectStore> = Arc::new(FailingStore {
        error: IoError::new(goose_ir::ErrorCode::Cancelled, "query cancelled"),
    });
    let error = load_parquet_metadata_from_store_with_len(&store, "cancelled.parquet", Some(4096))
        .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Cancelled,
        "a cancelled read must stay cancellable: {}",
        error.message
    );
    assert!(!error.message.contains("does not match the recorded length"));

    // A deadline that expired surfaces as Timeout from the read path; a recorded
    // length must not rewrite it either.
    let store: Arc<dyn ObjectStore> = Arc::new(FailingStore {
        error: IoError::new(goose_ir::ErrorCode::Expired, "deadline expired"),
    });
    let error = load_parquet_metadata_from_store_with_len(&store, "deadline.parquet", Some(4096))
        .unwrap_err();
    assert_eq!(
        error.code,
        goose_ir::ErrorCode::Expired,
        "{}",
        error.message
    );
    assert!(!error.message.contains("does not match the recorded length"));
}

/// Writes `rows` sequential INT32 values. A non-zero `footer_padding` adds a key-value entry of
/// that many bytes, which grows the footer without changing the data pages.
fn parquet_object(rows: i32, footer_padding: usize) -> Bytes {
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;

    let schema = Arc::new(parse_message_type("message test { REQUIRED INT32 value; }").unwrap());
    let padding = (footer_padding > 0).then(|| {
        vec![KeyValue::new(
            "padding".to_owned(),
            "p".repeat(footer_padding),
        )]
    });
    let props = WriterProperties::builder()
        .set_key_value_metadata(padding)
        .build();
    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Arc::new(props)).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    column
        .typed::<parquet::data_type::Int32Type>()
        .write_batch(&(0..rows).collect::<Vec<_>>(), None, None)
        .unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.into_inner().unwrap().into()
}

/// The footer and trailer: the last `footer_len + 8` bytes of a well-formed object.
fn footer_of(data: &[u8]) -> &[u8] {
    let footer_len = u32::from_le_bytes(data[data.len() - 8..data.len() - 4].try_into().unwrap());
    &data[data.len() - 8 - footer_len as usize..]
}

/// Object length, decoded metadata, raw footer and the tail read to find it.
type FooterRead = (u64, Arc<ParquetMetaData>, Bytes, Bytes);

/// Opens one footer through a request log and returns the result with the requests it issued.
fn open_footer(
    data: &Bytes,
    known_size: Option<u64>,
    suffix_reads: bool,
) -> (exn::Result<FooterRead, IoError>, Vec<request_log::Request>) {
    let log = Arc::new(request_log::RequestLogStore::in_memory(
        vec![("obj.parquet".to_owned(), data.clone())],
        suffix_reads,
    ));
    let store: Arc<dyn ObjectStore> = log.clone();
    let opened = load_parquet_metadata_and_tail_with_len(&store, "obj.parquet", false, known_size);
    (opened, log.requests())
}

#[test]
fn footer_opens_issue_the_fewest_requests_for_each_store_and_length_source() {
    use request_log::Request::Head;
    use request_log::Request::Range;
    use request_log::Request::Suffix;

    let key = || "obj.parquet".to_owned();
    let prefetch = PARQUET_FOOTER_PREFETCH_BYTES;
    let small = parquet_object(20_000, 0);
    let large = parquet_object(20_000, 100 * 1024);
    let tiny = parquet_object(16, 0);
    for data in [&small, &large] {
        assert!(data.len() as u64 > prefetch, "{}", data.len());
    }
    assert!(footer_of(&small).len() as u64 <= prefetch);
    assert!(footer_of(&large).len() as u64 > prefetch);
    assert!((tiny.len() as u64) < prefetch);

    let len = |data: &Bytes| data.len() as u64;
    let tail = |data: &Bytes| Range(key(), len(data) - prefetch, prefetch as usize);
    // The bytes the tail did not cover, and nothing the tail already returned.
    let prefix = |data: &Bytes| {
        let start = len(data) - footer_of(data).len() as u64;
        Range(key(), start, (len(data) - prefetch - start) as usize)
    };
    let cases = [
        // A recorded length addresses the tail directly: no size probe.
        (&small, Some(len(&small)), false, vec![tail(&small)]),
        (&small, Some(len(&small)), true, vec![tail(&small)]),
        (
            &large,
            Some(len(&large)),
            false,
            vec![tail(&large), prefix(&large)],
        ),
        (
            &tiny,
            Some(len(&tiny)),
            false,
            vec![Range(key(), 0, tiny.len())],
        ),
        // An unknown length takes one suffix read where the store serves it.
        (&small, None, true, vec![Suffix(key(), prefetch as usize)]),
        (
            &large,
            None,
            true,
            vec![Suffix(key(), prefetch as usize), prefix(&large)],
        ),
        (&tiny, None, true, vec![Suffix(key(), prefetch as usize)]),
        // Otherwise a size probe precedes the tail read.
        (&small, None, false, vec![Head(key()), tail(&small)]),
        (
            &large,
            None,
            false,
            vec![Head(key()), tail(&large), prefix(&large)],
        ),
    ];
    for (data, known_size, suffix_reads, expected) in cases {
        let (opened, requests) = open_footer(data, known_size, suffix_reads);
        let (file_len, meta, footer, tail) = opened.unwrap();
        let case = format!(
            "{} bytes, known {known_size:?}, suffix {suffix_reads}",
            data.len()
        );
        assert_eq!(requests, expected, "{case}");
        assert_eq!(file_len, len(data), "{case}");
        assert_eq!(&footer[..], footer_of(data), "{case}");
        assert_eq!(&data[data.len() - tail.len()..], &tail[..], "{case}");
        let expected_meta = SerializedFileReader::new(data.clone()).unwrap();
        let expected_meta = expected_meta.metadata().file_metadata();
        assert_eq!(
            meta.file_metadata().num_rows(),
            expected_meta.num_rows(),
            "{case}"
        );
        assert_eq!(
            meta.file_metadata().key_value_metadata(),
            expected_meta.key_value_metadata(),
            "{case}"
        );
    }
}

#[test]
fn malformed_footers_and_lengths_fail_with_typed_errors() {
    let valid = parquet_object(64, 0);
    let len = valid.len();
    let with_trailer = |footer_len: u32, magic: &[u8; 4]| {
        let mut data = valid.to_vec();
        data[len - 8..len - 4].copy_from_slice(&footer_len.to_le_bytes());
        data[len - 4..].copy_from_slice(magic);
        Bytes::from(data)
    };
    let corrupt = goose_ir::ErrorCode::DataCorruption;
    // Name, object, recorded length, suffix reads, expected code and message fragment.
    type Case = (
        &'static str,
        Bytes,
        Option<u64>,
        bool,
        goose_ir::ErrorCode,
        &'static str,
    );
    let cases: Vec<Case> = vec![
        (
            "empty object",
            Bytes::new(),
            None,
            false,
            corrupt,
            "too small",
        ),
        (
            "empty via suffix",
            Bytes::new(),
            None,
            true,
            corrupt,
            "too small",
        ),
        (
            "trailer only",
            valid.slice(len - 8..),
            None,
            true,
            corrupt,
            "too small",
        ),
        (
            "short recorded length",
            valid.clone(),
            Some(11),
            false,
            corrupt,
            "recorded length",
        ),
        (
            "zero recorded length",
            valid.clone(),
            Some(0),
            false,
            corrupt,
            "recorded length",
        ),
        (
            "bad magic",
            with_trailer(10, b"PAR0"),
            None,
            false,
            corrupt,
            "magic",
        ),
        (
            "truncated object",
            valid.slice(..len / 2),
            None,
            true,
            corrupt,
            "magic",
        ),
        (
            "footer past start",
            with_trailer(u32::MAX, b"PAR1"),
            None,
            true,
            corrupt,
            "exceeds",
        ),
        (
            "footer over leading magic",
            with_trailer(len as u32 - 8, b"PAR1"),
            None,
            false,
            corrupt,
            "exceeds",
        ),
        (
            "garbage footer",
            with_trailer(16, b"PAR1"),
            None,
            true,
            corrupt,
            "metadata",
        ),
        (
            "recorded length too large",
            valid.clone(),
            Some(len as u64 + 7),
            false,
            goose_ir::ErrorCode::Transport,
            "recorded length",
        ),
        (
            "recorded length too small",
            valid.clone(),
            Some(len as u64 - 3),
            false,
            corrupt,
            "recorded length",
        ),
    ];
    for (case, data, known_size, suffix_reads, code, message) in cases {
        let (opened, requests) = open_footer(&data, known_size, suffix_reads);
        let error = opened.expect_err(case);
        assert_eq!(error.code, code, "{case}: {}", error.message);
        assert!(error.message.contains(message), "{case}: {}", error.message);
        assert!(requests.len() <= 2, "{case}: {requests:?}");
        // A recorded length too short for any Parquet object is rejected before a request.
        if known_size.is_some_and(|size| size < 12) {
            assert!(requests.is_empty(), "{case}: {requests:?}");
        }
    }
}

#[tokio::test]
async fn join_all_results_polls_linearly_across_staggered_wakeups() {
    use std::sync::atomic::AtomicUsize;

    use asyncband::event::ManualResetEvent;

    const N: usize = 512;
    let gates: Vec<Arc<ManualResetEvent>> =
        (0..N).map(|_| Arc::new(ManualResetEvent::new())).collect();
    let polls = Arc::new(AtomicUsize::new(0));

    struct CountingFuture {
        gate: Arc<ManualResetEvent>,
        polls: Arc<AtomicUsize>,
        value: usize,
        waiter: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    }

    impl Future for CountingFuture {
        type Output = exn::Result<usize, IoError>;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            if self.waiter.is_none() {
                let gate = Arc::clone(&self.gate);
                self.waiter = Some(Box::pin(async move { gate.wait().await }));
            }
            match self.waiter.as_mut().unwrap().as_mut().poll(cx) {
                Poll::Ready(()) => Poll::Ready(Ok(self.value)),
                Poll::Pending => Poll::Pending,
            }
        }
    }

    let futures: Vec<BoxFuture<'_, exn::Result<usize, IoError>>> = gates
        .iter()
        .enumerate()
        .map(|(idx, gate)| {
            Box::pin(CountingFuture {
                gate: Arc::clone(gate),
                polls: Arc::clone(&polls),
                value: idx,
                waiter: None,
            }) as BoxFuture<'_, _>
        })
        .collect();

    let releaser = tokio::spawn({
        let gates = gates.clone();
        async move {
            // Wake futures in reverse order, yielding between each so every wakeup triggers a
            // separate parent poll turn. An O(N^2) poll loop would perform ~131,000 polls here.
            for gate in gates.into_iter().rev() {
                tokio::task::yield_now().await;
                gate.set();
            }
        }
    });

    let results = JoinAllResults::new(futures).await.unwrap();
    releaser.await.unwrap();
    assert_eq!(results, (0..N).collect::<Vec<_>>());
    let total_polls = polls.load(Ordering::Relaxed);
    assert!(
        total_polls <= N * 3,
        "expected O(N) polls (<= {}), observed {total_polls}",
        N * 3
    );
}

#[test]
fn staged_interleaved_pipeline_starts_stage2_before_slow_stage1_finishes() {
    use std::sync::atomic::AtomicUsize;

    use asyncband::event::ManualResetEvent;

    #[derive(Clone, Copy)]
    enum Job {
        FastManifest,
        SlowManifest,
        Footer(usize),
    }

    let release_slow = Arc::new(ManualResetEvent::new());
    let stage2_started = Arc::new(AtomicUsize::new(0));
    let decoded_footers = Arc::new(AtomicUsize::new(0));

    let ctx = (Arc::clone(&release_slow), Arc::clone(&stage2_started));
    meta_pipeline::run_staged_interleaved_pipeline(
        ctx,
        vec![Job::FastManifest, Job::SlowManifest],
        Vec::new(),
        16,
        |(release_slow, stage2_started), job| {
            let job = *job;
            Box::pin(async move {
                match job {
                    Job::FastManifest => Ok(0usize),
                    Job::SlowManifest => {
                        // This only unblocks AFTER Stage 2 footers from FastManifest start
                        // fetching. Any Stage 1 -> Stage 2 barrier would
                        // deadlock and trip this timeout.
                        tokio::time::timeout(Duration::from_secs(5), release_slow.wait())
                            .await
                            .map_err(|_| {
                                IoError::transport(
                                    "Stage 2 did not overlap with in-flight Stage 1 manifest",
                                )
                            })?;
                        Ok(1usize)
                    }
                    Job::Footer(id) => {
                        if stage2_started.fetch_add(1, Ordering::AcqRel) + 1 >= 4 {
                            release_slow.set();
                        }
                        Ok(id)
                    }
                }
            })
        },
        |job, _raw, enqueue_low| {
            match job {
                Job::FastManifest => {
                    for id in 0..8 {
                        enqueue_low(Job::Footer(id));
                    }
                }
                Job::SlowManifest => {
                    for id in 8..12 {
                        enqueue_low(Job::Footer(id));
                    }
                }
                Job::Footer(_) => {
                    decoded_footers.fetch_add(1, Ordering::Relaxed);
                }
            }
            Ok(())
        },
    )
    .unwrap();

    assert_eq!(decoded_footers.load(Ordering::Relaxed), 12);
    assert!(stage2_started.load(Ordering::Relaxed) >= 4);
}

#[test]
fn staged_pipeline_consumer_panic_unwinds_without_deadlocking() {
    use std::sync::mpsc;

    use asyncband::event::ManualResetEvent;

    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let ctx = goose_ir::GlobalContext::isolated().parallelism(4).build();
        let _entered = ctx.enter();
        let hold = Arc::new(ManualResetEvent::new());
        let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            meta_pipeline::run_staged_interleaved_pipeline(
                hold,
                vec![0usize, 1, 2, 3],
                Vec::new(),
                4,
                |hold, &job| {
                    let hold = Arc::clone(hold);
                    Box::pin(async move {
                        if job != 0 {
                            hold.wait().await;
                        }
                        Ok(job)
                    })
                },
                |job, _raw, _enqueue_low| {
                    if job == 0 {
                        panic!("simulated decode panic on consumer thread");
                    }
                    Ok(())
                },
            )
        }));
        let _ = done_tx.send(res.is_err());
    });

    let panicked = done_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("staged pipeline must unwind promptly instead of deadlocking when decode panics");
    assert!(panicked);
    handle.join().unwrap();
}

#[test]
fn run_io_polls_exclusively_on_goose_io_threads_and_propagates_panics() {
    let io = goose_io::IoGlobalContext::of(&goose_ir::GlobalContext::current());
    assert!(!io.is_io_runtime_thread_in());
    let caller_id = std::thread::current().id();
    let io_in_task = Arc::clone(&io);
    let (polled_on_io, worker_id) = run_io(async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        (
            io_in_task.is_io_runtime_thread_in(),
            std::thread::current().id(),
        )
    });
    assert!(polled_on_io, "run_io future must poll on a goose-io thread");
    assert_ne!(caller_id, worker_id);

    let panic_err = std::panic::catch_unwind(|| {
        run_io(async {
            panic!("boom inside async io future");
        });
    })
    .expect_err("panic inside run_io future must unwind on the sync caller");
    let msg = panic_err
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic_err.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("");
    assert!(msg.contains("boom inside async io future"), "got {msg:?}");
}

#[test]
fn run_io_rejects_nested_calls_from_inside_async_io_futures() {
    let nested = std::panic::catch_unwind(|| run_io(async { run_io(async { 7usize }) }));
    assert!(
        nested.is_err(),
        "calling run_io from inside a goose-io future must fail fast instead of re-entering"
    );
}

#[test]
fn explicit_host_io_request_bypasses_ambient_context_across_polls_and_spawns() {
    use goose_io::IoGlobalContext;
    use goose_io::object_store::IoRequestContext;
    use goose_io::object_store::run_io_with_request;
    use goose_ir::GlobalContext;
    use goose_ir::TenantTag;

    let ambient = GlobalContext::isolated()
        .env("EXPLICIT_IO_HOST", "ambient")
        .build();
    let _ambient_guard = ambient.enter();

    let explicit = GlobalContext::isolated()
        .env("EXPLICIT_IO_HOST", "explicit")
        .build();
    let explicit_io = IoGlobalContext::of(&explicit);
    let tenant = TenantTag::new("explicit/tenant", 300).unwrap();
    let request = IoRequestContext::for_host(Arc::clone(&explicit), Arc::clone(&explicit_io))
        .with_tenant(tenant.clone());

    let (polled_env, polled_tenant, child_env, child_tenant) =
        run_io_with_request(request, async move {
            tokio::task::yield_now().await;
            let polled = IoRequestContext::for_poll().await;
            let env_here = GlobalContext::current().env_var("EXPLICIT_IO_HOST");
            let tenant_here = polled.tenant().clone();
            let child = polled.spawn_io(async move {
                tokio::task::yield_now().await;
                (
                    GlobalContext::current().env_var("EXPLICIT_IO_HOST"),
                    IoRequestContext::for_poll().await.tenant().clone(),
                )
            });
            let (c_env, c_tenant) = child.await.unwrap();
            (env_here, tenant_here, c_env, c_tenant)
        });
    assert_eq!(polled_env.as_deref(), Some("explicit"));
    assert_eq!(polled_tenant, tenant);
    assert_eq!(child_env.as_deref(), Some("explicit"));
    assert_eq!(child_tenant, tenant);
    assert_eq!(
        GlobalContext::current()
            .env_var("EXPLICIT_IO_HOST")
            .as_deref(),
        Some("ambient")
    );
}

mod wire_reads_tests {
    use std::sync::Arc;

    use goose_io::object_store::*;

    #[test]
    fn outstanding_spans_and_unknown_sizes_retire_independently() {
        let stats = Arc::new(WireReads::default());
        assert_eq!(stats.snapshot().attempt_p99_us, None);
        let first = stats.start(Some(4096));
        let second = stats.start(None);
        let third = stats.start(Some(6144));
        assert_eq!(stats.snapshot().requested_bytes, 10240);
        assert_eq!(stats.snapshot().active_unknown_size, 1);
        drop(second);
        drop(first);
        assert_eq!(stats.snapshot().requested_bytes, 6144);
        drop(third);
        let finished = stats.snapshot();
        assert_eq!(finished.active, 0);
        assert_eq!(finished.active_unknown_size, 0);
        assert_eq!(finished.requested_bytes, 0);
        assert_eq!(finished.peak_active, 3);
        assert_eq!(finished.peak_requested_bytes, 10240);
        assert!(finished.attempt_p99_us.is_some());
    }
}
