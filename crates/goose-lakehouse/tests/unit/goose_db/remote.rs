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

use super::*;

#[tokio::test]
async fn inspect_with_store_reads_s3_and_tracks_metrics() {
    use std::collections::HashMap;

    use goose_io::ObjectStore;
    use goose_io::OpenDalObjectStore;
    use goose_vector::FlatVector;

    let dir = tempfile::tempdir().unwrap();
    let local_path = dir.path().join("events.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RowVector::new(
        schema.clone(),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(&(0..512_i64).collect::<Vec<_>>()),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: goose_vector::AlignedBuffer::from_slice(
                    &(0..512_i64).map(|i| i * 3).collect::<Vec<_>>(),
                ),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    write_single(&local_path, &schema, &[batch]);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let config = s1::Config {
        bucket: "fixture-bucket".into(),
        root: dir.path().to_path_buf(),
        min_part_size: s1::DEFAULT_MIN_PART_SIZE,
        faults: Default::default(),
    };
    let server = tokio::spawn(s1::serve(config, listener, Arc::new(s1::Stats::new())));
    let uri = "s3://fixture-bucket/events.goose".to_owned();
    let uri_clone = uri.clone();
    tokio::task::spawn_blocking(move || {
        let creds = StorageCredentials::from_properties(
            "s3://fixture-bucket",
            HashMap::from([
                ("s3.endpoint".into(), endpoint),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), "fixture".into()),
                ("s3.secret-access-key".into(), "fixture".into()),
            ]),
        )
        .unwrap();
        let store: Arc<dyn ObjectStore> =
            Arc::new(OpenDalObjectStore::from_uri(&uri_clone, creds).unwrap());
        let db = GooseFile::open_with_store(&uri_clone, Arc::clone(&store)).unwrap();
        assert_eq!(
            db.file_bytes(),
            std::fs::metadata(&local_path).unwrap().len()
        );
        let open_snap = store.metrics().unwrap().snapshot();
        assert!(
            open_snap.get_requests >= 1,
            "open must perform at least one GET"
        );
        assert!(open_snap.bytes_transferred > 0);

        store.metrics().unwrap().reset();
        let src = db.open_table("events");
        let (morsels, _) = src
            .plan_morsels(goose_vector::ScanPlanRequest::new(
                None,
                &[],
                READ_BATCH_ROWS,
            ))
            .unwrap();
        let mut rows = 0usize;
        for m in &morsels {
            src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                rows += b.active_rows();
                Ok(true)
            })
            .unwrap();
        }
        assert_eq!(rows, 512);
        let scan_snap = store.metrics().unwrap().snapshot();
        assert!(
            scan_snap.get_requests >= 1,
            "scan must perform at least one GET"
        );
        assert!(scan_snap.bytes_transferred > 0);
    })
    .await
    .unwrap();
    server.abort();
}

struct CountingDelayStore {
    bytes: Bytes,
    delay: std::time::Duration,
    get_requests: std::sync::atomic::AtomicUsize,
    bytes_transferred: std::sync::atomic::AtomicU64,
    in_flight: std::sync::atomic::AtomicUsize,
    peak_inflight: std::sync::atomic::AtomicUsize,
}

impl CountingDelayStore {
    fn from_path(path: &Path, delay: std::time::Duration) -> Arc<Self> {
        Arc::new(Self {
            bytes: Bytes::from(std::fs::read(path).unwrap()),
            delay,
            get_requests: std::sync::atomic::AtomicUsize::new(0),
            bytes_transferred: std::sync::atomic::AtomicU64::new(0),
            in_flight: std::sync::atomic::AtomicUsize::new(0),
            peak_inflight: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    fn reset(&self) {
        self.get_requests.store(0, Ordering::SeqCst);
        self.bytes_transferred.store(0, Ordering::SeqCst);
        self.peak_inflight.store(0, Ordering::SeqCst);
    }

    fn gets(&self) -> usize {
        self.get_requests.load(Ordering::SeqCst)
    }

    fn bytes_read(&self) -> u64 {
        self.bytes_transferred.load(Ordering::SeqCst)
    }

    fn peak_concurrency(&self) -> usize {
        self.peak_inflight.load(Ordering::SeqCst)
    }
}

impl ObjectStore for CountingDelayStore {
    fn file_len<'a>(
        &'a self,
        _key: &'a str,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<u64, IoError>> {
        let len = self.bytes.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn get_range<'a>(
        &'a self,
        _key: &'a str,
        start: u64,
        len: usize,
    ) -> goose_io::object_store::BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let cur = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
            let mut prev = self.peak_inflight.load(Ordering::SeqCst);
            while cur > prev {
                match self.peak_inflight.compare_exchange_weak(
                    prev,
                    cur,
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                ) {
                    Ok(_) => break,
                    Err(actual) => prev = actual,
                }
            }
            struct InFlightGuard<'a>(&'a std::sync::atomic::AtomicUsize);
            impl Drop for InFlightGuard<'_> {
                fn drop(&mut self) {
                    self.0.fetch_sub(1, Ordering::SeqCst);
                }
            }
            let _guard = InFlightGuard(&self.in_flight);
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            self.get_requests.fetch_add(1, Ordering::SeqCst);
            self.bytes_transferred
                .fetch_add(len as u64, Ordering::SeqCst);
            let s = start as usize;
            Ok(self.bytes.slice(s..s + len))
        })
    }
}

fn build_multi_stripe_remote_fixture(
    path: &Path,
    stripes: usize,
    rows_per_stripe: usize,
    page_rows: usize,
) -> (Arc<Schema>, Vec<RowVector>) {
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::StringViewBuilder;

    let schema = Arc::new(Schema::new(vec![
        Field::new("c_id", DataType::Int64, false),
        Field::new("c_part", DataType::Int32, false),
        Field::new("c_tag", DataType::Utf8, false),
        Field::new("c_shipdate", DataType::Date32, false),
        Field::new("c_amount", DataType::Int64, false),
        Field::new("c_comment", DataType::Utf8, false),
    ]));
    let opts = GooseWriteOptions {
        stripe_rows: Some(rows_per_stripe),
        page_rows: Some(page_rows),
        ..GooseWriteOptions::default()
    };
    let mut batches = Vec::with_capacity(stripes);
    for s in 0..stripes {
        let mut ids = Vec::with_capacity(rows_per_stripe);
        let mut parts = Vec::with_capacity(rows_per_stripe);
        let mut tags = StringViewBuilder::with_capacity(rows_per_stripe);
        let mut dates = Vec::with_capacity(rows_per_stripe);
        let mut amounts = Vec::with_capacity(rows_per_stripe);
        let mut comments = StringViewBuilder::with_capacity(rows_per_stripe);
        for r in 0..rows_per_stripe {
            let global = s * rows_per_stripe + r;
            // Interleave `c_id` across stripes (`r * stripes + s`) so every stripe's min/max
            // spans nearly the full key range (unordered high-NDV lookup test).
            ids.push((r * stripes + s) as i64);
            parts.push(((global * 7) % 1000) as i32);
            tags.try_append_str(match global % 4 {
                0 => "RAIL",
                1 => "AIR",
                2 => "SHIP",
                _ => "TRUCK",
            })
            .unwrap();
            // Unsorted shipdate across [8000, 10000) in every stripe (multi-page column in middle).
            dates.push(8000 + ((global * 31 + s * 17) % 2000) as i32);
            amounts.push((global as i64) * 10 + 5);
            comments
                .try_append_str(&format!(
                    "regularly carefully ironic packages wake along stripe {s:02} row {r:05}"
                ))
                .unwrap();
        }
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&ids),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: AlignedBuffer::from_slice(&parts),
                    nulls: None,
                }),
                Vector::Flat(tags.finish()),
                Vector::Flat(FlatVector::Date32 {
                    values: AlignedBuffer::from_slice(&dates),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(&amounts),
                    nulls: None,
                }),
                Vector::Flat(comments.finish()),
            ],
        )
        .unwrap();
        batches.push(batch);
    }
    write_multi_stripe(path, &schema, &batches, opts);
    (schema, batches)
}

fn collect_rows_and_id_sum(
    src: &GooseTableSource,
    projection: Option<&[usize]>,
    filters: &[goose_ir::Expr],
    drivers: usize,
) -> (usize, i64) {
    let (morsels, _) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(projection, filters, READ_BATCH_ROWS)
                .with_drivers(drivers),
        )
        .unwrap();
    src.arm_morsels(&morsels);
    let mut rows = 0usize;
    let mut sum = 0i64;
    for m in &morsels {
        src.read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
            let dense = b.compact();
            rows += dense.num_rows;
            for r in 0..dense.num_rows {
                if let ScalarValue::Int64(v) = dense.column(0).get_scalar(r) {
                    sum = sum.wrapping_add(v);
                }
            }
            Ok(true)
        })
        .unwrap();
    }
    (rows, sum)
}

#[test]
fn remote_prefetch_coalesces_selective_scan_to_one_get_per_stripe() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_coalesce.goose");
    let stripes = 8usize;
    let rows_per_stripe = 4_096usize;
    let page_rows = 1_024usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, page_rows);

    let local_db = inspect(&path);
    let local_src = local_db.open_table("orders");
    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db =
        GooseFile::open_with_store("s3://test/remote_coalesce.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("orders");

    // 1. Full scan: 1 coalesced GET per stripe.
    store.reset();
    let local_full = collect_rows_and_id_sum(&local_src, None, &[], 1);
    let remote_full = collect_rows_and_id_sum(&remote_src, None, &[], 1);
    let full_gets = store.gets();
    assert_eq!(remote_full, local_full);
    assert_eq!(remote_full.0, stripes * rows_per_stripe);
    assert_eq!(
        full_gets, stripes,
        "full scan should coalesce all columns into 1 GET per stripe"
    );

    // 2. Selective scans (~10% and ~1% on unsorted middle column `c_shipdate`) projecting all
    //    columns must also issue <= full_gets (1 GET/stripe, never 4 GETs/stripe).
    for threshold in [8200_i32, 8020_i32] {
        let filter = Expr::BinaryExpr {
            left: Box::new(Expr::Column {
                id: Default::default(),
                qualifier: None,
                name: "c_shipdate".into(),
                data_type: DataType::Date32,
            }),
            op: BinaryOp::Lt,
            right: Box::new(Expr::Literal(ScalarValue::Date32(threshold))),
            data_type: DataType::Boolean,
        };
        let local_sel = collect_rows_and_id_sum(&local_src, None, std::slice::from_ref(&filter), 1);
        store.reset();
        let remote_sel = collect_rows_and_id_sum(&remote_src, None, &[filter], 1);
        let sel_gets = store.gets();
        assert_eq!(remote_sel, local_sel);
        assert!(remote_sel.0 > 0);
        assert!(
            sel_gets <= full_gets,
            "selective scan (threshold={threshold}) issued {sel_gets} GETs, exceeding full scan {full_gets}"
        );
    }
}

#[test]
fn remote_prefetch_overlaps_cross_stripe_io_with_configurable_concurrency() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_conc.goose");
    let stripes = 12usize;
    build_multi_stripe_remote_fixture(&path, stripes, 2_048, 1_024);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::from_millis(25));
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseFile::open_with_store("s3://test/remote_conc.goose", obj_store).unwrap();

    // High concurrency: even with 1 consumer thread, async lookahead overlaps multiple stripes.
    let src_async = remote_db
        .open_table("orders")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 8,
            prefetch_morsels: 12,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_async, sum_async) = collect_rows_and_id_sum(&src_async, None, &[], 1);
    let peak_async = store.peak_concurrency();
    assert_eq!(rows_async, stripes * 2_048);
    assert!(
        peak_async >= 3,
        "expected cross-stripe async prefetch concurrency >= 3, got {peak_async}"
    );
    assert!(
        peak_async <= 8,
        "peak concurrency {peak_async} exceeded configured io_concurrency=8"
    );

    // Tighter cap: `io_concurrency = 2` is respected strictly.
    let src_capped = remote_db
        .open_table("orders")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 12,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_cap, sum_cap) = collect_rows_and_id_sum(&src_capped, None, &[], 1);
    let peak_cap = store.peak_concurrency();
    assert_eq!((rows_cap, sum_cap), (rows_async, sum_async));
    assert!(
        peak_cap <= 2,
        "peak concurrency {peak_cap} exceeded configured io_concurrency=2"
    );

    // NaiveSerial mode disables cross-stripe prefetch (`peak_inflight == 1`).
    let src_serial = remote_db
        .open_table("orders")
        .with_scan_options(ObjectStoreScanOptions {
            mode: ObjectStoreScanMode::NaiveSerial,
            ..ObjectStoreScanOptions::default()
        });
    store.reset();
    let (rows_serial, sum_serial) = collect_rows_and_id_sum(&src_serial, None, &[], 1);
    assert_eq!((rows_serial, sum_serial), (rows_async, sum_async));
    assert_eq!(store.peak_concurrency(), 1);
}

#[test]
fn remote_prefetch_withholds_payload_on_ultra_selective_unordered_eq() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_point.goose");
    let stripes = 10usize;
    let rows_per_stripe = 4_096usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, 1_024);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseFile::open_with_store("s3://test/remote_point.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("orders");

    store.reset();
    let _ = collect_rows_and_id_sum(&remote_src, None, &[], 1);
    let full_bytes = store.bytes_read();

    // `c_id` is interleaved across all 10 stripes so every stripe's min/max contains `target_id`,
    // yet expected surviving rows per stripe is 1 / 4096 < 1.0 -> prefetch predicate column only.
    let target_id = (2_048 * stripes + 3) as i64;
    let eq_filter = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "c_id".into(),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(target_id))),
        data_type: DataType::Boolean,
    };
    store.reset();
    let (rows, sum) = collect_rows_and_id_sum(&remote_src, None, &[eq_filter], 1);
    let eq_bytes = store.bytes_read();
    assert_eq!(rows, 1);
    assert_eq!(sum, target_id);
    assert!(
        eq_bytes * 2 < full_bytes,
        "ultra-selective point lookup read {eq_bytes}B vs full scan {full_bytes}B; payload columns should not be speculatively prefetched on non-matching stripes"
    );
}

#[test]
fn remote_prefetch_split_sub_stripe_morsels_and_early_limit_release_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_split.goose");
    let stripes = 2usize;
    let rows_per_stripe = 8_192usize;
    build_multi_stripe_remote_fixture(&path, stripes, rows_per_stripe, 1_024);

    let local_db = inspect(&path);
    let local_src = local_db.open_table("orders");
    let expected = collect_rows_and_id_sum(&local_src, None, &[], 1);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseFile::open_with_store("s3://test/remote_split.goose", obj_store).unwrap();
    // Tight `prefetch_morsels = 1` catches any missing slot release across sibling morsels.
    let remote_src = remote_db
        .open_table("orders")
        .with_scan_options(ObjectStoreScanOptions {
            io_concurrency: 2,
            prefetch_morsels: 1,
            ..ObjectStoreScanOptions::default()
        });

    // 1. Sub-stripe split (`drivers = 8` on 2 stripes -> 4 morsels) shares 1 GET per stripe.
    store.reset();
    let (morsels, _) = remote_src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS).with_drivers(8),
        )
        .unwrap();
    assert!(
        morsels.len() > stripes,
        "expected sub-stripe splitting to produce > {stripes} morsels, got {}",
        morsels.len()
    );
    remote_src.arm_morsels(&morsels);
    let mut rows = 0usize;
    let mut sum = 0i64;
    for m in &morsels {
        remote_src
            .read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                let dense = b.compact();
                rows += dense.num_rows;
                for r in 0..dense.num_rows {
                    if let ScalarValue::Int64(v) = dense.column(0).get_scalar(r) {
                        sum = sum.wrapping_add(v);
                    }
                }
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!((rows, sum), expected);
    assert_eq!(
        store.gets(),
        stripes,
        "split sub-stripe morsels should share 1 coalesced GET per stripe"
    );

    // 2. Early LIMIT stop + unread morsel drop must release tickets without hanging.
    let (limit_morsels, _) = remote_src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS).with_drivers(8),
        )
        .unwrap();
    remote_src.arm_morsels(&limit_morsels);
    let mut seen_batches = 0usize;
    remote_src
        .read_morsel_streaming(&limit_morsels[0], 128, usize::MAX, &mut |_| {
            seen_batches += 1;
            Ok(false)
        })
        .unwrap();
    assert_eq!(seen_batches, 1);
    drop(limit_morsels);
}

#[test]
fn remote_prefetch_decimal38_extreme_span_does_not_overflow() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_dec38.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("d", DataType::Decimal(38, 0), false),
        Field::new("v", DataType::Int64, false),
    ]));
    // Span exceeds `i128::MAX` (~1.7e38): `max - min` = 2e38 - 2.
    let extreme_max: i128 = 99_999_999_999_999_999_999_999_999_999_999_999_999;
    let extreme_min: i128 = -extreme_max;
    let mut ds = Vec::with_capacity(2_048);
    let mut vs = Vec::with_capacity(2_048);
    for i in 0..2_048_i64 {
        ds.push(match i % 4 {
            0 => extreme_min,
            1 => extreme_max,
            2 => 0,
            _ => i128::from(i),
        });
        vs.push(i);
    }
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Decimal128 {
                values: AlignedBuffer::from_slice(&ds),
                precision: 38,
                scale: 0,
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&vs),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    write_single(&path, &schema, &[batch]);

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseFile::open_with_store("s3://test/remote_dec38.goose", obj_store).unwrap();
    let remote_src = remote_db.open_table("dec38");
    let filter = Expr::BinaryExpr {
        left: Box::new(Expr::Column {
            id: Default::default(),
            qualifier: None,
            name: "d".into(),
            data_type: DataType::Decimal(38, 0),
        }),
        op: BinaryOp::GtEq,
        right: Box::new(Expr::Literal(ScalarValue::Decimal128(0, 38, 0))),
        data_type: DataType::Boolean,
    };
    let (morsels, _) = remote_src
        .plan_morsels(goose_vector::ScanPlanRequest::new(
            None,
            &[filter],
            READ_BATCH_ROWS,
        ))
        .unwrap();
    remote_src.arm_morsels(&morsels);
    let mut rows = 0usize;
    for m in &morsels {
        remote_src
            .read_morsel_streaming(m, READ_BATCH_ROWS, usize::MAX, &mut |b| {
                rows += b.active_rows();
                Ok(true)
            })
            .unwrap();
    }
    assert_eq!(rows, 1_536);
}

#[test]
fn remote_length_pruning_and_pushed_length_agg_issue_zero_gets() {
    use goose_ir::BinaryOp;
    use goose_ir::ColumnProjection;
    use goose_ir::Expr;
    use goose_ir::ScanField;
    use goose_vector::MorselPoll;
    use goose_vector::ScanAggOp;
    use goose_vector::ScanAggSpec;
    use goose_vector::ScanAggStateKind;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("remote_len.goose");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("s", DataType::Utf8, true),
    ]));
    let s0_ids: Vec<ScalarValue> = (0..64i64).map(ScalarValue::Int64).collect();
    let s0_vals: Vec<ScalarValue> = (0..64)
        .map(|i| ScalarValue::Utf8(if i % 2 == 0 { "é" } else { "abc" }.into()))
        .collect();
    let s1_ids: Vec<ScalarValue> = (64..128i64).map(ScalarValue::Int64).collect();
    let s1_vals: Vec<ScalarValue> = (0..64)
        .map(|i| ScalarValue::Utf8(format!("{:040}", i)))
        .collect();
    let b0 = batch(&schema, &[s0_ids, s0_vals]);
    let b1 = batch(&schema, &[s1_ids, s1_vals]);
    write_multi_stripe(
        &path,
        &schema,
        &[b0, b1],
        GooseWriteOptions {
            page_rows: Some(64),
            ..GooseWriteOptions::default()
        },
    );

    let store = CountingDelayStore::from_path(&path, std::time::Duration::ZERO);
    let obj_store: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let remote_db = GooseFile::open_with_store("s3://test/remote_len.goose", obj_store).unwrap();
    // Reset GET counters after footer tail open; both length pruning and PGI1 pushed MIN/MAX must
    // perform zero remote GET requests!
    store
        .get_requests
        .store(0, std::sync::atomic::Ordering::SeqCst);
    store
        .bytes_transferred
        .store(0, std::sync::atomic::Ordering::SeqCst);

    // 1. Disjoint CharLen predicate prunes both stripes before prefetch or payload/offsets I/O.
    let src = remote_db.open_table("t");
    let sf = ScanField {
        col: 1,
        projection: ColumnProjection::CharLen,
        id: goose_ir::next_column_id(),
    };
    let derived_name = sf
        .projection
        .field_for(src.schema().field(1), "t", sf.id)
        .unwrap()
        .name;
    let filter = Expr::BinaryExpr {
        left: Box::new(goose_ir::col(&derived_name)),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int32(20))),
        data_type: DataType::Boolean,
    };
    let scan_fields = [
        ScanField {
            col: 0,
            projection: ColumnProjection::Full,
            id: goose_ir::next_column_id(),
        },
        sf,
    ];
    let (morsels, stats) = src
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[filter], READ_BATCH_ROWS)
                .with_scan_fields(Some(&scan_fields)),
        )
        .unwrap();
    src.arm_morsels(&morsels);
    assert!(morsels.is_empty());
    assert_eq!(stats.pruned_files, 2);
    assert_eq!(src.scan_metrics().stripes_pruned_by_length, 2);
    assert_eq!(
        store.get_requests.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        store
            .bytes_transferred
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );

    // 2. Unfiltered pushed MIN/MAX on ByteLen + CharLen answers from cached PGI1 with zero GETs.
    let agg_fields = [
        ScanField {
            col: 1,
            projection: ColumnProjection::ByteLen,
            id: goose_ir::next_column_id(),
        },
        ScanField {
            col: 1,
            projection: ColumnProjection::CharLen,
            id: goose_ir::next_column_id(),
        },
    ];
    let aggs = [
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 0 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MaxCol { output_slot: 0 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MinCol { output_slot: 1 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
        ScanAggSpec {
            op: ScanAggOp::MaxCol { output_slot: 1 },
            state_kind: ScanAggStateKind::MinMaxScalar {
                output_type: DataType::Int32,
            },
        },
    ];
    let partial = Arc::new(Schema::new(vec![
        Field::new("min_b", DataType::Int32, true),
        Field::new("max_b", DataType::Int32, true),
        Field::new("min_c", DataType::Int32, true),
        Field::new("max_c", DataType::Int32, true),
    ]));
    let src_agg = remote_db.open_table("t");
    let (morsels, _) = src_agg
        .plan_morsels(
            goose_vector::ScanPlanRequest::new(None, &[], READ_BATCH_ROWS)
                .with_scan_fields(Some(&agg_fields)),
        )
        .unwrap();
    assert_eq!(morsels.len(), 2);
    let mut min_b = i32::MAX;
    let mut max_b = i32::MIN;
    let mut min_c = i32::MAX;
    let mut max_c = i32::MIN;
    for m in &morsels {
        let pm = m
            .with_pushed_aggregates(&aggs, Arc::clone(&partial))
            .unwrap();
        src_agg.arm_morsels(std::slice::from_ref(&pm));
        let mut cur = src_agg
            .open_morsel_cursor(&pm, READ_BATCH_ROWS, usize::MAX)
            .unwrap()
            .unwrap();
        loop {
            match cur.poll_next_batch().unwrap() {
                MorselPoll::Batch(b) => {
                    let row = b.get_row(0);
                    if let ScalarValue::Int32(v) = row[0] {
                        min_b = min_b.min(v);
                    }
                    if let ScalarValue::Int32(v) = row[1] {
                        max_b = max_b.max(v);
                    }
                    if let ScalarValue::Int32(v) = row[2] {
                        min_c = min_c.min(v);
                    }
                    if let ScalarValue::Int32(v) = row[3] {
                        max_c = max_c.max(v);
                    }
                }
                MorselPoll::Done => break,
                MorselPoll::PendingIo { .. } => {
                    panic!("unexpected PendingIo on zero-GET metadata agg")
                }
            }
        }
    }
    assert_eq!((min_b, max_b, min_c, max_c), (2, 40, 1, 40));
    assert_eq!(
        store.get_requests.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        store
            .bytes_transferred
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
}
