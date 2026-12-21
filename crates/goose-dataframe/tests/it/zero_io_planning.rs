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

//! Hard zero-I/O planning gate and offline versioned filter-sample cache tests (PHY-5).
//!
//! Asserts that logical optimization, physical planning (1/4/16 workers), and `EXPLAIN`
//! perform strictly **0 data-file GETs and 0 data-file bytes** across Parquet, `.goose`,
//! and Iceberg tables — even on correlated predicates that trigger `marginals_misprice`
//! and even when the legacy `GOOSE_MICRO_SAMPLE=all` environment variable is set.

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_dataframe::SessionContext;
use goose_dataframe::internal::SqlOutput;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_io::GooseFile;
use goose_io::GooseWriteOptions;
use goose_io::IcebergTableSource;
use goose_io::IcebergTableWriter;
use goose_io::ObjectStore;
use goose_io::ObjectStoreScanOptions;
use goose_io::ParquetTableSource;
use goose_io::SimulatedObjectStore;
use goose_io::SimulatedObjectStoreConfig;
use goose_io::SinkWriteMode;
use goose_io::credentials::StorageCredentials;
use goose_io::object_store::BoxFuture;
use goose_io::object_store::Bytes;
use goose_io::object_store::ObjectReadMetadata;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::stats::Provenance;
use goose_vector::IoError;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::sql_fixture::SqlFixture;
use crate::test_dir::TestDir;

/// ObjectStore wrapper over `SimulatedObjectStore` that counts every read, byte,
/// and metadata probe, distinguishing data files (`.parquet` / `.goose`) from
/// catalog metadata files (e.g. Iceberg JSON / Avro manifests).
struct CountingObjectStore {
    inner: SimulatedObjectStore,
    total_reads: AtomicUsize,
    total_bytes: AtomicU64,
    data_reads: AtomicUsize,
    data_bytes: AtomicU64,
    file_len_calls: AtomicUsize,
}

impl CountingObjectStore {
    fn new() -> Self {
        Self {
            inner: SimulatedObjectStore::new(SimulatedObjectStoreConfig {
                ttfb_ms: 0.0,
                ttfb_jitter_ms: 0.0,
                p99_tail_ms: 0.0,
                p99_prob: 0.0,
                per_stream_mb_s: 100_000.0,
                total_bandwidth_mb_s: 100_000.0,
                max_concurrency: 64,
                enable_cache: false,
            }),
            total_reads: AtomicUsize::new(0),
            total_bytes: AtomicU64::new(0),
            data_reads: AtomicUsize::new(0),
            data_bytes: AtomicU64::new(0),
            file_len_calls: AtomicUsize::new(0),
        }
    }

    fn reset(&self) {
        self.total_reads.store(0, Ordering::SeqCst);
        self.total_bytes.store(0, Ordering::SeqCst);
        self.data_reads.store(0, Ordering::SeqCst);
        self.data_bytes.store(0, Ordering::SeqCst);
        self.file_len_calls.store(0, Ordering::SeqCst);
    }

    fn total_reads(&self) -> usize {
        self.total_reads.load(Ordering::SeqCst)
    }

    fn total_bytes(&self) -> u64 {
        self.total_bytes.load(Ordering::SeqCst)
    }

    fn data_reads(&self) -> usize {
        self.data_reads.load(Ordering::SeqCst)
    }

    fn data_bytes(&self) -> u64 {
        self.data_bytes.load(Ordering::SeqCst)
    }

    fn file_len_calls(&self) -> usize {
        self.file_len_calls.load(Ordering::SeqCst)
    }

    fn record_read(&self, key: &str, bytes: usize) {
        self.total_reads.fetch_add(1, Ordering::SeqCst);
        self.total_bytes.fetch_add(bytes as u64, Ordering::SeqCst);
        if is_data_file_key(key) {
            self.data_reads.fetch_add(1, Ordering::SeqCst);
            self.data_bytes.fetch_add(bytes as u64, Ordering::SeqCst);
        }
    }
}

fn is_data_file_key(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    lower.ends_with(".parquet") || lower.ends_with(".goose")
}

impl ObjectStore for CountingObjectStore {
    fn schedules_reads(&self) -> bool {
        self.inner.schedules_reads()
    }

    fn supports_local_replay(&self) -> bool {
        self.inner.supports_local_replay()
    }

    fn file_len<'a>(&'a self, key: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        self.file_len_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.file_len(key)
    }

    fn file_metadata<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, exn::Result<ObjectReadMetadata, IoError>> {
        self.file_len_calls.fetch_add(1, Ordering::SeqCst);
        self.inner.file_metadata(key)
    }

    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let bytes = self.inner.get_range(key, start, len).await?;
            self.record_read(key, bytes.len());
            Ok(bytes)
        })
    }

    fn get_with_hint<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
        hint: goose_io::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let bytes = self.inner.get_with_hint(key, start, len, hint).await?;
            self.record_read(key, bytes.len());
            Ok(bytes)
        })
    }

    fn read_all_with_hint<'a>(
        &'a self,
        key: &'a str,
        hint: goose_io::CacheHint,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let bytes = self.inner.read_all_with_hint(key, hint).await?;
            self.record_read(key, bytes.len());
            Ok(bytes)
        })
    }

    fn try_read_suffix<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(u64, Bytes)>, IoError>> {
        Box::pin(async move {
            let res = self.inner.try_read_suffix(key, max_bytes).await?;
            if let Some((_, ref bytes)) = res {
                self.record_read(key, bytes.len());
            }
            Ok(res)
        })
    }

    fn try_read_suffix_with_metadata<'a>(
        &'a self,
        key: &'a str,
        max_bytes: usize,
    ) -> BoxFuture<'a, exn::Result<Option<(ObjectReadMetadata, Bytes)>, IoError>> {
        Box::pin(async move {
            let res = self
                .inner
                .try_read_suffix_with_metadata(key, max_bytes)
                .await?;
            if let Some((_, ref bytes)) = res {
                self.record_read(key, bytes.len());
            }
            Ok(res)
        })
    }
}

/// Builds a correlated dataset (`b = (a + shift) % 10`) with `rows > 100_000` so the
/// legacy online sampler would have triggered if still wired into planning.
fn correlated_batches(rows: usize, batch_rows: usize, shift: i64) -> (Schema, Vec<RowVector>) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("dk", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]);
    let mut batches = Vec::new();
    let mut offset = 0usize;
    while offset < rows {
        let len = (rows - offset).min(batch_rows);
        let ids: Vec<ScalarValue> = (offset..offset + len)
            .map(|i| ScalarValue::Int64(i as i64))
            .collect();
        let a_vals: Vec<ScalarValue> = (offset..offset + len)
            .map(|i| ScalarValue::Int64((i % 10) as i64))
            .collect();
        let b_vals: Vec<ScalarValue> = (offset..offset + len)
            .map(|i| ScalarValue::Int64(((i as i64) + shift) % 10))
            .collect();
        let dk_vals: Vec<ScalarValue> = (offset..offset + len)
            .map(|i| ScalarValue::Int64((i % 100) as i64))
            .collect();
        let s_vals: Vec<ScalarValue> = (offset..offset + len)
            .map(|i| ScalarValue::Utf8(format!("item-{}", i % 100)))
            .collect();
        batches.push(
            RowVector::new(
                Arc::new(schema.clone()),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &a_vals).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &b_vals).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &dk_vals).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &s_vals).unwrap(),
                ],
            )
            .unwrap(),
        );
        offset += len;
    }
    (schema, batches)
}

fn dim_batch() -> (Schema, RowVector) {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]);
    let ids: Vec<ScalarValue> = (0..100).map(ScalarValue::Int64).collect();
    let tags: Vec<ScalarValue> = (0..100)
        .map(|i| ScalarValue::Utf8(format!("tag-{i}")))
        .collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
        ],
    )
    .unwrap();
    (schema, batch)
}

fn session_with_workers_and_legacy_env(workers: usize) -> SessionContext {
    let config = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_hash_partitions(8)
        .with_execution_mode(if workers == 1 {
            ExecutionMode::Local
        } else {
            ExecutionMode::DistributedInProcess {
                num_workers: workers,
            }
        });
    let host = GlobalContext::builder_from_host()
        .env("GOOSE_MICRO_SAMPLE", "all")
        .build();
    SessionContext::with_config(config).with_global_context(host)
}

const CORRELATED_QUERIES: [&str; 5] = [
    "SELECT COUNT(*) FROM fact WHERE a = 3 AND b = 3",
    "SELECT COUNT(*) FROM fact WHERE a = 3 AND b = 4",
    "SELECT COUNT(*) FROM fact WHERE s LIKE '%-42%'",
    "SELECT COUNT(*) FROM fact WHERE a + b = 6",
    "SELECT d.tag, COUNT(*) FROM fact f JOIN dim d ON f.dk = d.id \
     WHERE f.a = 3 AND f.b = 3 GROUP BY d.tag",
];

fn plan_and_explain_all_workers(fact: &Arc<dyn TableSource>, dim: &Arc<dyn TableSource>) {
    for workers in [1, 4, 16] {
        let mut ctx = session_with_workers_and_legacy_env(workers);
        ctx.register_table("fact", Arc::clone(fact));
        ctx.register_table("dim", Arc::clone(dim));
        for sql in CORRELATED_QUERIES {
            let logical = ctx.query_logical_plan(sql).unwrap();
            let _ = ctx.physical_query_plan(&logical).unwrap();
            let explain = ctx.execute_etl_sql(&format!("EXPLAIN {sql}")).unwrap();
            assert!(matches!(explain, SqlOutput::Explain(_)), "{sql}");
        }
    }
}

fn write_correlated_parquet(path: &Path, rows: usize, shift: i64) {
    let (schema, batches) = correlated_batches(rows, 20_000, shift);
    write_parquet_file(path, &schema, &batches, 20_000).unwrap();
}

#[test]
fn parquet_planning_and_explain_perform_zero_object_store_io() {
    let dir = TestDir::new("phy5-zero-io-parquet");
    let fact_path = dir.path().join("fact.parquet");
    let dim_path = dir.path().join("dim.parquet");
    write_correlated_parquet(&fact_path, 120_000, 0);
    let (dim_schema, dim_rv) = dim_batch();
    write_parquet_file(&dim_path, &dim_schema, &[dim_rv], 100).unwrap();

    let store = Arc::new(CountingObjectStore::new());
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let fact: Arc<dyn TableSource> = Arc::new(
        ParquetTableSource::open_with_object_store(
            "fact",
            vec![fact_path],
            Arc::clone(&store_dyn),
            ObjectStoreScanOptions::default(),
        )
        .unwrap(),
    );
    let dim: Arc<dyn TableSource> = Arc::new(
        ParquetTableSource::open_with_object_store(
            "dim",
            vec![dim_path],
            store_dyn,
            ObjectStoreScanOptions::default(),
        )
        .unwrap(),
    );

    store.reset();
    plan_and_explain_all_workers(&fact, &dim);
    assert_eq!(
        store.total_reads(),
        0,
        "Parquet planning must perform 0 GETs"
    );
    assert_eq!(store.total_bytes(), 0, "Parquet planning must read 0 bytes");
    assert_eq!(
        store.file_len_calls(),
        0,
        "Parquet planning must perform 0 HEAD/file_len probes"
    );

    // Non-vacuous check: executing a query must actually read through CountingObjectStore.
    let mut ctx = session_with_workers_and_legacy_env(1);
    ctx.register_table("fact", fact);
    ctx.register_table("dim", dim);
    let batches = ctx
        .fixture_query("SELECT COUNT(*) FROM fact WHERE a = 3 AND b = 3")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(
        batches[0].column(0).get_scalar(0),
        ScalarValue::Int64(12_000)
    );
    assert!(store.data_reads() > 0 && store.data_bytes() > 0);
}

#[test]
fn goose_file_planning_and_explain_perform_zero_object_store_io() {
    let dir = TestDir::new("phy5-zero-io-goose");
    let fact_path = dir.path().join("fact.goose");
    let dim_path = dir.path().join("dim.goose");
    let (fact_schema, fact_batches) = correlated_batches(120_000, 20_000, 0);
    GooseFile::write_batches(
        &fact_path,
        &fact_schema,
        &fact_batches,
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();
    let (dim_schema, dim_rv) = dim_batch();
    GooseFile::write_batches(
        &dim_path,
        &dim_schema,
        &[dim_rv],
        GooseWriteOptions::default(),
        SinkWriteMode::Overwrite,
    )
    .unwrap();

    let store = Arc::new(CountingObjectStore::new());
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let fact_file =
        GooseFile::open_with_store(&fact_path.to_string_lossy(), Arc::clone(&store_dyn)).unwrap();
    let dim_file = GooseFile::open_with_store(&dim_path.to_string_lossy(), store_dyn).unwrap();
    let fact: Arc<dyn TableSource> = Arc::new(fact_file.open_table("fact"));
    let dim: Arc<dyn TableSource> = Arc::new(dim_file.open_table("dim"));

    store.reset();
    plan_and_explain_all_workers(&fact, &dim);
    assert_eq!(
        store.total_reads(),
        0,
        ".goose planning must perform 0 GETs"
    );
    assert_eq!(store.total_bytes(), 0, ".goose planning must read 0 bytes");
    assert_eq!(
        store.file_len_calls(),
        0,
        ".goose planning must perform 0 HEAD/file_len probes"
    );

    let mut ctx = session_with_workers_and_legacy_env(1);
    ctx.register_table("fact", fact);
    ctx.register_table("dim", dim);
    let batches = ctx
        .fixture_query("SELECT COUNT(*) FROM fact WHERE a = 3 AND b = 3")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(
        batches[0].column(0).get_scalar(0),
        ScalarValue::Int64(12_000)
    );
    assert!(store.data_reads() > 0 && store.data_bytes() > 0);
}

fn estimate_evidence(
    plan: &goose_ir::LogicalPlan,
    ctx: &SessionContext,
) -> goose_ir::stats::RowEstimate {
    goose_ir::stats::cardinality::estimate_with_evidence(
        plan,
        Some(ctx),
        &std::collections::HashMap::new(),
        |_| None,
    )
}

#[test]
fn iceberg_planning_and_explain_perform_zero_data_file_io() {
    let dir = TestDir::new("phy5-zero-io-iceberg");
    let fact_dir = dir.path().join("fact_iceberg");
    let dim_dir = dir.path().join("dim_iceberg");
    let (fact_schema, fact_batches) = correlated_batches(120_000, 40_000, 0);
    IcebergTableWriter::write_table(&fact_dir, &fact_schema, &fact_batches, None, 40_000, &[])
        .unwrap();
    let (dim_schema, dim_rv) = dim_batch();
    IcebergTableWriter::write_table(&dim_dir, &dim_schema, &[dim_rv], None, 100, &[]).unwrap();

    let fact_meta = fact_dir.join("metadata/v1.metadata.json");
    let dim_meta = dim_dir.join("metadata/v1.metadata.json");

    let store = Arc::new(CountingObjectStore::new());
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let fact: Arc<dyn TableSource> = Arc::new(
        IcebergTableSource::open_with_store(
            "fact",
            &fact_meta.to_string_lossy(),
            None,
            Arc::clone(&store_dyn),
            StorageCredentials::default(),
        )
        .unwrap(),
    );
    let dim: Arc<dyn TableSource> = Arc::new(
        IcebergTableSource::open_with_store(
            "dim",
            &dim_meta.to_string_lossy(),
            None,
            store_dyn,
            StorageCredentials::default(),
        )
        .unwrap(),
    );

    store.reset();
    plan_and_explain_all_workers(&fact, &dim);
    assert_eq!(
        store.data_reads(),
        0,
        "Iceberg planning must never read Parquet/Goose data files"
    );
    assert_eq!(
        store.data_bytes(),
        0,
        "Iceberg planning must read 0 data-file bytes"
    );

    let mut ctx = session_with_workers_and_legacy_env(1);
    ctx.register_table("fact", fact);
    ctx.register_table("dim", dim);
    let batches = ctx
        .fixture_query("SELECT COUNT(*) FROM fact WHERE a = 3 AND b = 3")
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(
        batches[0].column(0).get_scalar(0),
        ScalarValue::Int64(12_000)
    );
    assert!(store.data_reads() > 0 && store.data_bytes() > 0);
}

#[test]
fn offline_versioned_filter_samples_accelerate_planning_and_invalidate_on_version_change() {
    let dir = TestDir::new("phy5-versioned-filter-samples");
    let fact_path = dir.path().join("fact.parquet");
    write_correlated_parquet(&fact_path, 200_000, 0);

    let store = Arc::new(CountingObjectStore::new());
    let store_dyn: Arc<dyn ObjectStore> = Arc::clone(&store) as Arc<dyn ObjectStore>;
    let open_fact = || -> Arc<dyn TableSource> {
        Arc::new(
            ParquetTableSource::open_with_object_store(
                "fact",
                vec![fact_path.clone()],
                Arc::clone(&store_dyn),
                ObjectStoreScanOptions::default(),
            )
            .unwrap(),
        )
    };

    let sql = "SELECT id FROM fact WHERE a = 3 AND b = 3";
    let commuted_sql = "SELECT id FROM fact WHERE b = 3 AND a = 3";

    let fact_v1 = open_fact();
    let v1_tag = fact_v1.statistics_version().expect("parquet version");
    let mut ctx = SessionContext::new();
    ctx.register_table("fact", Arc::clone(&fact_v1));

    // 1. Cold planning without offline samples: zero IO, falls back to marginal estimate.
    store.reset();
    let cold_plan = ctx.query_logical_plan(sql).unwrap();
    let cold_est = estimate_evidence(&cold_plan, &ctx);
    assert_eq!(store.total_reads(), 0);
    assert_ne!(cold_est.output.source(), Provenance::SampledFilter);
    assert!(
        cold_est.output.costing_value() < 10_000.0,
        "marginal conjunctive backoff should still underestimate correlated 10% selectivity (~20k rows): {cold_est:?}"
    );

    // 2. Explicit offline collection populates the versioned cache (reads storage offline).
    let collected = ctx.collect_filter_samples_for_sql(sql).unwrap();
    assert_eq!(collected.len(), 1);
    assert_eq!(collected[0].table, "fact");
    assert_eq!(collected[0].table_version, v1_tag);
    assert!(
        (0.09..=0.11).contains(&collected[0].sample.fraction),
        "{:?}",
        collected[0]
    );
    assert!(store.data_reads() > 0);

    // 3. Planning (including commuted conjunct order) hits cache with strictly ZERO IO.
    store.reset();
    let warm_plan = ctx.query_logical_plan(commuted_sql).unwrap();
    let _ = ctx.physical_query_plan(&warm_plan).unwrap();
    let warm_est = estimate_evidence(&warm_plan, &ctx);
    assert_eq!(store.total_reads(), 0);
    assert_eq!(store.total_bytes(), 0);
    assert_eq!(warm_est.output.source(), Provenance::SampledFilter);
    assert!(
        (18_000.0..=22_000.0).contains(&warm_est.output.costing_value()),
        "cached offline sample should estimate ~20k rows: {warm_est:?}"
    );

    // 4. Export/import across a fresh SessionContext reuses the same version with ZERO IO.
    let exported = ctx.cached_filter_samples();
    let mut ctx2 = SessionContext::new();
    ctx2.register_table("fact", open_fact());
    ctx2.import_filter_samples(exported);
    store.reset();
    let imported_plan = ctx2.query_logical_plan(sql).unwrap();
    let imported_est = estimate_evidence(&imported_plan, &ctx2);
    assert_eq!(store.total_reads(), 0);
    assert_eq!(imported_est.output.source(), Provenance::SampledFilter);
    assert!(
        (18_000.0..=22_000.0).contains(&imported_est.output.costing_value()),
        "{imported_est:?}"
    );

    // 5. Rewriting the backing Parquet file changes `statistics_version()` and automatically
    //    invalidates the stale cached sample without triggering any planning-time IO.
    write_correlated_parquet(&fact_path, 200_000, 1);
    let fact_v2 = open_fact();
    let v2_tag = fact_v2.statistics_version().expect("parquet v2 version");
    assert_ne!(v1_tag, v2_tag, "rewritten file must produce a new version");
    ctx.register_table("fact", fact_v2);

    store.reset();
    let invalidated_plan = ctx.query_logical_plan(sql).unwrap();
    let invalidated_est = estimate_evidence(&invalidated_plan, &ctx);
    assert_eq!(store.total_reads(), 0);
    assert_ne!(
        invalidated_est.output.source(),
        Provenance::SampledFilter,
        "stale cached sample from v1 must not be reused for v2"
    );

    // 6. Re-collecting offline for v2 measures the new disjoint selectivity (~0) and caches v2.
    let v2_samples = ctx.collect_filter_samples_for_sql(sql).unwrap();
    assert_eq!(v2_samples.len(), 1);
    assert_eq!(v2_samples[0].table_version, v2_tag);
    assert_eq!(v2_samples[0].sample.matched_rows, 0);

    store.reset();
    let refreshed_plan = ctx.query_logical_plan(sql).unwrap();
    let refreshed_est = estimate_evidence(&refreshed_plan, &ctx);
    assert_eq!(store.total_reads(), 0);
    assert_eq!(refreshed_est.output.source(), Provenance::SampledFilter);
    assert!(
        refreshed_est.output.costing_value() < 100.0,
        "{refreshed_est:?}"
    );
}

#[test]
fn iceberg_snapshot_commit_invalidates_cached_filter_samples() {
    let dir = TestDir::new("phy5-iceberg-version-invalidation");
    let table_dir = dir.path().join("events");
    let (schema, batches_v1) = correlated_batches(20_000, 10_000, 0);
    IcebergTableWriter::write_table(&table_dir, &schema, &batches_v1, None, 10_000, &[]).unwrap();

    let src_v1: Arc<dyn TableSource> =
        Arc::new(IcebergTableSource::open("events", &table_dir, None).unwrap());
    let v1 = src_v1.statistics_version().expect("iceberg v1 version");

    let mut ctx = SessionContext::new();
    ctx.register_table("events", src_v1);
    let sql = "SELECT id FROM events WHERE a = 3 AND b = 3";
    let collected = ctx.collect_filter_samples_for_sql(sql).unwrap();
    assert_eq!(collected.len(), 1);
    assert_eq!(collected[0].table_version, v1);

    // Commit a new Iceberg snapshot via SQL COPY overwrite and re-open the table.
    let (_, batches_v2) = correlated_batches(10_000, 10_000, 1);
    ctx.register_memory("more_events", schema, batches_v2);
    ctx.execute_etl_sql(&format!(
        "COPY (SELECT * FROM more_events) TO '{}' (FORMAT ICEBERG, OVERWRITE TRUE)",
        table_dir.display()
    ))
    .unwrap();
    let src_v2: Arc<dyn TableSource> =
        Arc::new(IcebergTableSource::open("events", &table_dir, None).unwrap());
    let v2 = src_v2.statistics_version().expect("iceberg v2 version");
    assert_ne!(
        v1, v2,
        "new Iceberg snapshot must advance statistics_version"
    );

    ctx.register_table("events", src_v2);
    let plan = ctx.query_logical_plan(sql).unwrap();
    let est = estimate_evidence(&plan, &ctx);
    assert_ne!(
        est.output.source(),
        Provenance::SampledFilter,
        "cached sample from old Iceberg snapshot must be invalidated"
    );
}

#[test]
fn memory_source_version_invalidation_clear_and_inspection_isolation() {
    let (schema, batches_v1) = correlated_batches(20_000, 10_000, 0);
    let mut ctx = SessionContext::new();
    ctx.register_memory("mem", schema.clone(), batches_v1);
    let sql = "SELECT id FROM mem WHERE a = 3 AND b = 3";

    // Reject out-of-range or non-finite fractions and empty versions on insert and import.
    for bad_fraction in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, -0.01, 1.01] {
        let bad = goose_exec::filter_sample::FilterSample {
            source_rows: 20_000,
            surviving_rows: 20_000,
            sampled_rows: 10_000,
            sampled_bytes: 0,
            matched_rows: 0,
            fraction: bad_fraction,
        };
        assert!(
            ctx.insert_filter_sample(
                "mem",
                "v0",
                &[goose_ir::col("a").eq(goose_ir::lit(3))],
                bad.clone()
            )
            .is_none()
        );
        ctx.import_filter_samples([
            goose_dataframe::context::filter_sample::VersionedFilterSample {
                table: "mem".into(),
                table_version: "v0".into(),
                predicate: "a = 3".into(),
                sample: bad,
                elapsed_nanos: 0,
            },
        ]);
        assert!(ctx.cached_filter_samples().is_empty());
    }
    assert!(
        ctx.insert_filter_sample(
            "mem",
            "",
            &[goose_ir::col("a").eq(goose_ir::lit(3))],
            goose_exec::filter_sample::FilterSample {
                source_rows: 20_000,
                surviving_rows: 20_000,
                sampled_rows: 10_000,
                sampled_bytes: 0,
                matched_rows: 100,
                fraction: 0.01,
            },
        )
        .is_none()
    );

    let collected = ctx.collect_filter_samples_for_sql(sql).unwrap();
    assert_eq!(collected.len(), 1);
    let warm_plan = ctx.query_logical_plan(sql).unwrap();
    assert_eq!(
        estimate_evidence(&warm_plan, &ctx).output.source(),
        Provenance::SampledFilter
    );

    // Inspection forks ignore cached offline samples.
    let inspect = ctx.fork_for_inspection();
    let inspect_plan = inspect.query_logical_plan(sql).unwrap();
    assert_ne!(
        estimate_evidence(&inspect_plan, &inspect).output.source(),
        Provenance::SampledFilter
    );

    // Replacing a MemoryTableSource with a new table (same row count) advances its version.
    let (_, batches_v2) = correlated_batches(20_000, 10_000, 1);
    ctx.register_memory("mem", schema, batches_v2);
    let replaced_plan = ctx.query_logical_plan(sql).unwrap();
    assert_ne!(
        estimate_evidence(&replaced_plan, &ctx).output.source(),
        Provenance::SampledFilter
    );

    // Re-collect then clear_filter_samples removes all entries.
    assert_eq!(ctx.collect_filter_samples_for_sql(sql).unwrap().len(), 1);
    assert_eq!(ctx.cached_filter_samples().len(), 1);
    ctx.clear_filter_samples();
    assert!(ctx.cached_filter_samples().is_empty());
}

struct UnversionedSource {
    inner: goose_vector::MemoryTableSource,
}

impl TableSource for UnversionedSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.inner.name()
    }

    fn schema(&self) -> &Schema {
        self.inner.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        self.inner.estimated_size_bytes()
    }

    fn estimated_row_count(&self) -> Option<goose_ir::stats::Estimate<u64>> {
        self.inner.estimated_row_count()
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[goose_ir::Expr],
        morsel_size: usize,
    ) -> exn::Result<(Vec<goose_vector::IoMorsel>, goose_vector::ScanPlanStats), IoError> {
        self.inner.plan_morsels(projection, filters, morsel_size)
    }

    fn read_morsel(
        &self,
        morsel: &goose_vector::IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        self.inner.read_morsel(morsel, batch_size)
    }
}

#[test]
fn unversioned_table_source_fails_closed_for_filter_samples() {
    let (schema, batches) = correlated_batches(20_000, 10_000, 0);
    let source = Arc::new(UnversionedSource {
        inner: goose_vector::MemoryTableSource::new("stream", schema, batches),
    });
    assert!(source.statistics_version().is_none());

    let mut ctx = SessionContext::new();
    ctx.register_table("stream", source);
    let sql = "SELECT id FROM stream WHERE a = 3 AND b = 3";

    // Even if a sample is manually inserted under some version string, planning must
    // fail closed because `statistics_version()` is `None`.
    let inserted = ctx.insert_filter_sample(
        "stream",
        "v1",
        &[
            goose_ir::col_typed(None, "a", DataType::Int64).eq(goose_ir::lit(3_i64)),
            goose_ir::col_typed(None, "b", DataType::Int64).eq(goose_ir::lit(3_i64)),
        ],
        goose_exec::filter_sample::FilterSample {
            source_rows: 20_000,
            surviving_rows: 20_000,
            sampled_rows: 10_000,
            sampled_bytes: 0,
            matched_rows: 1_000,
            fraction: 0.1,
        },
    );
    assert!(inserted.is_some());
    assert!(ctx.collect_filter_samples_for_sql(sql).unwrap().is_empty());

    let plan = ctx.query_logical_plan(sql).unwrap();
    let est = estimate_evidence(&plan, &ctx);
    assert_ne!(est.output.source(), Provenance::SampledFilter);
}
