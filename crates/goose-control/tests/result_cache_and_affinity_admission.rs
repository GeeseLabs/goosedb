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

use std::any::Any;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_control::ClusterState;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::JobRequest;
use goose_control::JobState;
use goose_control::PoolConfig;
use goose_control::ResultCacheConfig;
use goose_control::pool::WarmAdmission;
use goose_control::routing::WorkerDemand;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TenantTag;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::Vector;
use serde_json::json;

fn int_table(name: &str, values: &[i64]) -> Arc<MemoryTableSource> {
    let schema = Schema::new(vec![Field::new("id", DataType::Int64, false)]);
    let scalars: Vec<_> = values.iter().copied().map(ScalarValue::Int64).collect();
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::from_scalars(&DataType::Int64, &scalars).unwrap()],
    )
    .unwrap();
    Arc::new(MemoryTableSource::new(name, schema, vec![batch]))
}

struct UnversionedCountingSource {
    inner: MemoryTableSource,
    reads: Arc<AtomicUsize>,
}

impl TableSource for UnversionedCountingSource {
    fn as_any(&self) -> &dyn Any {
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

    fn plan_morsels(
        &self,
        req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_io::IoError> {
        self.inner.plan_morsels(req)
    }

    fn read_morsel(
        &self,
        morsel: &IoMorsel,
        batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, goose_io::IoError> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        self.inner.read_morsel(morsel, batch_size)
    }
}

fn register_test_worker(cluster: &ClusterState, id: &str, addr: &str, mem_budget: Option<u64>) {
    let w = cluster
        .start_worker_registration_for_test(
            id.into(),
            addr.into(),
            None,
            (4, 4),
            1,
            cluster
                .registration_snapshot_for_test(id)
                .map(|e| e.generation),
        )
        .unwrap();
    cluster.finish_worker_registration_for_test(&w).unwrap();
    if mem_budget.is_some() {
        assert!(cluster.set_worker_memory_budget(id, mem_budget));
    }
}

#[test]
fn result_cache_config_parses_unitless_byte_sizes() {
    let cfg: ResultCacheConfig = serde_json::from_value(json!({
        "enabled": true,
        "max_size": "32MiB",
        "max_entry_size": "4MiB"
    }))
    .unwrap();
    assert!(cfg.enabled);
    assert_eq!(cfg.max_bytes, 32 * 1024 * 1024);
    assert_eq!(cfg.max_entry_bytes, 4 * 1024 * 1024);

    let cfg_int: ResultCacheConfig = serde_json::from_value(json!({
        "max_size": 1024,
        "max_entry_size": 256
    }))
    .unwrap();
    assert!(cfg_int.enabled);
    assert_eq!(cfg_int.max_bytes, 1024);
    assert_eq!(cfg_int.max_entry_bytes, 256);
}

#[test]
fn result_cache_hits_normalized_select_and_invalidates_memory_parquet_iceberg_and_goose() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        warehouse_dir: Some(dir.path().to_path_buf()),
        warehouse_location: Some(dir.path().to_string_lossy().into_owned()),
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });

    // 1. Memory table: hit on normalized SQL, immediate invalidation on table replacement.
    control
        .catalog
        .register_custom_table("mem_sales", int_table("mem_sales", &[10, 20, 30]));
    let r1 = control
        .execute_sql("SELECT SUM(id) AS total FROM mem_sales", Some(10))
        .unwrap();
    assert_eq!(r1.rows, vec![vec![json!(60)]]);
    assert_eq!(control.result_cache_stats().misses, 1);
    assert_eq!(control.result_cache_stats().hits, 0);

    // Different whitespace/casing normalizes to the same LogicalPlan -> cache hit.
    let r2 = control
        .execute_sql("select   sum(id)   as total from mem_sales", Some(10))
        .unwrap();
    assert_eq!(r2.rows, vec![vec![json!(60)]]);
    assert_eq!(r2.bytes_scanned, 0);
    assert_eq!(control.result_cache_stats().hits, 1);

    // Replace memory table -> must invalidate with zero stale reads.
    control
        .catalog
        .register_custom_table("mem_sales", int_table("mem_sales", &[10, 20, 30, 40]));
    let r3 = control
        .execute_sql("SELECT SUM(id) AS total FROM mem_sales", Some(10))
        .unwrap();
    assert_eq!(r3.rows, vec![vec![json!(100)]]);
    assert_eq!(control.result_cache_stats().misses, 2);
    assert_eq!(control.result_cache_stats().hits, 1);

    // 2. Parquet table: hit on repeat query, zero stale reads after file overwrite.
    let pq_path = dir.path().join("events.parquet");
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 1 AS v UNION ALL SELECT 2 AS v) TO '{}' WITH (FORMAT PARQUET)",
                pq_path.display()
            ),
            None,
        )
        .unwrap();
    control
        .catalog
        .register_parquet("pq_events", vec![pq_path.clone()])
        .unwrap();
    let p1 = control
        .execute_sql("SELECT SUM(v) AS s FROM pq_events", Some(10))
        .unwrap();
    assert_eq!(p1.rows, vec![vec![json!(3)]]);
    let hits_before = control.result_cache_stats().hits;
    let p2 = control
        .execute_sql("SELECT SUM(v) AS s FROM pq_events", Some(10))
        .unwrap();
    assert_eq!(p2.rows, vec![vec![json!(3)]]);
    assert_eq!(p2.bytes_scanned, 0);
    assert_eq!(control.result_cache_stats().hits, hits_before + 1);

    // Overwrite Parquet file on disk -> refresh_query_sources updates file stamp -> cache miss.
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 10 AS v UNION ALL SELECT 25 AS v UNION ALL SELECT 5 AS v) TO '{}' WITH (FORMAT PARQUET)",
                pq_path.display()
            ),
            None,
        )
        .unwrap();
    let p3 = control
        .execute_sql("SELECT SUM(v) AS s FROM pq_events", Some(10))
        .unwrap();
    assert_eq!(p3.rows, vec![vec![json!(40)]]);
    assert_eq!(control.result_cache_stats().hits, hits_before + 1);

    // 3. Iceberg table: hit on same snapshot, auto-invalidated when new snapshot commits.
    control
        .execute_sql(
            "CREATE TABLE ic_orders USING ICEBERG AS SELECT 5 AS amt UNION ALL SELECT 7 AS amt",
            None,
        )
        .unwrap();
    let ic1 = control
        .execute_sql("SELECT SUM(amt) AS s FROM ic_orders", Some(10))
        .unwrap();
    assert_eq!(ic1.rows, vec![vec![json!(12)]]);
    let hits_ic = control.result_cache_stats().hits;
    let ic2 = control
        .execute_sql("SELECT SUM(amt) AS s FROM ic_orders", Some(10))
        .unwrap();
    assert_eq!(ic2.rows, vec![vec![json!(12)]]);
    assert_eq!(ic2.bytes_scanned, 0);
    assert_eq!(control.result_cache_stats().hits, hits_ic + 1);

    // Commit a new Iceberg snapshot -> snapshot_id advances -> zero stale reads.
    control
        .execute_sql("INSERT INTO ic_orders SELECT 88 AS amt", None)
        .unwrap();
    let ic3 = control
        .execute_sql("SELECT SUM(amt) AS s FROM ic_orders", Some(10))
        .unwrap();
    assert_eq!(ic3.rows, vec![vec![json!(100)]]);
    assert_eq!(control.result_cache_stats().hits, hits_ic + 1);

    // 4. Native `.goose` table: hit on repeat query, auto-invalidated after INSERT.
    control
        .execute_sql(
            "CREATE TABLE g_items USING GOOSE AS SELECT 11 AS x UNION ALL SELECT 9 AS x",
            None,
        )
        .unwrap();
    let g1 = control
        .execute_sql("SELECT SUM(x) AS s FROM g_items", Some(10))
        .unwrap();
    assert_eq!(g1.rows, vec![vec![json!(20)]]);
    let hits_g = control.result_cache_stats().hits;
    let g2 = control
        .execute_sql("SELECT SUM(x) AS s FROM g_items", Some(10))
        .unwrap();
    assert_eq!(g2.rows, vec![vec![json!(20)]]);
    assert_eq!(g2.bytes_scanned, 0);
    assert_eq!(control.result_cache_stats().hits, hits_g + 1);

    control
        .execute_sql("INSERT INTO g_items SELECT 30 AS x", None)
        .unwrap();
    let g3 = control
        .execute_sql("SELECT SUM(x) AS s FROM g_items", Some(10))
        .unwrap();
    assert_eq!(g3.rows, vec![vec![json!(50)]]);
    assert_eq!(control.result_cache_stats().hits, hits_g + 1);
}

#[test]
fn result_cache_isolates_tenants_and_bypasses_nondeterministic_or_unversioned_sources() {
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    control
        .catalog
        .register_custom_table("shared_t", int_table("shared_t", &[1, 2, 3]));

    // Tenant A populates the cache; Tenant B must NOT hit Tenant A's entry.
    let tenant_a = control.session_overlay_with_tenant(TenantTag::new("tenant-a", 1).unwrap());
    let tenant_b = control.session_overlay_with_tenant(TenantTag::new("tenant-b", 1).unwrap());

    let a1 = tenant_a
        .execute_sql("SELECT SUM(id) AS s FROM shared_t", Some(10))
        .unwrap();
    assert_eq!(a1.rows, vec![vec![json!(6)]]);
    assert_eq!(control.result_cache_stats().misses, 1);
    assert_eq!(control.result_cache_stats().hits, 0);

    let b1 = tenant_b
        .execute_sql("SELECT SUM(id) AS s FROM shared_t", Some(10))
        .unwrap();
    assert_eq!(b1.rows, vec![vec![json!(6)]]);
    assert_eq!(control.result_cache_stats().misses, 2);
    assert_eq!(control.result_cache_stats().hits, 0);

    // Repeating under Tenant A hits Tenant A's entry.
    let a2 = tenant_a
        .execute_sql("SELECT SUM(id) AS s FROM shared_t", Some(10))
        .unwrap();
    assert_eq!(a2.rows, vec![vec![json!(6)]]);
    assert_eq!(control.result_cache_stats().hits, 1);

    // Non-deterministic functions strictly bypass the cache.
    let hits_before = control.result_cache_stats().hits;
    for sql in [
        "SELECT NOW() AS ts",
        "SELECT CURRENT_TIMESTAMP AS ts",
        "SELECT RANDOM() AS r",
        "SELECT UUID() AS u",
    ] {
        let first = control.execute_sql(sql, Some(10)).unwrap();
        let second = control.execute_sql(sql, Some(10)).unwrap();
        if sql.contains("UUID") || sql.contains("RANDOM") {
            assert_ne!(first.rows, second.rows, "volatile SQL must not be cached");
        }
    }
    assert_eq!(control.result_cache_stats().hits, hits_before);
    assert!(control.result_cache_stats().bypasses >= 8);

    // Unversioned custom TableSource strictly bypasses cache and reads every time.
    let reads = Arc::new(AtomicUsize::new(0));
    let inner = MemoryTableSource::new(
        "opaque_src",
        Schema::new(vec![Field::new("id", DataType::Int64, false)]),
        vec![
            RowVector::new(
                Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
                vec![
                    Vector::from_scalars(
                        &DataType::Int64,
                        &[ScalarValue::Int64(7), ScalarValue::Int64(8)],
                    )
                    .unwrap(),
                ],
            )
            .unwrap(),
        ],
    );
    control.catalog.register_custom_table(
        "opaque_src",
        Arc::new(UnversionedCountingSource {
            inner,
            reads: Arc::clone(&reads),
        }),
    );
    let u1 = control
        .execute_sql("SELECT SUM(id) FROM opaque_src", Some(10))
        .unwrap();
    let u2 = control
        .execute_sql("SELECT SUM(id) FROM opaque_src", Some(10))
        .unwrap();
    assert_eq!(u1.rows, vec![vec![json!(15)]]);
    assert_eq!(u2.rows, vec![vec![json!(15)]]);
    assert_eq!(
        reads.load(Ordering::SeqCst),
        2,
        "unversioned source must bypass cache and execute every time"
    );
    assert_eq!(control.result_cache_stats().hits, hits_before);
}

#[test]
fn result_cache_enforces_lru_eviction_and_max_entry_bounds() {
    let q1 = "SELECT SUM(id) AS s FROM nums WHERE id <= 50";
    let q2 = "SELECT SUM(id) AS s FROM nums WHERE id <= 100";
    let q3 = "SELECT SUM(id) AS s FROM nums WHERE id <= 150";
    let nums = int_table("nums", &(1..=16_384).collect::<Vec<_>>());
    let make_control = |result_cache| {
        let control = ControlPlane::new(ControlPlaneConfig {
            result_cache,
            ..Default::default()
        });
        control.catalog.register_custom_table("nums", nums.clone());
        control
    };

    // Measure a complete entry and leave room for profile timing variations.
    let probe = make_control(ResultCacheConfig::enabled());
    probe.execute_sql(q1, Some(10)).unwrap();
    let bytes = probe.result_cache_stats().bytes;
    assert!(bytes > 0);
    let max_entry_bytes = bytes + bytes / 4;
    let max_bytes = 2 * max_entry_bytes;
    let control = make_control(ResultCacheConfig::bounded(max_bytes, max_entry_bytes));

    let big = control
        .execute_sql("SELECT id FROM nums ORDER BY id", Some(16_384))
        .unwrap();
    assert_eq!(big.total_rows, 16_384);
    assert!(goose_control::result_cache::batches_approx_bytes(&big.batches) > max_entry_bytes);
    assert_eq!(control.result_cache_stats().entries, 0);
    assert_eq!(control.result_cache_stats().oversized_skips, 1);

    control.execute_sql(q1, Some(10)).unwrap();
    control.execute_sql(q2, Some(10)).unwrap();
    assert_eq!(control.result_cache_stats().entries, 2);

    // Touch Q1 so Q2 becomes the least-recently-used entry.
    control.execute_sql(q1, Some(10)).unwrap();
    let hits_after_touch = control.result_cache_stats().hits;
    assert_eq!(hits_after_touch, 1);

    // Inserting Q3 exceeds the budget and must evict Q2 while keeping Q1 resident.
    control.execute_sql(q3, Some(10)).unwrap();
    let stats = control.result_cache_stats();
    assert!(
        stats.bytes <= max_bytes,
        "cache exceeded max_bytes: {stats:?}"
    );
    assert_eq!((stats.entries, stats.evictions), (2, 1));

    // Q1 is still cached (hit), while Q2 was evicted (miss).
    control.execute_sql(q1, Some(10)).unwrap();
    assert_eq!(control.result_cache_stats().hits, hits_after_touch + 1);
    let misses_before_q2 = control.result_cache_stats().misses;
    control.execute_sql(q2, Some(10)).unwrap();
    assert_eq!(control.result_cache_stats().misses, misses_before_q2 + 1);
}

#[tokio::test]
async fn result_cache_accelerates_job_submissions() {
    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    control
        .catalog
        .register_custom_table("job_t", int_table("job_t", &[3, 4, 5]));

    let j1 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT SUM(id) AS total FROM job_t"),
        )
        .unwrap();
    let j1 = control
        .jobs
        .wait(&j1.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(j1.state, JobState::Succeeded);
    assert_eq!(j1.total_rows, 1);
    assert_eq!(control.result_cache_stats().misses, 1);
    assert_eq!(control.result_cache_stats().hits, 0);

    let j2 = control
        .jobs
        .submit(
            control.clone(),
            JobRequest::sql("SELECT SUM(id) AS total FROM job_t"),
        )
        .unwrap();
    let j2 = control
        .jobs
        .wait(&j2.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(j2.state, JobState::Succeeded);
    assert_eq!(j2.total_rows, 1);
    assert_eq!(j2.bytes_scanned, 0);
    assert_eq!(control.result_cache_stats().hits, 1);
}

#[test]
fn table_affinity_rendezvous_selection_pins_subcluster_and_overflows_under_load() {
    let cluster = Arc::new(ClusterState::new(1));
    let cfg = PoolConfig {
        slots_per_worker: 4,
        scale_out_threshold_bytes: 1,
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    for i in 0..8 {
        register_test_worker(
            &cluster,
            &format!("w{i}"),
            &format!("127.0.0.1:{}", 19000 + i),
            None,
        );
    }

    let orders = vec!["s3://lake/orders".to_owned()];
    let demand_orders =
        WorkerDemand::new(2, 16 << 20, Some(2), 4, 1).with_affinity_keys(orders.clone());

    // 1. Repeated queries against the same table consistently pick the exact same 2-worker subset.
    let first_subset = match pool.try_publish_warm(&cluster, "q1", &demand_orders, 2, false) {
        WarmAdmission::Published(lease) => lease.worker_ids(),
        other => panic!(
            "expected warm lease, got {:?}",
            std::mem::discriminant(&other)
        ),
    };
    assert_eq!(first_subset.len(), 2);
    for round in 2..=6 {
        let subset =
            match pool.try_publish_warm(&cluster, &format!("q{round}"), &demand_orders, 2, false) {
                WarmAdmission::Published(lease) => lease.worker_ids(),
                other => panic!(
                    "expected warm lease, got {:?}",
                    std::mem::discriminant(&other)
                ),
            };
        assert_eq!(
            subset, first_subset,
            "idle queries on the same table must consistently pick the same affinity subcluster"
        );
    }

    // 2. Order-independent multi-table affinity keys produce the exact same subcluster.
    let join_order_1 = WorkerDemand::new(2, 512 << 20, Some(8), 4, 1).with_affinity_keys(vec![
        "s3://lake/orders".into(),
        "s3://lake/customers".into(),
    ]);
    let join_order_2 = WorkerDemand::new(2, 512 << 20, Some(8), 4, 1).with_affinity_keys(vec![
        "s3://lake/customers".into(),
        "s3://lake/orders".into(),
    ]);
    assert_eq!(
        pool.select_workers_preview(&cluster, 2, &join_order_1.affinity_keys, 0),
        pool.select_workers_preview(&cluster, 2, &join_order_2.affinity_keys, 0),
    );

    // 3. Different tables spread across multiple distinct worker subsets in the 8-node cluster.
    let mut distinct_workers = BTreeSet::new();
    for table in [
        "s3://lake/orders",
        "s3://lake/customers",
        "s3://lake/lineitem",
        "s3://lake/part",
        "s3://lake/supplier",
        "s3://lake/nation",
    ] {
        let picked = pool.select_workers_preview(&cluster, 2, &[table.to_owned()], 0);
        assert_eq!(picked.len(), 2);
        distinct_workers.extend(picked);
    }
    assert!(
        distinct_workers.len() >= 4,
        "rendezvous hashing should distribute tables across cluster: {distinct_workers:?}"
    );

    // 4. Bounded-load overflow: once the preferred affinity subset exceeds the bounded load cap,
    //    concurrent queries spill over to idle workers; when leases drop, affinity returns.
    let l1 = match pool.try_publish_warm(&cluster, "hold1", &demand_orders, 2, false) {
        WarmAdmission::Published(lease) => lease,
        _ => panic!("expected l1"),
    };
    assert_eq!(l1.worker_ids(), first_subset);

    let l2 = match pool.try_publish_warm(&cluster, "hold2", &demand_orders, 2, false) {
        WarmAdmission::Published(lease) => lease,
        _ => panic!("expected l2"),
    };
    // With 2 leased slots on first_subset out of 8 workers, bounded load overflows hold3.
    let l3 = match pool.try_publish_warm(&cluster, "hold3", &demand_orders, 2, false) {
        WarmAdmission::Published(lease) => lease,
        _ => panic!("expected l3"),
    };
    assert_ne!(
        l3.worker_ids(),
        first_subset,
        "overloaded affinity subset must spill over to idle workers"
    );
    drop((l1, l2, l3));

    // After load drains, the next query returns to the preferred affinity subcluster.
    let after = pool.select_workers_preview(&cluster, 2, &orders, 0);
    assert_eq!(after, first_subset);
}

#[test]
fn memory_aware_admission_queues_heavy_queries_and_prevents_oversubscription() {
    const MIB: u64 = 1024 * 1024;
    let cluster = Arc::new(ClusterState::new(1));
    let cfg = PoolConfig {
        slots_per_worker: 4,
        scale_out_threshold_bytes: 1,
        default_worker_memory_bytes: Some(100 * MIB),
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    register_test_worker(&cluster, "w0", "127.0.0.1:19100", Some(100 * MIB));
    register_test_worker(&cluster, "w1", "127.0.0.1:19101", Some(100 * MIB));

    // Each heavy query needs 120 MiB total across 2 workers (60 MiB/worker).
    // Worker budget is 100 MiB, so only 1 heavy query fits concurrently even though
    // slots_per_worker is 4.
    let heavy_demand =
        WorkerDemand::new(2, 120 * MIB, Some(8), 4, 1).with_estimated_memory_bytes(120 * MIB);

    let first = match pool.try_publish_warm(&cluster, "heavy_1", &heavy_demand, 2, false) {
        WarmAdmission::Published(lease) => lease,
        _ => panic!("first heavy query must be admitted"),
    };
    assert_eq!(pool.worker_reserved_memory("w0"), 60 * MIB);
    assert_eq!(pool.worker_reserved_memory("w1"), 60 * MIB);

    // Second heavy query cannot fit in warm fast path (60 + 60 = 120 > 100 MiB).
    assert!(matches!(
        pool.try_publish_warm(&cluster, "heavy_2", &heavy_demand, 2, false),
        WarmAdmission::Unavailable
    ));

    // Meanwhile a streaming query (0 reserved memory) still fits on available slots.
    let streaming_demand =
        WorkerDemand::new(2, 120 * MIB, Some(8), 4, 1).with_estimated_memory_bytes(0);
    let streaming_lease =
        match pool.try_publish_warm(&cluster, "stream_1", &streaming_demand, 2, false) {
            WarmAdmission::Published(lease) => lease,
            _ => panic!("streaming query with 0 memory reservation must still fit"),
        };
    drop(streaming_lease);

    // Launch 3 more heavy queries concurrently through the WFQ queue: none may overlap
    // with `first` or each other, and all 3 must complete cleanly once leases release.
    let in_flight = Arc::new(AtomicUsize::new(1));
    let max_concurrent = Arc::new(AtomicUsize::new(1));
    let queued_seen = Arc::new(AtomicUsize::new(0));

    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for idx in 2..=4 {
            let pool_ref = Arc::clone(pool);
            let cluster_ref = Arc::clone(&cluster);
            let in_flight = Arc::clone(&in_flight);
            let max_concurrent = Arc::clone(&max_concurrent);
            let queued_seen = Arc::clone(&queued_seen);
            handles.push(scope.spawn(move || {
                let lease = pool_ref
                    .acquire_with_demand(
                        &cluster_ref,
                        &format!("heavy_{idx}"),
                        goose_control::pool::PoolAcquireRequest {
                            need: 2,
                            bytes: 120 * MIB,
                            affinity_keys: &[],
                            estimated_memory_bytes: 120 * MIB,
                        },
                        None,
                        |state| {
                            if state == JobState::Queued {
                                queued_seen.fetch_add(1, Ordering::SeqCst);
                            }
                            Ok(())
                        },
                    )
                    .unwrap();
                let active = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                max_concurrent.fetch_max(active, Ordering::SeqCst);
                assert!(
                    pool_ref.worker_reserved_memory("w0") <= 100 * MIB
                        && pool_ref.worker_reserved_memory("w1") <= 100 * MIB,
                    "worker memory budget must never be oversubscribed"
                );
                std::thread::sleep(Duration::from_millis(30));
                in_flight.fetch_sub(1, Ordering::SeqCst);
                drop(lease);
            }));
        }

        // Hold the first lease briefly so queued queries enter the WFQ queue.
        std::thread::sleep(Duration::from_millis(80));
        assert_eq!(
            in_flight.load(Ordering::SeqCst),
            1,
            "second heavy query must wait while first holds 60 MiB/worker"
        );
        in_flight.fetch_sub(1, Ordering::SeqCst);
        drop(first);

        for h in handles {
            h.join().unwrap();
        }
    });

    assert_eq!(
        max_concurrent.load(Ordering::SeqCst),
        1,
        "4 heavy 60MiB/worker queries on 100MiB workers must serialize without OOM oversubscription"
    );
    assert!(
        queued_seen.load(Ordering::SeqCst) >= 1,
        "waiting heavy queries must enter JobState::Queued in WFQ"
    );
    assert_eq!(pool.worker_reserved_memory("w0"), 0);
    assert_eq!(pool.worker_reserved_memory("w1"), 0);

    // Oversized single query (300 MiB across 2 workers = 150 MiB/worker > 100 MiB budget)
    // must not deadlock: it admits exclusively on empty workers and clamps its reservation.
    let oversized =
        WorkerDemand::new(2, 300 * MIB, Some(8), 4, 1).with_estimated_memory_bytes(300 * MIB);
    let solo = match pool.try_publish_warm(&cluster, "oversized_1", &oversized, 2, false) {
        WarmAdmission::Published(lease) => lease,
        _ => panic!("oversized query on empty workers must not deadlock"),
    };
    assert_eq!(pool.worker_reserved_memory("w0"), 100 * MIB);
    assert_eq!(pool.worker_reserved_memory("w1"), 100 * MIB);
    // While oversized query runs, another memory-requiring query cannot co-run.
    assert!(matches!(
        pool.try_publish_warm(&cluster, "heavy_blocked", &heavy_demand, 2, false),
        WarmAdmission::Unavailable
    ));
    drop(solo);
    assert_eq!(pool.worker_reserved_memory("w0"), 0);
    assert_eq!(pool.worker_reserved_memory("w1"), 0);
}

#[test]
fn result_cache_discards_stale_admission_hint_when_catalog_mutates_while_queued() {
    let dir = tempfile::tempdir().unwrap();
    let v1_pq = dir.path().join("v1.parquet");
    let v2_pq = dir.path().join("v2.parquet");

    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes: 1,
        num_threads: 2,
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 10 AS v UNION ALL SELECT 20 AS v) TO '{}' WITH (FORMAT PARQUET)",
                v1_pq.display()
            ),
            None,
        )
        .unwrap();
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 999 AS v) TO '{}' WITH (FORMAT PARQUET)",
                v2_pq.display()
            ),
            None,
        )
        .unwrap();
    control
        .catalog
        .register_parquet("race_t", vec![v1_pq.clone()])
        .unwrap();

    // Start a static pool with 1 single-slot worker and hold its slot so the query pauses
    // between admission_plan (snapshot S1) and execution (snapshot S2).
    let mut worker = goose_distributed::WorkerNode::start_with_storage(
        "127.0.0.1:0",
        goose_exec::ExecutionConfig::default().with_num_drivers(1),
        goose_lakehouse::io_storage_provider(),
    )
    .unwrap();
    control
        .register_worker("w0".into(), worker.addr(), None, 1)
        .unwrap();
    let guard = control
        .cluster
        .start_pool(PoolConfig {
            slots_per_worker: 1,
            scale_out_threshold_bytes: 1,
            target_bytes_per_worker: 1,
            ..Default::default()
        })
        .unwrap();
    let held = guard
        .pool_for_test()
        .acquire(&control.cluster, "hold_slot", 1, 1, None, |_| Ok(()))
        .unwrap();

    let sql = "SELECT SUM(v) AS total FROM race_t";
    let control_bg = control.clone();
    let handle = std::thread::spawn(move || control_bg.execute_sql(sql, Some(10)).unwrap());

    // Wait until the worker thread finishes admission_plan on S1 and queues in the pool.
    let deadline = fastant::Instant::now() + Duration::from_secs(5);
    while control.cluster.cluster_metrics().queued_jobs == 0 {
        assert!(fastant::Instant::now() < deadline);
        std::thread::sleep(Duration::from_millis(10));
    }
    control
        .catalog
        .register_parquet("race_t", vec![v2_pq.clone()])
        .unwrap();
    drop(held);

    let res = handle.join().unwrap();
    assert_eq!(res.rows, vec![vec![json!(999)]]);
    worker.stop();

    // Switching back to S1 must NOT read a poisoned S2 result from Key(S1).
    control
        .catalog
        .register_parquet("race_t", vec![v1_pq.clone()])
        .unwrap();
    let check = control.execute_sql(sql, Some(10)).unwrap();
    assert_eq!(
        check.rows,
        vec![vec![json!(30)]],
        "S2 execution after admission invalidation must never poison Key(S1)"
    );
}

#[tokio::test]
async fn result_cache_isolates_job_inputs_roles_policies_authorizer_and_information_schema() {
    struct AllowAllAuthorizer;
    impl goose_control::TableAuthorizer for AllowAllAuthorizer {
        fn authorize(
            &self,
            _principal: &goose_io::auth::Principal,
            _access: goose_control::TableAccess,
            _resource: &goose_control::TableResource<'_>,
        ) -> exn::Result<(), goose_control::ControlError> {
            Ok(())
        }
    }

    let control = ControlPlane::new(ControlPlaneConfig {
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    control
        .catalog
        .register_custom_table("base_t", int_table("base_t", &[1, 2, 3]));

    // 1. Two jobs with different `req.inputs` under the exact same alias must never collide.
    let up_a = control
        .jobs
        .submit(control.clone(), JobRequest::sql("SELECT 11 AS x"))
        .unwrap();
    let up_a = control
        .jobs
        .wait(&up_a.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(up_a.state, JobState::Succeeded);

    let up_b = control
        .jobs
        .submit(control.clone(), JobRequest::sql("SELECT 22 AS x"))
        .unwrap();
    let up_b = control
        .jobs
        .wait(&up_b.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(up_b.state, JobState::Succeeded);

    let mut req_a = JobRequest::sql("SELECT SUM(x) AS s FROM cell_in");
    req_a.inputs.insert("cell_in".into(), up_a.job_id.clone());
    let down_a = control.jobs.submit(control.clone(), req_a).unwrap();
    let down_a = control
        .jobs
        .wait(&down_a.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(down_a.state, JobState::Succeeded);
    let rows_a = control.jobs.page(&down_a, 0, 10).unwrap();
    assert_eq!(rows_a, vec![vec![json!(11)]]);

    let mut req_b = JobRequest::sql("SELECT SUM(x) AS s FROM cell_in");
    req_b.inputs.insert("cell_in".into(), up_b.job_id.clone());
    let down_b = control.jobs.submit(control.clone(), req_b).unwrap();
    let down_b = control
        .jobs
        .wait(&down_b.job_id, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(down_b.state, JobState::Succeeded);
    let rows_b = control.jobs.page(&down_b, 0, 10).unwrap();
    assert_eq!(
        rows_b,
        vec![vec![json!(22)]],
        "job-private req.inputs under the same alias must bypass cache and never collide"
    );

    // 2. information_schema virtual tables always bypass the cache.
    let hits_before_info = control.result_cache_stats().hits;
    let info1 = control
        .execute_sql(
            "SELECT COUNT(*) AS c FROM information_schema.tables",
            Some(10),
        )
        .unwrap();
    control
        .catalog
        .register_custom_table("extra_t", int_table("extra_t", &[9]));
    let info2 = control
        .execute_sql(
            "SELECT COUNT(*) AS c FROM information_schema.tables",
            Some(10),
        )
        .unwrap();
    assert_ne!(info1.rows, info2.rows);
    assert_eq!(control.result_cache_stats().hits, hits_before_info);

    // 3. Distinct principal roles must never share cache entries.
    let mut role_a = control.clone();
    let mut principal_a = (*role_a.principal_mut_for_test()).as_ref().clone();
    principal_a.roles = vec!["analyst".into()];
    *role_a.principal_mut_for_test() = Arc::new(principal_a);

    let mut role_b = control.clone();
    let mut principal_b = (*role_b.principal_mut_for_test()).as_ref().clone();
    principal_b.roles = vec!["finance".into()];
    *role_b.principal_mut_for_test() = Arc::new(principal_b);

    let hits_roles = control.result_cache_stats().hits;
    role_a
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    role_b
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    assert_eq!(
        control.result_cache_stats().hits,
        hits_roles,
        "different principal roles must produce distinct cache keys"
    );
    role_a
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    assert_eq!(control.result_cache_stats().hits, hits_roles + 1);

    // 4. Changing CatalogAccessPolicy invalidates / separates the cache domain.
    let hits_policy = control.result_cache_stats().hits;
    let mut rules = std::collections::BTreeMap::new();
    rules.insert(
        "lake".to_owned(),
        goose_control::CatalogAccessRule {
            public: false,
            allow_roles: vec!["analyst".into()],
            maintain_roles: Vec::new(),
            write_roles: Vec::new(),
        },
    );
    control.set_access_policy(Some(goose_control::CatalogAccessPolicy::deny_by_default(
        rules,
    )));
    role_a
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    assert_eq!(
        control.result_cache_stats().hits,
        hits_policy,
        "changed CatalogAccessPolicy must not hit prior cache entries"
    );

    // 5. Custom TableAuthorizer strictly bypasses the cache.
    let custom_auth = control
        .clone()
        .with_table_authorizer(Arc::new(AllowAllAuthorizer));
    let hits_auth = control.result_cache_stats().hits;
    let bypass_auth = control.result_cache_stats().bypasses;
    custom_auth
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    custom_auth
        .execute_sql("SELECT SUM(id) AS s FROM base_t", Some(10))
        .unwrap();
    assert_eq!(control.result_cache_stats().hits, hits_auth);
    assert!(control.result_cache_stats().bypasses >= bypass_auth + 2);
}

#[test]
fn result_cache_distinguishes_pinned_and_time_travel_iceberg_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        warehouse_dir: Some(dir.path().to_path_buf()),
        warehouse_location: Some(dir.path().to_string_lossy().into_owned()),
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });

    control
        .execute_sql(
            "CREATE TABLE ic_tt USING ICEBERG AS SELECT 10 AS v UNION ALL SELECT 15 AS v",
            None,
        )
        .unwrap();
    let s1 = control
        .catalog
        .get_table("ic_tt")
        .unwrap()
        .snapshot_id
        .expect("initial snapshot id");

    control
        .execute_sql("INSERT INTO ic_tt SELECT 75 AS v", None)
        .unwrap();
    let s2 = control
        .catalog
        .get_table("ic_tt")
        .unwrap()
        .snapshot_id
        .expect("second snapshot id");
    assert_ne!(s1, s2);
    let ic_location = control.catalog.get_table("ic_tt").unwrap().location;

    // Register pinned at S1 -> 25 (miss then hit), then re-pin to S2 on the SAME metadata file ->
    // 100.
    control
        .catalog
        .register_iceberg_location("ic_pin", &ic_location, Some(s1), Default::default())
        .unwrap();
    let r_s1 = control
        .execute_sql("SELECT SUM(v) AS total FROM ic_pin", Some(10))
        .unwrap();
    assert_eq!(r_s1.rows, vec![vec![json!(25)]]);
    let hits = control.result_cache_stats().hits;
    let r_s1_hit = control
        .execute_sql("SELECT SUM(v) AS total FROM ic_pin", Some(10))
        .unwrap();
    assert_eq!(r_s1_hit.rows, vec![vec![json!(25)]]);
    assert_eq!(control.result_cache_stats().hits, hits + 1);

    control
        .catalog
        .register_iceberg_location("ic_pin", &ic_location, Some(s2), Default::default())
        .unwrap();
    let r_s2 = control
        .execute_sql("SELECT SUM(v) AS total FROM ic_pin", Some(10))
        .unwrap();
    assert_eq!(
        r_s2.rows,
        vec![vec![json!(100)]],
        "re-pinning to a different snapshot in the same Iceberg metadata file must not serve stale S1 result"
    );
    assert_eq!(control.result_cache_stats().hits, hits + 1);

    // SQL time travel (AT (VERSION => ...)) on two snapshots also produces distinct cached results.
    let tt1 = control
        .execute_sql(
            &format!("SELECT SUM(v) AS total FROM ic_tt AT (VERSION => {s1})"),
            Some(10),
        )
        .unwrap();
    assert_eq!(tt1.rows, vec![vec![json!(25)]]);
    let tt2 = control
        .execute_sql(
            &format!("SELECT SUM(v) AS total FROM ic_tt AT (VERSION => {s2})"),
            Some(10),
        )
        .unwrap();
    assert_eq!(tt2.rows, vec![vec![json!(100)]]);
}

#[test]
fn result_cache_bypasses_nondeterministic_subqueries_and_handles_directory_sources() {
    let dir = tempfile::tempdir().unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        warehouse_dir: Some(dir.path().to_path_buf()),
        warehouse_location: Some(dir.path().to_string_lossy().into_owned()),
        result_cache: ResultCacheConfig::enabled(),
        ..Default::default()
    });
    control
        .catalog
        .register_custom_table("sub_t", int_table("sub_t", &[1, 2, 3, 4, 5]));

    // 1. P1-5: Non-deterministic ScalarSubquery and EXISTS must bypass cache, including plan check.
    let hits_sub = control.result_cache_stats().hits;
    control
        .execute_sql(
            "SELECT COUNT(*) FROM sub_t WHERE id >= (SELECT CAST(RANDOM() * 1 AS BIGINT))",
            Some(10),
        )
        .unwrap();
    control
        .execute_sql(
            "SELECT COUNT(*) FROM sub_t WHERE id >= (SELECT CAST(RANDOM() * 1 AS BIGINT))",
            Some(10),
        )
        .unwrap();
    control
        .execute_sql(
            "SELECT COUNT(*) FROM sub_t WHERE EXISTS (SELECT 1 WHERE RANDOM() >= 0.0)",
            Some(10),
        )
        .unwrap();
    control
        .execute_sql(
            "SELECT COUNT(*) FROM sub_t WHERE EXISTS (SELECT 1 WHERE RANDOM() >= 0.0)",
            Some(10),
        )
        .unwrap();
    assert_eq!(control.result_cache_stats().hits, hits_sub);

    let nondet_subplan = goose_ir::LogicalPlan::Project {
        input: Box::new(goose_ir::LogicalPlan::Values {
            schema: Schema::empty(),
            rows: vec![vec![]],
        }),
        exprs: vec![Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Random,
            args: vec![],
            data_type: DataType::Float64,
        }],
        schema: Schema::new(vec![Field::new("r", DataType::Float64, false)]),
    };
    let outer_plan = goose_ir::LogicalPlan::Filter {
        input: Box::new(goose_ir::LogicalPlan::Values {
            schema: Schema::new(vec![Field::new("id", DataType::Int64, false)]),
            rows: vec![vec![ScalarValue::Int64(1)]],
        }),
        predicate: Expr::Exists {
            subquery: Box::new(nondet_subplan),
            negated: false,
        },
    };
    assert!(
        !goose_control::result_cache::plan_is_deterministic(&outer_plan),
        "plan_is_deterministic must inspect nested subqueries"
    );

    // 2. P1-3: Local directory TextTableSource & glob TextTableSource bypass cache.
    let csv_dir = dir.path().join("csv_ds");
    std::fs::create_dir_all(&csv_dir).unwrap();
    std::fs::write(csv_dir.join("a.csv"), "v\n10\n20\n").unwrap();
    control
        .catalog
        .register_text_locations(
            "csv_dir_t",
            vec![csv_dir.to_string_lossy().into_owned()],
            Default::default(),
        )
        .unwrap();
    let hits_csv = control.result_cache_stats().hits;
    control
        .execute_sql("SELECT SUM(v) FROM csv_dir_t", Some(10))
        .unwrap();
    control
        .execute_sql("SELECT SUM(v) FROM csv_dir_t", Some(10))
        .unwrap();
    assert_eq!(
        control.result_cache_stats().hits,
        hits_csv,
        "directory TextTableSource must bypass cache"
    );

    control
        .catalog
        .register_text_locations(
            "csv_glob_t",
            vec![format!("{}/*.csv", csv_dir.display())],
            Default::default(),
        )
        .unwrap();
    control
        .execute_sql("SELECT SUM(v) FROM csv_glob_t", Some(10))
        .unwrap();
    control
        .execute_sql("SELECT SUM(v) FROM csv_glob_t", Some(10))
        .unwrap();
    assert_eq!(
        control.result_cache_stats().hits,
        hits_csv,
        "glob TextTableSource must bypass cache"
    );

    // 3. P1-3: Externally adding a .goose file into a local directory invalidates/bypasses cache.
    let goose_dir = dir.path().join("goose_ds");
    let g_part2 = goose_dir.join("part2.goose");
    control
        .execute_sql(
            &format!(
                "CREATE TABLE goose_dir_t USING GOOSE LOCATION '{}' AS SELECT 10 AS v",
                goose_dir.display()
            ),
            None,
        )
        .unwrap();
    let g1 = control
        .execute_sql("SELECT SUM(v) AS s FROM goose_dir_t", Some(10))
        .unwrap();
    assert_eq!(g1.rows, vec![vec![json!(10)]]);
    let hits_g = control.result_cache_stats().hits;
    let g2 = control
        .execute_sql("SELECT SUM(v) AS s FROM goose_dir_t", Some(10))
        .unwrap();
    assert_eq!(g2.rows, vec![vec![json!(10)]]);
    assert_eq!(control.result_cache_stats().hits, hits_g + 1);

    // Drop a second .goose file into the directory externally: cache must NOT hit.
    control
        .execute_sql(
            &format!(
                "COPY (SELECT 25 AS v) TO '{}' WITH (FORMAT GOOSE)",
                g_part2.display()
            ),
            None,
        )
        .unwrap();
    let hits_after_ext = control.result_cache_stats().hits;
    control
        .execute_sql("SELECT SUM(v) AS s FROM goose_dir_t", Some(10))
        .unwrap();
    assert_eq!(
        control.result_cache_stats().hits,
        hits_after_ext,
        "externally added .goose file in directory must bypass stale cache entry"
    );
    // Inserting into the table refreshes the directory reader and caches the updated snapshot.
    control
        .execute_sql("INSERT INTO goose_dir_t SELECT 5 AS v", None)
        .unwrap();
    let g3 = control
        .execute_sql("SELECT SUM(v) AS s FROM goose_dir_t", Some(10))
        .unwrap();
    assert_eq!(g3.rows, vec![vec![json!(40)]]);
    let hits_new = control.result_cache_stats().hits;
    let g4 = control
        .execute_sql("SELECT SUM(v) AS s FROM goose_dir_t", Some(10))
        .unwrap();
    assert_eq!(g4.rows, vec![vec![json!(40)]]);
    assert_eq!(control.result_cache_stats().hits, hits_new + 1);
}

#[test]
fn partial_grant_recalculates_memory_to_fixed_point_and_queues_on_worker_budget() {
    const MIB: u64 = 1024 * 1024;

    // 1. Partial grant shrinks candidate set and recalculates per-worker memory to fixed point.
    let cluster = Arc::new(ClusterState::new(1));
    let cfg = PoolConfig {
        slots_per_worker: 4,
        scale_out_threshold_bytes: 1,
        default_worker_memory_bytes: Some(100 * MIB),
        ..Default::default()
    };
    let guard = cluster.start_pool(cfg).unwrap();
    let pool = guard.pool_for_test();
    register_test_worker(&cluster, "w0", "127.0.0.1:19200", Some(100 * MIB));
    register_test_worker(&cluster, "w1", "127.0.0.1:19201", Some(100 * MIB));
    register_test_worker(&cluster, "w2", "127.0.0.1:19202", Some(100 * MIB));

    // Occupy 45 MiB on w2 so it has 55 MiB free (fits 45 MiB at need=4, fails 60 MiB at width=3).
    let hold_w2 = pool
        .acquire_with_demand(
            &cluster,
            "hold_w2",
            goose_control::pool::PoolAcquireRequest {
                need: 1,
                bytes: 10 * MIB,
                affinity_keys: &[],
                estimated_memory_bytes: 45 * MIB,
            },
            None,
            |_| Ok(()),
        )
        .unwrap();
    let held_id = hold_w2.worker_ids()[0].clone();
    assert_eq!(pool.worker_reserved_memory(&held_id), 45 * MIB);

    // Request need=4 workers with 180 MiB total:
    //   free = 3 workers (100, 100, 55 free) -> effective_need=3 -> initial req_mem = 60 MiB
    //   drops the 55-free worker -> shrinks to 2 workers -> fixed-point recalculates
    //   partial_mem = 90 MiB/worker (not 60 MiB!).
    let partial = pool
        .acquire_with_demand(
            &cluster,
            "partial_q",
            goose_control::pool::PoolAcquireRequest {
                need: 4,
                bytes: 180 * MIB,
                affinity_keys: &[],
                estimated_memory_bytes: 180 * MIB,
            },
            None,
            |_| Ok(()),
        )
        .unwrap();
    let partial_ids = partial.worker_ids();
    assert_eq!(partial_ids.len(), 2);
    assert!(!partial_ids.contains(&held_id));
    for wid in &partial_ids {
        assert_eq!(
            pool.worker_reserved_memory(wid),
            90 * MIB,
            "shrunk partial grant must reserve 180/2 = 90 MiB per worker at fixed point"
        );
    }
    drop((partial, hold_w2));

    // 2. Worker-advertised budget gates concurrent admission even when default is None.
    let cluster2 = Arc::new(ClusterState::new(1));
    let cfg2 = PoolConfig {
        slots_per_worker: 4,
        scale_out_threshold_bytes: 1,
        default_worker_memory_bytes: None,
        ..Default::default()
    };
    let guard2 = cluster2.start_pool(cfg2).unwrap();
    let pool2 = guard2.pool_for_test();
    register_test_worker(&cluster2, "m0", "127.0.0.1:19210", Some(100 * MIB));

    let active = pool2
        .acquire_with_demand(
            &cluster2,
            "m_active",
            goose_control::pool::PoolAcquireRequest {
                need: 1,
                bytes: 100 * MIB,
                affinity_keys: &[],
                estimated_memory_bytes: 80 * MIB,
            },
            None,
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(pool2.worker_reserved_memory("m0"), 80 * MIB);

    // Queue a second 80 MiB query while m0 only has 20 MiB left (total 160 MiB across 100 MiB
    // worker).
    let (tx, rx) = std::sync::mpsc::channel();
    let pool2_bg = Arc::clone(pool2);
    let cluster2_bg = Arc::clone(&cluster2);
    let waiter = std::thread::spawn(move || {
        let lease = pool2_bg
            .acquire_with_demand(
                &cluster2_bg,
                "m_pending",
                goose_control::pool::PoolAcquireRequest {
                    need: 1,
                    bytes: 100 * MIB,
                    affinity_keys: &[],
                    estimated_memory_bytes: 80 * MIB,
                },
                None,
                |_| Ok(()),
            )
            .unwrap();
        tx.send(lease.worker_ids()).unwrap();
    });

    std::thread::sleep(Duration::from_millis(120));
    assert_eq!(
        pool2.metrics().queued,
        1,
        "memory-saturated pool with worker-advertised budget must queue second query"
    );
    drop(active);
    assert_eq!(
        rx.recv_timeout(Duration::from_secs(2)).unwrap(),
        vec!["m0".to_owned()]
    );
    waiter.join().unwrap();
}
