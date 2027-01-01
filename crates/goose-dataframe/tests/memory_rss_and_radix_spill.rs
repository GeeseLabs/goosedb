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
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_exec::config::ExecutionConfig;
use goose_exec::engine::ExecutionContext;
use goose_exec::engine::execute_physical_plan;
use goose_exec::engine::execute_physical_plan_stream;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::planner::PhysicalPlanner;
use goose_io::MemoryTableSource;
use goose_io::RangeTableSource;
use goose_io::spill::DiskSpillRuntime;
use goose_io::table_source::TableSource;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::count_star;
use goose_ir::runtime::SimClock;
use goose_session::SessionContext;
use goose_test_kit::ResultPolicy;
use goose_test_kit::comparison::assert_batches_match;
use goose_test_kit::fixtures::row_batch;
use goose_vector::ContainerMemory;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

#[test]
fn rss_safety_valve_purges_dirty_pages_and_admits_when_rss_recovers() {
    let rss = Arc::new(AtomicUsize::new(90 << 20));
    let purges = Arc::new(AtomicUsize::new(0));
    let rss_for_probe = Arc::clone(&rss);
    let rss_for_purge = Arc::clone(&rss);
    let purges_for_hook = Arc::clone(&purges);

    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(100 << 20))
        .process_rss_probe(Arc::new(move || {
            Some(rss_for_probe.load(Ordering::Acquire))
        }))
        .allocator_purge_hook(Arc::new(move || {
            purges_for_hook.fetch_add(1, Ordering::AcqRel);
            rss_for_purge.store(70 << 20, Ordering::Release);
        }))
        .build();
    let _guard = host.enter();

    let pool = MemoryPool::new(80 << 20);
    let mut res = MemoryReservation::new(Some(pool), "RssRecoverTest");
    // Request 4 MiB so the RSS safety valve samples immediately.
    res.try_grow(4 << 20)
        .expect("reservation should succeed after purge drops RSS below 86% redline");
    assert_eq!(purges.load(Ordering::Acquire), 1);
    assert_eq!(res.bytes(), 4 << 20);
}

#[test]
fn rss_safety_valve_rejects_with_memory_limit_exceeded_when_rss_stays_above_redline() {
    let purges = Arc::new(AtomicUsize::new(0));
    let purges_for_hook = Arc::clone(&purges);

    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(100 << 20))
        .process_rss_probe(Arc::new(|| Some(90 << 20)))
        .allocator_purge_hook(Arc::new(move || {
            purges_for_hook.fetch_add(1, Ordering::AcqRel);
        }))
        .build();
    let _guard = host.enter();

    let pool = MemoryPool::new(80 << 20);
    let mut res = MemoryReservation::new(Some(pool.clone()), "RssOverflowTest");
    let err = res
        .try_grow(4 << 20)
        .expect_err("sustained RSS above 86% redline must trigger MemoryLimitExceeded");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn unbounded_memory_pool_adopts_host_budget_and_stays_unbounded_when_isolated() {
    let isolated = GlobalContext::isolated().build();
    {
        let _guard = isolated.enter();
        let pool = MemoryPool::unbounded();
        assert!(!pool.is_bounded());
        assert_eq!(pool.limit_bytes(), usize::MAX);
    }

    let budgeted = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(100 << 20))
        .process_rss_probe(Arc::new(|| Some(10 << 20)))
        .build();
    {
        let _guard = budgeted.enter();
        let pool = MemoryPool::unbounded();
        assert!(pool.is_bounded());
        assert_eq!(pool.limit_bytes(), 80 << 20);
        let mut res = MemoryReservation::new(Some(pool), "HostBudgetTest");
        res.try_grow(16 << 20)
            .expect("reservation within host 80% budget should succeed");
    }
}

#[test]
fn radix_hash_agg_spills_early_under_tight_memory_and_matches_exact_results() {
    const ROWS: usize = 300_000;
    const LIMIT: usize = 4 * 1024 * 1024;

    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(64 << 20))
        .process_rss_probe(Arc::new(|| Some(8 << 20)))
        .build();
    let _guard = host.enter();

    let source = RangeTableSource::from_scan_query(
        "generated",
        "range",
        &format!("start=0&stop={ROWS}&step=1"),
    )
    .unwrap();
    let schema = source.schema().with_global_ids();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        source.name().to_owned(),
        Arc::new(source) as Arc<dyn TableSource>,
    )]);
    let logical = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "generated",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(1024)
        .with_morsel_size(4096)
        .with_memory_limit_bytes(Some(LIMIT));
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let pool = MemoryPool::new(LIMIT);
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(runtime.clone());

    let mut emitted = 0usize;
    let mut sum_counts = 0i64;
    for result in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            let ScalarValue::Int64(c) = batch.column(1).get_scalar(row) else {
                panic!("expected Int64 count");
            };
            sum_counts += c;
            emitted += 1;
        }
    }
    assert_eq!(emitted, ROWS);
    assert_eq!(sum_counts, ROWS as i64);
    assert!(
        runtime.bytes_spilled() > 0,
        "expected tight-memory radix HashAgg to spill to disk"
    );
    assert!(pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn rss_safety_valve_enforces_purge_cooldown_and_recovers_after_window() {
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let rss = Arc::new(AtomicUsize::new(90 << 20));
    let purges = Arc::new(AtomicUsize::new(0));
    let rss_for_probe = Arc::clone(&rss);
    let rss_for_purge = Arc::clone(&rss);
    let purges_for_hook = Arc::clone(&purges);

    let host = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .cgroup_memory_limit_bytes(Some(100 << 20))
        .process_rss_probe(Arc::new(move || {
            Some(rss_for_probe.load(Ordering::Acquire))
        }))
        .allocator_purge_hook(Arc::new(move || {
            let count = purges_for_hook.fetch_add(1, Ordering::AcqRel) + 1;
            if count >= 2 {
                rss_for_purge.store(70 << 20, Ordering::Release);
            }
        }))
        .build();
    let _guard = host.enter();

    let pool = MemoryPool::new(80 << 20);
    let mut res = MemoryReservation::new(Some(pool), "RssCooldownTest");

    // First breach invokes purge once; RSS remains above redline -> rejected.
    let err = res.try_grow(4 << 20).expect_err("first breach must reject");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);

    // Retry within 500 ms cooldown must reject without invoking purge again.
    clock.advance_by(100_000_000);
    let err = res
        .try_grow(4 << 20)
        .expect_err("breach during cooldown must still reject");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);

    clock.advance_by(399_000_000);
    let err = res
        .try_grow(4 << 20)
        .expect_err("breach 1 ms before cooldown expires must not re-purge");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);

    // Once 500 ms cooldown has elapsed, purge fires a second time and drops RSS below redline.
    clock.advance_by(1_000_000);
    res.try_grow(4 << 20)
        .expect("purge after cooldown should reclaim RSS and admit reservation");
    assert_eq!(purges.load(Ordering::Acquire), 2);
    assert_eq!(res.bytes(), 4 << 20);
}

#[test]
fn hermetic_context_skips_global_allocator_purge_fallback() {
    let host = GlobalContext::isolated().build();
    assert!(
        !host.purge_allocator_dirty_pages(),
        "isolated GlobalContext without explicit hook must not invoke global purge fallback"
    );
}

#[cfg(target_os = "linux")]
#[test]
fn proc_statm_rss_parsing_reads_anonymous_pages_via_host_file() {
    let host = GlobalContext::isolated()
        .host_file("/proc/self/statm", b"2048 1024 128 16 0 512 0\n")
        .build();
    let rss = host
        .process_rss_bytes()
        .expect("linux statm host_file should parse anonymous resident pages");
    // 1024 resident - 128 shared = 896 anonymous pages.
    assert!(rss >= 896 * 4096);
    assert_eq!(rss % 896, 0);
}

#[test]
fn rss_safety_valve_breaks_cooldown_after_large_release_and_debounces_burst() {
    let clock = Arc::new(SimClock::new(1_000_000_000));
    let rss = Arc::new(AtomicUsize::new(50 << 20));
    let probe_calls = Arc::new(AtomicUsize::new(0));
    let purges = Arc::new(AtomicUsize::new(0));
    let drop_on_next_purge = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rss_for_probe = Arc::clone(&rss);
    let probe_calls_for_probe = Arc::clone(&probe_calls);
    let rss_for_purge = Arc::clone(&rss);
    let purges_for_hook = Arc::clone(&purges);
    let drop_flag_for_hook = Arc::clone(&drop_on_next_purge);

    let host = GlobalContext::isolated()
        .monotonic_clock(clock.clone())
        .cgroup_memory_limit_bytes(Some(100 << 20))
        .process_rss_probe(Arc::new(move || {
            probe_calls_for_probe.fetch_add(1, Ordering::AcqRel);
            Some(rss_for_probe.load(Ordering::Acquire))
        }))
        .allocator_purge_hook(Arc::new(move || {
            purges_for_hook.fetch_add(1, Ordering::AcqRel);
            if drop_flag_for_hook.swap(false, Ordering::AcqRel) {
                rss_for_purge.store(50 << 20, Ordering::Release);
            }
        }))
        .build();
    let _guard = host.enter();

    let pool = MemoryPool::new(80 << 20);
    // Adaptive stride on an 80 MiB pool is 80 MiB / 64 = 1.25 MiB:
    // - held_a (1.5 MiB) advances release_epoch by 1 (breaks 500 ms cooldown immediately)
    // - held_b (1.5 MiB, total 3.0 MiB -> floor(3.0/1.25)=2) advances release_epoch by 1 (50 ms
    //   debounce)
    // - held_major (4 MiB) advances release_epoch by >= 3 (>= 2x stride -> 10 ms debounce)
    let mut held_a = MemoryReservation::new(Some(pool.clone()), "HeldStateA");
    let mut held_b = MemoryReservation::new(Some(pool.clone()), "HeldStateB");
    let mut held_major = MemoryReservation::new(Some(pool.clone()), "HeldStateMajor");
    held_a
        .try_grow(1536 << 10)
        .expect("initial healthy reserve A");
    held_b
        .try_grow(1536 << 10)
        .expect("initial healthy reserve B");
    held_major
        .try_grow(4 << 20)
        .expect("initial healthy reserve major");
    assert_eq!(
        probe_calls.load(Ordering::Acquire),
        1,
        "healthy reservations within 100 ms window must share cached RSS sample"
    );

    // Dropping large reservations while healthy (< 75% redline) must not bypass the 100 ms cache.
    let mut healthy_tmp = MemoryReservation::new(Some(pool.clone()), "HealthyTmp");
    healthy_tmp.try_grow(4 << 20).expect("healthy tmp reserve");
    drop(healthy_tmp);
    clock.advance_by(10_000_000);
    let mut healthy_tmp2 = MemoryReservation::new(Some(pool.clone()), "HealthyTmp2");
    healthy_tmp2
        .try_grow(4 << 20)
        .expect("healthy retry should stay on cached RSS");
    drop(healthy_tmp2);
    assert_eq!(
        probe_calls.load(Ordering::Acquire),
        1,
        "healthy releases must not trigger extra /proc/self/statm probes"
    );

    // Simulate memory spike above the 86% redline after the healthy sample window;
    // first breach activates pressure tracking and triggers steady-state purge #1.
    rss.store(90 << 20, Ordering::Release);
    clock.advance_by(90_000_000);
    let mut probe = MemoryReservation::new(Some(pool.clone()), "SpillDecode");
    let err = probe
        .try_grow(4 << 20)
        .expect_err("first breach with sustained RSS must reject");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);

    // Without any release, retries inside the 500 ms cooldown must not re-purge.
    clock.advance_by(10_000_000);
    let err = probe
        .try_grow(4 << 20)
        .expect_err("breach without release inside cooldown must not re-purge");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 1);

    // Dropping a single-stride reservation (2 MiB >= 1.25 MiB) under pressure advances
    // release_epoch; the next retry breaks the 500 ms cooldown immediately and triggers purge #2.
    drop(held_a);
    clock.advance_by(1_000_000);
    let err = probe
        .try_grow(4 << 20)
        .expect_err("if RSS stays above redline after purge #2, retry still rejects");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 2);

    // Subsequent single-stride release purges are debounced (50 ms) to prevent arena-lock churn.
    drop(held_b);
    clock.advance_by(15_000_000);
    let err = probe
        .try_grow(4 << 20)
        .expect_err("second single-stride release purge inside 50 ms debounce must be deferred");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 2);

    // Once the 50 ms debounce expires, purge #3 fires.
    clock.advance_by(35_000_000);
    let err = probe
        .try_grow(4 << 20)
        .expect_err("still above redline without RSS drop");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(purges.load(Ordering::Acquire), 3);

    // A major release (>= 2x stride = 4 MiB) uses the shorter 10 ms debounce so back-to-back
    // spill drops recover promptly without false rejection.
    drop(held_major);
    drop_on_next_purge.store(true, Ordering::Release);
    clock.advance_by(10_000_000);
    probe
        .try_grow(4 << 20)
        .expect("major release after 10 ms debounce should reclaim RSS and admit");
    assert_eq!(purges.load(Ordering::Acquire), 4);

    // After recovering below 75% redline, releases again stay on the 100 ms sample cache.
    let probes_after_recovery = probe_calls.load(Ordering::Acquire);
    drop(probe);
    clock.advance_by(10_000_000);
    let mut post_recovery = MemoryReservation::new(Some(pool), "PostRecovery");
    post_recovery
        .try_grow(4 << 20)
        .expect("post-recovery healthy reserve should succeed from cache");
    assert_eq!(
        probe_calls.load(Ordering::Acquire),
        probes_after_recovery,
        "post-recovery healthy releases must not bypass the 100 ms RSS cache"
    );
}

#[test]
fn radix_hash_agg_utf8_slabs_trigger_early_spill_and_match_exact_results() {
    const BATCHES: usize = 64;
    const ROWS_PER_BATCH: usize = 512;
    const TOTAL_ROWS: usize = BATCHES * ROWS_PER_BATCH;
    const LIMIT: usize = 4 * 1024 * 1024;

    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(64 << 20))
        .process_rss_probe(Arc::new(|| Some(8 << 20)))
        .build();
    let _guard = host.enter();

    let schema =
        Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, false)]).with_global_ids());
    let mut batches = Vec::with_capacity(BATCHES);
    for b in 0..BATCHES {
        // Each batch gets its own backing StringBuffer (~200 KiB of out-of-line strings) so
        // driver memory is dominated by Utf8 slabs while private StringView vectors stay small.
        let mut builder = StringViewBuilder::with_capacity(ROWS_PER_BATCH);
        for r in 0..ROWS_PER_BATCH {
            let id = b * ROWS_PER_BATCH + r;
            let payload = format!("utf8_slab_group_key_{id:08}_{}", "x".repeat(384));
            builder.append_str(&payload);
        }
        let vec = Vector::Flat(builder.finish());
        batches.push(RowVector::new(Arc::clone(&schema), vec![vec]).unwrap());
    }

    let source = MemoryTableSource::new("utf8_slabs", (*schema).clone(), batches);
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        source.name().to_owned(),
        Arc::new(source) as Arc<dyn TableSource>,
    )]);
    let logical = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "utf8_slabs",
            (*schema).clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(512)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(LIMIT));
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let pool = MemoryPool::new(LIMIT);
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(runtime.clone());

    let mut emitted = 0usize;
    let mut sum_counts = 0i64;
    for result in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            let ScalarValue::Int64(c) = batch.column(1).get_scalar(row) else {
                panic!("expected Int64 count");
            };
            sum_counts += c;
            emitted += 1;
        }
    }
    assert_eq!(emitted, TOTAL_ROWS);
    assert_eq!(sum_counts, TOTAL_ROWS as i64);
    assert!(
        runtime.bytes_spilled() > 0,
        "expected tight-memory Utf8-slab radix HashAgg to spill to disk"
    );
    assert!(pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn tiny_container_high_core_hash_agg_caps_partitions_within_spill_workspace() {
    // 16 MiB cgroup -> 12.8 MiB shared limit -> ~816 KiB SpillWorkspace (cap <= 8 partitions),
    // even when configured with 16 driver threads.
    const ROWS: usize = 60_000;
    const LIMIT: usize = 2 * 1024 * 1024;

    let host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(16 << 20))
        .process_rss_probe(Arc::new(|| Some(4 << 20)))
        .build();
    let _guard = host.enter();

    let source = RangeTableSource::from_scan_query(
        "generated",
        "range",
        &format!("start=0&stop={ROWS}&step=1"),
    )
    .unwrap();
    let schema = source.schema().with_global_ids();
    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([(
        source.name().to_owned(),
        Arc::new(source) as Arc<dyn TableSource>,
    )]);
    let logical = LogicalPlan::Aggregate {
        grouping_sets: vec![],
        default_groups: vec![],
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "generated",
            schema.clone(),
        ))),
        group_exprs: vec![goose_ir::col_ref(schema.field(0))],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("COUNT(*)", DataType::Int64, false).with_id(goose_ir::next_column_id()),
        ]),
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(16)
        .with_batch_size(512)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(LIMIT));
    let plan = PhysicalPlanner::new(&cfg, &catalog).plan(&logical).unwrap();
    let pool = MemoryPool::new(LIMIT);
    let dir = tempfile::tempdir().unwrap();
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(&cfg, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(runtime.clone());

    let mut emitted = 0usize;
    let mut sum_counts = 0i64;
    for result in execute_physical_plan_stream(&plan, &ctx).unwrap() {
        let batch = result.unwrap().compact();
        for row in 0..batch.num_rows {
            let ScalarValue::Int64(c) = batch.column(1).get_scalar(row) else {
                panic!("expected Int64 count");
            };
            sum_counts += c;
            emitted += 1;
        }
    }
    assert_eq!(emitted, ROWS);
    assert_eq!(sum_counts, ROWS as i64);
    assert!(runtime.bytes_spilled() > 0);
    assert!(pool.peak_bytes() <= LIMIT);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn cascading_rollup_reclaims_groups_during_spill_replay() {
    let host = GlobalContext::isolated().build();
    let _host = host.enter();
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(3584);
    let mut ctx = SessionContext::with_config_for_host(cfg.clone(), host);
    let schema = Schema::new(vec![Field::new("i", DataType::Int64, false)]);
    let batch = row_batch(&schema, &[(0..100_000).map(ScalarValue::Int64).collect()]);
    ctx.register_memory("t", schema, vec![batch]);

    // The first two keys stay distinct across the input, so dropping c still
    // builds a large table while replaying the finest level from disk.
    let sql = "SELECT a, b, c, SUM(x) AS sales
               FROM (SELECT i % 32 AS a, i % 65521 AS b, i % 7 AS c, i % 97 AS x FROM t) s
               GROUP BY ROLLUP(a, b, c) ORDER BY sales DESC, a, b, c LIMIT 100";
    let logical = ctx.query_logical_plan(sql).unwrap();
    let plan = ctx.physical_query_plan(&logical).unwrap();
    let local = ExecutionContext::local(&cfg, ctx.catalog());
    let (expected, _) = execute_physical_plan(&plan, &local).unwrap();

    // With these batch and cgroup sizes a ~39 KiB frame has only ~5 KiB of
    // headroom until the driver spills its groups. Keep spill files off tmpfs.
    let tight_host = GlobalContext::isolated()
        .cgroup_memory_limit_bytes(Some(6320 << 10))
        .process_rss_probe(Arc::new(|| Some(1 << 20)))
        .build();
    let _tight = tight_host.enter();
    let budget = ContainerMemory::current_for_host(&tight_host).unwrap();
    let pool = MemoryPool::new(budget.limit());
    let dir = tempfile::tempdir_in(".").unwrap();
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let bounded = ExecutionContext::local(&cfg, ctx.catalog())
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let (actual, profile) = execute_physical_plan(&plan, &bounded).unwrap();
    assert!(profile.format_tree().contains("CascadingRollupExec"));
    assert!(runtime.bytes_spilled() > 0);
    assert_batches_match(&expected, &actual, &ResultPolicy::ordered().bitwise());
    assert_eq!(pool.reserved_bytes(), 0);
    assert_eq!(budget.data_active(), 0);
    assert_eq!(budget.spill_workspace().writer_bytes(), 0);
    assert_eq!(budget.spill_workspace().active_scratch_bytes(), 0);
}
