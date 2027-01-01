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

use fastant::Instant;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionMode;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::operators::hash_agg::HashAggMode;

fn build_batched_table(
    name: &str,
    col_names: &[&str],
    num_rows: usize,
    batch_rows: usize,
    gen_col: impl Fn(usize, usize) -> i64,
) -> (Schema, Arc<dyn TableSource>) {
    let fields: Vec<Field> = col_names
        .iter()
        .map(|n| Field::new(*n, DataType::Int64, false).with_id(next_column_id()))
        .collect();
    let schema = Schema::new(fields);
    let schema_arc = Arc::new(schema.clone());
    let mut batches = Vec::new();
    let mut offset = 0usize;
    while offset < num_rows {
        let len = (num_rows - offset).min(batch_rows);
        let vecs: Vec<Vector> = (0..col_names.len())
            .map(|c| {
                let vals: Vec<ScalarValue> = (offset..offset + len)
                    .map(|r| ScalarValue::Int64(gen_col(c, r)))
                    .collect();
                Vector::from_scalars(&DataType::Int64, &vals).unwrap()
            })
            .collect();
        batches.push(RowVector::new(schema_arc.clone(), vecs).unwrap());
        offset += len;
    }
    let src: Arc<dyn TableSource> = Arc::new(MemoryTableSource::new(name, schema.clone(), batches));
    (schema, src)
}

fn time_median_us(
    plan: &PhysicalPlan,
    cfg: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    iters: usize,
) -> f64 {
    let mut prepared = plan.clone();
    goose_exec::planner::build_side::prepare(&mut prepared, catalog);
    // Warmup 1 pass.
    let _ = execute_physical_plan(&prepared, &ExecutionContext::local(cfg, catalog)).unwrap();
    let mut samples = Vec::with_capacity(iters);
    for _ in 0..iters {
        let t0 = Instant::now();
        let (batches, _) =
            execute_physical_plan(&prepared, &ExecutionContext::local(cfg, catalog)).unwrap();
        let elapsed = t0.elapsed().as_secs_f64() * 1_000_000.0;
        std::hint::black_box(batches.len());
        samples.push(elapsed);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    samples[samples.len() / 2]
}

fn bin(left: Expr, op: BinaryOp, right: Expr) -> Expr {
    goose_ir::binary(left, op, right)
}

#[test]
#[ignore = "empirical CostProfile calibration microbenchmark (run with --release --ignored --nocapture)"]
fn calibrate_cost_profile() {
    let n_fact = 1_000_000usize;
    let n_win = 500_000usize;
    let n_dim_s = 50_000usize;
    let n_dim_m = 250_000usize;
    let n_tiny = 1_000usize;
    let batch = 65_536usize;

    let (fact_s, fact_src) =
        build_batched_table("fact", &["k", "g", "v"], n_fact, batch, |c, r| {
            let h = ((r as u64).wrapping_mul(6364136223846793005).wrapping_add(1)) >> 17;
            match c {
                0 => (h % (n_dim_m as u64)) as i64,
                1 => (h % 1_000) as i64,
                _ => (r as i64) * 3 - 500_000,
            }
        });
    let (fact_hi_s, fact_hi_src) =
        build_batched_table("fact_hi", &["k", "g", "v"], n_fact, batch, |c, r| {
            let h = ((r as u64).wrapping_mul(6364136223846793005).wrapping_add(7)) >> 17;
            match c {
                0 => (h % (n_dim_m as u64)) as i64,
                1 => (h % 250_000) as i64,
                _ => r as i64,
            }
        });
    let (dim_s_s, dim_s_src) =
        build_batched_table("dim_s", &["dk", "dv"], n_dim_s, batch, |c, r| match c {
            0 => r as i64,
            _ => (r as i64) * 11,
        });
    let (dim_m_s, dim_m_src) =
        build_batched_table("dim_m", &["dk", "dv"], n_dim_m, batch, |c, r| match c {
            0 => r as i64,
            _ => (r as i64) * 13,
        });
    let (win_s, win_src) = build_batched_table("win", &["pk", "ok", "v"], n_win, batch, |c, r| {
        let h = ((r as u64).wrapping_mul(2862933555777941757).wrapping_add(3)) >> 17;
        match c {
            0 => (h % 5_000) as i64,
            1 => (h % 100_000) as i64,
            _ => r as i64,
        }
    });
    let (tiny_s, tiny_src) =
        build_batched_table("tiny", &["k", "g", "v"], n_tiny, batch, |c, r| match c {
            0 => r as i64,
            1 => (r % 16) as i64,
            _ => r as i64,
        });

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        ("fact".into(), fact_src),
        ("fact_hi".into(), fact_hi_src),
        ("dim_s".into(), dim_s_src),
        ("dim_m".into(), dim_m_src),
        ("win".into(), win_src),
        ("tiny".into(), tiny_src),
    ]);

    let cfg_local = ExecutionConfig {
        num_drivers: 1,
        ..ExecutionConfig::default()
    };
    let mut cfg_4w = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    cfg_4w.num_drivers = 1;

    let fact_mib = (n_fact * 24) as f64 / (1024.0 * 1024.0);
    let win_mib = (n_win * 24) as f64 / (1024.0 * 1024.0);
    let dim_s_mib = (n_dim_s * 16) as f64 / (1024.0 * 1024.0);
    let dim_m_mib = (n_dim_m * 16) as f64 / (1024.0 * 1024.0);

    // 1. Scan
    let scan_plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("fact", fact_s.clone()),
    };
    let scan_us = time_median_us(&scan_plan, &cfg_local, &catalog, 5);
    let scan_us_per_mib = scan_us / fact_mib;

    // 2. Filter (50% selectivity + arithmetic comparison)
    let filter_plan = PhysicalPlan::Filter {
        input: Box::new(scan_plan.clone()),
        predicate: bin(
            col_ref(fact_s.field(2)),
            BinaryOp::Gt,
            Expr::Literal(ScalarValue::Int64(0)),
        ),
    };
    let filter_us = time_median_us(&filter_plan, &cfg_local, &catalog, 5);
    let filter_inc_us_per_mib = (filter_us - scan_us).max(1.0) / fact_mib;

    // 3. Project (pass-through + 2 arithmetic exprs)
    let proj_schema = Schema::new(vec![
        Field::new("p0", DataType::Int64, false).with_id(next_column_id()),
        Field::new("p1", DataType::Int64, false).with_id(next_column_id()),
        Field::new("p2", DataType::Int64, false).with_id(next_column_id()),
    ]);
    let proj_plan = PhysicalPlan::Project {
        input: Box::new(scan_plan.clone()),
        exprs: vec![
            col_ref(fact_s.field(0)),
            bin(
                col_ref(fact_s.field(2)),
                BinaryOp::Add,
                Expr::Literal(ScalarValue::Int64(1)),
            ),
            bin(
                col_ref(fact_s.field(2)),
                BinaryOp::Mul,
                Expr::Literal(ScalarValue::Int64(2)),
            ),
        ],
        schema: proj_schema,
    };
    let proj_us = time_median_us(&proj_plan, &cfg_local, &catalog, 5);
    let proj_inc_us_per_mib = (proj_us - scan_us).max(1.0) / fact_mib;

    // 4. HashJoin (small build 0.76 MiB vs medium build 3.81 MiB on same 22.89 MiB probe)
    let hj_small = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(scan_plan.clone()),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("dim_s", dim_s_s.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact_s.field(0)), col_ref(dim_s_s.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: fact_s.merge(&dim_s_s),
        output_projection: None,
    };
    let hj_med = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(scan_plan.clone()),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("dim_m", dim_m_s.clone()),
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact_s.field(0)), col_ref(dim_m_s.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: fact_s.merge(&dim_m_s),
        output_projection: None,
    };
    let hj_s_us = time_median_us(&hj_small, &cfg_local, &catalog, 5);
    let hj_m_us = time_median_us(&hj_med, &cfg_local, &catalog, 5);
    let hj_build_us_per_mib = ((hj_m_us - hj_s_us).max(1.0)) / (dim_m_mib - dim_s_mib);
    let hj_probe_us_per_mib =
        (hj_s_us - scan_us - hj_build_us_per_mib * dim_s_mib).max(1.0) / fact_mib;

    // 5. HashAgg (low NDV 1K vs high NDV 250K on 22.89 MiB input)
    let agg_low_schema = Schema::new(vec![
        fact_s.field(1).clone(),
        Field::new("sum_v", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let agg_low = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(scan_plan.clone()),
        group_exprs: vec![col_ref(fact_s.field(1))],
        aggr_exprs: vec![goose_ir::sum(col_ref(fact_s.field(2)))],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: agg_low_schema,
    };
    let agg_hi_schema = Schema::new(vec![
        fact_hi_s.field(1).clone(),
        Field::new("sum_v", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let agg_hi = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("fact_hi", fact_hi_s.clone()),
        }),
        group_exprs: vec![col_ref(fact_hi_s.field(1))],
        aggr_exprs: vec![goose_ir::sum(col_ref(fact_hi_s.field(2)))],
        mode: HashAggMode::Single,
        default_groups: vec![],
        default_key_positions: vec![],
        schema: agg_hi_schema,
    };
    let agg_low_us = time_median_us(&agg_low, &cfg_local, &catalog, 5);
    let agg_hi_us = time_median_us(&agg_hi, &cfg_local, &catalog, 5);
    let agg_input_us_per_mib = (agg_low_us - scan_us).max(1.0) / fact_mib;
    let agg_state_delta_mib = ((250_000 - 1_000) * 16) as f64 / (1024.0 * 1024.0);
    let agg_state_us_per_mib = (agg_hi_us - agg_low_us).max(1.0) / agg_state_delta_mib;

    // 6. Sort & TopN on 500K rows (11.44 MiB)
    let win_scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("win", win_s.clone()),
    };
    let win_scan_us = time_median_us(&win_scan, &cfg_local, &catalog, 5);
    let sort_exprs = vec![
        SortExpr {
            expr: col_ref(win_s.field(1)),
            asc: true,
            nulls_first: false,
        },
        SortExpr {
            expr: col_ref(win_s.field(2)),
            asc: false,
            nulls_first: false,
        },
    ];
    let sort_plan = PhysicalPlan::Sort {
        input: Box::new(win_scan.clone()),
        exprs: sort_exprs.clone(),
    };
    let topn_plan = PhysicalPlan::TopN {
        input: Box::new(win_scan.clone()),
        exprs: sort_exprs,
        fetch: 100,
    };
    let sort_us = time_median_us(&sort_plan, &cfg_local, &catalog, 5);
    let topn_us = time_median_us(&topn_plan, &cfg_local, &catalog, 5);
    let sort_us_per_mib = (sort_us - win_scan_us).max(1.0) / win_mib;
    let topn_us_per_mib = (topn_us - win_scan_us).max(1.0) / win_mib;

    // 7. Window on 500K rows (11.44 MiB)
    let mut win_out_fields = win_s.fields.clone();
    win_out_fields.push(Field::new("w_sum", DataType::Int64, true).with_id(next_column_id()));
    let window_plan = PhysicalPlan::Window {
        input: Box::new(win_scan.clone()),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Sum,
            args: vec![col_ref(win_s.field(2))],
            partition_by: vec![col_ref(win_s.field(0))],
            order_by: vec![SortExpr {
                expr: col_ref(win_s.field(1)),
                asc: true,
                nulls_first: false,
            }],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        partial: false,
        schema: Schema::new(win_out_fields.into_vec()),
    };
    let window_us = time_median_us(&window_plan, &cfg_local, &catalog, 5);
    let window_us_per_mib = (window_us - win_scan_us).max(1.0) / win_mib;

    // 8. Distributed Hash Shuffle (4w): tiny (24 KiB) vs full (22.89 MiB)
    let shuf_tiny = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("tiny", tiny_s.clone()),
        }),
        partitioning: Partitioning::Hash(vec![col_ref(tiny_s.field(0))], 4),
    };
    let shuf_large = PhysicalPlan::Exchange {
        input: Box::new(scan_plan.clone()),
        partitioning: Partitioning::Hash(vec![col_ref(fact_s.field(0))], 4),
    };
    let shuf_tiny_us = time_median_us(&shuf_tiny, &cfg_4w, &catalog, 5);
    let shuf_large_us = time_median_us(&shuf_large, &cfg_4w, &catalog, 5);
    let shuf_us_per_mib = (shuf_large_us - shuf_tiny_us - scan_us / 4.0).max(1.0) / fact_mib;
    let fixed_overhead_equiv_bytes =
        ((shuf_tiny_us / 3.0) / shuf_us_per_mib * (1024.0 * 1024.0)) as u64;

    // 9. Distributed Broadcast vs Repartition HashJoin (4w) on dim_m (3.81 MiB) + fact (22.89 MiB)
    let dist_bcast_join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(scan_plan.clone()),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim_m", dim_m_s.clone()),
            }),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact_s.field(0)), col_ref(dim_m_s.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: fact_s.merge(&dim_m_s),
        output_projection: None,
    };
    let dist_repart_join = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Exchange {
            input: Box::new(scan_plan.clone()),
            partitioning: Partitioning::Hash(vec![col_ref(fact_s.field(0))], 4),
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("dim_m", dim_m_s.clone()),
            }),
            partitioning: Partitioning::Hash(vec![col_ref(dim_m_s.field(0))], 4),
        }),
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact_s.field(0)), col_ref(dim_m_s.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: fact_s.merge(&dim_m_s),
        output_projection: None,
    };
    let dist_bcast_us = time_median_us(&dist_bcast_join, &cfg_4w, &catalog, 5);
    let dist_repart_us = time_median_us(&dist_repart_join, &cfg_4w, &catalog, 5);

    // 10. Spill penalty: Sort & High-NDV HashAgg under tight memory limit (4 MiB) with disk spill
    let time_spill_median_us = |plan: &PhysicalPlan, limit: usize| -> f64 {
        let dir = tempfile::tempdir().unwrap();
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let run_once = || {
            let pool = goose_exec::MemoryPool::new(limit);
            let ctx = goose_exec::ExecutionContext::local(&cfg_local, &catalog)
                .with_memory_pool(pool)
                .with_spill_runtime(runtime.clone());
            let stream = goose_exec::execute_physical_plan_stream(plan, &ctx).unwrap();
            let mut rows = 0usize;
            for batch in stream {
                rows += batch.unwrap().num_rows;
            }
            std::hint::black_box(rows);
        };
        run_once();
        let mut samples = Vec::with_capacity(3);
        for _ in 0..3 {
            let t0 = Instant::now();
            run_once();
            samples.push(t0.elapsed().as_secs_f64() * 1_000_000.0);
        }
        samples.sort_by(|a, b| a.total_cmp(b));
        samples[samples.len() / 2]
    };
    let sort_spill_us = time_spill_median_us(&sort_plan, 4 * 1024 * 1024);
    let agg_spill_us = time_spill_median_us(&agg_hi, 4 * 1024 * 1024);
    let sort_spill_ratio = sort_spill_us / sort_us.max(1.0);
    let agg_spill_ratio = agg_spill_us / agg_hi_us.max(1.0);

    let r = |x: f64| (x / scan_us_per_mib * 1000.0).round() as u64;
    eprintln!("=== GooseDB Empirical CostProfile Calibration (--release, 1-driver baseline) ===");
    eprintln!(
        "scan           : {scan_us:>8.1} us | {scan_us_per_mib:>7.1} us/MiB | milli = 1000 (baseline)"
    );
    eprintln!(
        "filter (inc)   : {filter_us:>8.1} us | {filter_inc_us_per_mib:>7.1} us/MiB | milli = {}",
        r(filter_inc_us_per_mib)
    );
    eprintln!(
        "project (inc)  : {proj_us:>8.1} us | {proj_inc_us_per_mib:>7.1} us/MiB | milli = {}",
        r(proj_inc_us_per_mib)
    );
    eprintln!(
        "hj_build       : (s={hj_s_us:.1}, m={hj_m_us:.1}) | {hj_build_us_per_mib:>7.1} us/MiB | milli = {}",
        r(hj_build_us_per_mib)
    );
    eprintln!(
        "hj_probe       : {hj_probe_us_per_mib:>7.1} us/MiB | milli = {}",
        r(hj_probe_us_per_mib)
    );
    eprintln!(
        "agg_input      : (low={agg_low_us:.1}) | {agg_input_us_per_mib:>7.1} us/MiB | milli = {}",
        r(agg_input_us_per_mib)
    );
    eprintln!(
        "agg_state      : (hi={agg_hi_us:.1}) | {agg_state_us_per_mib:>7.1} us/MiB | milli = {}",
        r(agg_state_us_per_mib)
    );
    eprintln!(
        "sort (500K)    : {sort_us:>8.1} us | {sort_us_per_mib:>7.1} us/MiB | milli = {}",
        r(sort_us_per_mib)
    );
    eprintln!(
        "topn (500K/100): {topn_us:>8.1} us | {topn_us_per_mib:>7.1} us/MiB | milli = {}",
        r(topn_us_per_mib)
    );
    eprintln!(
        "window (500K)  : {window_us:>8.1} us | {window_us_per_mib:>7.1} us/MiB | milli = {}",
        r(window_us_per_mib)
    );
    eprintln!(
        "shuf_4w (wire) : tiny={shuf_tiny_us:.1} us, large={shuf_large_us:.1} us | {shuf_us_per_mib:>7.1} us/MiB | fixed_per_worker ~ {fixed_overhead_equiv_bytes} B"
    );
    eprintln!(
        "dist_join_4w   : bcast={dist_bcast_us:.1} us vs repart={dist_repart_us:.1} us | build_amp_vs_wire ~ {:.2}x",
        hj_build_us_per_mib / shuf_us_per_mib
    );
    eprintln!(
        "spill_4MiB     : sort={sort_spill_us:.1} us ({sort_spill_ratio:.2}x), agg={agg_spill_us:.1} us ({agg_spill_ratio:.2}x)"
    );
}

#[test]
fn join_reorder_and_planner_price_the_same_exchanges() {
    let profile = goose_exec::CostProfile::default();
    for workers in [0, 1, 2, 8, usize::MAX] {
        for (build, probe, limit) in [
            (0, 0, 0),
            (1, 1, 64),
            (128, 255, 512),
            (128, 256, 512),
            (513, 4096, 512),
            (u64::MAX, u64::MAX, u64::MAX),
        ] {
            let hash = goose_ir::stats::repartition_exchange_cost(probe, limit, workers);
            assert_eq!(profile.repartition_net(probe, limit, workers), hash);
            let price =
                |h| goose_ir::stats::broadcast_exchange_cost(build, probe, h, limit, workers);
            for candidate in [None, Some(hash), price(None)] {
                assert_eq!(
                    profile.broadcast_net(build, probe, candidate, limit, workers),
                    price(candidate)
                );
            }
        }
    }
    assert_eq!(profile.broadcast_net(1, 1, None, 64, 2), Some(2));
}

#[test]
fn join_profile_scales_cluster_work_but_spills_on_worker_state() {
    let profile = goose_exec::CostProfile {
        hash_build_per_byte_milli: 2_000,
        hash_probe_per_byte_milli: 500,
        ..Default::default()
    };
    let build = 8 << 20;
    let local = profile.hash_join_repartition_cost(7, build * 4, 100, None);
    assert_eq!(local.work_bytes, build * 8 + 50);
    assert_eq!(
        profile.hash_join_broadcast_cost(7, build, 100, 4, Some(16 << 20)),
        local
    );
}

#[test]
fn cost_profile_default_weights_are_empirically_ordered_and_spill_aware() {
    let p = goose_exec::CostProfile::default();
    let mib = 1024 * 1024;
    let filter = p.filter_cost(mib).work_bytes;
    let project = p.project_cost(mib).work_bytes;
    let scan = p.scan_cost(mib).work_bytes;
    let topn = p.topn_cost(mib, 4096, None).work_bytes;
    let join_repart = p.hash_join_repartition_cost(0, mib, mib, None).work_bytes;
    let agg_hi = p.hash_agg_cost(0, mib, mib, None).work_bytes;
    let sort = p.sort_cost(mib, None).work_bytes;
    let window = p.window_cost(mib, None).work_bytes;

    assert!(filter < scan && project < scan);
    assert!(scan < topn);
    assert!(topn < join_repart);
    assert!(join_repart < agg_hi);
    assert!(agg_hi <= sort);
    assert!(sort < window);

    // Tight memory limit exceeding half the pool triggers the empirical 3.5x spill penalty.
    let sort_in_mem = p.sort_cost(8 * mib, Some(32 * mib as usize)).work_bytes;
    let sort_spill = p.sort_cost(8 * mib, Some(8 * mib as usize)).work_bytes;
    assert_eq!(sort_spill, sort_in_mem * 3500 / 1000);
}

#[test]
fn cost_profile_config_override_steers_broadcast_vs_repartition_join() {
    let (fact_s, fact_src) = build_batched_table("fact", &["k", "v"], 10_000, 10_000, |c, r| {
        if c == 0 { (r % 2_000) as i64 } else { r as i64 }
    });
    let (dim_s, dim_src) = build_batched_table("dim", &["dk", "dv"], 2_000, 2_000, |c, r| {
        if c == 0 { r as i64 } else { (r * 3) as i64 }
    });
    let catalog: HashMap<String, Arc<dyn TableSource>> =
        HashMap::from([("fact".into(), fact_src), ("dim".into(), dim_src)]);
    let logical = goose_ir::LogicalPlan::Join {
        left: Box::new(goose_ir::LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_s.clone(),
        ))),
        right: Box::new(goose_ir::LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_s.clone(),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(bin(
            col_ref(fact_s.field(0)),
            BinaryOp::Eq,
            col_ref(dim_s.field(0)),
        )),
        schema: fact_s.merge(&dim_s),
    };

    // Default empirical profile broadcasts the small 32 KiB dimension table across 4 workers.
    let cfg_default = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 4 });
    let plan_default = goose_exec::PhysicalPlanner::new(&cfg_default, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    assert!(
        plan_default.display_tree().contains("Broadcast"),
        "default empirical profile should broadcast small dim:\n{}",
        plan_default.display_tree()
    );

    // Overriding CostProfile with heavy broadcast build amplification flips the join to
    // Hash repartition cleanly via ExecutionConfig::with_cost_profile.
    let heavy_bcast = goose_exec::CostProfile {
        broadcast_build_amp_milli: 20_000,
        exchange_fixed_overhead_bytes_per_worker: 0,
        ..goose_exec::CostProfile::default()
    };
    let transfer = |config: &ExecutionConfig| {
        goose_exec::planner::FanoutEstimate::new(&logical, &catalog, None, config)
            .transfer_cost(4, 1, 4)
    };
    let default_transfer = transfer(&cfg_default);
    let cfg_override = cfg_default.with_cost_profile(heavy_bcast);
    assert!(default_transfer < transfer(&cfg_override));
    let plan_override = goose_exec::PhysicalPlanner::new(&cfg_override, &catalog)
        .plan_for_workers(&logical, 4)
        .unwrap();
    assert!(
        !plan_override.display_tree().contains("Broadcast")
            && plan_override.display_tree().contains("Hash(["),
        "CostProfile override should flip borderline broadcast join to hash repartition:\n{}",
        plan_override.display_tree()
    );
    plan_override.verify_for_workers(4).unwrap();
}
