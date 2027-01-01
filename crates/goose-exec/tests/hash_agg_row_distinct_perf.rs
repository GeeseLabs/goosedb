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

//! Correctness, memory-pool/spill, and `--release` benchmark suite for:
//! 1. Row-major 64 KiB paged compact multi-column / variable-length `HashAgg` group storage.
//! 2. Shared flat single-table `(group_id, distinct_key)` deduplication for `COUNT(DISTINCT)` and
//!    `SUM(DISTINCT)`.

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::HashMap;
use std::sync::Arc;

use fastant::Instant;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_exec::execute_physical_plan_stream;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::VariantValue;
use goose_ir::col_ref;
use goose_ir::count_star;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

fn agg_expr(func: AggFunc, arg: Expr, distinct: bool, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![arg],
        order_by: Vec::new(),
        distinct,
        filter: None,
        data_type,
        ignore_nulls: false,
        limit: None,
    }
}

fn make_multi_varlen_batches(
    num_rows: usize,
    num_groups: usize,
    batch_size: usize,
) -> (Arc<Schema>, Vec<RowVector>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s1", DataType::Utf8, false),
        Field::new("s2", DataType::Utf8, false),
        Field::new("s3", DataType::Utf8, false),
        Field::new("k4", DataType::Int64, false),
        Field::new("k5", DataType::Int32, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let mut batches = Vec::with_capacity(num_rows.div_ceil(batch_size));
    let mut start = 0usize;
    while start < num_rows {
        let len = (num_rows - start).min(batch_size);
        let mut s1 = StringViewBuilder::with_capacity(len);
        let mut s2 = StringViewBuilder::with_capacity(len);
        let mut s3 = StringViewBuilder::with_capacity(len);
        let mut k4 = MutableBuffer::<i64>::with_capacity(len);
        let mut k5 = MutableBuffer::<i32>::with_capacity(len);
        let mut val = MutableBuffer::<i64>::with_capacity(len);
        for i in 0..len {
            let r = start + i;
            let g = (splitmix64(r as u64) as usize) % num_groups;
            // Mix short inline (<=12B) and out-of-line (>12B) strings sharing common prefixes.
            s1.append_str(&format!("tenant_{:06}", g % 1_000));
            s2.append_str(&format!("region_endpoint_service_{:06}", g));
            s3.append_str(&format!("k{:05}", g % 5_000));
            k4.push((g as i64) * 17 - 1_000_000);
            k5.push((g % 997) as i32);
            val.push((r % 100) as i64);
        }
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::Flat(s1.finish()),
                Vector::Flat(s2.finish()),
                Vector::Flat(s3.finish()),
                Vector::Flat(FlatVector::Int64 {
                    values: k4.freeze(),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int32 {
                    values: k5.freeze(),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: val.freeze(),
                    nulls: None,
                }),
            ],
        )
        .unwrap();
        batches.push(batch);
        start += len;
    }
    (schema, batches)
}

fn make_distinct_batches(
    num_rows: usize,
    num_groups: usize,
    distinct_per_group: usize,
    batch_size: usize,
) -> (Arc<Schema>, Vec<RowVector>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("v_i64", DataType::Int64, false),
        Field::new("v_utf8", DataType::Utf8, false),
        Field::new("v_dec", DataType::Decimal(18, 2), false),
    ]));
    let mut batches = Vec::with_capacity(num_rows.div_ceil(batch_size));
    let mut start = 0usize;
    while start < num_rows {
        let len = (num_rows - start).min(batch_size);
        let mut gs = MutableBuffer::<i64>::with_capacity(len);
        let mut vi = MutableBuffer::<i64>::with_capacity(len);
        let mut vs = StringViewBuilder::with_capacity(len);
        let mut vd = MutableBuffer::<i128>::with_capacity(len);
        for i in 0..len {
            let r = start + i;
            let h = splitmix64(r as u64);
            let g = (h as usize) % num_groups;
            let d = ((h >> 32) as usize) % distinct_per_group;
            // Wide 64-bit values beyond i32::MAX to exercise general 64-bit distinct keys.
            let wide_val = 5_000_000_000i64 + (g as i64) * 100 + (d as i64);
            gs.push(g as i64);
            vi.push(wide_val);
            if d.is_multiple_of(2) {
                vs.append_str(&format!("id_{d:04}_{:03}", g % 100));
            } else {
                vs.append_str(&format!("distinct_payload_key_{d:04}_{g:06}"));
            }
            vd.push(i128::from(d as i64 * 100 + (g % 50) as i64));
        }
        let batch = RowVector::new(
            Arc::clone(&schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: gs.freeze(),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: vi.freeze(),
                    nulls: None,
                }),
                Vector::Flat(vs.finish()),
                Vector::Flat(FlatVector::Decimal128 {
                    values: vd.freeze(),
                    precision: 18,
                    scale: 2,
                    nulls: None,
                }),
            ],
        )
        .unwrap();
        batches.push(batch);
        start += len;
    }
    (schema, batches)
}

fn bench_plan(
    label: &str,
    plan: &PhysicalPlan,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    drivers: usize,
    iters: usize,
) {
    let cfg = ExecutionConfig::default()
        .with_num_drivers(drivers)
        .with_batch_size(4096);
    // Warmup
    let warm_ctx = ExecutionContext::local(&cfg, catalog);
    let (warm_out, _) = execute_physical_plan(plan, &warm_ctx).unwrap();
    let out_rows: usize = warm_out.iter().map(|b| b.active_rows()).sum();

    let mut samples_ms = Vec::with_capacity(iters);
    let mut peak_bytes = 0usize;
    for _ in 0..iters {
        let pool = MemoryPool::unbounded();
        let ctx = ExecutionContext::local(&cfg, catalog).with_memory_pool(Arc::clone(&pool));
        let t0 = Instant::now();
        let (out, _) = execute_physical_plan(plan, &ctx).unwrap();
        let elapsed_ms = t0.elapsed().as_secs_f64() * 1000.0;
        let rows: usize = out.iter().map(|b| b.active_rows()).sum();
        assert_eq!(rows, out_rows);
        peak_bytes = peak_bytes.max(pool.peak_bytes());
        assert_eq!(pool.reserved_bytes(), 0);
        samples_ms.push(elapsed_ms);
    }
    samples_ms.sort_by(|a, b| a.total_cmp(b));
    let median_ms = samples_ms[samples_ms.len() / 2];
    let min_ms = samples_ms[0];
    println!(
        "BENCH | {label:<44} | drivers={drivers} | rows_out={out_rows:>7} | median={median_ms:>8.2} ms | min={min_ms:>8.2} ms | peak={:>7.2} MiB",
        peak_bytes as f64 / (1024.0 * 1024.0),
    );
}

#[test]
#[ignore = "Release benchmark: run with cargo test --release -p goose-exec --test hash_agg_row_distinct_perf bench_d3b2_hash_agg -- --ignored --nocapture"]
fn bench_d3b2_hash_agg() {
    let (mv_schema, mv_batches) = make_multi_varlen_batches(1_000_000, 100_000, 4096);
    let (cd_schema, cd_batches) = make_distinct_batches(1_000_000, 50_000, 20, 4096);

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "mv".into(),
        Arc::new(MemoryTableSource::new(
            "mv",
            (*mv_schema).clone(),
            mv_batches,
        )),
    );
    catalog.insert(
        "cd".into(),
        Arc::new(MemoryTableSource::new(
            "cd",
            (*cd_schema).clone(),
            cd_batches,
        )),
    );

    // 1. Multi-column varlen GROUP BY (s1, s2, s3, k4, k5) with COUNT(*) + SUM(val)
    let mv_scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("mv", (*mv_schema).clone()),
    };
    let mv_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(mv_scan),
        group_exprs: vec![
            col_ref(mv_schema.field(0)),
            col_ref(mv_schema.field(1)),
            col_ref(mv_schema.field(2)),
            col_ref(mv_schema.field(3)),
            col_ref(mv_schema.field(4)),
        ],
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                col_ref(mv_schema.field(5)),
                false,
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            mv_schema.field(0).clone(),
            mv_schema.field(1).clone(),
            mv_schema.field(2).clone(),
            mv_schema.field(3).clone(),
            mv_schema.field(4).clone(),
            Field::new("cnt", DataType::Int64, false),
            Field::new("sum_val", DataType::Int64, true),
        ]),
    };

    // 2. Grouped COUNT(DISTINCT v_i64) over 50k groups x 20 distinct wide i64
    let cd_scan_i64 = PhysicalPlan::Scan {
        spec: TableScanSpec::new("cd", (*cd_schema).clone()),
    };
    let cd_i64_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(cd_scan_i64),
        group_exprs: vec![col_ref(cd_schema.field(0))],
        aggr_exprs: vec![agg_expr(
            AggFunc::Count,
            col_ref(cd_schema.field(1)),
            true,
            DataType::Int64,
        )],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            cd_schema.field(0).clone(),
            Field::new("cd_i64", DataType::Int64, false),
        ]),
    };

    // 3. Grouped COUNT(DISTINCT v_utf8) over 50k groups x 20 distinct strings
    let cd_scan_utf8 = PhysicalPlan::Scan {
        spec: TableScanSpec::new("cd", (*cd_schema).clone()),
    };
    let cd_utf8_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(cd_scan_utf8),
        group_exprs: vec![col_ref(cd_schema.field(0))],
        aggr_exprs: vec![agg_expr(
            AggFunc::Count,
            col_ref(cd_schema.field(2)),
            true,
            DataType::Int64,
        )],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            cd_schema.field(0).clone(),
            Field::new("cd_utf8", DataType::Int64, false),
        ]),
    };

    // 4. Grouped SUM(DISTINCT v_i64) over 50k groups x 20 distinct wide i64
    let sd_scan_i64 = PhysicalPlan::Scan {
        spec: TableScanSpec::new("cd", (*cd_schema).clone()),
    };
    let sd_i64_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(sd_scan_i64),
        group_exprs: vec![col_ref(cd_schema.field(0))],
        aggr_exprs: vec![agg_expr(
            AggFunc::Sum,
            col_ref(cd_schema.field(1)),
            true,
            DataType::Int64,
        )],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            cd_schema.field(0).clone(),
            Field::new("sd_i64", DataType::Int64, true),
        ]),
    };

    // 5. Grouped SUM(DISTINCT v_dec) over 50k groups x 20 distinct Decimal(18, 2)
    let sd_scan_dec = PhysicalPlan::Scan {
        spec: TableScanSpec::new("cd", (*cd_schema).clone()),
    };
    let sd_dec_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(sd_scan_dec),
        group_exprs: vec![col_ref(cd_schema.field(0))],
        aggr_exprs: vec![agg_expr(
            AggFunc::Sum,
            col_ref(cd_schema.field(3)),
            true,
            DataType::Decimal(38, 2),
        )],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            cd_schema.field(0).clone(),
            Field::new("sd_dec", DataType::Decimal(38, 2), true),
        ]),
    };

    bench_plan("multi_varlen_5col_100kG_1M", &mv_plan, &catalog, 1, 5);
    bench_plan("multi_varlen_5col_100kG_1M", &mv_plan, &catalog, 4, 5);
    bench_plan(
        "count_distinct_i64_50kG_20D_1M",
        &cd_i64_plan,
        &catalog,
        1,
        5,
    );
    bench_plan(
        "count_distinct_i64_50kG_20D_1M",
        &cd_i64_plan,
        &catalog,
        4,
        5,
    );
    bench_plan(
        "count_distinct_utf8_50kG_20D_1M",
        &cd_utf8_plan,
        &catalog,
        1,
        5,
    );
    bench_plan(
        "count_distinct_utf8_50kG_20D_1M",
        &cd_utf8_plan,
        &catalog,
        4,
        5,
    );
    bench_plan("sum_distinct_i64_50kG_20D_1M", &sd_i64_plan, &catalog, 1, 5);
    bench_plan("sum_distinct_i64_50kG_20D_1M", &sd_i64_plan, &catalog, 4, 5);
    bench_plan("sum_distinct_dec_50kG_20D_1M", &sd_dec_plan, &catalog, 1, 5);
    bench_plan("sum_distinct_dec_50kG_20D_1M", &sd_dec_plan, &catalog, 4, 5);
}

fn collect_sorted_rows(batches: &[RowVector]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for b in batches {
        let sel = b.selection.as_ref();
        for r in 0..b.num_rows {
            if sel.is_none_or(|s| s.is_selected(r)) {
                rows.push(
                    (0..b.columns.len())
                        .map(|c| b.columns[c].get_scalar(r))
                        .collect::<Vec<_>>(),
                );
            }
        }
    }
    rows.sort();
    rows
}

#[test]
fn row_major_multi_varlen_group_by_matches_oracle_across_types_nulls_and_drivers() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("s_short", DataType::Utf8, true),
        Field::new("s_long", DataType::Utf8, true),
        Field::new("bin", DataType::Binary, true),
        Field::new("var", DataType::Variant, true),
        Field::new("i64_k", DataType::Int64, true),
        Field::new("f64_k", DataType::Float64, true),
        Field::new("dec_k", DataType::Decimal(12, 2), true),
        Field::new("b_k", DataType::Boolean, true),
        Field::new("val", DataType::Int64, true),
    ]));

    let mut expected: BTreeMap<Vec<ScalarValue>, (i64, Option<i64>)> = BTreeMap::new();
    let mut batches = Vec::new();
    for b_idx in 0..4usize {
        let rows = 1_500usize;
        let mut cols: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(rows); schema.len()];
        for r in 0..rows {
            let id = (b_idx * 701 + r) % 420;
            let s_short = if id.is_multiple_of(17) {
                ScalarValue::Null(DataType::Utf8)
            } else if b_idx == 0 {
                // Batch 0 uses <= 3B strings so we also stress dynamic layout transitions.
                ScalarValue::Utf8(format!("k{:02}", id % 30))
            } else {
                ScalarValue::Utf8(format!("short_{:03}", id % 30))
            };
            let s_long = if id.is_multiple_of(13) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                // Share identical 4-byte prefix "pref" to exercise prefix + full-bytes paths.
                ScalarValue::Utf8(format!("pref_long_variable_group_payload_{:04}", id))
            };
            let bin = if id.is_multiple_of(19) {
                ScalarValue::Null(DataType::Binary)
            } else if id.is_multiple_of(2) {
                ScalarValue::Binary(vec![1, 2, (id % 255) as u8])
            } else {
                ScalarValue::Binary(format!("pref_binary_blob_{:04}", id % 60).into_bytes())
            };
            let var = if id.is_multiple_of(23) {
                ScalarValue::Null(DataType::Variant)
            } else {
                ScalarValue::Variant(VariantValue::int((id % 11) as i64))
            };
            let i64_k = if id.is_multiple_of(29) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((id as i64) * 1_000_000_007 - 5_000_000_000)
            };
            let f64_k = match id % 7 {
                0 => ScalarValue::Null(DataType::Float64),
                1 => ScalarValue::Float64(-0.0),
                2 => ScalarValue::Float64(0.0),
                3 => ScalarValue::Float64(f64::NAN),
                _ => ScalarValue::Float64((id % 15) as f64 + 0.5),
            };
            let dec_k = if id.is_multiple_of(11) {
                ScalarValue::Null(DataType::Decimal(12, 2))
            } else {
                ScalarValue::Decimal128((id as i128) * 100 - 5000, 12, 2)
            };
            let b_k = match id % 3 {
                0 => ScalarValue::Null(DataType::Boolean),
                1 => ScalarValue::Boolean(false),
                _ => ScalarValue::Boolean(true),
            };
            let val = if r.is_multiple_of(9) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((r % 50) as i64)
            };

            let key = vec![
                s_short.clone(),
                s_long.clone(),
                bin.clone(),
                var.clone(),
                i64_k.clone(),
                match &f64_k {
                    ScalarValue::Float64(x) if *x == 0.0 => ScalarValue::Float64(0.0),
                    ScalarValue::Float64(x) if x.is_nan() => ScalarValue::Float64(f64::NAN),
                    other => other.clone(),
                },
                dec_k.clone(),
                b_k.clone(),
            ];
            let entry = expected.entry(key).or_insert((0, None));
            entry.0 += 1;
            if let ScalarValue::Int64(v) = val {
                entry.1 = Some(entry.1.unwrap_or(0) + v);
            }

            cols[0].push(s_short);
            cols[1].push(s_long);
            cols[2].push(bin);
            cols[3].push(var);
            cols[4].push(i64_k);
            cols[5].push(f64_k);
            cols[6].push(dec_k);
            cols[7].push(b_k);
            cols[8].push(val);
        }
        let vecs = cols
            .iter()
            .zip(schema.fields())
            .map(|(vals, f)| Vector::from_scalars(&f.data_type, vals).unwrap())
            .collect();
        batches.push(RowVector::new(Arc::clone(&schema), vecs).unwrap());
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t_row_oracle".into(),
        Arc::new(MemoryTableSource::new(
            "t_row_oracle",
            (*schema).clone(),
            batches,
        )),
    );
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t_row_oracle", (*schema).clone()),
        }),
        group_exprs: (0..8).map(|i| col_ref(schema.field(i))).collect(),
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(8)),
                false,
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: Schema::new(
            schema.fields[..8]
                .iter()
                .cloned()
                .chain([
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("sum_val", DataType::Int64, true),
                ])
                .collect(),
        ),
    };

    let mut expected_rows: Vec<Vec<ScalarValue>> = expected
        .into_iter()
        .map(|(mut k, (cnt, sum))| {
            k.push(ScalarValue::Int64(cnt));
            k.push(sum.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
            k
        })
        .collect();
    expected_rows.sort();

    for drivers in [1usize, 4] {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(512);
        let pool = MemoryPool::unbounded();
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
        let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            collect_sorted_rows(&out),
            expected_rows,
            "drivers={drivers}"
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn row_major_multi_varlen_spills_under_tight_memory_pool_and_matches_oracle() {
    let (schema, batches) = make_multi_varlen_batches(80_000, 12_000, 2048);
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t_mv_spill".into(),
        Arc::new(MemoryTableSource::new(
            "t_mv_spill",
            (*schema).clone(),
            batches,
        )),
    );
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t_mv_spill", (*schema).clone()),
        }),
        group_exprs: (0..5).map(|i| col_ref(schema.field(i))).collect(),
        aggr_exprs: vec![
            count_star(),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(5)),
                false,
                DataType::Int64,
            ),
        ],
        mode: HashAggMode::Single,
        schema: Schema::new(
            schema.fields[..5]
                .iter()
                .cloned()
                .chain([
                    Field::new("cnt", DataType::Int64, false),
                    Field::new("sum_val", DataType::Int64, true),
                ])
                .collect(),
        ),
    };

    let cfg_mem = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(2048);
    let ctx_mem = ExecutionContext::local(&cfg_mem, &catalog);
    let (mem_out, _) = execute_physical_plan(&plan, &ctx_mem).unwrap();
    let expected = collect_sorted_rows(&mem_out);

    let limit = 2 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let pool = MemoryPool::new(limit);
    let cfg_spill = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(2048)
        .with_memory_limit_bytes(Some(limit));
    let ctx_spill = ExecutionContext::local(&cfg_spill, &catalog)
        .with_memory_pool(Arc::clone(&pool))
        .with_spill_runtime(Arc::clone(&spill_rt));
    let mut stream = execute_physical_plan_stream(&plan, &ctx_spill).unwrap();
    let mut spill_out = Vec::new();
    for b in &mut stream {
        spill_out.push(b.unwrap());
    }
    drop(stream);

    assert_eq!(collect_sorted_rows(&spill_out), expected);
    assert!(
        spill_rt.bytes_spilled() > 0,
        "expected tight 2 MiB budget to trigger external HashAgg spill"
    );
    assert!(
        pool.peak_bytes() <= limit,
        "peak {} exceeded limit {}",
        pool.peak_bytes(),
        limit
    );
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn flat_count_and_sum_distinct_match_oracle_and_spill_under_tight_memory() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, true),
        Field::new("vi32", DataType::Int32, true),
        Field::new("vi64", DataType::Int64, true),
        Field::new("vu64", DataType::UInt64, true),
        Field::new("vf64", DataType::Float64, true),
        Field::new("vdec", DataType::Decimal(12, 2), true),
        Field::new("vstr", DataType::Utf8, true),
        Field::new("vbin", DataType::Binary, true),
        Field::new("vbool", DataType::Boolean, true),
    ]));

    let mut expected_i32: BTreeMap<ScalarValue, BTreeSet<i32>> = BTreeMap::new();
    let mut expected_i32_pos: BTreeMap<ScalarValue, BTreeSet<i32>> = BTreeMap::new();
    let mut expected_i64: BTreeMap<ScalarValue, BTreeSet<i64>> = BTreeMap::new();
    let mut expected_u64: BTreeMap<ScalarValue, BTreeSet<u64>> = BTreeMap::new();
    let mut expected_f64: BTreeMap<ScalarValue, BTreeSet<u64>> = BTreeMap::new();
    let mut expected_dec: BTreeMap<ScalarValue, BTreeSet<i128>> = BTreeMap::new();
    let mut expected_str: BTreeMap<ScalarValue, BTreeSet<String>> = BTreeMap::new();
    let mut expected_bin: BTreeMap<ScalarValue, BTreeSet<Vec<u8>>> = BTreeMap::new();
    let mut expected_bool: BTreeMap<ScalarValue, BTreeSet<bool>> = BTreeMap::new();
    let mut all_groups: BTreeSet<ScalarValue> = BTreeSet::new();

    let mut batches = Vec::new();
    for b_idx in 0..8usize {
        let rows = 2_000usize;
        let mut cols: Vec<Vec<ScalarValue>> = vec![Vec::with_capacity(rows); schema.len()];
        for r in 0..rows {
            let idx = b_idx * rows + r;
            let h = splitmix64(idx as u64);
            let g_val = if idx.is_multiple_of(101) {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((h as usize % 2_500) as i64)
            };
            all_groups.insert(g_val.clone());
            let d = ((h >> 32) as usize) % 12;

            let vi32 = if idx.is_multiple_of(7) {
                ScalarValue::Null(DataType::Int32)
            } else {
                let x = (d as i32) * 13 - 50;
                expected_i32.entry(g_val.clone()).or_default().insert(x);
                if x > 0 {
                    expected_i32_pos.entry(g_val.clone()).or_default().insert(x);
                }
                ScalarValue::Int32(x)
            };
            let vi64 = if idx.is_multiple_of(11) {
                ScalarValue::Null(DataType::Int64)
            } else {
                let x = 10_000_000_000i64 + (d as i64) * 17;
                expected_i64.entry(g_val.clone()).or_default().insert(x);
                ScalarValue::Int64(x)
            };
            let vu64 = if idx.is_multiple_of(13) {
                ScalarValue::Null(DataType::UInt64)
            } else {
                let x = 20_000_000_000u64 + (d as u64) * 19;
                expected_u64.entry(g_val.clone()).or_default().insert(x);
                ScalarValue::UInt64(x)
            };
            let vf64 = if idx.is_multiple_of(5) {
                ScalarValue::Null(DataType::Float64)
            } else {
                let val = if d == 0 {
                    -0.0f64
                } else if d == 1 {
                    0.0f64
                } else if d == 2 && matches!(g_val, ScalarValue::Int64(v) if v % 2 == 0) {
                    f64::NAN
                } else {
                    (d as f64) * 2.0
                };
                let canon_bits = if val.is_nan() {
                    f64::NAN.to_bits()
                } else if val == 0.0 {
                    0.0f64.to_bits()
                } else {
                    val.to_bits()
                };
                expected_f64
                    .entry(g_val.clone())
                    .or_default()
                    .insert(canon_bits);
                ScalarValue::Float64(val)
            };
            let vdec = if idx.is_multiple_of(9) {
                ScalarValue::Null(DataType::Decimal(12, 2))
            } else {
                let x = (d as i128) * 100 - 250;
                expected_dec.entry(g_val.clone()).or_default().insert(x);
                ScalarValue::Decimal128(x, 12, 2)
            };
            let vstr = if idx.is_multiple_of(6) {
                ScalarValue::Null(DataType::Utf8)
            } else {
                let s = if d.is_multiple_of(2) {
                    format!("s_{d}")
                } else {
                    format!("pref_distinct_string_payload_{d:04}")
                };
                expected_str
                    .entry(g_val.clone())
                    .or_default()
                    .insert(s.clone());
                ScalarValue::Utf8(s)
            };
            let vbin = if idx.is_multiple_of(8) {
                ScalarValue::Null(DataType::Binary)
            } else {
                let b = format!("bin_{d:02}_payload_ext").into_bytes();
                expected_bin
                    .entry(g_val.clone())
                    .or_default()
                    .insert(b.clone());
                ScalarValue::Binary(b)
            };
            let vbool = if idx.is_multiple_of(4) {
                ScalarValue::Null(DataType::Boolean)
            } else {
                let b = d.is_multiple_of(2);
                expected_bool.entry(g_val.clone()).or_default().insert(b);
                ScalarValue::Boolean(b)
            };

            cols[0].push(g_val);
            cols[1].push(vi32);
            cols[2].push(vi64);
            cols[3].push(vu64);
            cols[4].push(vf64);
            cols[5].push(vdec);
            cols[6].push(vstr);
            cols[7].push(vbin);
            cols[8].push(vbool);
        }
        let vecs = cols
            .iter()
            .zip(schema.fields())
            .map(|(vals, f)| Vector::from_scalars(&f.data_type, vals).unwrap())
            .collect();
        batches.push(RowVector::new(Arc::clone(&schema), vecs).unwrap());
    }

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "t_dist".into(),
        Arc::new(MemoryTableSource::new("t_dist", (*schema).clone(), batches)),
    );
    let plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        default_key_positions: vec![],
        default_groups: vec![],
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("t_dist", (*schema).clone()),
        }),
        group_exprs: vec![col_ref(schema.field(0))],
        aggr_exprs: vec![
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(1)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(1)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(2)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(2)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(3)),
                true,
                DataType::UInt64,
            ),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(5)),
                true,
                DataType::Decimal(38, 2),
            ),
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(6)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(7)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(8)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Count,
                col_ref(schema.field(4)),
                true,
                DataType::Int64,
            ),
            agg_expr(
                AggFunc::Sum,
                col_ref(schema.field(4)),
                true,
                DataType::Float64,
            ),
            Expr::Aggregate {
                func: AggFunc::Count,
                args: vec![col_ref(schema.field(1))],
                order_by: vec![],
                distinct: true,
                filter: Some(Box::new(Expr::BinaryExpr {
                    left: Box::new(col_ref(schema.field(1))),
                    op: goose_ir::BinaryOp::Gt,
                    right: Box::new(Expr::Literal(ScalarValue::Int32(0))),
                    data_type: DataType::Boolean,
                })),
                data_type: DataType::Int64,
                ignore_nulls: false,
                limit: None,
            },
        ],
        mode: HashAggMode::Single,
        schema: Schema::new(vec![
            schema.field(0).clone(),
            Field::new("cd_i32", DataType::Int64, false),
            Field::new("sd_i32", DataType::Int64, true),
            Field::new("cd_i64", DataType::Int64, false),
            Field::new("sd_i64", DataType::Int64, true),
            Field::new("sd_u64", DataType::UInt64, true),
            Field::new("sd_dec", DataType::Decimal(38, 2), true),
            Field::new("cd_str", DataType::Int64, false),
            Field::new("cd_bin", DataType::Int64, false),
            Field::new("cd_bool", DataType::Int64, false),
            Field::new("cd_f64", DataType::Int64, false),
            Field::new("sd_f64", DataType::Float64, true),
            Field::new("cd_i32_pos", DataType::Int64, false),
        ]),
    };

    let mut expected_rows = Vec::with_capacity(all_groups.len());
    for g in all_groups {
        let s32 = expected_i32.get(&g);
        let s32_pos = expected_i32_pos.get(&g);
        let s64 = expected_i64.get(&g);
        let su64 = expected_u64.get(&g);
        let sf64 = expected_f64.get(&g);
        let sdec = expected_dec.get(&g);
        let sstr = expected_str.get(&g);
        let sbin = expected_bin.get(&g);
        let sbool = expected_bool.get(&g);
        expected_rows.push(vec![
            g,
            ScalarValue::Int64(s32.map_or(0, BTreeSet::len) as i64),
            s32.filter(|s| !s.is_empty())
                .map_or(ScalarValue::Null(DataType::Int64), |s| {
                    ScalarValue::Int64(s.iter().map(|&x| i64::from(x)).sum())
                }),
            ScalarValue::Int64(s64.map_or(0, BTreeSet::len) as i64),
            s64.filter(|s| !s.is_empty())
                .map_or(ScalarValue::Null(DataType::Int64), |s| {
                    ScalarValue::Int64(s.iter().copied().sum())
                }),
            su64.filter(|s| !s.is_empty())
                .map_or(ScalarValue::Null(DataType::UInt64), |s| {
                    ScalarValue::UInt64(s.iter().copied().sum())
                }),
            sdec.filter(|s| !s.is_empty())
                .map_or(ScalarValue::Null(DataType::Decimal(38, 2)), |s| {
                    ScalarValue::Decimal128(s.iter().copied().sum(), 38, 2)
                }),
            ScalarValue::Int64(sstr.map_or(0, BTreeSet::len) as i64),
            ScalarValue::Int64(sbin.map_or(0, BTreeSet::len) as i64),
            ScalarValue::Int64(sbool.map_or(0, BTreeSet::len) as i64),
            ScalarValue::Int64(sf64.map_or(0, BTreeSet::len) as i64),
            sf64.filter(|s| !s.is_empty())
                .map_or(ScalarValue::Null(DataType::Float64), |s| {
                    ScalarValue::Float64(s.iter().map(|&bits| f64::from_bits(bits)).sum())
                }),
            ScalarValue::Int64(s32_pos.map_or(0, BTreeSet::len) as i64),
        ]);
    }
    expected_rows.sort();

    for drivers in [1usize, 4] {
        let cfg = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(1024);
        let pool = MemoryPool::unbounded();
        let ctx = ExecutionContext::local(&cfg, &catalog).with_memory_pool(Arc::clone(&pool));
        let (out, _) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(
            collect_sorted_rows(&out),
            expected_rows,
            "drivers={drivers}"
        );
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // Tight MemoryPool without spill must fail deterministically and release all memory.
    let tight = MemoryPool::new(128 * 1024);
    let cfg_tight = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(1024)
        .with_memory_limit_bytes(Some(128 * 1024));
    let ctx_tight =
        ExecutionContext::local(&cfg_tight, &catalog).with_memory_pool(Arc::clone(&tight));
    let err = execute_physical_plan(&plan, &ctx_tight)
        .expect_err("128 KiB pool must reject distinct state");
    assert_eq!(err.code, ErrorCode::MemoryLimitExceeded);
    assert_eq!(tight.reserved_bytes(), 0);

    // Tight MemoryPool WITH spill runtime must spill cleanly, respect peak_bytes <= limit, and
    // match the unbounded oracle 100%.
    let limit = 2 * 1024 * 1024;
    let dir = tempfile::tempdir().unwrap();
    let spill_rt: Arc<dyn SpillRuntime> = Arc::new(DiskSpillRuntime::new(dir.path().to_path_buf()));
    let spill_pool = MemoryPool::new(limit);
    let cfg_spill = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(1024)
        .with_memory_limit_bytes(Some(limit));
    let ctx_spill = ExecutionContext::local(&cfg_spill, &catalog)
        .with_memory_pool(Arc::clone(&spill_pool))
        .with_spill_runtime(Arc::clone(&spill_rt));
    let mut stream = execute_physical_plan_stream(&plan, &ctx_spill).unwrap();
    let mut spill_out = Vec::new();
    for b in &mut stream {
        spill_out.push(b.unwrap());
    }
    drop(stream);

    assert_eq!(collect_sorted_rows(&spill_out), expected_rows);
    assert!(
        spill_rt.bytes_spilled() > 0,
        "expected tight 2 MiB budget to spill DISTINCT aggregation"
    );
    assert!(
        spill_pool.peak_bytes() <= limit,
        "peak {} exceeded limit {}",
        spill_pool.peak_bytes(),
        limit
    );
    assert_eq!(spill_pool.reserved_bytes(), 0);
}
