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

//! Component scalability checks: skewed and high-cardinality inputs under tight
//! memory budgets, and wide join graphs planned for a 256-worker pool. Every
//! case compares exact results against an independent oracle and requires the
//! memory pool to drain to zero.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::*;
use goose_io::DiskSpillRuntime;
use goose_io::MemoryTableSource;
use goose_io::TableSource;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::col;
use goose_ir::count_star;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::TableStatistics;
use goose_ir::sum;
use goose_optimizer::Optimizer;
use goose_vector::RowVector;
use goose_vector::SpillRuntime;

use crate::common::TestDir;
use crate::common::make_batch;

const BATCH_ROWS: usize = 2048;

fn int(v: i64) -> ScalarValue {
    ScalarValue::Int64(v)
}

fn int_field(name: &str) -> Field {
    Field::new(name, DataType::Int64, false)
}

/// Splits generated rows into `BATCH_ROWS` batches of a memory table.
fn table(
    catalog: &mut HashMap<String, Arc<dyn TableSource>>,
    name: &str,
    schema: &Schema,
    rows: usize,
    value: impl Fn(usize, usize) -> ScalarValue,
) -> PhysicalPlan {
    table_in_batches(catalog, name, schema, rows, BATCH_ROWS, value)
}

/// Splits generated rows into source batches of `batch_rows` rows.
fn table_in_batches(
    catalog: &mut HashMap<String, Arc<dyn TableSource>>,
    name: &str,
    schema: &Schema,
    rows: usize,
    batch_rows: usize,
    value: impl Fn(usize, usize) -> ScalarValue,
) -> PhysicalPlan {
    let width = schema.fields().len();
    let batches = (0..rows)
        .step_by(batch_rows)
        .map(|start| {
            let end = (start + batch_rows).min(rows);
            let cols = (0..width)
                .map(|c| (start..end).map(|r| value(r, c)).collect())
                .collect();
            make_batch(schema, cols)
        })
        .collect();
    catalog.insert(
        name.to_owned(),
        Arc::new(MemoryTableSource::new(name, schema.clone(), batches)) as Arc<dyn TableSource>,
    );
    PhysicalPlan::Scan {
        spec: TableScanSpec::new(name, schema.clone()),
    }
}

/// Runs `plan` with a spill directory and returns compacted output rows,
/// the bytes spilled, and the pool for leak checks.
fn run(
    plan: &PhysicalPlan,
    config: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    limit: usize,
    label: &str,
) -> (Vec<Vec<ScalarValue>>, u64, Arc<MemoryPool>) {
    let dir = TestDir::new(label);
    let pool = MemoryPool::new(limit);
    let runtime = Arc::new(DiskSpillRuntime::new(dir.path()));
    let ctx = ExecutionContext::local(config, catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(runtime.clone());
    let mut rows = Vec::new();
    for batch in execute_physical_plan_stream(plan, &ctx).unwrap() {
        let batch = batch.unwrap().compact();
        rows.extend((0..batch.num_rows).map(|r| batch.get_row(r)));
    }
    drop(ctx);
    assert!(pool.peak_bytes() <= limit, "{label} exceeded its budget");
    (rows, runtime.bytes_spilled(), pool)
}

fn as_int(value: &ScalarValue) -> i64 {
    match value {
        ScalarValue::Int64(v) => *v,
        other => panic!("expected Int64, found {other:?}"),
    }
}

#[test]
fn hash_join_multi_driver_spills_duplicate_build_and_hot_probe_key_exactly() {
    const BUILD_ROWS: usize = 16_384;
    const BUILD_KEYS: usize = 4_096;
    const PROBE_ROWS: usize = 16_384;
    const HOT_KEY: i64 = 7;
    const SOURCE_ROWS: usize = 128;
    const LIMIT: usize = 512 * 1024;

    let mut catalog = HashMap::new();
    let probe_key = |i: usize| {
        // 30% of probe rows hit one hot key; the rest spread over matching
        // and unmatched keys.
        if i % 10 < 3 {
            HOT_KEY
        } else {
            (i * 7919 % 5_000) as i64
        }
    };
    let probe_schema = Schema::new(vec![int_field("pk"), int_field("pv")]);
    let probe = table_in_batches(
        &mut catalog,
        "probe",
        &probe_schema,
        PROBE_ROWS,
        SOURCE_ROWS,
        |i, c| int(if c == 0 { probe_key(i) } else { i as i64 }),
    );
    // Each build key repeats four times. A 230-byte payload makes the build
    // side about eight times the memory budget.
    let pad = "b".repeat(230);
    let build_schema = Schema::new(vec![
        int_field("bk"),
        int_field("bv"),
        Field::new("pad", DataType::Utf8, false),
    ]);
    let build = table_in_batches(
        &mut catalog,
        "build",
        &build_schema,
        BUILD_ROWS,
        SOURCE_ROWS,
        |i, c| match c {
            0 => int((i % BUILD_KEYS) as i64),
            1 => int(i as i64),
            _ => ScalarValue::Utf8(format!("{pad}{i}")),
        },
    );
    let schema = Schema::new(
        probe_schema
            .fields()
            .iter()
            .chain(build_schema.fields())
            .cloned()
            .collect(),
    );
    let plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe),
        right: Box::new(build),
        join_type: JoinType::Inner,
        on: vec![(col("pk"), col("bk"))],
        null_equals_null: vec![],
        filter: None,
        schema,
        output_projection: None,
    };
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(SOURCE_ROWS)
        .with_morsel_size(2 * SOURCE_ROWS)
        .with_memory_limit_bytes(Some(LIMIT));
    let (rows, spilled, pool) = run(&plan, &config, &catalog, LIMIT, "scale_join");

    let (mut count, mut probe_sum, mut build_sum) = (0usize, 0i64, 0i64);
    for i in 0..PROBE_ROWS {
        let k = probe_key(i);
        if (k as usize) < BUILD_KEYS {
            count += 4;
            probe_sum += 4 * i as i64;
            build_sum += 4 * k + 6 * BUILD_KEYS as i64;
        }
    }
    assert_eq!(rows.len(), count);
    for row in &rows {
        assert_eq!(row[0], row[2]);
        assert_eq!(as_int(&row[2]), as_int(&row[3]) % BUILD_KEYS as i64);
        assert_eq!(
            row[4],
            ScalarValue::Utf8(format!("{pad}{}", as_int(&row[3])))
        );
    }
    assert_eq!(rows.iter().map(|r| as_int(&r[1])).sum::<i64>(), probe_sum);
    assert_eq!(rows.iter().map(|r| as_int(&r[3])).sum::<i64>(), build_sum);
    assert!(spilled > 0, "the build side must spill");
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn hash_agg_low_and_high_ndv_match_exactly_across_four_drivers_under_tight_memory() {
    const ROWS: usize = 100_000;
    const LIMIT: usize = 512 * 1024;
    let schema = Schema::new(vec![int_field("k"), int_field("v")]);
    let output = Schema::new(vec![
        int_field("k"),
        Field::new("total", DataType::Int64, true),
        int_field("cnt"),
    ]);
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(1024)
        .with_morsel_size(BATCH_ROWS);
    for ndv in [1_000usize, 100_000] {
        let mut catalog = HashMap::new();
        let scan = table(&mut catalog, "t", &schema, ROWS, |i, c| {
            int(if c == 0 { (i % ndv) as i64 } else { i as i64 })
        });
        let plan = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(scan),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![sum(col("v")), count_star()],
            default_groups: vec![],
            default_key_positions: vec![],
            mode: HashAggMode::Single,
            schema: output.clone(),
        };
        let (mut rows, spilled, pool) = run(&plan, &config, &catalog, LIMIT, "scale_agg");
        rows.sort_unstable();
        assert_eq!(rows.len(), ndv);
        let per_group = (ROWS / ndv) as i64;
        for (k, row) in rows.iter().enumerate() {
            let k = k as i64;
            // Group k holds v = k + j * ndv for j in 0..per_group.
            let total = per_group * k + ndv as i64 * per_group * (per_group - 1) / 2;
            assert_eq!(row, &[int(k), int(total), int(per_group)], "ndv {ndv}");
        }
        if ndv == ROWS {
            assert!(spilled > 0, "100K groups must spill under {LIMIT} bytes");
        }
        assert_eq!(pool.reserved_bytes(), 0, "ndv {ndv}");
    }
}

#[test]
fn external_sort_and_top_n_order_variable_width_utf8_under_tight_memory() {
    const ROWS: usize = 24_000;
    const LIMIT: usize = 192 * 1024;
    const FETCH: usize = 500;
    let schema = Schema::new(vec![int_field("k"), Field::new("s", DataType::Utf8, false)]);
    // Lengths vary from inline to out-of-line views and repeat so that the
    // secondary key decides ties.
    let text = |i: usize| {
        let h = (i as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 40;
        format!("{:x}{}", h % 997, "z".repeat((h % 41) as usize))
    };
    let mut catalog = HashMap::new();
    let scan = table(&mut catalog, "t", &schema, ROWS, |i, c| {
        if c == 0 {
            int(i as i64)
        } else {
            ScalarValue::Utf8(text(i))
        }
    });
    let exprs = vec![
        SortExpr::new(col("s"), true, false),
        SortExpr::new(col("k"), false, false),
    ];
    let mut expected: Vec<(String, i64)> = (0..ROWS).map(|i| (text(i), i as i64)).collect();
    expected.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
    let expected: Vec<Vec<ScalarValue>> = expected
        .into_iter()
        .map(|(s, k)| vec![int(k), ScalarValue::Utf8(s)])
        .collect();
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(256)
        .with_morsel_size(1024)
        .with_memory_limit_bytes(Some(LIMIT));

    let sort = PhysicalPlan::Sort {
        input: Box::new(scan.clone()),
        exprs: exprs.clone(),
    };
    let (rows, spilled, pool) = run(&sort, &config, &catalog, LIMIT, "scale_sort");
    assert_eq!(rows, expected);
    assert!(spilled > 0, "sort must merge external runs");
    assert_eq!(pool.reserved_bytes(), 0);

    let top_n = PhysicalPlan::TopN {
        input: Box::new(scan),
        exprs,
        fetch: FETCH,
    };
    let (rows, _, pool) = run(&top_n, &config, &catalog, LIMIT, "scale_topn");
    assert_eq!(rows, expected[..FETCH]);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn window_spills_256_partitions_with_a_hot_partition_exactly() {
    const ROWS: usize = 100_000;
    const PARTITIONS: usize = 256;
    const LIMIT: usize = 1024 * 1024;
    // 30% of rows belong to partition 0, the rest cycle over the other 255.
    let part = |i: usize| {
        if i % 10 < 3 {
            0
        } else {
            1 + i % (PARTITIONS - 1)
        }
    };
    let schema = Schema::new(vec![int_field("p"), int_field("id")]);
    let mut catalog = HashMap::new();
    table(&mut catalog, "t", &schema, ROWS, |i, c| {
        int(if c == 0 { part(i) as i64 } else { i as i64 })
    });
    let logical = LogicalPlan::Window {
        input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![col("p")],
            order_by: vec![SortExpr::new(col("id"), true, false)],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }],
        partition_limit: None,
        schema: Schema::new(vec![int_field("p"), int_field("id"), int_field("rn")]),
    };
    let config = ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(1024)
        .with_morsel_size(BATCH_ROWS)
        .with_memory_limit_bytes(Some(LIMIT));
    let logical = goose_ir::test_support::bind_test_plan(logical);
    let plan = PhysicalPlanner::new(&config, &catalog)
        .plan(&logical)
        .unwrap();
    let (rows, spilled, pool) = run(&plan, &config, &catalog, LIMIT, "scale_window");
    assert!(spilled > 0, "the window input must spill");

    let mut next = [0i64; PARTITIONS];
    let mut expected = vec![0i64; ROWS];
    for (i, rn) in expected.iter_mut().enumerate() {
        next[part(i)] += 1;
        *rn = next[part(i)];
    }
    assert_eq!(rows.len(), ROWS);
    let mut seen = vec![false; ROWS];
    for row in &rows {
        let id = as_int(&row[1]) as usize;
        assert!(!std::mem::replace(&mut seen[id], true), "duplicate id {id}");
        assert_eq!(as_int(&row[0]) as usize, part(id));
        assert_eq!(as_int(&row[2]), expected[id], "row number of id {id}");
    }
    assert_eq!(pool.reserved_bytes(), 0);
}

struct FixedStats(HashMap<String, u64>);

impl StatisticsProvider for FixedStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let rows = *self.0.get(table)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: rows,
                source: Provenance::Unspecified,
            }),
            total_byte_size: Some(rows * 16),
        })
    }
}

/// Plans and executes a 20-table join graph for a 256-worker pool.
fn plan_wide_join(edges: &[(usize, usize)], rows: impl Fn(usize) -> usize) -> usize {
    const TABLES: usize = 20;
    const WORKERS: usize = 256;
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    let mut sizes = HashMap::new();
    let mut joined: Option<LogicalPlan> = None;
    let mut fields: Vec<Field> = Vec::new();
    for t in 0..TABLES {
        let schema = Schema::new(vec![
            int_field(&format!("a{t}")),
            int_field(&format!("b{t}")),
        ]);
        let n = rows(t);
        let keys: Vec<_> = (0..n as i64).map(int).collect();
        let batch = make_batch(&schema, vec![keys.clone(), keys]);
        let name = format!("t{t}");
        catalog.insert(
            name.clone(),
            Arc::new(MemoryTableSource::new(&name, schema.clone(), vec![batch])),
        );
        sizes.insert(name.clone(), n as u64);
        let scan = LogicalPlan::TableScan(TableScanSpec::new(&name, schema.clone()));
        fields.extend(schema.fields().iter().cloned());
        joined = Some(match joined {
            None => scan,
            Some(left) => {
                let (from, to) = edges[t - 1];
                assert_eq!(to, t);
                LogicalPlan::Join {
                    left: Box::new(left),
                    right: Box::new(scan),
                    kind: goose_ir::JoinKind::Regular(JoinType::Inner),
                    condition: Some(col(format!("b{from}")).eq(col(format!("a{to}")))),
                    schema: Schema::new(fields.clone()),
                }
            }
        });
    }
    let stats = FixedStats(sizes);
    let logical = Optimizer::for_worker_pool(WORKERS, 1 << 20)
        .optimize_with_stats(
            goose_ir::test_support::bind_test_plan(joined.unwrap()),
            Some(&stats),
        )
        .unwrap();
    let config = ExecutionConfig::default().with_num_drivers(2);
    let physical = PhysicalPlanner::new_with_stats(&config, &catalog, Some(&stats))
        .plan_for_workers(&logical, WORKERS)
        .unwrap();
    assert_eq!(physical.schema().fields().len(), 2 * TABLES);
    let (batches, _) =
        execute_physical_plan(&physical, &ExecutionContext::local(&config, &catalog)).unwrap();
    batches.iter().map(RowVector::active_rows).sum()
}

#[test]
fn twenty_table_star_and_chain_plan_for_256_workers() {
    // Star: t0 is the fact table and every dimension joins one of its columns.
    // All columns of a row share a value, so each fact row matches one row per
    // dimension and the result keeps the smallest dimension's row count.
    let star: Vec<_> = (1..20).map(|t| (0, t)).collect();
    assert_eq!(
        plan_wide_join(&star, |t| if t == 0 { 64 } else { 8 + t }),
        9
    );
    // Chain: t(i).b joins t(i+1).a.
    let chain: Vec<_> = (1..20).map(|t| (t - 1, t)).collect();
    assert_eq!(plan_wide_join(&chain, |t| 4 + t % 5), 4);
}
