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

//! Minimal-case differential matrix across execution fast-path toggles:
//! witness joins (`<`/`>`/`<>` Semi/Anti/stacked), high-cardinality
//! aggregation under memory pressure, AQE / batch size,
//! and 2-worker distributed TCP shuffle modes.
//!
//! [`work_spill_and_cardinality_differential_fuzzer`] adds seeded SQL over skewed, correlated and
//! clustered Parquet and `.goose` tables. It compares physical counters instead of time, so an
//! optimization that returns the right rows for more work fails too:
//!
//! - **Fast paths**: each path a query selects is disabled on its own. Rows must match, and the
//!   enabled path must not spill, fail, scan more bytes or multiply tuple work when the generic
//!   path does not.
//! - **Optimizer rules**: each registered rule that changes the plan is disabled on its own, and
//!   the full pipeline is compared with subquery decorrelation alone. Rows must match, no scan may
//!   prune fewer row groups and read more bytes, and no rule may multiply tuple work.
//! - **Cardinalities**: join and aggregate estimates are compared with observed rows. Certified
//!   bounds must hold and point estimates must stay within [`MAX_Q_ERROR`].
//!
//! `GOOSE_WORK_FUZZ_SEEDS` sets the number of seeds and `GOOSE_WORK_FUZZ_SEED` the first one.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::ExecutionProfile;
use goose_exec::ExecutionProfileNode;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_exec::PhysicalPlanner;
use goose_exec::ShuffleWireCompression;
use goose_exec::StageExecutionMode;
use goose_io::ParquetTableSource;
use goose_io::TableSource;
use goose_io::credentials::StorageCredentials;
use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::GlobalContext;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_lakehouse::GooseTableSource;
use goose_lakehouse::GooseWriteOptions;
use goose_lakehouse::SinkWriteMode;
use goose_lakehouse::write_goose_file;
use goose_optimizer::Optimizer;
use goose_session::SessionContext;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::TestDir;
use goose_test_utils::fixtures::TestWorkerCluster;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::normalize_for_plan;
use goose_test_utils::sql_fixture::SqlFixture;
use goose_vector::RowVector;
use goose_vector::Vector;

fn run_sql(ctx: &SessionContext, sql: &str) -> (Vec<Vec<ScalarValue>>, ExecutionProfile) {
    let query = ctx
        .fixture_query(sql)
        .unwrap_or_else(|e| panic!("bind failed for `{sql}`: {e:?}"));
    let schema = query.schema();
    let (batches, profile) = query
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("exec failed for `{sql}`: {e:?}"));
    let rows = concat_batches_to_rows(Arc::new(schema), &batches)
        .unwrap_or_else(|e| panic!("concat failed for `{sql}`: {e:?}"));
    (rows, profile)
}

fn register_all(
    config: ExecutionConfig,
    tables: &[(&str, Arc<ParquetTableSource>)],
) -> SessionContext {
    let mut ctx = SessionContext::with_config(config);
    for (name, src) in tables {
        ctx.register_table((*name).to_owned(), Arc::clone(src) as _);
    }
    ctx
}

#[test]
fn optimization_toggle_and_fast_path_differential_matrix() {
    let dir = TestDir::new("opt_toggle_diff");

    // 1. `events` (4,096 rows, Parquet-backed so integer_bounds enable witness joins & RF):
    //    - `id` unique Int32 primary key
    //    - `grp` skewed Int32 join/group key with NULLs
    //    - `ts` Int32 ordered timestamp-like witness column (strictly within i32 bounds)
    //    - `tag` Int32 with duplicates and NULLs for `<>` witness joins
    //    - `val` Int64 payload
    let events_schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("grp", DataType::Int32, true),
        Field::new("ts", DataType::Int32, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("val", DataType::Int64, false),
    ]);
    let n_events = 4_096usize;
    let e_id: Vec<ScalarValue> = (0..n_events)
        .map(|i| ScalarValue::Int32(i as i32))
        .collect();
    let e_grp: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 37 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else if i % 5 == 0 {
                ScalarValue::Int32(1) // hot skew key
            } else {
                ScalarValue::Int32((i % 250) as i32)
            }
        })
        .collect();
    let e_ts: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 41 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(((i * 7) % 500) as i32 - 100)
            }
        })
        .collect();
    let e_tag: Vec<ScalarValue> = (0..n_events)
        .map(|i| {
            if i % 29 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 7) as i32)
            }
        })
        .collect();
    let e_val: Vec<ScalarValue> = (0..n_events)
        .map(|i| ScalarValue::Int64((i as i64 % 97) - 40))
        .collect();
    let events_batch = RowVector::new_with_rows(
        Arc::new(events_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int32, &e_id).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_grp).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_ts).unwrap(),
            Vector::from_scalars(&DataType::Int32, &e_tag).unwrap(),
            Vector::from_scalars(&DataType::Int64, &e_val).unwrap(),
        ],
        n_events,
    )
    .unwrap();
    let events_path = dir.join("events.parquet");
    write_parquet_file(&events_path, &events_schema, &[events_batch], 2048).unwrap();
    let events_src = Arc::new(ParquetTableSource::open("events", vec![events_path]).unwrap());

    // 2. `probe` (256 rows): smaller side for witness joins, Semi/Anti, and skewed joins.
    let probe_schema = Schema::new(vec![
        Field::new("grp", DataType::Int32, true),
        Field::new("ts", DataType::Int32, true),
        Field::new("tag", DataType::Int32, true),
        Field::new("weight", DataType::Int64, false),
    ]);
    let n_probe = 256usize;
    let p_grp: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 23 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 200) as i32)
            }
        })
        .collect();
    let p_ts: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 31 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32(((i * 11) % 400) as i32 - 50)
            }
        })
        .collect();
    let p_tag: Vec<ScalarValue> = (0..n_probe)
        .map(|i| {
            if i % 19 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((i % 4) as i32)
            }
        })
        .collect();
    let p_weight: Vec<ScalarValue> = (0..n_probe)
        .map(|i| ScalarValue::Int64((i % 13) as i64 + 1))
        .collect();
    let probe_batch = RowVector::new_with_rows(
        Arc::new(probe_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int32, &p_grp).unwrap(),
            Vector::from_scalars(&DataType::Int32, &p_ts).unwrap(),
            Vector::from_scalars(&DataType::Int32, &p_tag).unwrap(),
            Vector::from_scalars(&DataType::Int64, &p_weight).unwrap(),
        ],
        n_probe,
    )
    .unwrap();
    let probe_path = dir.join("probe.parquet");
    write_parquet_file(&probe_path, &probe_schema, &[probe_batch], 256).unwrap();
    let probe_src = Arc::new(ParquetTableSource::open("probe", vec![probe_path]).unwrap());

    let tables: Vec<(&str, Arc<ParquetTableSource>)> =
        vec![("events", events_src), ("probe", probe_src)];

    let cluster = TestWorkerCluster::with_storage(
        2,
        &ExecutionConfig::default().with_num_drivers(2),
        &goose_lakehouse::io_storage_provider(),
    );

    let local_1 = register_all(ExecutionConfig::default().with_num_drivers(1), &tables);
    let local_4 = register_all(ExecutionConfig::default().with_num_drivers(4), &tables);
    let mut spill_cfg = ExecutionConfig::default().with_num_drivers(2);
    spill_cfg.memory_limit_bytes = Some(128 << 10);
    spill_cfg.batch_size = 256;
    let local_tight = register_all(spill_cfg, &tables).with_spill_dir(dir.join("spill"));

    let mut no_aqe_cfg = ExecutionConfig::default().with_num_drivers(4);
    no_aqe_cfg.batch_size = 128;
    no_aqe_cfg.aqe_enabled = false;
    no_aqe_cfg.pipeline_overlap_enabled = false;
    let local_no_aqe = register_all(no_aqe_cfg, &tables);

    let mut tcp_batch_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: cluster.addresses().to_vec(),
        });
    tcp_batch_cfg.stage_execution_mode = StageExecutionMode::Batch;
    tcp_batch_cfg.shuffle_wire_compression = ShuffleWireCompression::Auto;
    let tcp_batch = register_all(tcp_batch_cfg, &tables);

    let mut tcp_interactive_cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_execution_mode(ExecutionMode::DistributedTcp {
            worker_addrs: cluster.addresses().to_vec(),
        });
    tcp_interactive_cfg.stage_execution_mode = StageExecutionMode::Interactive;
    tcp_interactive_cfg.shuffle_wire_compression = ShuffleWireCompression::Always;
    let tcp_interactive = register_all(tcp_interactive_cfg, &tables);

    let contexts: [(&str, &SessionContext); 6] = [
        ("local_1driver", &local_1),
        ("local_4drivers", &local_4),
        ("local_tight_mem", &local_tight),
        ("local_small_batch_no_aqe", &local_no_aqe),
        ("tcp_2w_batch_auto_comp", &tcp_batch),
        ("tcp_2w_interactive_always_on", &tcp_interactive),
    ];

    // Every query returns one row or specifies a total order.
    let queries = [
        (
            "witness_semi_lt",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts < p.ts)",
        ),
        (
            "witness_anti_gt",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts > p.ts)",
        ),
        (
            "witness_stacked_semi_and_anti_neq",
            "SELECT COUNT(*), SUM(p.weight) FROM probe p \
             WHERE EXISTS (SELECT 1 FROM events e1 WHERE e1.grp = p.grp AND e1.tag <> p.tag) \
               AND NOT EXISTS (SELECT 1 FROM events e2 WHERE e2.grp = p.grp AND e2.tag <> p.tag AND e2.val > 30)",
        ),
        (
            "witness_empty_right_semi_anti",
            "SELECT COUNT(*) FROM probe p \
             WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.grp = p.grp AND e.ts > 100000)",
        ),
        (
            "hash_agg_high_cardinality",
            "SELECT COUNT(*), SUM(s) FROM ( \
                 SELECT id, SUM(val) AS s FROM events GROUP BY id \
             ) t",
        ),
        (
            "hash_agg_skew_distinct_nulls",
            "SELECT grp, COUNT(*), COUNT(DISTINCT tag), SUM(val) \
             FROM events GROUP BY grp ORDER BY grp NULLS LAST LIMIT 30",
        ),
        (
            "skewed_join_agg_topn",
            "SELECT e.grp, COUNT(*) AS c, SUM(e.val * p.weight) AS wsum \
             FROM events e JOIN probe p ON e.grp = p.grp \
             GROUP BY e.grp ORDER BY wsum DESC, e.grp ASC LIMIT 25",
        ),
    ];

    let mut spill_bytes = 0;

    // The row interpreter takes most of the test, so evaluate the queries concurrently.
    let expected = std::thread::scope(|scope| {
        queries
            .map(|(name, sql)| {
                let ctx = &local_1;
                scope.spawn(move || {
                    let bound = ctx.fixture_query(sql).unwrap();
                    eval_oracle(bound.logical_plan(), ctx)
                        .unwrap_or_else(|e| panic!("oracle failed for {name}: {e:?}"))
                })
            })
            .map(|rows| rows.join().unwrap())
    });

    for ((name, sql), expected) in queries.into_iter().zip(expected) {
        for (cfg_name, ctx) in contexts {
            let (rows, profile) = run_sql(ctx, sql);
            assert_eq!(rows, expected, "{name}: {cfg_name} diverged from oracle");
            if cfg_name == "local_tight_mem" {
                spill_bytes += profile.aggregate_spilled_bytes();
            }
        }
    }

    assert!(spill_bytes > 0, "local_tight_mem did not spill");
}

/// Seeds checked by a plain `cargo test`.
const DEFAULT_SEEDS: u64 = 40;
/// Rows per Parquet row group and `.goose` stripe, so the fact table has 16 of them.
const GROUP_ROWS: usize = 2_048;
const FACT_ROWS: usize = 32_768;
const RETURN_ROWS: usize = 16_384;
const DIM_ROWS: usize = 8_192;
/// Items that facts and returns reference. The rest of the item table never joins.
const SOLD_ITEMS: usize = 2_048;
const TIGHT_BUDGETS: [usize; 3] = [2 << 20, 4 << 20, 8 << 20];

/// Spill below this is a budget boundary effect. A path that writes more while its generic
/// path stays in memory has a spill cliff.
const SPILL_CLIFF_BYTES: u64 = 1 << 20;
/// Tuple work ignored on both sides, so short pipelines do not produce large ratios.
const WORK_NOISE_ROWS: u64 = 4_096;
/// A fast path may split one operator into several stages, but not exceed
/// `4 * generic + 16,384` tuples.
const PATH_WORK_RATIO: u64 = 4;
const PATH_WORK_SLACK: u64 = 16_384;
/// An optimizer rule may not multiply total tuple work by more than this.
const RULE_WORK_RATIO: f64 = 2.5;
const MAX_Q_ERROR: f64 = 10_000.0;

/// The only rewrite a bound plan needs before it can run.
const DECORRELATION: &str = "SubqueryDecorrelation";

/// Subject of a row mismatch when either run spilled on several in-process workers.
const DISTRIBUTED_SPILL: &str = "distributed-spill";

/// Defects already present when the oracles were introduced, as (path or rule id, check,
/// family). Ids are strings, so removing a path or rule does not break this file. Known findings
/// are still printed. Each cause has an ignored `known_issue_*` test below that fails until it
/// is fixed, and its entries should go with it.
const KNOWN_ISSUES: &[(&str, Check, &str)] = &[
    // Under a tight memory budget (or high cardinality) with 3-4 DISTINCT/plain copies,
    // legitimate `Expand` decomposition inherently multiplies tuple counts by (copies + 1) > 4
    // even when it reduces spill.
    ("agg-distributed-distinct", Check::Work, "multi_distinct"),
    // The chosen join order or build side costs a scan its runtime filter pruning.
    ("JoinReorder", Check::Pruning, "eager_aggregate"),
    ("optimizer", Check::Pruning, "eager_aggregate"),
    ("EquivalencePropagation", Check::Pruning, "eager_aggregate"),
    ("ProjectionPruning", Check::Pruning, "clustered_range"),
    ("ProjectionPruning", Check::Pruning, "eager_aggregate"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Check {
    Rows,
    Error,
    Memory,
    Spill,
    Work,
    BytesScanned,
    Pruning,
    Bound,
    QError,
}

struct Finding {
    seed: u64,
    family: &'static str,
    /// Fast path id, optimizer rule name or profiled operator.
    subject: String,
    check: Check,
    detail: String,
    sql: String,
}

impl Finding {
    fn is_known(&self) -> bool {
        KNOWN_ISSUES.contains(&(self.subject.as_str(), self.check, self.family))
    }
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} seed={} family={} {}: {:?} {}\n  sql: {}",
            if self.is_known() { "known" } else { "FAILED" },
            self.seed,
            self.family,
            self.subject,
            self.check,
            self.detail,
            self.sql,
        )
    }
}

struct FuzzTable {
    name: &'static str,
    parquet: Arc<dyn TableSource>,
    native: Arc<dyn TableSource>,
}

struct FuzzTables {
    tables: [FuzzTable; 4],
    dir: TestDir,
}

/// Samples ranks `0..n` with probability proportional to `1 / (rank + 1)`.
struct Zipf(Vec<f64>);

impl Zipf {
    fn new(n: usize) -> Self {
        let mut total = 0.0;
        Self(
            (1..=n)
                .map(|rank| {
                    total += 1.0 / rank as f64;
                    total
                })
                .collect(),
        )
    }

    fn sample(&self, rng: &mut SplitMixRng) -> i64 {
        let point = rng.gen_range(0, 1 << 32) as f64 / (1_u64 << 32) as f64;
        let target = point * self.0.last().unwrap();
        self.0.partition_point(|&weight| weight <= target) as i64
    }
}

fn int(value: i64) -> ScalarValue {
    ScalarValue::Int32(value as i32)
}

fn int_unless(null: bool, value: i64) -> ScalarValue {
    if null {
        ScalarValue::Null(DataType::Int32)
    } else {
        int(value)
    }
}

impl FuzzTables {
    fn new() -> Self {
        let dir = TestDir::new("work_fuzz");
        let path = dir.path();
        let tables = std::thread::scope(|scope| {
            [Self::facts, Self::customers, Self::items, Self::returns]
                .map(|build| scope.spawn(move || build(path)))
                .map(|table| table.join().unwrap())
        });
        Self { tables, dir }
    }

    /// `id` and `day` are clustered, `cust` and `item` are skewed, and `cat` and `tag` are
    /// functions of `item` and `region`.
    fn facts(dir: &Path) -> FuzzTable {
        let mut rng = SplitMixRng::new(1);
        let (customers, items) = (Zipf::new(DIM_ROWS), Zipf::new(SOLD_ITEMS));
        FuzzTable::write(
            dir,
            "facts",
            &[
                ("id", DataType::Int64, false),
                ("cust", DataType::Int32, true),
                ("item", DataType::Int32, false),
                ("region", DataType::Int32, false),
                ("cat", DataType::Int32, false),
                ("day", DataType::Int32, false),
                ("qty", DataType::Int64, false),
                ("price", DataType::Decimal(12, 2), true),
                ("tag", DataType::Utf8, false),
            ],
            FACT_ROWS,
            |row| {
                let item = items.sample(&mut rng);
                let region = rng.gen_range(0, 4) as i64;
                let price = i128::from(rng.gen_range(100, 100_000));
                vec![
                    ScalarValue::Int64(row),
                    int_unless(row % 47 == 0, customers.sample(&mut rng)),
                    int(item),
                    int(region),
                    int(item % 32),
                    int(row / 128),
                    ScalarValue::Int64(rng.gen_range(1, 100) as i64),
                    if row % 53 == 0 {
                        ScalarValue::Null(DataType::Decimal(12, 2))
                    } else {
                        ScalarValue::Decimal128(price, 12, 2)
                    },
                    ScalarValue::Utf8(format!("tag-{region}")),
                ]
            },
        )
    }

    fn customers(dir: &Path) -> FuzzTable {
        let mut rng = SplitMixRng::new(2);
        FuzzTable::write(
            dir,
            "customers",
            &[
                ("id", DataType::Int32, false),
                ("segment", DataType::Int32, false),
                ("nation", DataType::Int32, false),
                ("signup", DataType::Int32, true),
                ("name", DataType::Utf8, false),
            ],
            DIM_ROWS,
            |row| {
                let nation = rng.gen_range(0, 32) as i64;
                vec![
                    int(row),
                    int(nation % 4),
                    int(nation),
                    int_unless(row % 31 == 0, rng.gen_range(0, 256) as i64),
                    ScalarValue::Utf8(format!("customer-{row:06}")),
                ]
            },
        )
    }

    fn items(dir: &Path) -> FuzzTable {
        let mut rng = SplitMixRng::new(3);
        FuzzTable::write(
            dir,
            "items",
            &[
                ("id", DataType::Int32, false),
                ("grp", DataType::Int32, false),
                ("brand", DataType::Int32, false),
                ("weight", DataType::Int64, true),
            ],
            DIM_ROWS,
            |row| {
                vec![
                    int(row),
                    int(row % 32),
                    int(rng.gen_range(0, 512) as i64),
                    if row % 29 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(rng.gen_range(1, 1_000) as i64)
                    },
                ]
            },
        )
    }

    fn returns(dir: &Path) -> FuzzTable {
        let mut rng = SplitMixRng::new(4);
        let (customers, items) = (Zipf::new(DIM_ROWS), Zipf::new(SOLD_ITEMS));
        FuzzTable::write(
            dir,
            "returns",
            &[
                ("fact_id", DataType::Int64, false),
                ("cust", DataType::Int32, true),
                ("item", DataType::Int32, false),
                ("day", DataType::Int32, true),
                ("reason", DataType::Int32, false),
                ("amount", DataType::Int64, false),
            ],
            RETURN_ROWS,
            |row| {
                let fact = rng.gen_range(0, FACT_ROWS as u64) as i64;
                vec![
                    ScalarValue::Int64(fact),
                    int_unless(row % 37 == 0, customers.sample(&mut rng)),
                    int(items.sample(&mut rng)),
                    int_unless(row % 41 == 0, fact / 128 + rng.gen_range(0, 16) as i64),
                    int(rng.gen_range(0, 4) as i64),
                    ScalarValue::Int64(rng.gen_range(1, 500) as i64),
                ]
            },
        )
    }
}

impl FuzzTable {
    fn write(
        dir: &Path,
        name: &'static str,
        columns: &[(&str, DataType, bool)],
        rows: usize,
        mut row: impl FnMut(i64) -> Vec<ScalarValue>,
    ) -> Self {
        let schema = Schema::new(
            columns
                .iter()
                .map(|(name, data_type, nullable)| Field::new(*name, data_type.clone(), *nullable))
                .collect(),
        );
        let mut values = vec![Vec::with_capacity(rows); columns.len()];
        for index in 0..rows {
            for (column, value) in values.iter_mut().zip(row(index as i64)) {
                column.push(value);
            }
        }
        let vectors = columns
            .iter()
            .zip(&values)
            .map(|((_, data_type, _), values)| Vector::from_scalars(data_type, values).unwrap())
            .collect();
        let batch = RowVector::new_with_rows(Arc::new(schema.clone()), vectors, rows).unwrap();

        let parquet = dir.join(format!("{name}.parquet"));
        write_parquet_file(&parquet, &schema, std::slice::from_ref(&batch), GROUP_ROWS).unwrap();
        let native = dir.join(format!("{name}.goose"));
        let options = GooseWriteOptions {
            stripe_rows: Some(GROUP_ROWS),
            ..Default::default()
        };
        write_goose_file(
            &native,
            &schema,
            &[batch],
            options,
            &[],
            SinkWriteMode::Overwrite,
        )
        .unwrap();
        Self {
            name,
            parquet: Arc::new(ParquetTableSource::open(name, vec![parquet]).unwrap()),
            native: Arc::new(
                GooseTableSource::open_location(
                    name,
                    &native.to_string_lossy(),
                    StorageCredentials::default(),
                )
                .unwrap(),
            ),
        }
    }
}

/// Storage and topology of one seed. Every run compared within a seed uses the same one.
#[derive(Debug, Clone, Copy)]
struct Setup {
    storage: &'static str,
    drivers: usize,
    /// In-process workers. TCP workers build their own configuration and ignore path switches.
    workers: usize,
    /// First memory limit to try. Larger ones follow until the query fits.
    budget: usize,
}

impl Setup {
    /// Consecutive rounds over the families step through all 27 combinations, and the family
    /// offset varies them within a round.
    fn for_seed(seed: u64) -> Self {
        let families = FAMILIES.len() as u64;
        let family = seed % families;
        let combination = seed / families + family;
        let choice = |stride: u64| (combination / stride % 3) as usize;
        let (drivers, workers) = [(1, 1), (4, 1), (2, 2)][choice(1)];
        Self {
            storage: ["parquet", "native", "mixed"][choice(3)],
            drivers,
            workers,
            budget: TIGHT_BUDGETS[choice(9)],
        }
    }

    fn context(
        self,
        tables: &FuzzTables,
        memory_limit: Option<usize>,
        disabled: FastPathSet,
    ) -> SessionContext {
        let mut config = ExecutionConfig::default()
            .with_num_drivers(self.drivers)
            .with_morsel_size(GROUP_ROWS)
            .with_memory_limit_bytes(memory_limit)
            .with_disabled_fast_paths(disabled);
        if self.workers > 1 {
            config = config.with_execution_mode(ExecutionMode::DistributedInProcess {
                num_workers: self.workers,
            });
        }
        let mut ctx = SessionContext::with_config(config).with_spill_dir(tables.dir.join("spill"));
        for table in &tables.tables {
            let native = match self.storage {
                "parquet" => false,
                "native" => true,
                _ => table.name != "facts",
            };
            let source = if native {
                &table.native
            } else {
                &table.parquet
            };
            ctx.register_table(table.name.to_owned(), Arc::clone(source));
        }
        ctx
    }

    fn optimizer(self, ctx: &SessionContext) -> Optimizer {
        let threshold = ctx
            .config()
            .effective_broadcast_threshold_bytes(self.workers);
        Optimizer::for_worker_pool(self.workers, threshold)
    }
}

/// Rows and deterministic counters of one execution.
struct Run {
    rows: Vec<Vec<String>>,
    selected: FastPathSet,
    /// Tuples consumed and produced by every operator in every stage.
    work: u64,
    bytes_scanned: u64,
    pruned_row_groups: u64,
    spilled_bytes: u64,
    profile: ExecutionProfile,
}

impl Run {
    fn counters(&self) -> String {
        format!(
            "work={} bytes={} pruned={} spilled={} files={} peak={}",
            self.work,
            self.bytes_scanned,
            self.pruned_row_groups,
            self.spilled_bytes,
            self.profile.aggregate_spill_files(),
            self.profile.peak_memory_bytes,
        )
    }
}

fn execute(
    ctx: &SessionContext,
    bound: &LogicalPlan,
    plan: &LogicalPlan,
) -> Result<Run, ErrorCode> {
    let before = ctx.config().fast_paths.selections();
    let catalog = ctx
        .catalog_for_plan_tables(&plan.referenced_tables(), false)
        .map_err(|e| e.code)?;
    let physical = PhysicalPlanner::new_with_stats(ctx.config(), &catalog, Some(ctx))
        .plan(plan)
        .map_err(|e| e.code)?;
    let (batches, profile) = ctx
        .execute_physical(goose_session::context::StatementPlan::standalone(&physical))
        .map_err(|e| e.code)?;
    let rows = concat_batches_to_rows(Arc::new(plan.schema()), &batches).unwrap();
    // Stages below an exchange are profiled separately from the root stage.
    let total = |metric: fn(&ExecutionProfileNode) -> u64| {
        profile
            .root
            .iter()
            .chain(profile.exchange_profiles.values())
            .map(|node| node.sum_metric(metric))
            .sum::<u64>()
    };
    Ok(Run {
        rows: normalize_for_plan(bound, rows),
        selected: ctx.config().fast_paths.selections().since(&before),
        work: total(|node| node.metrics.rows_in.saturating_add(node.metrics.rows_out)),
        bytes_scanned: total(|node| node.metrics.bytes_scanned),
        pruned_row_groups: total(|node| node.metrics.pruned_row_groups),
        spilled_bytes: profile.aggregate_spilled_bytes(),
        profile,
    })
}

/// Plan text that is equal for equal plans. CTE labels are already local to the document, but
/// rules number the `__name_N` columns they add from process-wide counters.
fn describe(plan: &LogicalPlan) -> String {
    let text = plan.explain_tree().render(ExplainFormat::Text);
    text.split_inclusive(|c: char| !(c.is_alphanumeric() || c == '_'))
        .flat_map(|token| {
            let word = token.trim_end_matches(|c: char| !(c.is_alphanumeric() || c == '_'));
            let name = if word.starts_with("__") {
                word.trim_end_matches(|c: char| c.is_ascii_digit())
            } else {
                word
            };
            [name, &token[word.len()..]]
        })
        .collect()
}

fn work_ratio(on: &Run, off: &Run) -> f64 {
    (on.work + WORK_NOISE_ROWS) as f64 / (off.work + WORK_NOISE_ROWS) as f64
}

/// Seeded SQL text. Queries either return few groups, order by a unique key before a limit, or
/// fold a large result into one row.
struct Generator(SplitMixRng);

type Family = (&'static str, fn(&mut Generator) -> String);

const FAMILIES: &[Family] = &[
    ("multi_distinct", Generator::multi_distinct),
    ("cte_multi_reference", Generator::cte_multi_reference),
    ("witness_semi_anti", Generator::witness_semi_anti),
    ("eager_aggregate", Generator::eager_aggregate),
    ("window_top_k", Generator::window_top_k),
    ("single_distinct", Generator::single_distinct),
    ("membership", Generator::membership),
    ("join_distinct", Generator::join_distinct),
    ("window_running", Generator::window_running),
    ("clustered_range", Generator::clustered_range),
    ("deduplicated_join", Generator::deduplicated_join),
    ("outer_join", Generator::outer_join),
    ("cte_branches", Generator::cte_branches),
    ("wide_keys", Generator::wide_keys),
];

impl Generator {
    fn pick<'a>(&mut self, choices: &[&'a str]) -> &'a str {
        choices[self.0.gen_range(0, choices.len() as u64) as usize]
    }

    fn number(&mut self, low: u64, high: u64) -> u64 {
        self.0.gen_range(low, high)
    }

    /// Several distinct entries of `choices` in a seeded order.
    fn several<'a>(&mut self, choices: &[&'a str], low: u64, high: u64) -> Vec<&'a str> {
        let mut rest = choices.to_vec();
        let count = self.number(low, high + 1).min(rest.len() as u64);
        (0..count)
            .map(|_| {
                let index = self.number(0, rest.len() as u64) as usize;
                rest.swap_remove(index)
            })
            .collect()
    }

    /// A conjunct over `facts`, from one row group to nearly the whole table.
    fn fact_predicate(&mut self, alias: &str) -> String {
        match self.number(0, 7) {
            0 => {
                let low = self.number(0, 200);
                let width = self.pick(&["3", "15", "55"]);
                format!("{alias}.day BETWEEN {low} AND {low} + {width}")
            }
            1 => format!("{alias}.id >= {}", self.number(0, FACT_ROWS as u64)),
            2 => format!("{alias}.region = {}", self.number(0, 4)),
            // Correlated: `cat` is a function of `item`.
            3 => {
                let item = self.number(0, 64);
                format!("{alias}.item = {item} AND {alias}.cat = {}", item % 32)
            }
            4 => format!("{alias}.cat < {}", self.number(1, 32)),
            5 => format!("{alias}.qty > {}", self.number(0, 95)),
            _ => format!("{alias}.cust IS NOT NULL"),
        }
    }

    fn fact_where(&mut self, alias: &str) -> String {
        if self.number(0, 3) == 0 {
            String::new()
        } else {
            format!("WHERE {}", self.fact_predicate(alias))
        }
    }

    fn multi_distinct(&mut self) -> String {
        let key = self.pick(&["region", "cat", "tag", "day"]);
        let args = self.several(&["cust", "item", "cat", "region", "id", "day", "qty"], 2, 4);
        let mut items = args
            .iter()
            .map(|arg| format!("COUNT(DISTINCT f.{arg})"))
            .collect::<Vec<_>>();
        items.extend(
            self.several(
                &[
                    "COUNT(*)",
                    "SUM(f.qty)",
                    "MAX(f.price)",
                    "SUM(DISTINCT f.qty)",
                ],
                0,
                2,
            )
            .into_iter()
            .map(str::to_owned),
        );
        let filter = self.fact_where("f");
        let items = items.join(", ");
        if self.number(0, 3) == 0 {
            format!("SELECT {items} FROM facts f {filter}")
        } else {
            format!("SELECT f.{key}, {items} FROM facts f {filter} GROUP BY f.{key}")
        }
    }

    fn single_distinct(&mut self) -> String {
        let arg = self.pick(&["cust", "item", "id", "region", "qty"]);
        let call = self.pick(&["COUNT", "SUM", "MIN"]);
        let filter = self.fact_where("f");
        match self.number(0, 3) {
            0 => format!("SELECT {call}(DISTINCT f.{arg}) FROM facts f {filter}"),
            1 => {
                let key = self.pick(&["region", "cat", "day", "tag"]);
                format!(
                    "SELECT f.{key}, {call}(DISTINCT f.{arg}) FROM facts f {filter} GROUP BY f.{key}"
                )
            }
            _ => format!(
                "SELECT COUNT(*), SUM(d), MAX(d) FROM ( \
                 SELECT f.cust, {call}(DISTINCT f.{arg}) AS d FROM facts f {filter} GROUP BY f.cust) t"
            ),
        }
    }

    fn eager_aggregate(&mut self) -> String {
        let key = self.pick(&[
            "c.segment",
            "c.nation",
            "i.brand",
            "i.grp",
            "f.region",
            "c.name",
        ]);
        let aggregates = self
            .several(
                &[
                    "SUM(f.qty)",
                    "COUNT(*)",
                    "MIN(f.day)",
                    "MAX(f.price)",
                    "SUM(f.price)",
                    "COUNT(f.price)",
                ],
                1,
                3,
            )
            .join(", ");
        let filter = self.fact_where("f");
        let returns = if self.number(0, 3) == 0 {
            "JOIN returns r ON r.fact_id = f.id"
        } else {
            ""
        };
        format!(
            "SELECT {key} AS k, {aggregates} FROM facts f \
             JOIN customers c ON f.cust = c.id JOIN items i ON f.item = i.id {returns} {filter} \
             GROUP BY {key} ORDER BY k LIMIT 100"
        )
    }

    fn join_distinct(&mut self) -> String {
        let filter = self.fact_where("f");
        match self.number(0, 3) {
            0 => format!(
                "SELECT DISTINCT c.nation, i.grp FROM facts f \
                 JOIN customers c ON f.cust = c.id JOIN items i ON f.item = i.id {filter}"
            ),
            1 => {
                let arg = self.pick(&["f.cust", "f.item", "r.item", "r.reason"]);
                format!(
                    "SELECT f.region, COUNT(DISTINCT {arg}) FROM facts f \
                     JOIN returns r ON r.fact_id = f.id {filter} GROUP BY f.region"
                )
            }
            _ => format!(
                "SELECT COUNT(*), SUM(cust), MAX(brand) FROM (SELECT DISTINCT f.cust, i.brand \
                 FROM facts f JOIN items i ON f.item = i.id {filter}) t"
            ),
        }
    }

    fn witness_semi_anti(&mut self) -> String {
        let mut conjuncts = Vec::new();
        let column = self.pick(&["day", "item"]);
        for alias in ["f1", "f2"].iter().take(self.number(1, 3) as usize) {
            let not = self.pick(&["", "NOT "]);
            let comparison = self.pick(&["<", ">", "<>"]);
            let extra = if self.number(0, 2) == 0 {
                format!(" AND {}", self.fact_predicate(alias))
            } else {
                String::new()
            };
            conjuncts.push(format!(
                "{not}EXISTS (SELECT 1 FROM facts {alias} WHERE {alias}.cust = r.cust \
                 AND {alias}.{column} {comparison} r.{column}{extra})"
            ));
        }
        if self.number(0, 2) == 0 {
            conjuncts.push(format!("r.amount < {}", self.number(5, 500)));
        }
        format!(
            "SELECT COUNT(*), SUM(r.amount), MIN(r.fact_id) FROM returns r WHERE {}",
            conjuncts.join(" AND ")
        )
    }

    fn membership(&mut self) -> String {
        let not = self.pick(&["", "NOT "]);
        let filter = self.fact_predicate("f");
        let exists =
            format!("{not}EXISTS (SELECT 1 FROM facts f WHERE f.cust = c.id AND {filter})");
        // A mark join without its index compares every pair, so bound the domain to 512 rows.
        let day = self.number(0, 252);
        let nulls = self.pick(&["", " AND f.cust IS NOT NULL"]);
        let is_in = format!(
            "c.id {not}IN (SELECT f.cust FROM facts f WHERE f.day BETWEEN {day} AND {day} + 3{nulls})"
        );
        // A disjunction keeps the match as a mark column.
        let predicate = match self.number(0, 4) {
            0 => exists,
            1 => format!("(c.segment = 2 OR {exists})"),
            2 => is_in,
            _ => format!("(c.segment = 1 OR {is_in})"),
        };
        format!(
            "SELECT c.segment, COUNT(*), SUM(c.id), MAX(c.name) FROM customers c \
             WHERE {predicate} GROUP BY c.segment"
        )
    }

    fn cte_multi_reference(&mut self) -> String {
        let key = self.pick(&["cust", "item", "day"]);
        let filter = self.fact_where("f");
        let materialized = self.pick(&["", "", "MATERIALIZED "]);
        let bound = self.number(1, 256);
        let right = self.pick(&["", "AND b.n > 2", "AND b.k = 7"]);
        format!(
            "WITH t AS {materialized}(SELECT f.{key} AS k, SUM(f.qty) AS s, COUNT(*) AS n \
             FROM facts f {filter} GROUP BY f.{key}) \
             SELECT COUNT(*), SUM(a.s), SUM(b.n) FROM t a JOIN t b ON a.k = b.k {right} \
             WHERE a.k < {bound} OR a.s > (SELECT AVG(s) FROM t)"
        )
    }

    fn cte_branches(&mut self) -> String {
        let materialized = self.pick(&["", "", "MATERIALIZED "]);
        let count = self.number(2, 5);
        let mut branches = Vec::new();
        for branch in 0..count {
            let filter = match self.number(0, 4) {
                0 => String::new(),
                1 => format!("WHERE t.segment = {}", self.number(0, 4)),
                2 => format!("WHERE t.day < {}", self.number(1, 256)),
                _ => format!("WHERE t.item = {}", self.number(0, 64)),
            };
            branches.push(format!(
                "SELECT {branch} AS branch, COUNT(*) AS n, SUM(t.qty) AS s FROM t {filter}"
            ));
        }
        let branches = branches.join(" UNION ALL ");
        let filter = self.fact_where("f");
        if self.number(0, 2) == 0 {
            // A plain scan may be inlined into every branch.
            format!(
                "WITH t AS {materialized}(SELECT f.day, f.item, f.qty, f.region AS segment \
                 FROM facts f {filter}) {branches}"
            )
        } else {
            format!(
                "WITH t AS {materialized}(SELECT f.day, f.item, f.qty, c.segment FROM facts f \
                 JOIN customers c ON f.cust = c.id {filter}) {branches}"
            )
        }
    }

    /// Text, dependent and rolled-up group keys, and decimal aggregates over few groups.
    fn wide_keys(&mut self) -> String {
        let filter = self.fact_where("f");
        match self.number(0, 4) {
            0 => format!(
                "SELECT c.id, c.name, c.segment, SUM(f.price) AS s FROM facts f \
                 JOIN customers c ON f.cust = c.id {filter} \
                 GROUP BY c.id, c.name, c.segment ORDER BY s DESC, c.id LIMIT 20"
            ),
            1 => format!(
                "SELECT c.segment, c.nation, COUNT(*), SUM(f.qty) FROM facts f \
                 JOIN customers c ON f.cust = c.id {filter} \
                 GROUP BY ROLLUP (c.segment, c.nation)"
            ),
            2 => format!(
                "SELECT f.tag, SUM(f.price), AVG(f.price), COUNT(*) FROM facts f {filter} GROUP BY f.tag"
            ),
            _ => format!(
                "SELECT COUNT(*), SUM(s), MAX(n) FROM (SELECT c.name, SUM(f.qty) AS s, COUNT(*) AS n \
                 FROM facts f JOIN customers c ON f.cust = c.id {filter} GROUP BY c.name) t"
            ),
        }
    }

    fn window_top_k(&mut self) -> String {
        let key = self.pick(&["region", "cat", "cust"]);
        let limit = self.number(1, 6);
        let filter = self.fact_where("f");
        // RANK keeps ties, so it orders by a column that has them.
        let (function, order) = if self.number(0, 2) == 0 {
            ("ROW_NUMBER", "f.qty DESC, f.id")
        } else {
            ("RANK", "f.qty DESC")
        };
        format!(
            "SELECT COUNT(*), SUM(id), SUM(rk) FROM (SELECT f.id, {function}() OVER \
             (PARTITION BY f.{key} ORDER BY {order}) AS rk FROM facts f {filter}) t WHERE rk <= {limit}"
        )
    }

    fn window_running(&mut self) -> String {
        let call = self.pick(&["SUM(f.qty)", "COUNT(f.price)", "SUM(f.price)"]);
        let partition = self.pick(&["", "", "PARTITION BY f.region"]);
        let order = self.pick(&["f.id", "f.day, f.id", "f.day"]);
        let filter = self.fact_where("f");
        format!(
            "SELECT COUNT(*), MAX(w), SUM(w) FROM (SELECT {call} OVER \
             ({partition} ORDER BY {order}) AS w FROM facts f {filter}) t"
        )
    }

    fn clustered_range(&mut self) -> String {
        let low = self.number(0, 240);
        let high = low + self.number(1, 32);
        let aggregates = self
            .several(
                &[
                    "COUNT(*)",
                    "MIN(f.day)",
                    "MAX(f.id)",
                    "SUM(f.qty)",
                    "SUM(f.price)",
                    "COUNT(f.price)",
                ],
                1,
                4,
            )
            .join(", ");
        match self.number(0, 3) {
            0 => format!("SELECT {aggregates} FROM facts f"),
            1 => {
                format!("SELECT {aggregates} FROM facts f WHERE f.day >= {low} AND f.day < {high}")
            }
            _ => format!(
                "SELECT i.grp, {aggregates} FROM facts f JOIN items i ON f.item = i.id \
                 WHERE f.day >= {low} AND f.day < {high} AND i.brand < 200 GROUP BY i.grp"
            ),
        }
    }

    fn deduplicated_join(&mut self) -> String {
        let filter = self.fact_where("f");
        match self.number(0, 3) {
            0 => {
                let operator = self.pick(&["INTERSECT", "EXCEPT"]);
                format!(
                    "SELECT COUNT(*), SUM(cust), SUM(item) FROM (SELECT f.cust, f.item FROM facts f \
                     {filter} {operator} SELECT r.cust, r.item FROM returns r) t"
                )
            }
            shape => {
                let kind = if shape == 1 { "FULL" } else { "INNER" };
                format!(
                    "SELECT COUNT(*), COUNT(a.cust), COUNT(b.cust) FROM \
                     (SELECT f.cust, f.item FROM facts f {filter} GROUP BY f.cust, f.item) a \
                     {kind} JOIN (SELECT r.cust, r.item FROM returns r GROUP BY r.cust, r.item) b \
                     ON a.cust = b.cust AND a.item = b.item"
                )
            }
        }
    }

    fn outer_join(&mut self) -> String {
        let filter = self.fact_predicate("f");
        let key = self.pick(&["c.nation", "c.segment", "c.id"]);
        format!(
            "SELECT {key} AS k, COUNT(f.id), SUM(f.qty), COUNT(*) FROM customers c \
             LEFT JOIN facts f ON f.cust = c.id AND {filter} \
             LEFT JOIN returns r ON r.fact_id = f.id \
             GROUP BY {key} ORDER BY k LIMIT 100"
        )
    }
}

#[derive(Default)]
struct Sweep {
    findings: Vec<Finding>,
    /// Comparisons and the largest work ratio per path and rule.
    paths: BTreeMap<&'static str, (u64, f64, i64)>,
    rules: BTreeMap<&'static str, (u64, f64)>,
    /// Largest q-error per operator kind and family.
    q_errors: BTreeMap<(&'static str, String), (f64, u64)>,
    estimates: u64,
    spilled_baselines: u64,
    /// Budgets the baseline could not run in.
    over_budget: u64,
    /// Comparisons impossible because the reference run itself exceeded its budget or needs the
    /// disabled rule to plan.
    skipped: u64,
}

impl Sweep {
    fn merge(&mut self, other: Self) {
        self.findings.extend(other.findings);
        for (id, (runs, ratio, spill)) in other.paths {
            let entry = self.paths.entry(id).or_insert((0, 0.0, i64::MIN));
            *entry = (entry.0 + runs, entry.1.max(ratio), entry.2.max(spill));
        }
        for (id, (runs, ratio)) in other.rules {
            let entry = self.rules.entry(id).or_default();
            *entry = (entry.0 + runs, entry.1.max(ratio));
        }
        for (key, (error, seed)) in other.q_errors {
            let entry = self.q_errors.entry(key).or_default();
            if error > entry.0 {
                *entry = (error, seed);
            }
        }
        self.estimates += other.estimates;
        self.spilled_baselines += other.spilled_baselines;
        self.over_budget += other.over_budget;
        self.skipped += other.skipped;
    }

    fn summary(&self) -> String {
        let mut out = String::new();
        writeln!(
            out,
            "{:<28} {:>5} {:>11} {:>12}",
            "fast path", "runs", "work_ratio", "spill_delta"
        )
        .unwrap();
        for (id, (runs, ratio, spill)) in &self.paths {
            writeln!(out, "{id:<28} {runs:>5} {ratio:>11.2} {spill:>12}").unwrap();
        }
        writeln!(
            out,
            "{:<28} {:>5} {:>11}",
            "optimizer rule", "runs", "work_ratio"
        )
        .unwrap();
        for (id, (runs, ratio)) in &self.rules {
            writeln!(out, "{id:<28} {runs:>5} {ratio:>11.2}").unwrap();
        }
        writeln!(
            out,
            "{:<28} {:<28} {:>11}",
            "family", "operator", "max q_error"
        )
        .unwrap();
        for ((family, operator), (error, seed)) in &self.q_errors {
            writeln!(out, "{family:<28} {operator:<28} {error:>11.1} {seed:>6}").unwrap();
        }
        writeln!(
            out,
            "estimates={} spilled_baselines={} over_budget={} skipped={}",
            self.estimates, self.spilled_baselines, self.over_budget, self.skipped
        )
        .unwrap();
        out
    }
}

struct Case<'a> {
    tables: &'a FuzzTables,
    seed: u64,
    family: &'static str,
    sql: String,
    setup: Setup,
    sweep: Sweep,
}

impl Case<'_> {
    /// The query does not run at all, so there is nothing to compare.
    fn abort(&self, error: impl std::fmt::Debug) -> ! {
        panic!(
            "seed {}: `{}`: {error:?}\n{}",
            self.seed,
            self.sql,
            replay(self.seed)
        );
    }

    fn report(&mut self, subject: &str, check: Check, detail: String) {
        self.sweep.findings.push(Finding {
            seed: self.seed,
            family: self.family,
            subject: subject.to_owned(),
            check,
            detail: format!("{:?} {detail}", self.setup),
            sql: self.sql.clone(),
        });
    }

    fn report_rows(&mut self, subject: &str, budget: Option<usize>, on: &Run, off: &Run) {
        let spilled = on.spilled_bytes > 0 || off.spilled_bytes > 0;
        let (cause, subject) = if self.setup.workers > 1 && spilled {
            (format!(" against {subject}"), DISTRIBUTED_SPILL)
        } else {
            (String::new(), subject)
        };
        let shown = |run: &Run| format!("{:?} {}", run.rows.first(), run.counters());
        let detail = format!(
            "budget={budget:?}{cause}\n  on:  {}\n  off: {}",
            shown(on),
            shown(off)
        );
        self.report(subject, Check::Rows, detail);
    }

    fn check(&mut self) {
        let ctx = self
            .setup
            .context(self.tables, None, FastPathSet::default());
        let bound = ctx
            .fixture_query(&self.sql)
            .unwrap_or_else(|e| self.abort(e))
            .logical_plan()
            .clone();
        ctx.prepare_statistics(&bound).unwrap();
        let optimize = |optimizer: Optimizer| {
            optimizer
                .optimize_with_stats(bound.clone(), Some(&ctx))
                .unwrap_or_else(|e| self.abort(e))
        };
        let plan = optimize(self.setup.optimizer(&ctx));
        let ablated = self
            .setup
            .optimizer(&ctx)
            .registered_rule_names()
            .into_iter()
            .map(|rule| {
                (
                    rule,
                    optimize(self.setup.optimizer(&ctx).without_rule(rule)),
                )
            })
            .filter(|(_, ablated)| describe(ablated) != describe(&plan))
            .collect::<Vec<_>>();
        let rules = self.setup.optimizer(&ctx).registered_rule_names();
        let unoptimized = optimize(
            self.setup
                .optimizer(&ctx)
                .with_disabled_rules(rules.into_iter().filter(|&rule| rule != DECORRELATION)),
        );

        let on = execute(&ctx, &bound, &plan).unwrap_or_else(|e| self.abort(e));
        self.check_fast_paths(None, &bound, &plan, &on);
        self.check_rules(&ctx, &bound, &on, &unoptimized, &ablated);
        self.check_estimates(&bound, &on.rows);

        for budget in TIGHT_BUDGETS {
            if budget < self.setup.budget {
                continue;
            }
            if self.check_budget(budget, &bound, &plan, &on) {
                break;
            }
        }
    }

    /// Runs the memory-limited half of oracle A. Returns false when the baseline does not fit.
    fn check_budget(
        &mut self,
        budget: usize,
        bound: &LogicalPlan,
        plan: &LogicalPlan,
        unbounded: &Run,
    ) -> bool {
        let ctx = self
            .setup
            .context(self.tables, Some(budget), FastPathSet::default());
        let before = ctx.config().fast_paths.selections();
        match execute(&ctx, bound, plan) {
            Ok(run) => {
                if run.rows != unbounded.rows {
                    self.report_rows("memory budget", Some(budget), &run, unbounded);
                }
                self.sweep.spilled_baselines += u64::from(run.spilled_bytes > 0);
                self.check_fast_paths(Some(budget), bound, plan, &run);
                true
            }
            Err(ErrorCode::MemoryLimitExceeded) => {
                self.sweep.over_budget += 1;
                // Drivers and workers share the pool, so with several the outcome depends on
                // timing.
                if self.setup.drivers * self.setup.workers == 1 {
                    let selected = ctx.config().fast_paths.selections().since(&before);
                    self.check_memory_cliff(budget, bound, plan, selected);
                }
                false
            }
            Err(e) => {
                self.report(
                    "memory budget",
                    Check::Error,
                    format!("budget={budget} {e:?}"),
                );
                true
            }
        }
    }

    /// Oracle A: every selected path against its generic replacement under the same budget.
    fn check_fast_paths(
        &mut self,
        budget: Option<usize>,
        bound: &LogicalPlan,
        plan: &LogicalPlan,
        on: &Run,
    ) {
        for path in on.selected.iter() {
            let disabled = FastPathSet::default().with(path);
            let ctx = self.setup.context(self.tables, budget, disabled);
            let off = match execute(&ctx, bound, plan) {
                Ok(off) => off,
                // The generic path needs more memory, which is what the fast path is for.
                Err(ErrorCode::MemoryLimitExceeded) if budget.is_some() => {
                    self.sweep.skipped += 1;
                    continue;
                }
                Err(e) => {
                    self.report(
                        path.id(),
                        Check::Error,
                        format!("budget={budget:?} off: {e:?}"),
                    );
                    continue;
                }
            };
            assert!(
                !off.selected.contains(path),
                "{} ran while disabled",
                path.id()
            );
            let ratio = work_ratio(on, &off);
            let spill = on.spilled_bytes as i64 - off.spilled_bytes as i64;
            let entry = self
                .sweep
                .paths
                .entry(path.id())
                .or_insert((0, 0.0, i64::MIN));
            *entry = (entry.0 + 1, entry.1.max(ratio), entry.2.max(spill));

            let mut failed = Vec::new();
            if on.rows != off.rows {
                self.report_rows(path.id(), budget, on, &off);
            }
            if off.spilled_bytes == 0 && on.spilled_bytes > SPILL_CLIFF_BYTES {
                failed.push(Check::Spill);
            }
            if on.work > PATH_WORK_RATIO * off.work + PATH_WORK_SLACK {
                failed.push(Check::Work);
            }
            if on.bytes_scanned > off.bytes_scanned {
                failed.push(Check::BytesScanned);
            }
            for check in failed {
                let detail = format!(
                    "budget={budget:?} ratio={ratio:.2}\n  on:  {}\n  off: {}",
                    on.counters(),
                    off.counters()
                );
                self.report(path.id(), check, detail);
            }
        }
    }

    /// The baseline ran out of memory. No single path it selected may be the reason.
    fn check_memory_cliff(
        &mut self,
        budget: usize,
        bound: &LogicalPlan,
        plan: &LogicalPlan,
        selected: FastPathSet,
    ) {
        for path in selected.iter() {
            let disabled = FastPathSet::default().with(path);
            let ctx = self.setup.context(self.tables, Some(budget), disabled);
            if let Ok(off) = execute(&ctx, bound, plan) {
                let detail = format!("budget={budget} off: {}", off.counters());
                self.report(path.id(), Check::Memory, detail);
            }
        }
    }

    /// Oracle B: the whole optimizer against the decorrelated plan, and each rule that changes
    /// the plan against the pipeline without it.
    fn check_rules(
        &mut self,
        ctx: &SessionContext,
        bound: &LogicalPlan,
        on: &Run,
        unoptimized: &LogicalPlan,
        ablated: &[(&'static str, LogicalPlan)],
    ) {
        let everything = [("optimizer", unoptimized)];
        let single = ablated.iter().map(|(rule, plan)| (*rule, plan));
        for (rule, plan) in everything.into_iter().chain(single) {
            let off = match execute(ctx, bound, plan) {
                Ok(off) => off,
                Err(_) if rule == DECORRELATION => {
                    self.sweep.skipped += 1;
                    continue;
                }
                Err(e) => {
                    self.report(rule, Check::Error, format!("off: {e:?}"));
                    continue;
                }
            };
            let ratio = work_ratio(on, &off);
            let entry = self.sweep.rules.entry(rule).or_default();
            *entry = (entry.0 + 1, entry.1.max(ratio));

            let mut failed = Vec::new();
            if on.rows != off.rows {
                failed.push(Check::Rows);
            }
            if ratio > RULE_WORK_RATIO {
                failed.push(Check::Work);
            }
            // Sharing or removing a scan also lowers the count, but never reads more.
            if on.pruned_row_groups < off.pruned_row_groups && on.bytes_scanned > off.bytes_scanned
            {
                failed.push(Check::Pruning);
            }
            for check in failed {
                let detail = format!(
                    "ratio={ratio:.2}\n  on:  {}\n  off: {}",
                    on.counters(),
                    off.counters()
                );
                self.report(rule, check, detail);
            }
        }
    }

    /// Oracle C: estimated against observed rows of joins and aggregates.
    ///
    /// Workers each emit their own top rows and fast paths split aggregates, so their profiles
    /// do not match logical operators. One worker without fast paths runs each operator once.
    fn check_estimates(&mut self, bound: &LogicalPlan, rows: &[Vec<String>]) {
        let setup = Setup {
            drivers: 1,
            workers: 1,
            ..self.setup
        };
        let generic = FastPath::ALL.iter().copied().collect();
        let ctx = setup.context(self.tables, None, generic);
        let plan = setup
            .optimizer(&ctx)
            .optimize_with_stats(bound.clone(), Some(&ctx))
            .unwrap_or_else(|e| self.abort(e));
        let run = match execute(&ctx, bound, &plan) {
            Ok(run) => run,
            Err(e) => {
                self.report("generic paths", Check::Error, format!("{e:?}"));
                return;
            }
        };
        if run.rows != rows {
            self.report("generic paths", Check::Rows, run.counters());
        }
        let tree = goose_exec::CardinalityProfile::new(&plan, &ctx).explain_tree(
            &run.profile,
            false,
            ExplainFormat::Text,
            &Default::default(),
            |_, _| {},
        );
        let metric = |node: &ExplainNode, name: &str| {
            let (_, value) = node.metrics.as_ref()?.iter().find(|(key, _)| key == name)?;
            Some(value.clone())
        };
        let mut nodes = vec![&tree];
        while let Some(node) = nodes.pop() {
            nodes.extend(&node.children);
            if metric(node, "within_bound").as_deref() == Some("false") {
                let detail = format!(
                    "{}: actual={} bound={}",
                    node.operator,
                    metric(node, "actual").unwrap(),
                    metric(node, "bound").unwrap()
                );
                self.report("certified bound", Check::Bound, detail);
            }
            let kind = node.operator.split(' ').next().unwrap();
            if !(kind.contains("Join") || kind.contains("Agg")) {
                continue;
            }
            let (Some(actual), Some(error)) = (metric(node, "actual"), metric(node, "q_error"))
            else {
                continue;
            };
            if actual == "0" {
                continue;
            }
            let error: f64 = error.parse().unwrap();
            self.sweep.estimates += 1;
            let entry = self
                .sweep
                .q_errors
                .entry((self.family, kind.to_owned()))
                .or_default();
            if error > entry.0 {
                *entry = (error, self.seed);
            }
            if error > MAX_Q_ERROR {
                let estimated = metric(node, "estimated").unwrap();
                let detail = format!("estimated={estimated} actual={actual} q_error={error}");
                self.report(kind, Check::QError, detail);
            }
        }
    }
}

/// Command that repeats one seed, in the form `scripts/ci_failures.py` copies into CI issues.
fn replay(seed: u64) -> String {
    format!(
        "replay=GOOSE_WORK_FUZZ_SEED={seed} GOOSE_WORK_FUZZ_SEEDS=1 cargo test --locked --release \
         -p goose-test-utils --test optimization_toggle_differential -- --nocapture"
    )
}

fn check_seed(tables: &FuzzTables, seed: u64) -> Sweep {
    let (family, generate) = FAMILIES[(seed % FAMILIES.len() as u64) as usize];
    let mut case = Case {
        tables,
        seed,
        family,
        sql: generate(&mut Generator(SplitMixRng::new(seed))),
        setup: Setup::for_seed(seed),
        sweep: Sweep::default(),
    };
    case.check();
    case.sweep
}

#[test]
fn work_spill_and_cardinality_differential_fuzzer() {
    let global = GlobalContext::current();
    let setting = |name: &str, default: u64| {
        global.env_var(name).map_or(default, |value| {
            value
                .parse()
                .unwrap_or_else(|_| panic!("{name}={value} is not a number"))
        })
    };
    let first = setting("GOOSE_WORK_FUZZ_SEED", 1);
    let count = setting("GOOSE_WORK_FUZZ_SEEDS", DEFAULT_SEEDS);

    let tables = FuzzTables::new();
    let next = AtomicU64::new(first);
    let mut sweep = Sweep::default();
    std::thread::scope(|scope| {
        let threads = (0..global.available_parallelism())
            .map(|_| {
                scope.spawn(|| {
                    let mut sweep = Sweep::default();
                    loop {
                        let seed = next.fetch_add(1, Ordering::Relaxed);
                        if seed >= first + count {
                            return sweep;
                        }
                        sweep.merge(check_seed(&tables, seed));
                    }
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            sweep.merge(thread.join().unwrap());
        }
    });
    sweep.findings.sort_by_key(|finding| finding.seed);

    println!(
        "work fuzzer: seeds {first}..{}\n{}",
        first + count,
        sweep.summary()
    );
    let mut failures = 0;
    for finding in &sweep.findings {
        println!("{finding}");
        if !finding.is_known() {
            failures += 1;
            println!("{}", replay(finding.seed));
        }
    }
    assert_eq!(
        failures, 0,
        "work, spill or cardinality regressions listed above"
    );
}

/// Runs one query through every oracle and requires that nothing, known or not, is reported.
fn reproduce(storage: &'static str, drivers: usize, workers: usize, sql: &str) {
    let tables = FuzzTables::new();
    let mut case = Case {
        tables: &tables,
        seed: 0,
        family: "known_issue",
        sql: sql.to_owned(),
        setup: Setup {
            storage,
            drivers,
            workers,
            budget: TIGHT_BUDGETS[0],
        },
        sweep: Sweep::default(),
    };
    case.check();
    let findings = case.sweep.findings.iter().map(Finding::to_string);
    let findings = findings.collect::<Vec<_>>();
    assert!(findings.is_empty(), "{}", findings.join("\n"));
}

#[test]
fn distributed_distinct_skips_expand_on_unbounded_low_cardinality() {
    let tables = FuzzTables::new();
    let sql = "SELECT f.cat, COUNT(DISTINCT f.cust), COUNT(DISTINCT f.region), \
         SUM(DISTINCT f.qty), MAX(f.price) FROM facts f WHERE f.qty > 74 GROUP BY f.cat";
    let setup = Setup {
        storage: "native",
        drivers: 2,
        workers: 2,
        budget: TIGHT_BUDGETS[0],
    };
    let ctx = setup.context(&tables, None, FastPathSet::default());
    let bound = ctx.fixture_query(sql).unwrap().logical_plan().clone();
    ctx.prepare_statistics(&bound).unwrap();
    let plan = setup
        .optimizer(&ctx)
        .optimize_with_stats(bound.clone(), Some(&ctx))
        .unwrap();
    let run = execute(&ctx, &bound, &plan).unwrap();
    assert!(
        !run.selected.contains(FastPath::AggDistributedDistinct),
        "low-cardinality unbounded multi-DISTINCT should skip Expand: {}",
        run.counters()
    );
}

#[test]
#[ignore = "known issue: tight-memory multi-DISTINCT Expand exceeds PATH_WORK_RATIO (copies+1) even when cutting spill"]
fn known_issue_distributed_distinct_amplifies_low_cardinality_arguments() {
    reproduce(
        "native",
        2,
        2,
        "SELECT f.cat, COUNT(DISTINCT f.cust), COUNT(DISTINCT f.region), \
         SUM(DISTINCT f.qty), MAX(f.price) FROM facts f WHERE f.qty > 74 GROUP BY f.cat",
    );
}

#[test]
fn streaming_partial_pushes_scan_aggregates() {
    reproduce("native", 2, 2, "SELECT COUNT(f.price) FROM facts f");
}

#[test]
fn stacked_witness_scan_preserves_pruning() {
    reproduce(
        "mixed",
        4,
        1,
        "SELECT COUNT(*), SUM(r.amount), MIN(r.fact_id) FROM returns r \
         WHERE EXISTS (SELECT 1 FROM facts f1 WHERE f1.cust = r.cust AND f1.item < r.item \
         AND f1.id >= 19452) AND NOT EXISTS (SELECT 1 FROM facts f2 WHERE f2.cust = r.cust \
         AND f2.item < r.item) AND r.amount < 35",
    );
}

#[test]
#[ignore = "known issue: JoinReorder picks an order that loses runtime filter pruning"]
fn known_issue_join_reorder_loses_runtime_filter_pruning() {
    reproduce(
        "native",
        1,
        1,
        "SELECT i.grp AS k, COUNT(f.price) FROM facts f JOIN customers c ON f.cust = c.id \
         JOIN items i ON f.item = i.id GROUP BY i.grp ORDER BY k LIMIT 100",
    );
}

#[test]
fn distributed_spill_preserves_join_matches() {
    let tables = FuzzTables::new();
    let sql = "SELECT c.nation AS k, COUNT(f.id), SUM(f.qty), COUNT(*) FROM customers c \
         LEFT JOIN facts f ON f.cust = c.id AND f.qty > 52 \
         LEFT JOIN returns r ON r.fact_id = f.id GROUP BY c.nation ORDER BY k LIMIT 3";
    let setup = Setup {
        storage: "native",
        drivers: 1,
        workers: 2,
        budget: TIGHT_BUDGETS[0],
    };
    // Exercise the generic stacked-join spill path without any fast path enabled.
    let generic: FastPathSet = FastPath::ALL.iter().copied().collect();
    let run = |budget| {
        let ctx = setup.context(&tables, budget, generic);
        let query = ctx.fixture_query(sql).unwrap();
        execute(&ctx, query.logical_plan(), &query.optimized_plan().unwrap())
    };
    let expected = run(None).unwrap().rows;
    for attempt in 0..10 {
        match run(Some(setup.budget)) {
            Ok(spilled) => assert_eq!(spilled.rows, expected, "attempt {attempt}"),
            Err(code) => assert_eq!(code, ErrorCode::MemoryLimitExceeded),
        }
    }
}

#[test]
fn widened_integer_between_join_distinct_preserves_pruning() {
    for width in [15, 55] {
        let sql = format!(
            "SELECT DISTINCT c.nation, i.grp FROM facts f JOIN customers c ON f.cust = c.id \
             JOIN items i ON f.item = i.id WHERE f.day BETWEEN 58 AND 58 + {width}"
        );
        reproduce("mixed", 1, 1, &sql);
    }
}
