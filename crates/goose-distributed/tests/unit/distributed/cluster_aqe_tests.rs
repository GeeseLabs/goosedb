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
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::Mutex;

use goose_distributed::test_utils::ext::*;
use goose_exec::config::DispatchEvent;
use goose_exec::config::DispatchObserver;
use goose_exec::config::ExecutionConfig;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Partitioning;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::*;
use crate::distributed::cluster::coordinator::Coordinator;
use crate::distributed::cluster::worker::WorkerNode;
use crate::planner::BuildSide;

struct StubSource {
    name: String,
    schema: Schema,
    rows: Option<u64>,
    size_bytes: Option<u64>,
    col_bytes: Vec<u64>,
}

impl TableSource for StubSource {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        &self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.size_bytes
    }
    fn estimated_scan_input_bytes(
        &self,
        projection: Option<&[usize]>,
        _filters: &[Expr],
    ) -> Option<u64> {
        if self.col_bytes.is_empty() {
            return None;
        }
        let sum: u64 = match projection {
            Some(cols) => cols
                .iter()
                .filter_map(|&idx| self.col_bytes.get(idx).copied())
                .sum(),
            None => self.col_bytes.iter().copied().sum(),
        };
        Some(sum)
    }
    fn row_count_upper_bound(&self) -> Option<u64> {
        self.rows
    }
    fn plan_morsels(
        &self,
        _req: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        Ok((Vec::new(), ScanPlanStats::default()))
    }
    fn read_morsel(
        &self,
        _morsel: &IoMorsel,
        _batch_size: usize,
    ) -> exn::Result<Vec<RowVector>, IoError> {
        Ok(vec![RowVector::empty(Arc::new(self.schema.clone()))])
    }
}

fn test_schema() -> Schema {
    Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
    ])
    .with_global_ids()
}

fn scan_plan(table: &str, projection: Option<Vec<usize>>, filters: Vec<Expr>) -> PhysicalPlan {
    PhysicalPlan::Scan {
        spec: TableScanSpec {
            table_name: table.to_owned(),
            schema: test_schema(),
            projection,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters,
            limit: None,
            key_sets: Vec::new(),
        },
    }
}

fn stub_exchange(is_broadcast: bool, is_single: bool, rows: u64, bytes: u64) -> CompletedExchange {
    CompletedExchange {
        replayable: false,
        committed: Vec::new(),
        pull_directory: None,
        has_local_chunks: true,
        has_remote_overflow: false,
        kind: if is_broadcast {
            crate::distributed::cluster::exchange_stream::ExchangeKind::Broadcast
        } else if is_single {
            crate::distributed::cluster::exchange_stream::ExchangeKind::Single
        } else {
            crate::distributed::cluster::exchange_stream::ExchangeKind::Hash
        },
        num_buckets: 8,
        total_rows: rows,
        total_bytes: bytes,
        per_bucket_rows: Vec::new(),
        per_bucket_bytes: Vec::new(),
        broadcast_buckets: vec![0],
        membership_facts: None,
        sort_samples: Vec::new(),
    }
}

#[test]
fn small_leaf_stage_collapses_within_resident_limits_and_respects_all_guards() {
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "dim_small".into(),
        Arc::new(StubSource {
            name: "dim_small".into(),
            schema: test_schema(),
            rows: Some(73_049),
            size_bytes: Some(2 * 1024 * 1024),
            col_bytes: vec![1024 * 1024, 1024 * 1024],
        }),
    );
    catalog.insert(
        "dim_many_rows".into(),
        Arc::new(StubSource {
            name: "dim_many_rows".into(),
            schema: test_schema(),
            rows: Some(SMALL_LEAF_STAGE_MAX_ROWS + 1),
            size_bytes: Some(1024 * 1024),
            col_bytes: vec![512 * 1024, 512 * 1024],
        }),
    );
    catalog.insert(
        "dim_wide_filter_col".into(),
        Arc::new(StubSource {
            name: "dim_wide_filter_col".into(),
            schema: test_schema(),
            rows: Some(100_000),
            size_bytes: Some(25 * 1024 * 1024),
            col_bytes: vec![1024 * 1024, 24 * 1024 * 1024],
        }),
    );
    catalog.insert(
        "dim_unknown".into(),
        Arc::new(StubSource {
            name: "dim_unknown".into(),
            schema: test_schema(),
            rows: None,
            size_bytes: Some(1024),
            col_bytes: vec![512, 512],
        }),
    );

    let mut completed = HashMap::new();
    completed.insert(10, stub_exchange(true, false, 1_000, 64 * 1024));
    completed.insert(11, stub_exchange(true, false, 10_000, 20 * 1024 * 1024));
    completed.insert(12, stub_exchange(false, false, 1_000, 64 * 1024));

    let cap = 64 * 1024 * 1024;
    let small = scan_plan("dim_small", Some(vec![0]), vec![]);
    assert!(should_collapse_small_leaf_stage(
        &small,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    assert!(!should_collapse_small_leaf_stage(
        &small,
        &[],
        1,
        cap,
        &catalog,
        &completed
    ));
    // Respects smaller AQE per-worker byte cap.
    assert!(!should_collapse_small_leaf_stage(
        &small,
        &[],
        8,
        512 * 1024,
        &catalog,
        &completed
    ));

    // Values and EmptyRelation collapse cleanly.
    let values = PhysicalPlan::Values {
        schema: test_schema(),
        rows: vec![vec![ScalarValue::Int64(1), ScalarValue::Utf8("a".into())]],
    };
    assert!(should_collapse_small_leaf_stage(
        &values,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    let empty = PhysicalPlan::EmptyRelation {
        produce_one_row: true,
        schema: test_schema(),
    };
    assert!(should_collapse_small_leaf_stage(
        &empty,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));

    // Row upper bound, filter-referenced column bytes, and unknown metadata keep full width.
    let many_rows = scan_plan("dim_many_rows", Some(vec![0]), vec![]);
    assert!(!should_collapse_small_leaf_stage(
        &many_rows,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    let wide_proj_only = scan_plan("dim_wide_filter_col", Some(vec![0]), vec![]);
    assert!(should_collapse_small_leaf_stage(
        &wide_proj_only,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    let wide_with_filter = scan_plan(
        "dim_wide_filter_col",
        Some(vec![0]),
        vec![col("v").eq(lit("x"))],
    );
    assert!(!should_collapse_small_leaf_stage(
        &wide_with_filter,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    let unknown = scan_plan("dim_unknown", Some(vec![0]), vec![]);
    assert!(!should_collapse_small_leaf_stage(
        &unknown,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));

    // Broadcast exchange within budget collapses; oversized broadcast or sharded exchange does
    // not.
    assert!(should_collapse_small_leaf_stage(
        &small,
        &[10],
        8,
        cap,
        &catalog,
        &completed
    ));
    assert!(!should_collapse_small_leaf_stage(
        &small,
        &[11],
        8,
        cap,
        &catalog,
        &completed
    ));
    assert!(!should_collapse_small_leaf_stage(
        &small,
        &[12],
        8,
        cap,
        &catalog,
        &completed
    ));
    assert!(!should_collapse_small_leaf_stage(
        &small,
        &[SHARED_EXCHANGE | 10],
        8,
        cap,
        &catalog,
        &completed
    ));

    // Cross join, Unnest, and Expand keep full width.
    let cross = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(small.clone()),
        right: Box::new(small.clone()),
        join_type: JoinType::Cross,
        on: vec![],
        null_equals_null: vec![],
        filter: None,
        schema: test_schema(),
        output_projection: None,
    };
    assert!(!should_collapse_small_leaf_stage(
        &cross,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
    let expand = PhysicalPlan::Expand {
        input: Box::new(small.clone()),
        projections: vec![
            vec![col("k")],
            vec![lit(ScalarValue::Null(DataType::Int64))],
        ],
        schema: Schema::new(vec![Field::new("k", DataType::Int64, true)]),
    };
    assert!(!should_collapse_small_leaf_stage(
        &expand,
        &[],
        8,
        cap,
        &catalog,
        &completed
    ));
}

#[test]
fn small_dimension_leaf_dispatches_one_fragment_while_large_fact_fans_out() {
    static DISPATCHED: Mutex<Vec<(String, u64, usize)>> = Mutex::new(Vec::new());
    fn record(job: &str, _exec: u64, event: DispatchEvent<'_>) {
        if let DispatchEvent::Fragment { stage, shard, .. } = event {
            DISPATCHED.lock().unwrap().push((job.into(), stage, shard));
        }
    }

    let dim_schema = Arc::new(Schema::new(vec![Field::new("dk", DataType::Int64, false)]));
    let fact_schema = Arc::new(Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let dim_batch = RowVector::new(
        dim_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..16i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let fact_rows = (SMALL_LEAF_STAGE_MAX_ROWS as usize) + 1_024;
    let fact_batch = RowVector::new(
        fact_schema.clone(),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..fact_rows as i64)
                    .map(|i| ScalarValue::Int64(i % 32))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::new_constant(ScalarValue::Int64(1), fact_rows),
        ],
    )
    .unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "dim".into(),
        Arc::new(MemoryTableSource::new(
            "dim",
            dim_schema.as_ref().clone(),
            vec![dim_batch],
        )),
    );
    catalog.insert(
        "fact".into(),
        Arc::new(MemoryTableSource::new(
            "fact",
            fact_schema.as_ref().clone(),
            vec![fact_batch],
        )),
    );

    let mut cfg = ExecutionConfig::default().with_num_drivers(1);
    cfg.aqe_enabled = true;
    let workers: Vec<_> = (0..4)
        .map(|_| WorkerNode::start("127.0.0.1:0", cfg.clone()).unwrap())
        .collect();
    let addrs: Vec<String> = workers.iter().map(WorkerNode::addr).collect();

    let join_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
        Field::new("dk", DataType::Int64, false),
    ]);
    let dim_scan = PhysicalPlan::Scan {
        spec: TableScanSpec {
            table_name: "dim".into(),
            schema: dim_schema.as_ref().clone(),
            projection: None,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: vec![],
            limit: None,
            key_sets: Vec::new(),
        },
    };
    let fact_scan = PhysicalPlan::Scan {
        spec: TableScanSpec {
            table_name: "fact".into(),
            schema: fact_schema.as_ref().clone(),
            projection: None,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: vec![],
            limit: None,
            key_sets: Vec::new(),
        },
    };
    let plan = PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::HashJoin {
            build_side: BuildSide::Right,
            left: Box::new(fact_scan),
            right: Box::new(PhysicalPlan::Exchange {
                input: Box::new(dim_scan.clone()),
                partitioning: Partitioning::Broadcast,
            }),
            join_type: JoinType::Inner,
            on: vec![(col("fk"), col("dk"))],
            null_equals_null: vec![],
            filter: None,
            schema: join_schema,
            output_projection: None,
        }),
        partitioning: Partitioning::Single,
    };

    let job_tag = "job_tag";
    DISPATCHED.lock().unwrap().retain(|(j, _, _)| j != job_tag);
    cfg.dispatch_observer = Some(DispatchObserver {
        job: job_tag.into(),
        emit: record,
    });
    cfg.execution_mode = goose_exec::config::ExecutionMode::DistributedTcp {
        worker_addrs: addrs,
    };
    let (batches, _profile) = Coordinator::default()
        .execute_plan(&plan, &cfg, &catalog)
        .unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, fact_rows / 2);

    let mut per_stage: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for &(ref j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
        if j == job_tag {
            per_stage.entry(stage).or_default().push(shard);
        }
    }
    let widths: Vec<usize> = per_stage.values().map(Vec::len).collect();
    // Stage 1: small dim leaf collapses to 1 worker; Stage 2: large fact probe fans out to 4;
    // Stage 3: Single root gather runs on 1 worker.
    assert!(
        widths.contains(&4),
        "expected large fact stage to fan out to 4 workers, got stage widths {widths:?}"
    );
    assert!(
        widths.iter().filter(|&&w| w == 1).count() >= 2,
        "expected small dim leaf and root gather to run on 1 worker, got stage widths {widths:?}"
    );

    // Non-broadcast small leaf stages (e.g. a single-stage distributed scan feeding Single)
    // must keep full cluster fanout instead of collapsing to worker 0.
    let small_gather_plan = PhysicalPlan::Exchange {
        input: Box::new(dim_scan),
        partitioning: Partitioning::Single,
    };
    let gather_job_tag = "gather_job_tag";
    DISPATCHED
        .lock()
        .unwrap()
        .retain(|(j, _, _)| j != gather_job_tag);
    cfg.dispatch_observer = Some(DispatchObserver {
        job: gather_job_tag.into(),
        emit: record,
    });
    let (gather_batches, _) = Coordinator::default()
        .execute_plan(&small_gather_plan, &cfg, &catalog)
        .unwrap();
    let gather_rows: usize = gather_batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(gather_rows, 16);
    let mut gather_stages: BTreeMap<u64, Vec<usize>> = BTreeMap::new();
    for &(ref j, stage, shard) in DISPATCHED.lock().unwrap().iter() {
        if j == gather_job_tag {
            gather_stages.entry(stage).or_default().push(shard);
        }
    }
    let gather_widths: Vec<usize> = gather_stages.values().map(Vec::len).collect();
    assert!(
        gather_widths.contains(&4),
        "expected non-broadcast small leaf stage to keep 4-worker fanout, got {gather_widths:?}"
    );
}

fn hash_input(rows: Vec<Vec<ScalarValue>>) -> PhysicalPlan {
    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("id", DataType::Int64, false),
    ])
    .with_global_ids();
    let k = goose_ir::col_ref(schema.field(0));
    PhysicalPlan::Exchange {
        input: Box::new(PhysicalPlan::Values { schema, rows }),
        partitioning: Partitioning::Hash(vec![k], 4),
    }
}

#[test]
fn build_swap_requires_two_committed_hash_inputs_and_the_configured_ratio() {
    let mut cfg = ExecutionConfig {
        aqe_swap_build_ratio: 3,
        aqe_swap_build_min_bytes: 1_000,
        ..ExecutionConfig::default()
    };
    let source = |exchange_id| PhysicalPlan::ExchangeSource {
        has_filter_or_reduction: false,
        estimated_base_rows: None,
        exchange_id,
        schema: test_schema(),
    };
    let join = |left, right| PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(PhysicalPlan::Filter {
            input: Box::new(source(left)),
            predicate: col("k").eq(lit(1i64)),
        }),
        right: Box::new(PhysicalPlan::Project {
            input: Box::new(source(right)),
            exprs: vec![col("k"), col("v")],
            schema: test_schema(),
        }),
        join_type: JoinType::Inner,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![false],
        filter: None,
        schema: test_schema().merge(&test_schema()),
        output_projection: None,
    };
    let filtered_build = PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(source(1)),
        right: Box::new(PhysicalPlan::Filter {
            input: Box::new(source(2)),
            predicate: col("k").eq(lit(1i64)),
        }),
        join_type: JoinType::Inner,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![false],
        filter: None,
        schema: test_schema().merge(&test_schema()),
        output_projection: None,
    };
    let completed = HashMap::from([
        (1, stub_exchange(false, false, 10, 1_000)),
        (2, stub_exchange(false, false, 30, 3_000)),
        (3, stub_exchange(false, false, 29, 2_999)),
        (4, stub_exchange(true, false, 30, 3_000)),
        (5, stub_exchange(false, false, 1, 300)),
        (6, stub_exchange(false, false, 1, 900)),
    ]);
    assert!(build_swap_wanted(&join(1, 2), &completed, &cfg));
    // A post-exchange filter on the build side invalidates its pre-filter exchange size;
    // self-joins on the same exchange, below-ratio, replicated, uncommitted, and tiny builds
    // stay.
    assert!(!build_swap_wanted(&filtered_build, &completed, &cfg));
    assert!(!build_swap_wanted(&join(2, 2), &completed, &cfg));
    assert!(!build_swap_wanted(&join(1, 3), &completed, &cfg));
    assert!(!build_swap_wanted(&join(1, 4), &completed, &cfg));
    assert!(!build_swap_wanted(&join(1, 7), &completed, &cfg));
    assert!(!build_swap_wanted(&join(5, 6), &completed, &cfg));
    cfg.aqe_swap_build_min_bytes = 0;
    assert!(build_swap_wanted(&join(5, 6), &completed, &cfg));
}

/// Runs one co-partitioned join with the swap off and on, and checks that the swapped
/// stage returns identical rows, NULL padding and positional schema.
#[test]
fn build_swap_over_committed_inputs_preserves_rows_nulls_and_column_order() {
    let base = ExecutionConfig::default().with_num_drivers(2);
    let workers: Vec<_> = (0..4)
        .map(|_| WorkerNode::start("127.0.0.1:0", base.clone()).unwrap())
        .collect();
    let mut cfg = base.with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
        worker_addrs: workers.iter().map(WorkerNode::addr).collect(),
    });
    // Keep both inputs hash partitioned so the join stage reads two committed exchanges.
    cfg.aqe_broadcast_join_threshold_bytes = 0;
    cfg.aqe_swap_build_min_bytes = 0;
    let key = |k: i64| {
        if k % 17 == 0 {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(k)
        }
    };
    let probe: Vec<_> = (0..64)
        .map(|i| vec![key(i), ScalarValue::Int64(1_000 + i)])
        .collect();
    let build: Vec<_> = (0..1_280)
        .map(|i| vec![key(i % 48), ScalarValue::Int64(i)])
        .collect();
    let cases = [
        (JoinType::Inner, None),
        (JoinType::Inner, Some((vec![1], vec![1, 0]))),
        (JoinType::Left, None),
        (JoinType::Left, Some((vec![1], vec![1]))),
        (JoinType::LeftSemi, None),
        (JoinType::LeftSemi, Some((vec![1], vec![]))),
    ];
    for (join_type, projection) in cases {
        let left_plan = hash_input(probe.clone());
        let right_plan = hash_input(build.clone());
        let ls = left_plan.schema();
        let rs = right_plan.schema();
        let padded = |f: &Field| {
            let mut f = f.clone();
            f.nullable |= join_type == JoinType::Left;
            f
        };
        let schema = match &projection {
            Some((l, r)) => Schema::new(
                l.iter()
                    .map(|&i| ls.field(i).clone())
                    .chain(r.iter().map(|&i| padded(rs.field(i))))
                    .collect(),
            ),
            None if join_type == JoinType::LeftSemi => ls.clone(),
            None => Schema::new(
                ls.fields
                    .iter()
                    .cloned()
                    .chain(rs.fields.iter().map(padded))
                    .collect(),
            ),
        };
        let plan = PhysicalPlan::Exchange {
            input: Box::new(PhysicalPlan::HashJoin {
                build_side: BuildSide::Right,
                left: Box::new(left_plan),
                right: Box::new(right_plan),
                join_type,
                on: vec![(
                    goose_ir::col_ref(ls.field(0)),
                    goose_ir::col_ref(rs.field(0)),
                )],
                null_equals_null: vec![false],
                filter: None,
                schema,
                output_projection: projection.clone(),
            }),
            partitioning: Partitioning::Single,
        };
        let mut arms = Vec::new();
        for ratio in [0, 3] {
            cfg.aqe_swap_build_ratio = ratio;
            let (batches, profile) = Coordinator::execute(&plan, &cfg, &HashMap::new()).unwrap();
            let fields: Vec<_> = batches
                .first()
                .map(|b| b.schema.fields.iter().map(|f| f.nullable).collect())
                .unwrap_or_default();
            let mut rows: Vec<_> = batches
                .iter()
                .flat_map(|b| (0..b.num_rows).map(|i| b.get_row(i)))
                .collect();
            rows.sort();
            assert_eq!(
                profile.aqe.build_swaps,
                u64::from(ratio > 0),
                "{join_type:?} {projection:?}"
            );
            arms.push((fields, rows));
        }
        assert!(!arms[0].1.is_empty());
        assert_eq!(arms[0], arms[1], "{join_type:?} {projection:?}");
        if join_type == JoinType::Left && projection.is_none() {
            let padded = arms[1].1.iter().filter(|row| row[2].is_null()).count();
            // NULL keys and keys 48..64 without a build match.
            assert_eq!(padded, 4 + 16 - 1);
        }
    }
}

#[test]
fn assign_buckets_preserves_contiguous_blocks_for_uniform_object_store_and_uses_lpt_on_skew() {
    // Uniform-ish 16 buckets across 4 workers -> contiguous [0..4], [4..8], [8..12], [12..16].
    let uniform = vec![
        100, 104, 98, 102, 99, 101, 103, 97, 100, 96, 105, 99, 102, 98, 101, 100,
    ];
    let (buckets, owners) = assign_buckets_to_workers(&uniform, 4, true);
    assert_eq!(
        buckets,
        vec![
            vec![0, 1, 2, 3],
            vec![4, 5, 6, 7],
            vec![8, 9, 10, 11],
            vec![12, 13, 14, 15],
        ]
    );
    assert_eq!(owners, vec![0, 0, 0, 0, 1, 1, 1, 1, 2, 2, 2, 2, 3, 3, 3, 3]);

    // Heavily skewed buckets 0..4 (all hot) -> contiguous would overload worker 0 (4000 vs
    // 400), so LPT must spread buckets 0..4 across distinct workers.
    let mut skewed = vec![100u128; 16];
    for w in &mut skewed[0..4] {
        *w = 1000;
    }
    let (_, skewed_owners) = assign_buckets_to_workers(&skewed, 4, true);
    let mut hot_workers: Vec<u16> = skewed_owners[0..4].to_vec();
    hot_workers.sort_unstable();
    hot_workers.dedup();
    assert_eq!(hot_workers.len(), 4);
}

const SCALE_WORKERS: usize = 256;
const SCALE_BUCKETS: u16 = 1024;
const SCALE_FRAGMENTS: u32 = 4;

fn completed_scale_exchange(is_broadcast: bool) -> CompletedExchange {
    let committed = (0..SCALE_FRAGMENTS)
        .flat_map(|fragment| {
            (0..SCALE_BUCKETS).map(move |bucket| crate::distributed::protocol::ChunkRun {
                attempt: u64::from(fragment) + 1,
                fragment,
                bucket,
                count: u64::from(bucket % 3) + 1,
            })
        })
        .collect();
    CompletedExchange {
        replayable: true,
        committed,
        pull_directory: None,
        has_local_chunks: true,
        has_remote_overflow: false,
        kind: if is_broadcast {
            crate::distributed::cluster::exchange_stream::ExchangeKind::Broadcast
        } else {
            crate::distributed::cluster::exchange_stream::ExchangeKind::Hash
        },
        num_buckets: SCALE_BUCKETS,
        total_rows: 0,
        total_bytes: 0,
        per_bucket_rows: vec![0; usize::from(SCALE_BUCKETS)],
        per_bucket_bytes: vec![0; usize::from(SCALE_BUCKETS)],
        broadcast_buckets: if is_broadcast {
            (0..SCALE_BUCKETS).collect()
        } else {
            Vec::new()
        },
        membership_facts: None,
        sort_samples: Vec::new(),
    }
}

fn scale_addrs() -> Vec<String> {
    (0..SCALE_WORKERS).map(|w| format!("w{w}:7000")).collect()
}

#[test]
fn hash_replay_routes_each_committed_run_to_its_bucket_owner_at_256_workers() {
    let exchanges = HashMap::from([(7, completed_scale_exchange(false))]);
    let mut plan = build_default_stage_inputs(&[7], SCALE_WORKERS, &exchanges);
    let addrs = scale_addrs();
    attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &addrs);

    let mut seen = 0;
    for (w, specs) in plan.per_worker_specs.iter().enumerate() {
        let [spec] = specs.as_slice() else {
            panic!("one spec per worker");
        };
        assert_eq!(spec.producer_addrs, addrs);
        assert_eq!(
            spec.assigned_buckets.len(),
            usize::from(SCALE_BUCKETS) / SCALE_WORKERS
        );
        assert_eq!(
            spec.committed.len(),
            spec.assigned_buckets.len() * SCALE_FRAGMENTS as usize
        );
        assert!(
            spec.committed
                .iter()
                .all(|run| usize::from(run.bucket) % SCALE_WORKERS == w)
        );
        // Commit order survives the filter.
        assert!(spec.committed.windows(2).all(
            |pair| (pair[0].fragment, pair[0].bucket) < (pair[1].fragment, pair[1].bucket)
        ));
        seen += spec.committed.len();
    }
    assert_eq!(seen, exchanges[&7].committed.len());
}

#[test]
fn broadcast_replay_gives_every_worker_all_runs_at_256_workers() {
    let exchanges = HashMap::from([(9, completed_scale_exchange(true))]);
    let mut plan = build_default_stage_inputs(&[9], SCALE_WORKERS, &exchanges);
    attach_committed_runs(&mut plan.per_worker_specs, &exchanges, &scale_addrs());
    for specs in &plan.per_worker_specs {
        let [spec] = specs.as_slice() else {
            panic!("one spec per worker");
        };
        assert!(spec.is_broadcast);
        assert_eq!(spec.assigned_buckets.len(), usize::from(SCALE_BUCKETS));
        assert_eq!(spec.committed, exchanges[&9].committed);
    }
}

#[test]
fn skew_slices_and_non_replayable_exchanges_select_runs_exactly() {
    let mut replay = completed_scale_exchange(false);
    replay
        .committed
        .push(crate::distributed::protocol::ChunkRun {
            attempt: 9,
            fragment: 9,
            bucket: crate::distributed::protocol::COMPLETION_BUCKET,
            count: 1,
        });
    let mut direct = completed_scale_exchange(false);
    direct.replayable = false;
    let exchanges = HashMap::from([(1, replay), (2, direct)]);
    let mut skewed = IncomingExchangeSpec::assigned(1, SCALE_BUCKETS, false, vec![3]);
    skewed.skew_slices.push(SkewChunkSlice {
        bucket_id: SCALE_BUCKETS - 1,
        chunk_offset: 0,
        chunk_stride: 2,
    });
    let mut specs = vec![vec![
        skewed,
        IncomingExchangeSpec::assigned(2, SCALE_BUCKETS, false, vec![3]),
    ]];
    attach_committed_runs(&mut specs, &exchanges, &scale_addrs());
    let buckets: Vec<u16> = specs[0][0].committed.iter().map(|r| r.bucket).collect();
    assert_eq!(
        buckets,
        [3, SCALE_BUCKETS - 1].repeat(SCALE_FRAGMENTS as usize)
    );
    assert!(specs[0][1].committed.is_empty());
    assert!(specs[0][1].producer_addrs.is_empty());
}

fn ex_src(exchange_id: u64) -> PhysicalPlan {
    PhysicalPlan::ExchangeSource {
        has_filter_or_reduction: false,
        estimated_base_rows: None,
        exchange_id,
        schema: test_schema(),
    }
}

fn hash_join_plan(
    left: PhysicalPlan,
    right: PhysicalPlan,
    join_type: JoinType,
    filter: Option<Expr>,
) -> PhysicalPlan {
    let ls = left.schema();
    let rs = right.schema();
    let lk = goose_ir::col_ref(ls.field(0));
    let rk = goose_ir::col_ref(rs.field(0));
    let schema = ls.merge(&rs);
    PhysicalPlan::HashJoin {
        build_side: BuildSide::Right,
        left: Box::new(left),
        right: Box::new(right),
        join_type,
        on: vec![(lk, rk)],
        null_equals_null: vec![false],
        filter,
        schema,
        output_projection: None,
    }
}

fn hash_exchange_with_buckets(
    num_buckets: u16,
    per_bucket_bytes: Vec<u64>,
    per_bucket_rows: Vec<u64>,
    replayable: bool,
    committed: Vec<crate::distributed::protocol::ChunkRun>,
    _workers: usize,
) -> CompletedExchange {
    let total_bytes: u64 = per_bucket_bytes.iter().copied().sum();
    let total_rows: u64 = per_bucket_rows.iter().copied().sum();
    CompletedExchange {
        replayable,
        committed,
        pull_directory: None,
        has_local_chunks: true,
        has_remote_overflow: false,
        kind: crate::distributed::cluster::exchange_stream::ExchangeKind::Hash,
        num_buckets,
        total_rows,
        total_bytes,
        per_bucket_rows,
        per_bucket_bytes,
        broadcast_buckets: Vec::new(),
        membership_facts: None,
        sort_samples: Vec::new(),
    }
}

pub(crate) fn with_test_tcp_env<R>(
    addrs: &[String],
    cfg: &ExecutionConfig,
    catalog: &HashMap<String, Arc<dyn TableSource>>,
    exchanges: HashMap<u64, CompletedExchange>,
    object_store: bool,
    memory_limit_bytes: Option<u64>,
    f: impl FnOnce(&TcpExecEnv<'_>) -> R,
) -> (R, goose_exec::metrics::AqeCounters) {
    let roster = super::super::stage_recovery::StageRoster::new(addrs, None);
    let stages = super::super::exchange_stream::StageExchanges::with_workers(
        catalog,
        memory_limit_bytes.map(|b| b as usize),
        addrs.len(),
    );
    {
        let mut guard = stages.completed_exchanges.lock();
        for (eid, ce) in exchanges {
            guard.insert(eid, ce);
        }
    }
    let output_started = std::sync::atomic::AtomicBool::new(false);
    let noop = || {};
    let shuffle_spec = object_store.then(|| crate::distributed::protocol::ObjectStoreShuffleSpec {
        shuffle_uri: "file:///tmp/unit-test-shuffle".into(),
        credentials: Vec::new(),
    });
    let env = TcpExecEnv {
        output: None,
        output_started: &output_started,
        mark_live_query: &noop,
        roster: &roster,
        job_id: 42,
        worker_addrs: addrs,
        stages: &stages,
        config: cfg,
        credit_job: None,
        lease_server: None,
        auth: None,
        shuffle_spec: shuffle_spec.as_ref(),
        shuffle_store: None,
        memory_limit_bytes,
    };
    let out = f(&env);
    let aqe = *stages.aqe.lock();
    (out, aqe)
}

#[test]
fn find_skew_split_candidate_accepts_safe_nested_wrappers_and_rejects_barriers() {
    let completed = HashMap::from([
        (1, stub_exchange(false, false, 1_000, 100_000)),
        (2, stub_exchange(false, false, 100, 4_000)),
        (3, stub_exchange(true, false, 50, 2_000)),
        (4, stub_exchange(false, false, 80, 3_000)),
        (5, stub_exchange(false, true, 10, 500)),
    ]);

    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::LeftMarkIn,
    ] {
        let join = hash_join_plan(ex_src(1), ex_src(2), jt, None);
        let cand = find_skew_split_candidate(&join, &completed).expect("bare join");
        assert_eq!(cand.probe_eid, 1, "{jt:?}");
        assert_eq!(cand.build_eids, vec![2], "{jt:?}");
        assert!(cand.bcast_eids.is_empty(), "{jt:?}");

        let wrapped = PhysicalPlan::Project {
            input: Box::new(PhysicalPlan::Filter {
                input: Box::new(PhysicalPlan::Distinct {
                    partial: true,
                    input: Box::new(PhysicalPlan::Window {
                        input: Box::new(PhysicalPlan::HashAgg {
                            grouping_plan: Default::default(),
                            input: Box::new(PhysicalPlan::Limit {
                                input: Box::new(join),
                                skip: 0,
                                fetch: Some(100),
                            }),
                            group_exprs: vec![col("k")],
                            aggr_exprs: vec![],
                            schema: test_schema(),
                            mode: HashAggMode::Partial,
                            default_groups: vec![],
                            default_key_positions: vec![],
                        }),
                        window_exprs: vec![],
                        partition_limit: Some(10),
                        partial: true,
                        schema: test_schema(),
                    }),
                }),
                predicate: col("k").gt(lit(0i64)),
            }),
            exprs: vec![col("k"), col("v")],
            schema: test_schema(),
        };
        let cand = find_skew_split_candidate(&wrapped, &completed).expect("wrapped join");
        assert_eq!(cand.probe_eid, 1, "wrapped {jt:?}");
        assert_eq!(cand.build_eids, vec![2], "wrapped {jt:?}");
    }

    // Unsafe hash-hash join types are strictly rejected.
    for jt in [
        JoinType::Right,
        JoinType::Full,
        JoinType::Cross,
        JoinType::RightSemi,
    ] {
        let join = hash_join_plan(ex_src(1), ex_src(2), jt, None);
        assert!(
            find_skew_split_candidate(&join, &completed).is_none(),
            "{jt:?}"
        );
    }

    // Outer broadcast joins with left-distributive types descend into the inner hash join,
    // while unsafe outer Right/Full/RightSemi broadcast joins are rejected.
    let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    for jt in [
        JoinType::Inner,
        JoinType::Left,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
        JoinType::Cross,
    ] {
        let outer = hash_join_plan(inner.clone(), ex_src(3), jt, None);
        let cand = find_skew_split_candidate(&outer, &completed)
            .unwrap_or_else(|| panic!("outer broadcast {jt:?}"));
        assert_eq!(cand.probe_eid, 1);
        assert_eq!(cand.build_eids, vec![2]);
        assert_eq!(cand.bcast_eids, vec![3]);
    }
    for jt in [JoinType::Right, JoinType::Full, JoinType::RightSemi] {
        let outer = hash_join_plan(inner.clone(), ex_src(3), jt, None);
        assert!(
            find_skew_split_candidate(&outer, &completed).is_none(),
            "unsafe outer right-broadcast {jt:?}"
        );
    }

    // Symmetric left-broadcast outer join descends into right only for right-distributive
    // join types (`Inner`, `Right`, `RightSemi`, `Cross`).
    for jt in [
        JoinType::Inner,
        JoinType::Right,
        JoinType::RightSemi,
        JoinType::Cross,
    ] {
        let outer = hash_join_plan(ex_src(3), inner.clone(), jt, None);
        let cand = find_skew_split_candidate(&outer, &completed)
            .unwrap_or_else(|| panic!("outer left-broadcast {jt:?}"));
        assert_eq!(cand.probe_eid, 1);
        assert_eq!(cand.build_eids, vec![2]);
        assert_eq!(cand.bcast_eids, vec![3]);
    }
    for jt in [
        JoinType::Left,
        JoinType::Full,
        JoinType::LeftSemi,
        JoinType::LeftAnti,
    ] {
        let outer = hash_join_plan(ex_src(3), inner.clone(), jt, None);
        assert!(
            find_skew_split_candidate(&outer, &completed).is_none(),
            "unsafe outer left-broadcast {jt:?}"
        );
    }

    // Broadcast join inside probe or build subtree AND chained co-partitioned hash joins.
    let probe_with_bcast = hash_join_plan(ex_src(1), ex_src(3), JoinType::Left, None);
    let build_with_bcast = hash_join_plan(ex_src(2), ex_src(3), JoinType::Inner, None);
    let nested_both = hash_join_plan(probe_with_bcast, build_with_bcast, JoinType::Inner, None);
    let cand = find_skew_split_candidate(&nested_both, &completed).expect("nested bcast");
    assert_eq!(cand.probe_eid, 1);
    assert_eq!(cand.build_eids, vec![2]);
    assert_eq!(cand.bcast_eids, vec![3]);

    let chained = hash_join_plan(inner.clone(), ex_src(4), JoinType::Left, None);
    let cand = find_skew_split_candidate(&chained, &completed).expect("chained hash joins");
    assert_eq!(cand.probe_eid, 1);
    assert_eq!(cand.build_eids, vec![4, 2]);
    assert!(cand.bcast_eids.is_empty());

    // Self-join and Single-partitioned build are rejected.
    let self_join = hash_join_plan(ex_src(1), ex_src(1), JoinType::Inner, None);
    assert!(find_skew_split_candidate(&self_join, &completed).is_none());
    let single_build = hash_join_plan(ex_src(1), ex_src(5), JoinType::Inner, None);
    assert!(find_skew_split_candidate(&single_build, &completed).is_none());

    // Partition-dependent barriers strictly block skew split discovery.
    let prune_spec = Box::new(crate::operators::hash_agg::RollupPruneSpec {
        final_schema: test_schema(),
        complete_levels: 1,
        window_exprs: vec![],
        partition_limit: 10,
    });
    for mode in [
        HashAggMode::Final,
        HashAggMode::Single,
        HashAggMode::Rollup,
        HashAggMode::RollupPrunedPartial(prune_spec),
    ] {
        let blocked = PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(inner.clone()),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![],
            schema: test_schema(),
            mode: mode.clone(),
            default_groups: vec![],
            default_key_positions: vec![],
        };
        assert!(
            find_skew_split_candidate(&blocked, &completed).is_none(),
            "{mode:?}"
        );
    }
    let distinct_global = PhysicalPlan::Distinct {
        input: Box::new(inner.clone()),
        partial: false,
    };
    assert!(find_skew_split_candidate(&distinct_global, &completed).is_none());
    let window_global = PhysicalPlan::Window {
        input: Box::new(inner.clone()),
        window_exprs: vec![],
        partition_limit: None,
        partial: false,
        schema: test_schema(),
    };
    assert!(find_skew_split_candidate(&window_global, &completed).is_none());
    let limit_skip = PhysicalPlan::Limit {
        input: Box::new(inner.clone()),
        skip: 1,
        fetch: Some(10),
    };
    assert!(find_skew_split_candidate(&limit_skip, &completed).is_none());

    // Pre-gather / partial operators below an enclosing join must NOT pass through:
    // splitting the inner probe across k workers would multiply their outputs before the outer
    // join.
    for inner_op in [
        PhysicalPlan::Limit {
            input: Box::new(inner.clone()),
            skip: 0,
            fetch: Some(10),
        },
        PhysicalPlan::HashAgg {
            grouping_plan: Default::default(),
            input: Box::new(inner.clone()),
            group_exprs: vec![col("k")],
            aggr_exprs: vec![],
            schema: test_schema(),
            mode: HashAggMode::Partial,
            default_groups: vec![],
            default_key_positions: vec![],
        },
        PhysicalPlan::Distinct {
            input: Box::new(inner.clone()),
            partial: true,
        },
        PhysicalPlan::Window {
            input: Box::new(inner),
            window_exprs: vec![],
            partition_limit: Some(5),
            partial: true,
            schema: test_schema(),
        },
    ] {
        let wrapped_under_join = hash_join_plan(inner_op, ex_src(3), JoinType::Inner, None);
        assert!(
            find_skew_split_candidate(&wrapped_under_join, &completed).is_none(),
            "pre-gather/partial operator under outer join must block skew split"
        );
    }
}

#[test]
fn try_plan_skew_split_handles_nested_broadcast_and_chained_hash_stages() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_skew_factor: 4,
        aqe_skew_bucket_min_bytes: 32 * 1024,
        aqe_target_stage_bytes_per_worker: 128 * 1024,
        ..ExecutionConfig::default()
    };
    let make_runs = |bucket: u16, count: usize| -> Vec<crate::distributed::protocol::ChunkRun> {
        (0..count)
            .map(|f| crate::distributed::protocol::ChunkRun {
                attempt: 1,
                fragment: f as u32,
                bucket,
                count: 100,
            })
            .collect()
    };

    let skewed_probe = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000, 100, 100, 100, 100, 100, 100, 100],
        true,
        make_runs(0, 4),
        4,
    );
    let build_a =
        hash_exchange_with_buckets(8, vec![8 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    let build_b =
        hash_exchange_with_buckets(8, vec![12 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    // Non-replayable Direct TCP pushed broadcast exchange must still attach cleanly.
    let bcast_dim = stub_exchange(true, false, 64, 4 * 1024);

    // 1. Nested stage: Partial HashAgg -> Outer Broadcast Join -> Chained Hash-Hash Joins ((probe ⋈
    //    build_a) ⋈ build_b) ⋈ bcast_dim.
    let join1 = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    let join2 = hash_join_plan(join1, ex_src(3), JoinType::Left, None);
    let outer_bcast = hash_join_plan(join2, ex_src(4), JoinType::Inner, None);
    let stage_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(outer_bcast),
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        schema: test_schema(),
        mode: HashAggMode::Partial,
        default_groups: vec![],
        default_key_positions: vec![],
    };

    let exchanges = HashMap::from([
        (1, skewed_probe.clone()),
        (2, build_a.clone()),
        (3, build_b.clone()),
        (4, bcast_dim.clone()),
    ]);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        exchanges.clone(),
        false,
        None,
        |env| {
            try_plan_skew_split(
                &stage_plan,
                &[1, 2, 3, 4],
                env,
                &env.stages.completed_exchanges.lock(),
            )
        },
    );
    let plan = plan.expect("nested broadcast + chained hash skew split");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    assert_eq!(plan.active_workers, 4);
    let mut build_a_hot = 0usize;
    let mut build_b_hot = 0usize;
    let mut probe_slice_offsets = Vec::new();
    for specs in &plan.per_worker_specs {
        assert_eq!(specs.len(), 4);
        assert_eq!(specs[0].exchange_id, 1);
        assert_eq!(specs[1].exchange_id, 3);
        assert_eq!(specs[2].exchange_id, 2);
        assert_eq!(specs[3].exchange_id, 4);
        assert!(specs[3].is_broadcast);
        for slice in &specs[0].skew_slices {
            assert_eq!(slice.bucket_id, 0);
            assert_eq!(slice.chunk_stride, 3);
            probe_slice_offsets.push(slice.chunk_offset);
        }
        if specs[1].assigned_buckets.contains(&0) {
            build_b_hot += 1;
        }
        if specs[2].assigned_buckets.contains(&0) {
            build_a_hot += 1;
        }
        // Non-hot buckets must stay strictly co-assigned across probe and both builds.
        let non_hot_b: Vec<u16> = specs[1]
            .assigned_buckets
            .iter()
            .copied()
            .filter(|&b| b != 0)
            .collect();
        let non_hot_a: Vec<u16> = specs[2]
            .assigned_buckets
            .iter()
            .copied()
            .filter(|&b| b != 0)
            .collect();
        assert_eq!(specs[0].assigned_buckets, non_hot_b);
        assert_eq!(specs[0].assigned_buckets, non_hot_a);
    }
    assert_eq!(build_a_hot, 3);
    assert_eq!(build_b_hot, 3);
    probe_slice_offsets.sort_unstable();
    assert_eq!(probe_slice_offsets, vec![0, 1, 2]);

    // 2. Combined build replication budget guard: each build bucket is 35 KiB (sum = 70 KiB); k = 3
    //    needs extra = 140 KiB > replica_budget (128 KiB), so skew split declines even though each
    //    individual build alone (70 KiB) would have fit.
    let mid_build_a =
        hash_exchange_with_buckets(8, vec![35 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    let mid_build_b =
        hash_exchange_with_buckets(8, vec![35 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([
            (1, skewed_probe.clone()),
            (2, mid_build_a),
            (3, mid_build_b),
            (4, bcast_dim.clone()),
        ]),
        true,
        None,
        |env| {
            try_plan_skew_split(
                &stage_plan,
                &[1, 2, 3, 4],
                env,
                &env.stages.completed_exchanges.lock(),
            )
        },
    );
    assert!(plan.is_none());
    assert_eq!(aqe.skew_splits, 0);

    // 3. Broadcast-only join over a skewed hash exchange splits with zero extra build bytes.
    let bcast_only = hash_join_plan(ex_src(1), ex_src(4), JoinType::Inner, None);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, skewed_probe), (4, bcast_dim)]),
        true,
        None,
        |env| {
            try_plan_skew_split(
                &bcast_only,
                &[1, 4],
                env,
                &env.stages.completed_exchanges.lock(),
            )
        },
    );
    let plan = plan.expect("broadcast-only join over skewed hash");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    let slice_count: usize = plan
        .per_worker_specs
        .iter()
        .map(|s| s[0].skew_slices.len())
        .sum();
    assert_eq!(slice_count, 3);
    assert!(
        plan.per_worker_specs
            .iter()
            .all(|s| s.len() == 2 && s[1].is_broadcast)
    );
}

#[test]
fn build_swap_guards_mismatched_buckets_join_types_zero_probe_and_nested_joins() {
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_swap_build_ratio: 3,
        aqe_swap_build_min_bytes: 1_000,
        ..ExecutionConfig::default()
    };
    let mut diff_buckets = stub_exchange(false, false, 30, 5_000);
    diff_buckets.num_buckets = 16;
    let completed = HashMap::from([
        (1, stub_exchange(false, false, 10, 1_000)),
        (2, stub_exchange(false, false, 30, 5_000)),
        (3, diff_buckets),
        (4, stub_exchange(false, true, 10, 1_000)),
        (5, stub_exchange(false, false, 0, 0)),
        (6, stub_exchange(false, false, 10, u64::MAX / 2)),
    ]);

    // Mismatched bucket counts and Single exchanges are rejected.
    assert!(!build_swap_wanted(
        &hash_join_plan(ex_src(1), ex_src(3), JoinType::Inner, None),
        &completed,
        &cfg
    ));
    assert!(!build_swap_wanted(
        &hash_join_plan(ex_src(4), ex_src(2), JoinType::Inner, None),
        &completed,
        &cfg
    ));
    // Empty probe (0 bytes) with build >= min_bytes swaps cleanly.
    assert!(build_swap_wanted(
        &hash_join_plan(ex_src(5), ex_src(2), JoinType::Inner, None),
        &completed,
        &cfg
    ));
    // Overflow in probe_bytes * ratio saturates safely without panicking or false-swapping.
    assert!(!build_swap_wanted(
        &hash_join_plan(ex_src(6), ex_src(2), JoinType::Inner, None),
        &completed,
        &cfg
    ));

    // Join types unsupported by swap_build_side (Right/Full/LeftAnti/filtered LeftSemi) must
    // not increment swap count even when byte ratio matches.
    for (jt, filter) in [
        (JoinType::Right, None),
        (JoinType::Full, None),
        (JoinType::LeftAnti, None),
        (JoinType::LeftSemi, Some(col("k").gt(lit(0i64)))),
    ] {
        let mut plan = hash_join_plan(ex_src(1), ex_src(2), jt, filter);
        assert_eq!(swap_build_sides(&mut plan, &completed, &cfg), 0, "{jt:?}");
    }

    // Nested stage: outer join reads a non-exchange left child so it cannot swap, while the
    // inner join underneath does swap and increments build_swaps by 1.
    let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    let nested = hash_join_plan(inner, ex_src(2), JoinType::Inner, None);
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let (swapped, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        completed.clone(),
        false,
        None,
        |env| swap_committed_build_sides(&nested, env),
    );
    assert!(swapped.is_some());
    assert_eq!(aqe.build_swaps, 1);

    // Ratio == 0 or aqe_enabled == false disables swap_committed_build_sides completely.
    let mut disabled = cfg.clone();
    disabled.aqe_swap_build_ratio = 0;
    let (none_ratio, aqe_ratio) = with_test_tcp_env(
        &addrs,
        &disabled,
        &catalog,
        completed.clone(),
        false,
        None,
        |env| swap_committed_build_sides(&nested, env),
    );
    assert!(none_ratio.is_none());
    assert_eq!(aqe_ratio.build_swaps, 0);

    let mut aqe_off = cfg;
    aqe_off.aqe_enabled = false;
    let (none_off, aqe_zero) =
        with_test_tcp_env(&addrs, &aqe_off, &catalog, completed, false, None, |env| {
            swap_committed_build_sides(&nested, env)
        });
    assert!(none_off.is_none());
    assert_eq!(aqe_zero.build_swaps, 0);
}

#[test]
fn try_plan_skew_split_enforces_factor_runs_budget_and_transport_invariants() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_skew_factor: 4,
        aqe_skew_bucket_min_bytes: 64 * 1024,
        aqe_target_stage_bytes_per_worker: 128 * 1024,
        ..ExecutionConfig::default()
    };
    let join = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);

    // 8 buckets: median = 10 KiB -> factor_limit = 40 KiB; hot bucket 0 at exact limit (40 KiB)
    // must NOT split (strict `>`), while 256 KiB splits.
    let make_runs = |bucket: u16, count: usize| -> Vec<crate::distributed::protocol::ChunkRun> {
        (0..count)
            .map(|f| crate::distributed::protocol::ChunkRun {
                attempt: 1,
                fragment: f as u32,
                bucket,
                count: 100,
            })
            .collect()
    };

    // 1. Exact threshold boundary (bytes == factor * median) declines.
    let at_limit_probe = hash_exchange_with_buckets(
        8,
        vec![
            40 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![100; 8],
        true,
        make_runs(0, 4),
        4,
    );
    let small_build =
        hash_exchange_with_buckets(8, vec![4 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, at_limit_probe), (2, small_build.clone())]),
        true,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    assert!(plan.is_none());
    assert_eq!(aqe.skew_splits, 0);

    // 2. Pull shuffle splits hot bucket 0 across k = ceil(300/128) = 3 workers via byte-range
    //    skew_slices even when only 1 producer run wrote the hot bucket, and replicates build
    //    bucket 0 to 3 workers.
    let hot_probe_one_run = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000, 100, 100, 100, 100, 100, 100, 100],
        true,
        make_runs(0, 1),
        4,
    );
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, hot_probe_one_run), (2, small_build.clone())]),
        false,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    let plan = plan.expect("pull shuffle skew split with single producer run");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    assert_eq!(plan.active_workers, 4);
    let mut build_hot_copies = 0usize;
    let mut offsets = Vec::new();
    for specs in &plan.per_worker_specs {
        for slice in &specs[0].skew_slices {
            assert_eq!(slice.bucket_id, 0);
            assert_eq!(slice.chunk_stride, 3);
            offsets.push(slice.chunk_offset);
        }
        if specs[1].assigned_buckets.contains(&0) {
            build_hot_copies += 1;
        }
    }
    offsets.sort_unstable();
    assert_eq!(build_hot_copies, 3);
    assert_eq!(offsets, vec![0, 1, 2]);

    // 3. Pull shuffle with 4 producer runs likewise splits hot bucket 0 across k = 3 workers via
    //    exact SkewChunkSlice ranges and replicates build bucket 0 to 3 workers.
    let hot_probe_direct = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000, 100, 100, 100, 100, 100, 100, 100],
        true,
        make_runs(0, 4),
        4,
    );
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, hot_probe_direct.clone()), (2, small_build.clone())]),
        false,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    let plan = plan.expect("pull shuffle skew split");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    assert_eq!(plan.active_workers, 4);
    let mut build_hot_copies = 0usize;
    let mut offsets = Vec::new();
    for specs in &plan.per_worker_specs {
        for slice in &specs[0].skew_slices {
            assert_eq!(slice.bucket_id, 0);
            assert_eq!(slice.chunk_stride, 3);
            offsets.push(slice.chunk_offset);
        }
        if specs[1].assigned_buckets.contains(&0) {
            build_hot_copies += 1;
        }
    }
    offsets.sort_unstable();
    assert_eq!(build_hot_copies, 3);
    assert_eq!(offsets, vec![0, 1, 2]);

    // 4. ObjectStore splits hot bucket 0 with SkewChunkSlice { offset: 0..k, stride: k } even with
    //    empty committed runs, and covers every non-hot bucket 1..8 exactly once.
    let hot_probe_obj = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000, 100, 100, 100, 100, 100, 100, 100],
        true,
        Vec::new(),
        4,
    );
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, hot_probe_obj), (2, small_build.clone())]),
        true,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    let plan = plan.expect("object-store skew split");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    let mut slice_offsets = Vec::new();
    let mut non_hot_probe = Vec::new();
    for specs in &plan.per_worker_specs {
        for s in &specs[0].skew_slices {
            assert_eq!(s.bucket_id, 0);
            assert_eq!(s.chunk_stride, 3);
            slice_offsets.push(s.chunk_offset);
        }
        non_hot_probe.extend_from_slice(&specs[0].assigned_buckets);
    }
    slice_offsets.sort_unstable();
    assert_eq!(slice_offsets, vec![0, 1, 2]);
    non_hot_probe.sort_unstable();
    assert_eq!(non_hot_probe, vec![1, 2, 3, 4, 5, 6, 7]);

    // 5. Replication budget exhaustion: two hot buckets (0 and 1), build bucket = 60 KiB each,
    //    replica_budget = 128 KiB, k = 3 -> extra per bucket = 120 KiB -> first bucket fits (120
    //    KiB <= 128 KiB), second exceeds remaining 8 KiB -> skew_hot_buckets == 1.
    let two_hot_probe = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            280 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000; 8],
        true,
        Vec::new(),
        4,
    );
    let heavy_build = hash_exchange_with_buckets(
        8,
        vec![
            60 * 1024,
            60 * 1024,
            4 * 1024,
            4 * 1024,
            4 * 1024,
            4 * 1024,
            4 * 1024,
            4 * 1024,
        ],
        vec![500; 8],
        true,
        Vec::new(),
        4,
    );
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, two_hot_probe), (2, heavy_build)]),
        true,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    assert!(plan.is_some());
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);

    // 6. Non-replayable exchange declines skew split.
    let mut non_replay = hot_probe_direct;
    non_replay.replayable = false;
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, non_replay), (2, small_build)]),
        false,
        None,
        |env| try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock()),
    );
    assert!(plan.is_none());
    assert_eq!(aqe.skew_splits, 0);
}

#[test]
fn try_plan_bucket_coalescing_respects_bytes_rows_memory_limit_and_broadcast_mix() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        morsel_size: 4_096,
        aqe_target_stage_bytes_per_worker: 1024 * 1024, // 1 MiB
        ..ExecutionConfig::default()
    };

    // 1. Small hash exchange + broadcast exchange -> coalesces 4 -> 1 worker, releases 3, and gives
    //    the active worker both all 8 hash buckets and the broadcast spec.
    let small_hash =
        hash_exchange_with_buckets(8, vec![8 * 1024; 8], vec![64; 8], true, Vec::new(), 4);
    let bcast = stub_exchange(true, false, 16, 1_024);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, small_hash.clone()), (2, bcast)]),
        false,
        None,
        |env| try_plan_bucket_coalescing(&[1, 2], env).unwrap(),
    );
    let plan = plan.expect("coalesced plan");
    assert_eq!(plan.active_workers, 1);
    assert_eq!(aqe.bucket_coalesces, 1);
    assert_eq!(aqe.coalesced_workers_released, 3);
    assert_eq!(plan.per_worker_specs[0].len(), 2);
    assert_eq!(
        plan.per_worker_specs[0][0].assigned_buckets,
        vec![0, 1, 2, 3, 4, 5, 6, 7]
    );
    assert!(plan.per_worker_specs[0][1].is_broadcast);

    // 2. Narrow-row dominance: tiny byte total (8 KiB) but 16_384 rows (4 * morsel_size) -> w_eff =
    //    4 -> Direct TCP returns None with zero coalescing.
    let many_narrow_rows =
        hash_exchange_with_buckets(8, vec![1_024; 8], vec![2_048; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, many_narrow_rows.clone())]),
        false,
        None,
        |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
    );
    assert!(plan.is_none());
    assert_eq!(aqe.bucket_coalesces, 0);
    assert_eq!(aqe.coalesced_workers_released, 0);

    // ObjectStore still plans contiguous blocks at full width without recording a coalesce.
    let (obj_plan, obj_aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, many_narrow_rows)]),
        true,
        None,
        |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
    );
    let obj_plan = obj_plan.expect("object-store contiguous plan");
    assert_eq!(obj_plan.active_workers, 4);
    assert_eq!(obj_aqe.bucket_coalesces, 0);
    assert_eq!(obj_aqe.coalesced_workers_released, 0);

    // 3. Tight memory_limit_bytes shrinks byte_target = min(1 MiB, mem / 4) = 32 KiB: 64 KiB total
    //    across 8 buckets needs 2 workers instead of 1 (releases 2, not 3).
    let (tight_plan, tight_aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, small_hash.clone())]),
        false,
        Some(128 * 1024),
        |env| try_plan_bucket_coalescing(&[1], env).unwrap(),
    );
    let tight_plan = tight_plan.expect("memory-capped coalescing");
    assert_eq!(tight_plan.active_workers, 2);
    assert_eq!(tight_aqe.bucket_coalesces, 1);
    assert_eq!(tight_aqe.coalesced_workers_released, 2);

    // 4. Mismatched bucket counts across two hash exchanges or Single exchange returns None.
    let hash_16 = hash_exchange_with_buckets(16, vec![1_024; 16], vec![8; 16], true, Vec::new(), 4);
    let single = stub_exchange(false, true, 8, 1_024);
    let (mismatch, _) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, small_hash.clone()), (2, hash_16), (3, single)]),
        false,
        None,
        |env| {
            (
                try_plan_bucket_coalescing(&[1, 2], env).unwrap(),
                try_plan_bucket_coalescing(&[1, 3], env).unwrap(),
            )
        },
    );
    assert!(mismatch.0.is_none());
    assert!(mismatch.1.is_none());
}

#[test]
fn assign_buckets_to_workers_checks_exact_115_percent_contiguous_boundary() {
    // 4 buckets across 2 workers:
    // Contiguous blocks [0, 1] vs [2, 3]: loads = [115, 85], max = 115.
    // LPT puts 60+40=100 and 55+45=100, max = 100 -> 115 * 100 == 100 * 115 -> contiguous wins.
    let at_115 = vec![60u128, 55, 45, 40];
    let (buckets, owners) = assign_buckets_to_workers(&at_115, 2, true);
    assert_eq!(buckets, vec![vec![0, 1], vec![2, 3]]);
    assert_eq!(owners, vec![0, 0, 1, 1]);

    // Bump bucket 0 by 1 (61+55=116 vs LPT max 101 -> 116*100 = 11600 <= 101*115 = 11615 still
    // fits), bump by 2 (62+55=117 vs LPT 62+40=102, 55+45=100 -> 11700 <= 11730),
    // use [62, 56, 44, 38]: LPT = [62+38=100, 56+44=100] (max 100), contig = [118, 82] (max 118
    // > 115) -> LPT!
    let over_115 = vec![62u128, 56, 44, 38];
    let (lpt_buckets, lpt_owners) = assign_buckets_to_workers(&over_115, 2, true);
    assert_eq!(lpt_buckets, vec![vec![0, 3], vec![1, 2]]);
    assert_eq!(lpt_owners, vec![0, 1, 1, 0]);
}

#[test]
fn assign_stage_inputs_enforces_skew_precedence_and_all_opt_out_guards() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_skew_factor: 4,
        aqe_skew_bucket_min_bytes: 32 * 1024,
        aqe_target_stage_bytes_per_worker: 256 * 1024,
        ..ExecutionConfig::default()
    };

    // Total work (140 KiB) < byte_target (256 KiB), so bucket coalescing would collapse 4 -> 1,
    // while bucket 0 (120 KiB) > 4 * median (2 KiB) triggers skew split first!
    let skewed_probe = hash_exchange_with_buckets(
        8,
        vec![
            120 * 1024,
            2 * 1024,
            2 * 1024,
            2 * 1024,
            2 * 1024,
            2 * 1024,
            2 * 1024,
            2 * 1024,
        ],
        vec![200; 8],
        true,
        Vec::new(),
        4,
    );
    let tiny_build =
        hash_exchange_with_buckets(8, vec![1_024; 8], vec![20; 8], true, Vec::new(), 4);
    let exchanges = HashMap::from([(1, skewed_probe), (2, tiny_build)]);

    // Inner join: skew_split takes precedence over bucket_coalescing.
    let inner = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        exchanges.clone(),
        true,
        None,
        |env| assign_stage_inputs(&inner, false, false, false, env).unwrap(),
    );
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.bucket_coalesces, 0);

    // Right join: skew_split declines, so assign_stage_inputs falls through to
    // bucket_coalescing.
    let right = hash_join_plan(ex_src(1), ex_src(2), JoinType::Right, None);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        exchanges.clone(),
        true,
        None,
        |env| assign_stage_inputs(&right, false, false, false, env).unwrap(),
    );
    assert_eq!(plan.active_workers, 1);
    assert_eq!(aqe.skew_splits, 0);
    assert_eq!(aqe.bucket_coalesces, 1);
    assert_eq!(aqe.coalesced_workers_released, 3);

    // keep_worker_ring = true disables both skew_split and bucket_coalescing.
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        exchanges.clone(),
        true,
        None,
        |env| assign_stage_inputs(&inner, true, false, false, env).unwrap(),
    );
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe, goose_exec::metrics::AqeCounters::default());

    // force_single_sink = true forces 1 worker without recording AQE counters.
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        exchanges.clone(),
        true,
        None,
        |env| assign_stage_inputs(&inner, false, true, false, env).unwrap(),
    );
    assert_eq!(plan.active_workers, 1);
    assert_eq!(aqe, goose_exec::metrics::AqeCounters::default());

    // SHARED_EXCHANGE disables skew_split and bucket_coalescing.
    let shared_inner = hash_join_plan(
        ex_src(SHARED_EXCHANGE | 1),
        ex_src(2),
        JoinType::Inner,
        None,
    );
    let mut shared_ex = exchanges.clone();
    let ce1 = shared_ex.remove(&1).unwrap();
    shared_ex.insert(SHARED_EXCHANGE | 1, ce1);
    let (plan, aqe) = with_test_tcp_env(&addrs, &cfg, &catalog, shared_ex, true, None, |env| {
        assign_stage_inputs(&shared_inner, false, false, false, env).unwrap()
    });
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe, goose_exec::metrics::AqeCounters::default());

    // aqe_enabled = false disables all AQE planning.
    let mut aqe_off = cfg;
    aqe_off.aqe_enabled = false;
    let (plan, aqe) = with_test_tcp_env(&addrs, &aqe_off, &catalog, exchanges, true, None, |env| {
        assign_stage_inputs(&inner, false, false, false, env).unwrap()
    });
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe, goose_exec::metrics::AqeCounters::default());
}

#[test]
fn aqe_recognizes_per_exchange_auto_object_store_offload_for_skew_and_coalescing() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        morsel_size: 4_096,
        aqe_skew_factor: 4,
        aqe_skew_bucket_min_bytes: 32 * 1024,
        aqe_target_stage_bytes_per_worker: 128 * 1024,
        ..ExecutionConfig::default()
    };

    // 1. Skew split under `ShuffleMode::Auto` (`env.shuffle_spec == None`) when `probe_eid` was
    //    auto-offloaded to object storage: emits `SkewChunkSlice` even with empty committed runs
    //    (which DirectTcp would otherwise decline).
    let join = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    let skewed_probe = hash_exchange_with_buckets(
        8,
        vec![
            300 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
            10 * 1024,
        ],
        vec![1_000, 100, 100, 100, 100, 100, 100, 100],
        true,
        Vec::new(),
        4,
    );
    let small_build =
        hash_exchange_with_buckets(8, vec![4 * 1024; 8], vec![50; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(1, skewed_probe), (2, small_build)]),
        false,
        None,
        |env| {
            env.stages.record_object_store_exchange(1);
            try_plan_skew_split(&join, &[1, 2], env, &env.stages.completed_exchanges.lock())
        },
    );
    let plan = plan.expect("auto-offloaded object-store skew split");
    assert_eq!(aqe.skew_splits, 1);
    assert_eq!(aqe.skew_hot_buckets, 1);
    let mut offsets: Vec<u16> = plan
        .per_worker_specs
        .iter()
        .flat_map(|s| s[0].skew_slices.iter().map(|sl| sl.chunk_offset))
        .collect();
    offsets.sort_unstable();
    assert_eq!(offsets, vec![0, 1, 2]);

    // 2. Bucket coalescing at full width (`w_eff == 4`) with an auto-offloaded object-store
    //    exchange uses contiguous bucket blocks (`[0,1]`, `[2,3]`, `[4,5]`, `[6,7]`) without
    //    recording a worker release.
    let wide_offloaded =
        hash_exchange_with_buckets(8, vec![64 * 1024; 8], vec![2_048; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(10, wide_offloaded.clone())]),
        false,
        None,
        |env| {
            env.stages.record_object_store_exchange(10);
            try_plan_bucket_coalescing(&[10], env).unwrap()
        },
    );
    let plan = plan.expect("contiguous plan for auto-offloaded exchange");
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe.bucket_coalesces, 0);
    let per_w: Vec<Vec<u16>> = plan
        .per_worker_specs
        .iter()
        .map(|s| s[0].assigned_buckets.clone())
        .collect();
    assert_eq!(per_w, vec![vec![0, 1], vec![2, 3], vec![4, 5], vec![6, 7]]);

    // 3. Mixed stage at full width (`w_eff == 4`) combining an auto-offloaded object-store exchange
    //    with a pull exchange can freely co-assign contiguous bucket blocks because pull exchanges
    //    never require draining or repushing worker inboxes.
    let pull_exchange =
        hash_exchange_with_buckets(8, vec![1_024; 8], vec![64; 8], true, Vec::new(), 4);
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(10, wide_offloaded), (11, pull_exchange)]),
        false,
        None,
        |env| {
            env.stages.record_object_store_exchange(10);
            try_plan_bucket_coalescing(&[10, 11], env).unwrap()
        },
    );
    let plan = plan.expect("contiguous plan for mixed object-store and pull exchanges");
    assert_eq!(plan.active_workers, 4);
    assert_eq!(aqe.bucket_coalesces, 0);
    let per_w: Vec<Vec<u16>> = plan
        .per_worker_specs
        .iter()
        .map(|s| s[0].assigned_buckets.clone())
        .collect();
    assert_eq!(per_w, vec![vec![0, 1], vec![2, 3], vec![4, 5], vec![6, 7]]);
}

#[test]
fn aqe_default_swap_ratio_and_left_broadcast_inner_alignment() {
    // Default config enables runtime build-side swap at ratio 3.
    assert_eq!(ExecutionConfig::default().aqe_swap_build_ratio, 3);

    // Inner join with left Broadcast ExchangeSource (eid=1) and right Hash ExchangeSource (eid=2)
    // aligns the small replicated left side onto the build (right) side even when ratio swap is 0.
    let join = hash_join_plan(ex_src(1), ex_src(2), JoinType::Inner, None);
    let addrs: Vec<String> = (0..2).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    let cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_swap_build_ratio: 0,
        ..ExecutionConfig::default()
    };

    let (rewritten, _aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([
            (1, stub_exchange(true, false, 10, 512)),
            (2, stub_exchange(false, false, 10_000, 1024 * 1024)),
        ]),
        false,
        None,
        |env| swap_committed_build_sides(&join, env),
    );
    let rewritten = rewritten.expect("expected left-broadcast Inner join to align build side");
    let mut found_right_eid = None;
    rewritten.visit(&mut |n| {
        if let PhysicalPlan::HashJoin { right, .. } = n
            && let PhysicalPlan::ExchangeSource { exchange_id, .. } = right.as_ref()
        {
            found_right_eid = Some(*exchange_id);
        }
    });
    assert_eq!(
        found_right_eid,
        Some(1),
        "replicated left broadcast exchange 1 must become the hash-table build side"
    );
}

#[test]
fn bucket_coalescing_uses_effective_worker_memory_limit_not_coordinator_limit() {
    let addrs: Vec<String> = (0..4).map(|i| format!("w{i}:7000")).collect();
    let catalog = HashMap::new();
    // 8 buckets * 1 MiB = 8 MiB total, small row counts so byte_target governs coalescing.
    let exchange =
        hash_exchange_with_buckets(8, vec![1 << 20; 8], vec![64; 8], true, Vec::new(), 4);

    // Small coordinator (4 MiB) + large workers (64 MiB): byte_target = min(16 MiB, 64 MiB / 4),
    // so all 8 MiB coalesce onto 1 worker instead of being throttled by coordinator's 4 MiB / 4.
    let mut cfg = ExecutionConfig {
        aqe_enabled: true,
        aqe_target_stage_bytes_per_worker: 16 << 20,
        morsel_size: 4_096,
        memory_limit_bytes: Some(4 << 20),
        distributed_worker_memory_limit_bytes: goose_exec::WorkerMemoryCeiling::Bytes(64 << 20),
        ..ExecutionConfig::default()
    };
    let (plan, aqe) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(10, exchange.clone())]),
        true,
        Some(4 << 20),
        |env| try_plan_bucket_coalescing(&[10], env).unwrap(),
    );
    let plan = plan.expect("worker budget allows coalescing 8 MiB onto 1 worker");
    assert_eq!(plan.active_workers, 1);
    assert_eq!(aqe.bucket_coalesces, 1);

    // Explicit per-job remote_stage_memory_limit_bytes still clamps tighter (4 MiB / 4 = 1 MiB).
    cfg.remote_stage_memory_limit_bytes = Some(4 << 20);
    let (clamped, _) = with_test_tcp_env(
        &addrs,
        &cfg,
        &catalog,
        HashMap::from([(10, exchange)]),
        true,
        Some(4 << 20),
        |env| try_plan_bucket_coalescing(&[10], env).unwrap(),
    );
    let clamped = clamped.expect("clamped plan still builds contiguous object-store buckets");
    assert_eq!(clamped.active_workers, 4);
}
