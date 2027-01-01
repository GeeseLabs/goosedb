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

use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_ir::BinaryOp;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::col;
use goose_ir::lit;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;

use super::*;
use crate::distributed::cluster::FilterKeySpec;
use crate::distributed::cluster::aqe::tests::with_test_tcp_env;

#[test]
fn aqe_broadcast_worthwhile_guards_medium_build_fanout_and_unknown_probe() {
    let weights = goose_ir::stats::ExchangeWeights::default();
    let limit = 32 * 1024 * 1024;
    // Zero limit disables promotion unconditionally.
    assert!(!aqe_broadcast_worthwhile(
        weights,
        1024,
        1024,
        0,
        4,
        Some(1 << 30)
    ));
    // Tiny builds (<= limit / 4) always promote even when probe cardinality is unknown.
    assert!(aqe_broadcast_worthwhile(
        weights,
        512 * 1024,
        1024 * 1024,
        limit,
        8,
        Some(2 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        weights,
        512 * 1024,
        4 * 1024 * 1024,
        limit,
        64,
        None
    ));
    assert!(aqe_broadcast_worthwhile(
        weights,
        4 * 1024 * 1024,
        8 * 1024 * 1024,
        limit,
        64,
        None
    ));
    assert!(!aqe_broadcast_worthwhile(
        weights,
        4 * 1024 * 1024,
        9 * 1024 * 1024,
        limit,
        8,
        None
    ));
    // A 13 MiB wire / 20 MiB build fanned out across 8 workers (91 MiB wire + 70 MiB build
    // amplification = 161 MiB) must not promote over a 32 MiB or 120 MiB probe, whereas
    // 2 workers (13 + 10 = 23 MiB <= 32 MiB) or a 256 MiB probe does.
    let build_wire = 13 * 1024 * 1024;
    let build_est = 20 * 1024 * 1024;
    assert!(!aqe_broadcast_worthwhile(
        weights,
        build_wire,
        build_est,
        limit,
        8,
        Some(32 * 1024 * 1024)
    ));
    assert!(!aqe_broadcast_worthwhile(
        weights,
        build_wire,
        build_est,
        limit,
        8,
        Some(120 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        weights,
        build_wire,
        build_est,
        limit,
        2,
        Some(32 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        weights,
        build_wire,
        build_est,
        limit,
        8,
        Some(256 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        weights,
        build_wire,
        build_est,
        limit,
        1,
        Some(1024)
    ));
    let expensive = goose_ir::stats::ExchangeWeights {
        wire_milli: 2_000,
        ..weights
    };
    assert!(!aqe_broadcast_worthwhile(
        expensive,
        build_wire,
        build_est,
        limit,
        2,
        Some(32 * 1024 * 1024)
    ));
    // Unknown probe cardinality (`None`) must reject medium builds (> limit / 4).
    for workers in [4, 16, 64] {
        assert!(
            !aqe_broadcast_worthwhile(weights, build_wire, build_est, limit, workers, None),
            "workers={workers}: unknown probe must not blindly broadcast medium build"
        );
    }
}

fn empty_stage(exchange: u64) -> StageSpec {
    StageSpec {
        witness: None,
        exchange,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        partitioning: Partitioning::Single,
        inputs: Default::default(),
        pipeline_source: None,
        pipeline: None,
        key_slots: Vec::new(),
        composite_key_slots: Vec::new(),
        sort_sample_exprs: Vec::new(),
        track_null_key: false,
        observed_limit: None,
        promote_from: None,
        on_decline: None,
        gate_by: None,
        is_gate: false,
    }
}

#[test]
fn release_trace_follows_filter_decline_and_inlined_build() {
    let mut stages: Vec<_> = (10..14).map(empty_stage).collect();
    stages[1].inputs.data.push(0);
    stages[1].observed_limit = Some(1.);
    stages[1].on_decline = Some(Alternate {
        build: 2,
        keys: vec![],
        composite_keys: vec![],
        promote: true,
        filters: vec![],
        composite_filters: vec![],
    });
    stages[2].inputs.filter_edges.push(FilterEdge {
        producer: 1,
        producer_slot: 0,
        scan: 0,
        column: 0,
        kind: FilterKind::Equality,
    });
    stages[3].inputs.data.push(1);
    let catalog = HashMap::new();
    let state = StageExchanges::new(&catalog, None);
    StageDag {
        stages,
        ..Default::default()
    }
    .run(
        &state,
        &HashMap::new(),
        2,
        &|stage, _| stage.observed_limit.is_none(),
        &|stage, _, _| {
            Ok(if stage.exchange == 11 {
                Output::Inline(stage.plan, Vec::new())
            } else {
                Output::Materialized
            })
        },
        &|| {},
    )
    .unwrap();
    let trace = state.task_tails.unwrap().into_inner();
    assert_eq!(trace.dependencies[&12], [10]);
    assert_eq!(trace.dependencies[&13], [10, 12]);
    assert!(!trace.dependencies.contains_key(&11));
}

#[test]
fn alternate_build_keeps_its_committed_filter_boundary() {
    let mut graph = StageDag {
        stages: (0..3).map(empty_stage).collect(),
        ..Default::default()
    };
    graph.stages[1].on_decline = Some(Alternate {
        build: 0,
        keys: vec![FilterKeySpec {
            slot: 2,
            want_membership: true,
        }],
        composite_keys: vec![],
        promote: true,
        filters: vec![],
        composite_filters: vec![],
    });
    assert_eq!(graph.pipeline_candidates(), [false, false, true]);
    graph.stages[1].on_decline = None;
    graph.stages[1].promote_from = Some(2);
    assert_eq!(graph.pipeline_candidates(), [true, false, false]);
}

#[test]
fn max_heavy_concurrent_stages_scales_with_worker_cores_and_clamps() {
    assert_eq!(max_heavy_concurrent_stages(0), 1);
    assert_eq!(max_heavy_concurrent_stages(1), 1);
    assert_eq!(max_heavy_concurrent_stages(2), 2);
    assert_eq!(max_heavy_concurrent_stages(4), 4);
    assert_eq!(max_heavy_concurrent_stages(8), 8);
    assert_eq!(max_heavy_concurrent_stages(32), MAX_CONCURRENT_STAGES);
}

#[test]
fn select_next_ready_prioritizes_lightweight_filter_then_critical_path_and_smallest_bytes() {
    let meta = vec![
        // 0: heavy, depth 1, large
        StageScheduleMeta {
            is_lightweight: false,
            has_filter_or_observe: false,
            downstream_depth: 1,
            est_bytes: 100 << 20,
        },
        // 1: heavy, depth 3, large (deeper critical path than 0)
        StageScheduleMeta {
            is_lightweight: false,
            has_filter_or_observe: false,
            downstream_depth: 3,
            est_bytes: 100 << 20,
        },
        // 2: heavy, depth 1, small (smaller than 0 at same depth)
        StageScheduleMeta {
            is_lightweight: false,
            has_filter_or_observe: false,
            downstream_depth: 1,
            est_bytes: 10 << 20,
        },
        // 3: lightweight broadcast, no filter
        StageScheduleMeta {
            is_lightweight: true,
            has_filter_or_observe: false,
            downstream_depth: 1,
            est_bytes: 2 << 20,
        },
        // 4: lightweight filter producer (highest priority)
        StageScheduleMeta {
            is_lightweight: true,
            has_filter_or_observe: true,
            downstream_depth: 0,
            est_bytes: 5 << 20,
        },
    ];
    let mut ready: VecDeque<usize> = vec![0, 1, 2, 3, 4].into();
    let mut order = Vec::new();
    while let Some(idx) = select_next_ready(&mut ready, 0, 2, &meta) {
        order.push(idx);
    }
    assert_eq!(order, vec![4, 3, 1, 2, 0]);

    // When running_heavy == max_heavy, only lightweight stages are admitted.
    let mut saturated: VecDeque<usize> = vec![0, 1, 3].into();
    assert_eq!(select_next_ready(&mut saturated, 2, 2, &meta), Some(3));
    assert_eq!(select_next_ready(&mut saturated, 2, 2, &meta), None);
    assert_eq!(saturated.len(), 2);
}

#[test]
fn stage_dag_enforces_heavy_cap_allows_lightweight_overlap_and_never_deadlocks() {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    let make_stage = |exchange, partitioning, data: Vec<usize>| StageSpec {
        witness: None,
        exchange,
        plan: PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: Default::default(),
        },
        partitioning,
        inputs: Inputs {
            data,
            ..Default::default()
        },
        pipeline_source: None,
        pipeline: None,
        key_slots: Vec::new(),
        composite_key_slots: Vec::new(),
        sort_sample_exprs: Vec::new(),
        track_null_key: false,
        observed_limit: None,
        promote_from: None,
        on_decline: None,
        gate_by: None,
        is_gate: false,
    };

    for max_heavy in [1usize, 2usize] {
        // 5 independent heavy Hash stages + 2 lightweight Broadcast stages -> 1 terminal join.
        let stages = vec![
            make_stage(1, Partitioning::RoundRobin(8), vec![]),
            make_stage(2, Partitioning::RoundRobin(8), vec![]),
            make_stage(3, Partitioning::RoundRobin(8), vec![]),
            make_stage(4, Partitioning::RoundRobin(8), vec![]),
            make_stage(5, Partitioning::RoundRobin(8), vec![]),
            make_stage(6, Partitioning::Broadcast, vec![]),
            make_stage(7, Partitioning::Broadcast, vec![]),
            make_stage(8, Partitioning::Single, vec![0, 1, 2, 3, 4, 5, 6]),
        ];
        let graph = StageDag {
            stages,
            ..Default::default()
        };
        let catalog = HashMap::new();
        let state = StageExchanges::new(&catalog, None);
        let cur_heavy = Arc::new(AtomicUsize::new(0));
        let peak_heavy = Arc::new(AtomicUsize::new(0));
        let completed = Arc::new(AtomicUsize::new(0));

        let outputs = graph
            .run(
                &state,
                &HashMap::new(),
                max_heavy,
                &|_, _| true,
                &|stage, _, _| {
                    let is_heavy = !matches!(
                        stage.partitioning,
                        Partitioning::Broadcast | Partitioning::Single
                    );
                    if is_heavy {
                        let active = cur_heavy.fetch_add(1, Ordering::SeqCst) + 1;
                        peak_heavy.fetch_max(active, Ordering::SeqCst);
                        std::thread::sleep(Duration::from_millis(15));
                        cur_heavy.fetch_sub(1, Ordering::SeqCst);
                    } else {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    completed.fetch_add(1, Ordering::SeqCst);
                    Ok(Output::Materialized)
                },
                &|| {},
            )
            .unwrap();

        assert_eq!(outputs.len(), 8);
        assert_eq!(completed.load(Ordering::SeqCst), 8);
        assert!(
            peak_heavy.load(Ordering::SeqCst) <= max_heavy,
            "peak concurrent heavy stages {} exceeded max_heavy={max_heavy}",
            peak_heavy.load(Ordering::SeqCst)
        );
        assert_eq!(cur_heavy.load(Ordering::SeqCst), 0);
    }
}

#[test]
fn auto_pipeline_gate_isolates_tight_memory_and_unlocks_aqe_while_keeping_light_queries_live() {
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::col;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let hash_part = Partitioning::Hash(vec![col("k")], 4);
    let single_part = Partitioning::Single;
    let final_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: Some(1_000),
        }),
        mode: HashAggMode::Final,
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        schema: schema.clone(),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let scalar_agg = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: Some(4),
        }),
        mode: HashAggMode::Final,
        group_exprs: vec![],
        aggr_exprs: vec![],
        schema: schema.clone(),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let limit_root = PhysicalPlan::Limit {
        input: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema,
            has_filter_or_reduction: false,
            estimated_base_rows: Some(100_000),
        }),
        skip: 0,
        fetch: Some(10),
    };

    // 1. Tight memory window: S1 (1.2 MiB) + S2 (1.2 MiB) = 2.4 MiB > M/2 (2 MiB) -> materialize.
    let s1_heavy = StageMemoryEstimate {
        stateful_bytes_per_worker: 1_200 * 1024,
        output_rows: Some(40_000.0),
        output_bytes: Some(4_800 * 1024),
        has_stateful_op: true,
        low_confidence: false,
    };
    let s2_heavy = StageMemoryEstimate {
        stateful_bytes_per_worker: 1_200 * 1024,
        output_rows: Some(40_000.0),
        output_bytes: Some(4_800 * 1024),
        has_stateful_op: true,
        low_confidence: false,
    };
    assert!(auto_should_materialize_pipeline_edge(
        s1_heavy,
        &hash_part,
        s2_heavy,
        &final_agg,
        4,
        Some(4 * 1024 * 1024),
        true,
    ));
    // Even with AQE disabled, tight memory still isolates S1 + S2 > M / 2.
    assert!(auto_should_materialize_pipeline_edge(
        s1_heavy,
        &hash_part,
        s2_heavy,
        &final_agg,
        4,
        Some(4 * 1024 * 1024),
        false,
    ));

    // 2. Ample memory or unbounded memory with known stats -> stays pipelined.
    assert!(!auto_should_materialize_pipeline_edge(
        s1_heavy,
        &hash_part,
        s2_heavy,
        &final_agg,
        4,
        Some(64 * 1024 * 1024),
        true,
    ));
    assert!(!auto_should_materialize_pipeline_edge(
        s1_heavy, &hash_part, s2_heavy, &final_agg, 4, None, true,
    ));

    // 3. Scalar aggregate (zero stateful footprint) stays pipelined even under tight memory.
    let s1_scalar = StageMemoryEstimate {
        stateful_bytes_per_worker: 0,
        output_rows: Some(4.0),
        output_bytes: Some(64),
        has_stateful_op: false,
        low_confidence: false,
    };
    let s2_scalar = StageMemoryEstimate {
        stateful_bytes_per_worker: 0,
        output_rows: Some(1.0),
        output_bytes: Some(16),
        has_stateful_op: false,
        low_confidence: false,
    };
    assert!(!auto_should_materialize_pipeline_edge(
        s1_scalar,
        &single_part,
        s2_scalar,
        &scalar_agg,
        1,
        Some(2 * 1024 * 1024),
        true,
    ));

    // 4. Low-confidence hash producer (join output or unknown stats) + AQE -> materializes to
    //    unlock bucket coalescing / committed stats; stays pipelined when AQE is disabled and
    //    memory is unbounded.
    let s1_join_uncertain = StageMemoryEstimate {
        stateful_bytes_per_worker: 64 * 1024,
        output_rows: Some(2_000.0),
        output_bytes: Some(128 * 1024),
        has_stateful_op: true,
        low_confidence: true,
    };
    assert!(auto_should_materialize_pipeline_edge(
        s1_join_uncertain,
        &hash_part,
        s2_heavy,
        &final_agg,
        4,
        None,
        true,
    ));
    assert!(!auto_should_materialize_pipeline_edge(
        s1_join_uncertain,
        &hash_part,
        s2_heavy,
        &final_agg,
        4,
        None,
        false,
    ));

    // 5. Unknown producer size feeding stateful consumer under bounded pool M -> materializes.
    let s1_unknown = StageMemoryEstimate {
        stateful_bytes_per_worker: 0,
        output_rows: None,
        output_bytes: None,
        has_stateful_op: true,
        low_confidence: true,
    };
    assert!(auto_should_materialize_pipeline_edge(
        s1_unknown,
        &single_part,
        s2_heavy,
        &final_agg,
        1,
        Some(64 * 1024 * 1024),
        false,
    ));

    // 6. Pure streaming `LIMIT` consumer keeps early-stop pipelining.
    let limit_est = StageMemoryEstimate {
        stateful_bytes_per_worker: 0,
        output_rows: Some(10.0),
        output_bytes: Some(160),
        has_stateful_op: false,
        low_confidence: false,
    };
    assert!(!auto_should_materialize_pipeline_edge(
        s1_join_uncertain,
        &hash_part,
        limit_est,
        &limit_root,
        4,
        Some(2 * 1024 * 1024),
        true,
    ));

    // 7. effective_stage_memory_limit honors remote_stage_memory_limit_bytes even when coordinator
    //    memory_limit_bytes is unset, and picks the tighter bound when both are set.
    assert_eq!(effective_stage_memory_limit(None, None), None);
    assert_eq!(
        effective_stage_memory_limit(Some(8 << 20), None),
        Some(8 << 20)
    );
    assert_eq!(
        effective_stage_memory_limit(None, Some(4 << 20)),
        Some(4 << 20)
    );
    assert_eq!(
        effective_stage_memory_limit(Some(8 << 20), Some(4 << 20)),
        Some(4 << 20)
    );
    assert_eq!(
        effective_stage_memory_limit(Some(2 << 20), Some(4 << 20)),
        Some(2 << 20)
    );
}

#[test]
fn estimate_plan_memory_tracks_stateful_ops_broadcast_builds_and_confidence() {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let schema = Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..1_000).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(0..1_000).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut catalog: HashMap<String, Arc<dyn goose_vector::TableSource>> = HashMap::new();
    catalog.insert(
        "known".into(),
        Arc::new(MemoryTableSource::new("known", schema.clone(), vec![batch])),
    );

    let known_scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("known", schema.clone()),
    };
    let unknown_scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("missing", schema.clone()),
    };
    let empty_ex = HashMap::new();

    let known_est = estimate_plan_memory(&known_scan, 4, &catalog, &empty_ex);
    assert_eq!(known_est.stateful_bytes_per_worker, 0);
    assert!(!known_est.has_stateful_op);
    assert!(!known_est.low_confidence);
    assert_eq!(known_est.output_rows, Some(1_000.0));

    let unknown_est = estimate_plan_memory(&unknown_scan, 4, &catalog, &empty_ex);
    assert!(unknown_est.low_confidence);
    assert!(unknown_est.output_bytes.is_none());

    // Grouped HashAgg is stateful; scalar HashAgg is not.
    let grouped = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(known_scan.clone()),
        mode: HashAggMode::Partial,
        group_exprs: vec![col("k")],
        aggr_exprs: vec![],
        schema: schema.clone(),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let grouped_est = estimate_plan_memory(&grouped, 4, &catalog, &empty_ex);
    assert!(grouped_est.has_stateful_op);
    assert!(grouped_est.stateful_bytes_per_worker > 0);
    assert!(!grouped_est.low_confidence);

    let scalar = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(known_scan),
        mode: HashAggMode::Partial,
        group_exprs: vec![],
        aggr_exprs: vec![],
        schema: schema.clone(),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let scalar_est = estimate_plan_memory(&scalar, 4, &catalog, &empty_ex);
    assert!(!scalar_est.has_stateful_op);
    assert_eq!(scalar_est.stateful_bytes_per_worker, 0);

    // Broadcast HashJoin build side is priced at full build bytes per worker, whereas a
    // hash-partitioned build side is divided across workers.
    let mut ex_info = HashMap::new();
    let build_src_est = StageMemoryEstimate {
        stateful_bytes_per_worker: 0,
        output_rows: Some(4_000.0),
        output_bytes: Some(64_000),
        has_stateful_op: false,
        low_confidence: false,
    };
    ex_info.insert(1, (known_est, Partitioning::Hash(vec![col("k")], 4)));
    ex_info.insert(2, (build_src_est, Partitioning::Broadcast));
    ex_info.insert(3, (build_src_est, Partitioning::Hash(vec![col("k")], 4)));

    let make_join_with_right = |right_eid: u64| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: 1,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: Some(1_000),
        }),
        right: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: right_eid,
            schema: schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: Some(4_000),
        }),
        join_type: JoinType::Inner,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![false],
        filter: None,
        schema: schema.merge(&schema),
        output_projection: None,
    };
    let join_bcast = make_join_with_right(2);
    let join_hash = make_join_with_right(3);
    let bcast_est = estimate_plan_memory(&join_bcast, 4, &catalog, &ex_info);
    let hash_est = estimate_plan_memory(&join_hash, 4, &catalog, &ex_info);
    assert!(bcast_est.has_stateful_op && bcast_est.low_confidence);
    assert!(hash_est.has_stateful_op && hash_est.low_confidence);
    let model = goose_optimizer::rules::JoinCostModel::default();
    assert_eq!(
        bcast_est.stateful_bytes_per_worker,
        64_000 + 4_000 * model.entry_overhead as u64
    );
    assert_eq!(
        bcast_est.stateful_bytes_per_worker,
        hash_est.stateful_bytes_per_worker * 4
    );
}

#[test]
fn track_null_key_disables_stage_pipelining() {
    let mut normal = empty_stage(1);
    normal.partitioning = Partitioning::Hash(vec![], 4);
    let mut tracked = empty_stage(2);
    tracked.partitioning = Partitioning::Hash(vec![], 4);
    tracked.track_null_key = true;
    let dag = StageDag {
        stages: vec![normal, tracked],
        ..Default::default()
    };
    assert_eq!(dag.pipeline_candidates(), vec![true, false]);
}

/// Planning statistics without data: `columns` holds a name, distinct count and key spread.
struct PlannedTable {
    name: &'static str,
    schema: Schema,
    rows: u64,
    bytes: Option<u64>,
    columns: Vec<(&'static str, Option<u64>, Option<f64>)>,
}

impl PlannedTable {
    fn new(
        name: &'static str,
        rows: u64,
        columns: &[(&'static str, Option<u64>, Option<f64>)],
    ) -> Self {
        let fields = columns
            .iter()
            .map(|(name, ..)| Field::new(*name, DataType::Int64, false))
            .collect();
        Self {
            name,
            schema: Schema::new(fields).with_global_ids(),
            rows,
            bytes: Some(rows * 8 * columns.len() as u64),
            columns: columns.to_vec(),
        }
    }

    fn scan(&self) -> PhysicalPlan {
        PhysicalPlan::Scan {
            spec: TableScanSpec::new(self.name, self.schema.clone()),
        }
    }
}

impl TableSource for PlannedTable {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn name(&self) -> &str {
        self.name
    }
    fn schema(&self) -> &Schema {
        &self.schema
    }
    fn estimated_size_bytes(&self) -> Option<u64> {
        self.bytes
    }
    fn estimated_row_count(&self) -> Option<Estimate<u64>> {
        Some(Estimate::Exact {
            value: self.rows,
            source: Provenance::Catalog,
        })
    }
    fn column_stats(&self, column: &str) -> Option<ColumnStatistics> {
        let (_, ndv, _) = self.columns.iter().find(|(name, ..)| *name == column)?;
        Some(ColumnStatistics {
            null_count: Some(0),
            distinct_count: Some(Estimate::Point {
                value: (*ndv)?,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }
    fn estimated_key_spread(&self, column: &str, _: &[Expr]) -> Option<f64> {
        self.columns.iter().find(|(name, ..)| *name == column)?.2
    }
    fn plan_morsels(
        &self,
        _: goose_vector::ScanPlanRequest<'_>,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        unreachable!("planning statistics only")
    }
    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        unreachable!("planning statistics only")
    }
}

fn broadcast_join(left: PhysicalPlan, right: PhysicalPlan, on: &[(&str, &str)]) -> PhysicalPlan {
    let ls = left.schema();
    let rs = right.schema();
    let on_exprs = on
        .iter()
        .map(|&(l, r)| {
            (
                goose_ir::col_ref(ls.field(ls.index_of(l).unwrap())),
                goose_ir::col_ref(rs.field(rs.index_of(r).unwrap())),
            )
        })
        .collect();
    PhysicalPlan::HashJoin {
        build_side: Default::default(),
        schema: ls.merge(&rs),
        left: Box::new(left),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(right),
            partitioning: Partitioning::Broadcast,
        }),
        join_type: JoinType::Inner,
        on: on_exprs,
        null_equals_null: vec![false; on.len()],
        filter: None,
        output_projection: None,
    }
}

/// Selects `column = 1` for each column, both in the scan and above it as the planner does.
fn filtered(mut input: PhysicalPlan, columns: &[&str]) -> PhysicalPlan {
    let schema = input.schema();
    let equals_one = |column: &&str| {
        let field = schema.field(schema.index_of(column).unwrap());
        binary(goose_ir::col_ref(field), BinaryOp::Eq, lit(1i64))
    };
    if let PhysicalPlan::Scan { spec } = &mut input {
        spec.filters = columns.iter().map(equals_one).collect();
    }
    columns
        .iter()
        .map(equals_one)
        .fold(input, |input, predicate| PhysicalPlan::Filter {
            input: Box::new(input),
            predicate,
        })
}

fn scans(plan: &PhysicalPlan, table: &str) -> bool {
    let mut found = false;
    plan.visit(&mut |node| {
        found |= matches!(node, PhysicalPlan::Scan { spec } if spec.table_name == table);
    });
    found
}

/// Cuts `plan` for eight workers. Returns whether the `fact` scan left the root stage, and the
/// fact columns filtered by a completed `date_dim` stage.
fn date_filters_on_fact(
    mut plan: PhysicalPlan,
    tables: Vec<PlannedTable>,
    aqe: bool,
) -> (bool, Vec<usize>) {
    let fact = tables[0].name;
    let catalog: HashMap<String, Arc<dyn TableSource>> = tables
        .into_iter()
        .map(|t| (t.name.to_owned(), Arc::new(t) as Arc<dyn TableSource>))
        .collect();
    let addrs: Vec<String> = (0..8).map(|i| format!("127.0.0.1:{}", 9000 + i)).collect();
    let config = ExecutionConfig {
        aqe_enabled: aqe,
        aqe_broadcast_join_threshold_bytes: 16 << 20,
        ..ExecutionConfig::default()
    };
    let compile = |env: &super::super::TcpExecEnv<'_>| StageDag::compile_tcp(&mut plan, env);
    let (graph, _) = with_test_tcp_env(
        &addrs,
        &config,
        &catalog,
        HashMap::new(),
        false,
        None,
        compile,
    )
    .0
    .unwrap();
    let Some(stage) = graph.stages.iter().find(|s| scans(&s.plan, fact)) else {
        return (false, Vec::new());
    };
    let columns = stage
        .inputs
        .filter_edges
        .iter()
        .filter(|edge| scans(&graph.stages[edge.producer].plan, "date_dim"))
        .inspect(|edge| {
            let keys = &graph.stages[edge.producer].key_slots;
            assert!(keys.iter().any(|key| key.slot == edge.producer_slot));
            assert!(edge.kind == FilterKind::Equality && edge.scan == 0);
        })
        .map(|edge| edge.column)
        .collect();
    (true, columns)
}

/// `(fact JOIN customer_demographics) JOIN date_dim`, with one of five fact years selected.
fn demographics_shape(fact_date: (Option<u64>, Option<f64>)) -> (PhysicalPlan, Vec<PlannedTable>) {
    let fact = PlannedTable::new(
        "store_sales",
        2_880_000_000,
        &[
            ("ss_sold_date_sk", fact_date.0, fact_date.1),
            ("ss_cdemo_sk", None, None),
        ],
    );
    let demographics = PlannedTable::new(
        "customer_demographics",
        1_920_800,
        &[
            ("cd_demo_sk", Some(1_920_800), None),
            ("cd_marital_status", Some(5), None),
            ("cd_education_status", Some(7), None),
        ],
    );
    let dates = PlannedTable::new(
        "date_dim",
        73_049,
        &[
            ("d_date_sk", Some(73_049), None),
            ("d_year", Some(201), None),
        ],
    );
    let inner = broadcast_join(
        fact.scan(),
        filtered(
            demographics.scan(),
            &["cd_marital_status", "cd_education_status"],
        ),
        &[("ss_cdemo_sk", "cd_demo_sk")],
    );
    let plan = broadcast_join(
        inner,
        filtered(dates.scan(), &["d_year"]),
        &[("ss_sold_date_sk", "d_date_sk")],
    );
    (plan, vec![fact, demographics, dates])
}

#[test]
fn outer_date_filter_reaches_a_fact_moved_by_a_nested_broadcast_conversion() {
    let one_day = 1.0 / 1_827.0;
    for (stats, aqe, expected) in [
        // With column statistics, 363 dates fail the distinct-count rule but the fact is
        // clustered by date. Without them, only the row count is known.
        ((Some(1_827), Some(one_day)), true, (true, vec![0])),
        ((None, None), true, (true, vec![0])),
        // The fact still moves, but its scattered dates would prune nothing.
        ((Some(1_827), Some(0.9)), true, (true, vec![])),
        ((Some(1_827), None), true, (true, vec![])),
        // Without the conversion, the date join filters the fact inside its own stage.
        ((Some(1_827), Some(one_day)), false, (false, vec![])),
    ] {
        let (plan, tables) = demographics_shape(stats);
        assert_eq!(
            date_filters_on_fact(plan, tables, aqe),
            expected,
            "stats {stats:?}, aqe {aqe}"
        );
    }
    // Outer joins that preserve unmatched probe rows must never push a cross-stage filter.
    for preserve_type in [JoinType::Left, JoinType::LeftAnti, JoinType::Full] {
        let (mut plan, tables) = demographics_shape((Some(1_827), Some(one_day)));
        if let PhysicalPlan::HashJoin { join_type, .. } = &mut plan {
            *join_type = preserve_type;
        }
        assert_eq!(
            date_filters_on_fact(plan, tables, true),
            (true, vec![]),
            "outer join {preserve_type:?}"
        );
    }
}

#[test]
fn outer_date_filter_crosses_operators_between_the_converted_join_and_the_date_join() {
    // A second dimension that stays broadcast sits between the date join and the conversion.
    let (plan, mut tables) = demographics_shape((Some(1_827), Some(1.0 / 1_827.0)));
    let PhysicalPlan::HashJoin { left, right, .. } = plan else {
        unreachable!()
    };
    let PhysicalPlan::Exchange { input: dates, .. } = *right else {
        unreachable!()
    };
    let store = PlannedTable::new("store", 1_002, &[("s_store_sk", Some(1_002), None)]);
    let middle = broadcast_join(*left, store.scan(), &[("ss_cdemo_sk", "s_store_sk")]);
    let projected = PhysicalPlan::Project {
        exprs: middle
            .schema()
            .fields
            .iter()
            .map(goose_ir::col_ref)
            .collect(),
        schema: middle.schema(),
        input: Box::new(middle),
    };
    tables.push(store);
    let plan = broadcast_join(projected, *dates, &[("ss_sold_date_sk", "d_date_sk")]);
    assert_eq!(date_filters_on_fact(plan, tables, true), (true, vec![0]));
}

#[test]
fn outer_date_filter_reaches_a_fact_shuffled_for_selective_returns() {
    for (ndv, spread) in [(Some(1_827), Some(1.0 / 1_827.0)), (None, None)] {
        let sales = PlannedTable::new(
            "web_sales",
            720_000_000,
            &[
                ("ws_sold_date_sk", ndv, spread),
                ("ws_order_number", None, None),
                ("ws_item_sk", None, None),
            ],
        );
        // The amount predicate keeps an estimated 0.1% of the returns: a small broadcast
        // whose worst case is far over the limit.
        let returns = PlannedTable::new(
            "web_returns",
            72_000_000,
            &[
                ("wr_order_number", None, None),
                ("wr_item_sk", None, None),
                ("wr_return_amt", Some(1_000), None),
            ],
        );
        let dates = PlannedTable::new(
            "date_dim",
            73_049,
            &[
                ("d_date_sk", Some(73_049), None),
                ("d_year", Some(201), None),
                ("d_moy", Some(12), None),
            ],
        );
        let inner = broadcast_join(
            sales.scan(),
            filtered(returns.scan(), &["wr_return_amt"]),
            &[
                ("ws_order_number", "wr_order_number"),
                ("ws_item_sk", "wr_item_sk"),
            ],
        );
        let plan = broadcast_join(
            inner,
            filtered(dates.scan(), &["d_year", "d_moy"]),
            &[("ws_sold_date_sk", "d_date_sk")],
        );
        assert_eq!(
            date_filters_on_fact(plan, vec![sales, returns, dates], true),
            (true, vec![0]),
            "ndv {ndv:?}, spread {spread:?}"
        );
    }
}

#[test]
fn declined_filter_waits_only_for_a_smaller_opposite_scan() {
    let slot = || FilterKeySpec {
        slot: 0,
        want_membership: true,
    };
    // Stage 0 filters the left scan, stage 1. The right stage 3 reads its own scan and the
    // output of stage 2, and stage 4 joins both sides.
    for (left, right, upstream, starts_now) in [
        (Some(10), Some(1_000), Some(0), true),
        (Some(1_000), Some(10), Some(0), false),
        (Some(100), Some(100), Some(0), false),
        // A shuffled fact below the right side counts toward what the wait would cost.
        (Some(100), Some(10), Some(1_000), true),
        // An unknown size on either side keeps the wait.
        (None, Some(1_000), Some(0), false),
        (Some(10), Some(1_000), None, false),
    ] {
        let mut stages: Vec<_> = (10..15).map(empty_stage).collect();
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        for (i, name, bytes) in [
            (1, "left", left),
            (2, "upstream", upstream),
            (3, "right", right),
        ] {
            let mut table = PlannedTable::new(name, 1, &[("k", None, None)]);
            table.bytes = bytes;
            stages[i].plan = table.scan();
            catalog.insert(name.to_owned(), Arc::new(table));
        }
        for stage in &mut stages[1..4] {
            stage.partitioning = Partitioning::Hash(vec![col("k")], 2);
        }
        stages[1].inputs.data.push(0);
        stages[1].key_slots = vec![slot()];
        stages[1].observed_limit = Some(1.);
        stages[1].on_decline = Some(Alternate {
            build: 3,
            promote: true,
            keys: vec![slot()],
            composite_keys: vec![],
            filters: vec![FilterEdge {
                producer: 3,
                producer_slot: 0,
                scan: 0,
                column: 0,
                kind: FilterKind::Equality,
            }],
            composite_filters: vec![],
        });
        stages[3].inputs.data.push(2);
        stages[3].inputs.filter_edges.push(FilterEdge {
            producer: 1,
            producer_slot: 0,
            scan: 0,
            column: 0,
            kind: FilterKind::Equality,
        });
        stages[4].inputs.data.extend([1, 3]);
        let state = StageExchanges::new(&catalog, None);
        let seen = parking_lot::Mutex::new(HashMap::new());
        // One heavy slot also proves that restarting the declined stage as a plain scan
        // neither exceeds the cap nor stalls the graph.
        StageDag {
            stages,
            ..Default::default()
        }
        .run(
            &state,
            &HashMap::new(),
            1,
            &|stage, _| stage.observed_limit.is_none(),
            &|stage, _, _| {
                seen.lock().insert(
                    stage.exchange,
                    (
                        stage.promote_from,
                        stage.key_slots.len(),
                        stage.inputs.filter_edges.len(),
                    ),
                );
                Ok(Output::Materialized)
            },
            &|| {},
        )
        .unwrap();
        let context = format!("left {left:?}, right {right:?}, upstream {upstream:?}");
        let trace = state.task_tails.unwrap().into_inner();
        let mut seen = seen.into_inner();
        assert_eq!(seen.len(), 5, "{context}");
        let (left, right) = (seen.remove(&11).unwrap(), seen.remove(&13).unwrap());
        if starts_now {
            assert_eq!(trace.dependencies[&11], [10], "{context}");
            assert_eq!((left, right), ((None, 0, 0), (None, 0, 1)), "{context}");
        } else {
            assert_eq!(trace.dependencies[&11], [10, 13], "{context}");
            assert_eq!((left, right), ((Some(3), 0, 1), (None, 1, 1)), "{context}");
        }
        assert_eq!(trace.dependencies[&14], [11, 13], "{context}");
    }
}

#[test]
fn gated_empty_inline_preserves_consumer_column_ids_and_strict_layouts() {
    use goose_ir::col_ref;
    use goose_ir::next_column_id;

    use crate::distributed::cluster::stage_layout::Layouts;

    // 1. P1-2: Inlining a skipped gated EmptyRelation over a consumer-remapped ExchangeSource (e.g.
    //    shared CTE consumer) must preserve the consumer's exact ColumnIds.
    let prod_field = Field::new("k", DataType::Int64, false).with_id(next_column_id());
    let cons_field = Field::new("k", DataType::Int64, false).with_id(next_column_id());
    assert_ne!(prod_field.id, cons_field.id);
    let prod_schema = Schema::new(vec![prod_field]);
    let cons_schema = Schema::new(vec![cons_field.clone()]);

    let mut plan = PhysicalPlan::Project {
        input: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: 42,
            schema: cons_schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        }),
        exprs: vec![col_ref(&cons_field)],
        schema: cons_schema.clone(),
    };
    let inputs = Inputs {
        data: vec![0],
        ..Default::default()
    };
    let outputs = vec![Output::Inline(
        PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: prod_schema,
        },
        Vec::new(),
    )];
    let candidates = HashMap::from([(42u64, 0usize)]);
    let catalog = HashMap::new();
    inputs.prepare(&mut plan, &outputs, &candidates, &catalog);
    match &plan {
        PhysicalPlan::Project { input, .. } => match input.as_ref() {
            PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema,
            } => {
                assert_eq!(schema.field(0).id, cons_field.id);
            }
            other => panic!("expected EmptyRelation, got {other:?}"),
        },
        other => panic!("expected Project, got {other:?}"),
    }

    // 2. P1-3: Skipped gated EmptyRelation satisfies Layouts::strict across: (a) Single-partitioned
    //    gate feeding keyless LeftSemi + Sort / Final scalar HashAgg (b) Keyed HashJoin where left
    //    is LeftSemi(EmptyRelation, Broadcast gate) and right is Hash-partitioned ExchangeSource
    //    across 4 workers.
    let state = StageExchanges::with_workers(&catalog, None, 4);
    let layouts = Layouts::strict(None, 0);
    let k_schema = Schema::new(vec![Field::new("k", DataType::Int64, false)]);
    let gate_single_eid = 100u64;
    let gate_bcast_eid = 101u64;
    let sharded_right_eid = 102u64;
    state.single.lock().insert(gate_single_eid);
    state.replicated.lock().insert(gate_bcast_eid);
    layouts.publish(
        gate_single_eid,
        &Partitioning::Single,
        &PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: k_schema.clone(),
        },
    );
    layouts.publish(
        gate_bcast_eid,
        &Partitioning::Broadcast,
        &PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: k_schema.clone(),
        },
    );
    layouts.publish(
        sharded_right_eid,
        &Partitioning::Hash(vec![col("k")], 4),
        &PhysicalPlan::EmptyRelation {
            produce_one_row: false,
            schema: k_schema.clone(),
        },
    );

    // (a) Single gate + skipped EmptyRelation -> HashAgg(Final, group=[]) must run on 1 worker
    //     with zero layout repair error.
    let mut single_gate_plan = PhysicalPlan::HashAgg {
        grouping_plan: Default::default(),
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: k_schema.clone(),
            }),
            right: Box::new(PhysicalPlan::ExchangeSource {
                exchange_id: gate_single_eid,
                schema: k_schema.clone(),
                has_filter_or_reduction: false,
                estimated_base_rows: None,
            }),
            on: vec![],
            join_type: JoinType::LeftSemi,
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
            schema: k_schema.clone(),
            build_side: goose_exec::planner::BuildSide::Right,
        }),
        mode: HashAggMode::Final,
        group_exprs: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![]),
        default_groups: vec![],
        default_key_positions: vec![],
    };
    let dist = layouts
        .check_fragment(&mut single_gate_plan, 4, &state, &mut |_, _, _, _| {
            panic!("unexpected repair")
        })
        .expect("Single gate + EmptyRelation must pass strict layouts");
    assert_eq!(dist, crate::planner::properties::PhysicalLayout::Single);

    // (b) Sharded keyed HashJoin consuming LeftSemi(EmptyRelation, Broadcast gate) on left and
    //     Hash([k], 4) on right must pass strict layouts with zero repair.
    let mut sharded_join_plan = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::EmptyRelation {
                produce_one_row: false,
                schema: k_schema.clone(),
            }),
            right: Box::new(PhysicalPlan::ExchangeSource {
                exchange_id: gate_bcast_eid,
                schema: k_schema.clone(),
                has_filter_or_reduction: false,
                estimated_base_rows: None,
            }),
            on: vec![],
            join_type: JoinType::LeftSemi,
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
            schema: k_schema.clone(),
            build_side: goose_exec::planner::BuildSide::Right,
        }),
        right: Box::new(PhysicalPlan::ExchangeSource {
            exchange_id: sharded_right_eid,
            schema: k_schema.clone(),
            has_filter_or_reduction: false,
            estimated_base_rows: None,
        }),
        on: vec![(col("k"), col("k"))],
        join_type: JoinType::Inner,
        filter: None,
        null_equals_null: vec![false],
        output_projection: None,
        schema: k_schema.merge(&k_schema),
        build_side: goose_exec::planner::BuildSide::Right,
    };
    layouts
        .check_fragment(&mut sharded_join_plan, 4, &state, &mut |_, _, _, _| {
            panic!("unexpected repair")
        })
        .expect("Empty LeftSemi joined with Hash-partitioned peer must pass strict layouts");
}

#[test]
fn shared_cte_reuse_clears_outer_gate_across_inner_gate_and_on_decline() {
    // Build a physical plan where:
    // - Shared CTE 0 (`inner_base`) scans table `base`.
    // - Shared CTE 1 (`mid`) performs a keyless LeftSemi(CteRef(0), inner_gate) so inside `mid`,
    //   `inner_gate` is an inner gate (`G_inner`).
    // - First consumer wraps `CteRef(1)` inside an outer keyless LeftSemi(..., outer_gate)
    //   (`G_outer`). At first compilation: `outer_gate` gates `mid` AND `G_inner`, while `G_inner`
    //   gates `inner_base`.
    // - Second consumer (un-gated sibling of a Union) references `CteRef(1)` directly outside
    //   `G_outer`.
    // After `StageDag::compile_tcp`, NO stage reachable from the un-gated `CteRef(1)` may retain
    // `gate_by == Some(G_outer)` (neither `mid`, nor `G_inner`, nor `inner_base`).
    let base = PlannedTable::new("base", 10_000, &[("k", Some(1_000), Some(1_000.0))]);
    let g_outer = PlannedTable::new("g_outer", 1, &[("k", Some(1), Some(1.0))]);
    let g_inner = PlannedTable::new("g_inner", 1, &[("k", Some(1), Some(1.0))]);
    let k_schema = base.schema().clone();

    let base_scan = base.scan();
    let g_outer_scan = g_outer.scan();
    let g_inner_scan = g_inner.scan();

    let catalog: HashMap<String, Arc<dyn TableSource>> = [base, g_outer, g_inner]
        .into_iter()
        .map(|t| (t.name.to_owned(), Arc::new(t) as Arc<dyn TableSource>))
        .collect();

    let cte0_def = goose_exec::planner::PhysicalCteDef {
        id: 0,
        plan: PhysicalPlan::Exchange {
            input: Box::new(base_scan),
            partitioning: Partitioning::RoundRobin(4),
        },
    };
    let cte1_def = goose_exec::planner::PhysicalCteDef {
        id: 1,
        plan: PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::CteRef {
                id: 0,
                schema: k_schema.clone(),
                partitioning: None,
            }),
            right: Box::new(PhysicalPlan::Exchange {
                input: Box::new(g_inner_scan),
                partitioning: Partitioning::Broadcast,
            }),
            on: vec![],
            join_type: JoinType::LeftSemi,
            filter: None,
            null_equals_null: vec![],
            output_projection: None,
            schema: k_schema.clone(),
            build_side: goose_exec::planner::BuildSide::Right,
        },
    };

    let gated_branch = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::CteRef {
            id: 1,
            schema: k_schema.clone(),
            partitioning: None,
        }),
        right: Box::new(PhysicalPlan::Exchange {
            input: Box::new(g_outer_scan),
            partitioning: Partitioning::Broadcast,
        }),
        on: vec![],
        join_type: JoinType::LeftSemi,
        filter: None,
        null_equals_null: vec![],
        output_projection: None,
        schema: k_schema.clone(),
        build_side: goose_exec::planner::BuildSide::Right,
    };
    let ungated_branch = PhysicalPlan::CteRef {
        id: 1,
        schema: k_schema.clone(),
        partitioning: None,
    };
    let mut plan = PhysicalPlan::WithCtes {
        ctes: vec![cte0_def, cte1_def],
        body: Box::new(PhysicalPlan::Union {
            inputs: vec![gated_branch, ungated_branch],
            schema: k_schema.clone(),
        }),
    };

    let addrs: Vec<String> = (0..4).map(|i| format!("127.0.0.1:{}", 9100 + i)).collect();
    let config = ExecutionConfig::default();
    let (graph, _) = with_test_tcp_env(
        &addrs,
        &config,
        &catalog,
        HashMap::new(),
        false,
        None,
        |env| StageDag::compile_tcp(&mut plan, env),
    )
    .0
    .unwrap();

    let g_outer_idx = graph
        .stages
        .iter()
        .position(|s| scans(&s.plan, "g_outer"))
        .expect("g_outer stage");
    let g_inner_idx = graph
        .stages
        .iter()
        .position(|s| scans(&s.plan, "g_inner"))
        .expect("g_inner stage");
    let base_idx = graph
        .stages
        .iter()
        .position(|s| scans(&s.plan, "base"))
        .expect("base stage");

    // `g_inner` and `base` are both reachable from the un-gated branch of the Union, so neither
    // may remain gated by `g_outer`. `base` may still keep its internal gate `g_inner`.
    assert_ne!(graph.stages[g_inner_idx].gate_by, Some(g_outer_idx));
    assert_ne!(graph.stages[base_idx].gate_by, Some(g_outer_idx));
    for (idx, stage) in graph.stages.iter().enumerate() {
        assert_ne!(
            stage.gate_by,
            Some(g_outer_idx),
            "stage {idx} leaked stale outer gate {g_outer_idx} despite un-gated CTE reuse"
        );
    }
}
