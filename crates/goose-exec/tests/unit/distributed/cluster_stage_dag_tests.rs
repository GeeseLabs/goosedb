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
use crate::distributed::cluster::FilterKeySpec;

#[test]
fn aqe_broadcast_worthwhile_guards_medium_build_fanout_and_unknown_probe() {
    let limit = 32 * 1024 * 1024;
    // Zero limit disables promotion unconditionally.
    assert!(!aqe_broadcast_worthwhile(1024, 1024, 0, 4, Some(1 << 30)));
    // Tiny builds (<= limit / 4) always promote even when probe cardinality is unknown.
    assert!(aqe_broadcast_worthwhile(
        512 * 1024,
        1024 * 1024,
        limit,
        8,
        Some(2 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        512 * 1024,
        4 * 1024 * 1024,
        limit,
        64,
        None
    ));
    assert!(aqe_broadcast_worthwhile(
        4 * 1024 * 1024,
        8 * 1024 * 1024,
        limit,
        64,
        None
    ));
    assert!(!aqe_broadcast_worthwhile(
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
        build_wire,
        build_est,
        limit,
        8,
        Some(32 * 1024 * 1024)
    ));
    assert!(!aqe_broadcast_worthwhile(
        build_wire,
        build_est,
        limit,
        8,
        Some(120 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        build_wire,
        build_est,
        limit,
        2,
        Some(32 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        build_wire,
        build_est,
        limit,
        8,
        Some(256 * 1024 * 1024)
    ));
    assert!(aqe_broadcast_worthwhile(
        build_wire,
        build_est,
        limit,
        1,
        Some(1024)
    ));
    // Unknown probe cardinality (`None`) must reject medium builds (> limit / 8).
    for workers in [4, 16, 64] {
        assert!(
            !aqe_broadcast_worthwhile(build_wire, build_est, limit, workers, None),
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
