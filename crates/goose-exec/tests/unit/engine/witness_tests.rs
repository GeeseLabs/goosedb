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

use std::sync::atomic::Ordering::Relaxed;

use goose_exec::test_utils::ext::*;
use goose_ir::BinaryOp;
use goose_ir::Field;
use goose_ir::TableScanSpec;
use goose_vector::BloomFilter;
use goose_vector::MemoryTableSource;

use super::*;

#[test]
fn repeated_witness_probes_require_headroom_and_density() {
    let mib = 1024 * 1024;
    let keys = 2 * mib;
    let pool = MemoryPool::new(2048 * mib);
    let exact = |keys: usize, probes, pool: Option<&MemoryPool>| {
        repeated_probes_favor_exact(
            keys,
            probes,
            24 * mib,
            BloomFilter::estimated_bytes(keys),
            pool,
        )
    };
    let probes = keys as u64 * 32;
    assert!(exact(keys, probes, Some(&pool)));
    assert!(!exact(keys, keys as u64, Some(&pool)));
    assert!(!exact(keys / 16, probes, Some(&pool)));
    assert!(!exact(keys, probes, None));
    let mut other = MemoryReservation::new(Some(pool.clone()), "other operator");
    other.try_grow(1800 * mib).unwrap();
    assert!(!exact(keys, probes, Some(&pool)));
}

#[test]
fn witness_slots_preserve_zero_extremes_and_collisions_across_growth() {
    let pool = MemoryPool::new(1 << 20);
    let mut charge = MemoryReservation::new(Some(pool.clone()), "witness fixture");
    let mut groups = WitnessGroups::<Extrema>::default();
    let keys = (0..512)
        .map(|i| i * 256 - 65536)
        .chain([0, i64::MIN, i64::MAX]);
    for k in keys.clone() {
        groups.insert(k, pool.limit_bytes(), &mut charge).unwrap();
        groups.get(&k).unwrap().observe(k, k);
    }
    for k in keys {
        let e = groups.get(&k).unwrap();
        assert_eq!((e.minimum.load(Relaxed), e.maximum.load(Relaxed)), (k, k));
    }
    assert_eq!(groups.len(), 514);
    assert_eq!(groups.keys().count(), groups.len());
    assert!(groups.get(&1).is_none());
    assert_eq!(
        charge.bytes(),
        groups.slots.capacity() * size_of::<(i64, Extrema)>()
    );
}

#[test]
fn parallel_candidate_build_preserves_keys_and_releases_failed_reservations() {
    use goose_exec::pool::MorselThreadPool;
    use goose_exec::test_utils::spill_buffer::BatchStream;
    use goose_vector::Vector;

    let _scope = MorselThreadPool::enter_worker(Some(Arc::new(MorselThreadPool::for_worker(2))));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let keys = (0..32768)
        .chain([i64::MIN, i64::MAX])
        .map(ScalarValue::Int64)
        .chain([ScalarValue::Null(DataType::Int64)])
        .collect::<Vec<_>>();
    let batch = RowVector::new(
        schema,
        vec![Vector::from_scalars(&DataType::Int64, &keys).unwrap()],
    )
    .unwrap();
    let batches = BatchStream::from_references(vec![batch.clone(), batch]);
    let spec = goose_exec::test_utils::planner::WitnessFixture {
        left_key: 0,
        right_key: 0,
        left_value: 0,
        right_value: 0,
        comparison: BinaryOp::NotEq,
        witness_rows: 1_000_000,
        candidate_rows: Some(batches.num_rows()),
        candidate_width: 8,
        can_filter_scan: true,
    }
    .build();
    for limit in [5 << 20, 32 << 20] {
        let pool = MemoryPool::new(limit);
        let index = CandidateIndex::create(
            spec,
            None,
            &batches,
            Some(&pool),
            &|| Ok(()),
            OperatorMetrics::new_join(),
        )
        .unwrap();
        assert_eq!(index.is_some(), limit == 32 << 20);
        if let Some(index) = index {
            let WitnessTable::Single(groups) = index.groups else {
                unreachable!()
            };
            assert!(
                (0..32768)
                    .chain([i64::MIN, i64::MAX])
                    .all(|k| groups.get(&k).is_some())
            );
            assert!(groups.get(&-1).is_none());
            assert_eq!(pool.reserved_bytes(), index.charge.bytes());
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn finite_pool_without_scratch_requires_a_candidate_estimate() {
    let config = ExecutionConfig::default();
    let catalog = HashMap::new();
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(MemoryPool::new(8192));
    let mut spec = goose_exec::test_utils::planner::WitnessFixture {
        left_key: 0,
        right_key: 0,
        left_value: 1,
        right_value: 1,
        comparison: BinaryOp::NotEq,
        witness_rows: 4096,
        candidate_rows: None,
        candidate_width: 16,
        can_filter_scan: false,
    }
    .build();
    assert!(!admitted(&spec, &ctx));
    spec.set_candidate_rows(0);
    assert!(admitted(&spec, &ctx));
    spec.set_candidate_rows(usize::MAX);
    assert!(!admitted(&spec, &ctx));
}

#[test]
fn optional_membership_refuses_low_headroom_and_unselective_domains() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
    let table = MemoryTableSource::new("t", schema.clone(), Vec::new());
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let catalog = HashMap::from([("t".into(), Arc::new(table) as Arc<dyn TableSource>)]);
    let config = ExecutionConfig::default();
    let pool = MemoryPool::new(8192);
    let ctx = ExecutionContext::local(&config, &catalog).with_memory_pool(pool.clone());
    let mut index = CandidateIndex {
        spec: goose_exec::test_utils::planner::WitnessFixture {
            left_key: 0,
            right_key: 0,
            left_value: 0,
            right_value: 0,
            comparison: BinaryOp::NotEq,
            witness_rows: 4096,
            candidate_rows: Some(1),
            candidate_width: 16,
            can_filter_scan: true,
        }
        .build(),
        groups: WitnessTable::Single(Default::default()),
        fused: None,
        charge: MemoryReservation::new(Some(pool.clone()), "index"),
        metrics: OperatorMetrics::new_join(),
    };
    let mut index_charge = MemoryReservation::new(None, "test fixture");
    index
        .groups
        .insert(-1, usize::MAX, &mut index_charge)
        .unwrap();
    let mut charge = MemoryReservation::new(Some(pool.clone()), "filter");
    let mut occupied = MemoryReservation::new(Some(pool.clone()), "occupied");
    occupied.try_grow(8161).unwrap();
    assert!(scan_filter_for_plan(&index, &scan, &ctx, &mut charge).is_none());
    assert_eq!(charge.bytes(), 0);
    occupied.shrink(1);
    let filter = scan_filter_for_plan(&index, &scan, &ctx, &mut charge).unwrap();
    assert!(filter.is_exact());
    assert_eq!(filter.allocated_bytes(), 8);
    assert_eq!(charge.bytes(), filter.allocated_bytes());
    drop(filter);
    drop(occupied);
    drop(charge);
    assert_eq!(pool.reserved_bytes(), 0);
    let mut charge = MemoryReservation::new(Some(pool), "filter");
    index.spec.set_witness_rows(1);
    assert!(scan_filter_for_plan(&index, &scan, &ctx, &mut charge).is_none());
    assert_eq!(charge.bytes(), 0);
}

#[test]
fn stacked_witness_fuses_semi_and_anti_in_one_scan_and_preserves_nulls_and_fallback() {
    use goose_ir::Expr;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::Vector;

    use crate::planner::BuildSide;
    use crate::planner::LeftBuild;

    // Candidate rows (k, v, tag):
    // k=1, v=10: witness has (1,10,flag=0), (1,20,flag=0) -> semi(unfiltered, !=) TRUE,
    // anti(flag=1, !=) TRUE -> KEEP k=2, v=10: witness has (2,10,flag=0), (2,20,flag=1)
    // -> semi TRUE, anti FALSE -> DROP k=3, v=10: witness has (3,10,flag=0) only
    // -> semi FALSE, anti TRUE -> DROP k=4, v=10: no witness rows
    // -> semi FALSE, anti TRUE -> DROP k=1, v=10 (duplicate)
    // -> KEEP (preserve duplicates) k=NULL, v=10
    // -> semi FALSE, anti TRUE -> DROP for Semi+Anti, KEEP for Anti+Anti k=1, v=NULL
    // -> semi FALSE, anti TRUE -> DROP for Semi+Anti, KEEP for Anti+Anti
    let cand_schema = Schema::new(vec![
        Field::new("ck", DataType::Int64, true),
        Field::new("cv", DataType::Int64, true),
        Field::new("tag", DataType::Int64, false),
    ]);
    let wit_schema = Schema::new(vec![
        Field::new("wk", DataType::Int64, true),
        Field::new("wv", DataType::Int64, true),
        Field::new("flag", DataType::Int64, false),
    ]);

    let cand_batch = RowVector::new(
        Arc::new(cand_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                    ScalarValue::Int64(4),
                    ScalarValue::Int64(1),
                    ScalarValue::Null(DataType::Int64),
                    ScalarValue::Int64(1),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(10),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &(100..107).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let wit_batch = RowVector::new(
        Arc::new(wit_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(2),
                    ScalarValue::Int64(3),
                    ScalarValue::Null(DataType::Int64),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(20),
                    ScalarValue::Int64(10),
                    ScalarValue::Int64(99),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int64,
                &[
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(1),
                    ScalarValue::Int64(0),
                    ScalarValue::Int64(1),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "cand".to_string(),
        Arc::new(MemoryTableSource::new(
            "cand",
            cand_schema.clone(),
            vec![cand_batch],
        )),
    );
    catalog.insert(
        "wit".to_string(),
        Arc::new(MemoryTableSource::new(
            "wit",
            wit_schema.clone(),
            vec![wit_batch],
        )),
    );

    let flag_gt_0 = Expr::BinaryExpr {
        left: Box::new(col("flag")),
        op: BinaryOp::Gt,
        right: Box::new(lit(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let proj_schema = Schema::new(vec![
        Field::new("wk", DataType::Int64, true),
        Field::new("wv", DataType::Int64, true),
    ]);
    let make_wit_right = |filtered: bool| {
        let mut spec = TableScanSpec::new("wit", wit_schema.clone());
        if filtered {
            spec.filters.push(flag_gt_0.clone());
        }
        let scan = PhysicalPlan::Scan { spec };
        let input = if filtered {
            PhysicalPlan::Filter {
                input: Box::new(scan),
                predicate: flag_gt_0.clone(),
            }
        } else {
            scan
        };
        PhysicalPlan::Project {
            input: Box::new(input),
            exprs: vec![col("wk"), col("wv")],
            schema: proj_schema.clone(),
        }
    };

    let witness_spec = |witness_rows: u64| {
        goose_exec::test_utils::planner::WitnessFixture {
            left_key: 0,
            right_key: 0,
            left_value: 1,
            right_value: 1,
            comparison: BinaryOp::NotEq,
            witness_rows,
            candidate_rows: Some(7),
            candidate_width: 24,
            can_filter_scan: true,
        }
        .build()
    };
    let make_stacked = |inner_jt: JoinType, outer_jt: JoinType, witness_rows: u64| {
        let inner = PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("cand", cand_schema.clone()),
            }),
            right: Box::new(make_wit_right(true)),
            join_type: inner_jt,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: None,
            build_side: BuildSide::Left(LeftBuild::Witness(witness_spec(witness_rows))),
            schema: cand_schema.clone(),
        };
        let out_schema = Schema::new(vec![Field::new("tag", DataType::Int64, false)]);
        PhysicalPlan::HashJoin {
            left: Box::new(inner),
            right: Box::new(make_wit_right(false)),
            join_type: outer_jt,
            on: vec![(col("ck"), col("wk"))],
            null_equals_null: vec![false],
            filter: Some(Expr::BinaryExpr {
                left: Box::new(col("cv")),
                op: BinaryOp::NotEq,
                right: Box::new(col("wv")),
                data_type: DataType::Boolean,
            }),
            output_projection: Some((vec![2], vec![])),
            build_side: BuildSide::Left(LeftBuild::Witness(witness_spec(witness_rows))),
            schema: out_schema,
        }
    };

    let run_tags = |plan: &PhysicalPlan, pool: Option<Arc<MemoryPool>>| -> (Vec<i64>, String) {
        let cfg = ExecutionConfig::default().with_num_drivers(2);
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        if let Some(p) = pool {
            ctx = ctx.with_memory_pool(p);
        }
        let res = run_streaming_pipeline(plan, PipelineSinkKind::Collect, &ctx).unwrap();
        let GlobalSinkResult::Batches(stream) = res.sink_result else {
            panic!("expected batches");
        };
        let mut tags = Vec::new();
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in batch.active_indices() {
                let ScalarValue::Int64(t) = batch.column(0).get_scalar(row) else {
                    panic!("expected tag Int64");
                };
                tags.push(t);
            }
        }
        tags.sort_unstable();
        (tags, res.profile.operator)
    };

    // 1. LeftSemi(unfiltered) over LeftAnti(flag > 0): keeps tags 100 and 104.
    let semi_anti = make_stacked(JoinType::LeftAnti, JoinType::LeftSemi, 1000);
    let (tags, op) = run_tags(&semi_anti, None);
    assert_eq!(tags, vec![100, 104]);
    assert!(op.contains("fused candidate extrema"), "op={op}");

    // 2. Anti over Anti: preserves NULL key (tag 105), NULL value (tag 106), and unmatched (102,
    //    103).
    let anti_anti = make_stacked(JoinType::LeftAnti, JoinType::LeftAnti, 1000);
    let (tags, op) = run_tags(&anti_anti, None);
    assert_eq!(tags, vec![102, 103, 105, 106]);
    assert!(op.contains("fused candidate extrema"), "op={op}");

    // 3. Fallback path (within_ratio = false: witness_rows = 4 < 7 * 4) matches fused exactly.
    let fallback = make_stacked(JoinType::LeftAnti, JoinType::LeftSemi, 4);
    let (fb_tags, fb_op) = run_tags(&fallback, None);
    assert_eq!(fb_tags, vec![100, 104]);
    assert!(!fb_op.contains("fused candidate extrema"), "fb_op={fb_op}");
}

#[test]
fn compact_not_eq_state_matches_single_slot_size_and_handles_int32_stacked_fusion() {
    use goose_ir::Expr;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_vector::Vector;

    use crate::planner::BuildSide;
    use crate::planner::LeftBuild;

    assert_eq!(
        size_of::<(i64, [NotEqState; 2])>(),
        size_of::<(i64, Extrema)>()
    );

    let st = NotEqState::empty();
    assert!(!st.matches(10));
    assert!(!st.matches(i64::MIN));
    assert!(!st.matches(i64::MAX));
    st.observe(10, 10);
    assert!(!st.matches(10));
    assert!(st.matches(20));
    assert!(st.matches(i64::MIN));
    assert!(st.matches(i64::MAX));
    // Duplicate value keeps single-value state.
    st.observe(10, 10);
    assert!(!st.matches(10));
    // Distinct value transitions to MULTIPLE.
    st.observe(20, 20);
    assert!(st.matches(10));
    assert!(st.matches(20));
    assert!(st.matches(i64::MIN));
    assert!(st.matches(i64::MAX));

    // Range with lo < hi transitions directly to MULTIPLE.
    let st_range = NotEqState::empty();
    st_range.observe(5, 7);
    assert!(st_range.matches(5));
    assert!(st_range.matches(7));

    // Int32 witness values automatically select compact_not_eq = true.
    let cand_schema = Schema::new(vec![
        Field::new("ck", DataType::Int32, true),
        Field::new("cv", DataType::Int32, true),
        Field::new("tag", DataType::Int32, false),
    ]);
    let wit_schema = Schema::new(vec![
        Field::new("wk", DataType::Int32, true),
        Field::new("wv", DataType::Int32, true),
        Field::new("flag", DataType::Int32, false),
    ]);
    let cand_batch = RowVector::new(
        Arc::new(cand_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(10),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(100),
                    ScalarValue::Int32(101),
                    ScalarValue::Int32(102),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let wit_batch = RowVector::new(
        Arc::new(wit_schema.clone()),
        vec![
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(3),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(20),
                    ScalarValue::Int32(10),
                    ScalarValue::Int32(20),
                    ScalarValue::Int32(10),
                ],
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Int32,
                &[
                    ScalarValue::Int32(0),
                    ScalarValue::Int32(0),
                    ScalarValue::Int32(0),
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(0),
                ],
            )
            .unwrap(),
        ],
    )
    .unwrap();

    let catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::from([
        (
            "cand32".to_string(),
            Arc::new(MemoryTableSource::new(
                "cand32",
                cand_schema.clone(),
                vec![cand_batch],
            )) as Arc<dyn TableSource>,
        ),
        (
            "wit32".to_string(),
            Arc::new(MemoryTableSource::new(
                "wit32",
                wit_schema.clone(),
                vec![wit_batch],
            )) as Arc<dyn TableSource>,
        ),
    ]);
    let flag_gt_0 = Expr::BinaryExpr {
        left: Box::new(col("flag")),
        op: BinaryOp::Gt,
        right: Box::new(lit(ScalarValue::Int32(0))),
        data_type: DataType::Boolean,
    };
    let make_right = |filtered: bool| {
        let mut spec = TableScanSpec::new("wit32", wit_schema.clone());
        if filtered {
            spec.filters.push(flag_gt_0.clone());
        }
        let scan = PhysicalPlan::Scan { spec };
        if filtered {
            PhysicalPlan::Filter {
                input: Box::new(scan),
                predicate: flag_gt_0.clone(),
            }
        } else {
            scan
        }
    };
    let spec = goose_exec::test_utils::planner::WitnessFixture {
        left_key: 0,
        right_key: 0,
        left_value: 1,
        right_value: 1,
        comparison: BinaryOp::NotEq,
        witness_rows: 1000,
        candidate_rows: Some(3),
        candidate_width: 12,
        can_filter_scan: true,
    }
    .build();
    let inner = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("cand32", cand_schema.clone()),
        }),
        right: Box::new(make_right(true)),
        join_type: JoinType::LeftAnti,
        on: vec![(col("ck"), col("wk"))],
        null_equals_null: vec![false],
        filter: Some(Expr::BinaryExpr {
            left: Box::new(col("cv")),
            op: BinaryOp::NotEq,
            right: Box::new(col("wv")),
            data_type: DataType::Boolean,
        }),
        output_projection: None,
        build_side: BuildSide::Left(LeftBuild::Witness(spec)),
        schema: cand_schema.clone(),
    };
    let outer = PhysicalPlan::HashJoin {
        left: Box::new(inner),
        right: Box::new(make_right(false)),
        join_type: JoinType::LeftSemi,
        on: vec![(col("ck"), col("wk"))],
        null_equals_null: vec![false],
        filter: Some(Expr::BinaryExpr {
            left: Box::new(col("cv")),
            op: BinaryOp::NotEq,
            right: Box::new(col("wv")),
            data_type: DataType::Boolean,
        }),
        output_projection: Some((vec![2], vec![])),
        build_side: BuildSide::Left(LeftBuild::Witness(spec)),
        schema: Schema::new(vec![Field::new("tag", DataType::Int32, false)]),
    };
    let cfg = ExecutionConfig::default().with_num_drivers(2);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let stacked = match_stacked_witness(&outer, spec, &ctx).unwrap();
    assert!(stacked.fused_observe.compact_not_eq);
    let res = run_streaming_pipeline(&outer, PipelineSinkKind::Collect, &ctx).unwrap();
    let GlobalSinkResult::Batches(stream) = res.sink_result else {
        panic!("expected batches");
    };
    let mut tags = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        for row in batch.active_indices() {
            let ScalarValue::Int32(t) = batch.column(0).get_scalar(row) else {
                panic!("expected tag Int32");
            };
            tags.push(t);
        }
    }
    assert_eq!(tags, vec![100]);

    // Shared residual PhysicalPlan::Filter on both stacked witnesses must be preserved
    // (MemoryTableSource does not enforce spec.filters inside read_morsel).
    // With flag > 0 on BOTH joins:
    // - k=1 has no witness rows with flag > 0 -> Semi(wv != 10) is FALSE, Anti(wv != 10) is TRUE.
    // - k=2 has (2, 20, flag=1) -> Semi(wv != 10) is TRUE.
    // Using LeftSemi(inner, flag > 0, !=) + LeftSemi(outer, flag > 0, !=) keeps ONLY k=2 (tag
    // 101), whereas dropping the shared PhysicalPlan::Filter would also leak k=1 (tag
    // 100).
    let shared_inner = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("cand32", cand_schema.clone()),
        }),
        right: Box::new(make_right(true)),
        join_type: JoinType::LeftSemi,
        on: vec![(col("ck"), col("wk"))],
        null_equals_null: vec![false],
        filter: Some(Expr::BinaryExpr {
            left: Box::new(col("cv")),
            op: BinaryOp::NotEq,
            right: Box::new(col("wv")),
            data_type: DataType::Boolean,
        }),
        output_projection: None,
        build_side: BuildSide::Left(LeftBuild::Witness(spec)),
        schema: cand_schema,
    };
    let shared_outer = PhysicalPlan::HashJoin {
        left: Box::new(shared_inner),
        right: Box::new(make_right(true)),
        join_type: JoinType::LeftSemi,
        on: vec![(col("ck"), col("wk"))],
        null_equals_null: vec![false],
        filter: Some(Expr::BinaryExpr {
            left: Box::new(col("cv")),
            op: BinaryOp::NotEq,
            right: Box::new(col("wv")),
            data_type: DataType::Boolean,
        }),
        output_projection: Some((vec![2], vec![])),
        build_side: BuildSide::Left(LeftBuild::Witness(spec)),
        schema: Schema::new(vec![Field::new("tag", DataType::Int32, false)]),
    };
    let shared_stacked = match_stacked_witness(&shared_outer, spec, &ctx).unwrap();
    assert!(matches!(
        shared_stacked.fused_scan,
        PhysicalPlan::Filter { .. }
    ));
    let res = run_streaming_pipeline(&shared_outer, PipelineSinkKind::Collect, &ctx).unwrap();
    let GlobalSinkResult::Batches(stream) = res.sink_result else {
        panic!("expected batches");
    };
    let mut shared_tags = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        for row in batch.active_indices() {
            let ScalarValue::Int32(t) = batch.column(0).get_scalar(row) else {
                panic!("expected tag Int32");
            };
            shared_tags.push(t);
        }
    }
    assert_eq!(shared_tags, vec![101]);
}
