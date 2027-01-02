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

//! Runtime filter publication across committed, worker-local, and advisory filters.

use std::sync::Arc;

use goose_exec::config::ExecutionConfig;
use goose_exec::metrics::ExecutionProfileNode;
use goose_exec::test_utils::ext::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_vector::RowVector;
use goose_vector::RuntimeFilter;
use goose_vector::ScanMorsels;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::engine::ExecutionContext;
use crate::engine::pipeline::PipelineSinkKind;
use crate::engine::pipeline::run_pipeline_with_filters;
use crate::engine::pipeline::source::build_scan_source;
use crate::engine::steps::GlobalSinkResult;
use crate::engine::steps::PipelineSource;
use crate::planner::PhysicalPlan;

#[test]
fn split_file_charges_local_pruning_to_owned_row_groups() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let values: Vec<_> = (0..128).map(ScalarValue::Int64).collect();
    let column = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch = RowVector::new(Arc::new(schema.clone()), vec![column]).unwrap();
    goose_lakehouse::IcebergTableWriter::write_table(dir.path(), &schema, &[batch], None, 32, &[])
        .unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(goose_lakehouse::IcebergTableSource::open("t", dir.path(), None).unwrap());
    // Price each whole row group independently of the workers' split boundaries.
    let (groups, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(None, &[], 32))
        .unwrap();
    assert_eq!(groups.len(), 4);
    let catalog = [("t".to_owned(), source)].into_iter().collect();
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("t", schema),
    };
    let cfg = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_morsel_size(8);
    let mut policy = cfg.stage_split_policy(2);
    policy.worker_ring = vec![21, 22].into();
    policy.all_loopback = true;

    // One file forces split placement. The shared filter skips two groups,
    // leaving one group of four morsels per worker.
    let run = |shard, empty_filter_producer: Option<u64>| {
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        ctx.worker_shard = Some((shard, 2));
        ctx.stage_split_policy = Some(policy.clone());
        let mut filters =
            vec![RuntimeFilter::from_i64_range("v", 64, 127, 0.5).with_producer_join_id(0)];
        if let Some(producer) = empty_filter_producer {
            filters.push(RuntimeFilter::empty("v").with_producer_join_id(producer));
        }
        let result =
            run_pipeline_with_filters(&plan, PipelineSinkKind::Collect, &ctx, filters).unwrap();
        let GlobalSinkResult::Batches(stream) = result.sink_result else {
            panic!("expected batches");
        };
        let mut rows = 0;
        let mut group = None;
        while let Some(batch) = stream.next_batch().unwrap() {
            for row in batch.active_indices() {
                let ScalarValue::Int64(value) = batch.column(0).get_scalar(row) else {
                    panic!("expected an integer");
                };
                let index = value as usize / 32;
                assert_eq!(*group.get_or_insert(index), index);
                rows += 1;
            }
        }
        let expected_rows = if empty_filter_producer.is_some() {
            0
        } else {
            32
        };
        assert_eq!(rows, expected_rows);
        let bytes = group.map_or(0, |index| groups[index].planned_scan_bytes().unwrap());
        assert_eq!(result.profile.metrics.bytes_scanned, bytes);
        (result.profile, bytes)
    };
    for (left, right) in [(Some(1), None), (None, Some(1))] {
        let (mut root, left_bytes) = run(0, left);
        let (other, right_bytes) = run(1, right);
        root.metrics.merge_from(&other.metrics);
        assert!(root.metrics.bytes_scanned > 0);
        assert_eq!(root.metrics.bytes_scanned, left_bytes + right_bytes);
        let profile = goose_exec::ExecutionProfile {
            root: Some(root),
            ..Default::default()
        };
        let text = goose_exec::CardinalityProfile::default().format_tree(&profile, true);
        assert!(
            text.contains("executed_pruned_files=0   executed_pruned_row_groups=3"),
            "{text}"
        );
    }
    // A committed empty domain excludes the file once, before split placement.
    let (mut root, _) = run(0, Some(0));
    let (other, _) = run(1, Some(0));
    root.metrics.merge_from(&other.metrics);
    assert_eq!(root.metrics.bytes_scanned, 0);
    assert_eq!(root.metrics.pruned_files, 1);
    assert_eq!(root.metrics.pruned_row_groups, 0);
}

#[test]
fn mixed_committed_and_worker_local_filters_keep_every_shared_row_once() {
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let mut writer = goose_io::StreamingParquetWriter::new(&path, &schema, 32).unwrap();
    let values: Vec<_> = (0..256).map(ScalarValue::Int64).collect();
    let col = Vector::from_scalars(&DataType::Int64, &values).unwrap();
    let batch = RowVector::new_with_rows(Arc::new(schema.clone()), vec![col], 256).unwrap();
    writer.write_batch(&batch).unwrap();
    writer.finish().unwrap();
    let source: Arc<dyn TableSource> =
        Arc::new(goose_io::ParquetTableSource::open("t", vec![path.clone()]).unwrap());
    let catalog = [("t".to_string(), source.clone())].into_iter().collect();
    let cfg = ExecutionConfig::default().with_morsel_size(8);
    let mut policy = cfg.stage_split_policy(4);
    policy.worker_ring = vec![21, 22, 23, 24].into();
    let spec = TableScanSpec::new("t", schema);
    for has_shared in [true, false] {
        for local_shard in 0..4 {
            let mut rows = Vec::new();
            for shard in 0..4 {
                let mut ctx = ExecutionContext::local(&cfg, &catalog);
                ctx.worker_shard = Some((shard, 4));
                ctx.stage_split_policy = Some(policy.clone());
                let mut filters = Vec::new();
                if shard == local_shard {
                    filters.push(
                        RuntimeFilter::from_i64_range("v", 0, 255, 1.).with_producer_join_id(1),
                    );
                }
                if has_shared {
                    filters.push(
                        RuntimeFilter::from_i64_range("v", 96, 127, 0.125).with_producer_join_id(0),
                    );
                }
                let PipelineSource::Table {
                    morsels: ScanMorsels::Fixed(splits),
                    ..
                } = build_scan_source(&spec, &mut vec![], filters, None, &ctx).unwrap()
                else {
                    panic!("expected a fixed stage scan");
                };
                for split in splits {
                    for batch in source.read_morsel(&split, 32).unwrap() {
                        for row in batch.active_indices() {
                            let ScalarValue::Int64(id) = batch.column(0).get_scalar(row) else {
                                panic!("bad integer")
                            };
                            rows.push(id);
                        }
                    }
                }
            }
            rows.sort_unstable();
            let expected = if has_shared { 96..128 } else { 0..256 };
            assert_eq!(rows, expected.collect::<Vec<_>>());
        }
    }
    let scan = PhysicalPlan::Scan { spec };
    let progress = |plan: &PhysicalPlan, filters, drivers| {
        let mut config = cfg.clone().with_num_drivers(drivers);
        config.scan_byte_budget = goose_vector::ScanByteBudget::tracked_for_host(
            goose_ir::GlobalContext::current(),
            None,
        );
        plan.register_scan_progress(&config.scan_byte_budget, &catalog);
        let ctx = ExecutionContext::local(&config, &catalog);
        run_pipeline_with_filters(plan, PipelineSinkKind::Collect, &ctx, filters).unwrap();
        let (done, total) = config.scan_byte_budget.scan_bytes();
        assert_eq!(Some(done), total);
        (done, config.scan_byte_budget.progress().unwrap())
    };
    let (full, _) = progress(&scan, vec![], 1);
    let (pruned, _) = progress(
        &scan,
        vec![RuntimeFilter::from_i64_range("v", 96, 127, 0.125)],
        1,
    );
    assert!(0 < pruned && pruned < full);
    let early_limit = PhysicalPlan::Limit {
        input: Box::new(scan),
        skip: 0,
        fetch: Some(1),
    };
    assert!(!early_limit.produces_ordered_rows());
    for drivers in [1, 4] {
        let (bytes, (splits, finished, _, _)) = progress(&early_limit, vec![], drivers);
        assert!(splits >= drivers as u64 && finished < splits);
        assert_eq!(bytes, full);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn incoming_advisory_rf_forwards_to_inner_build_and_skips_null_safe_or_outer() {
    use std::collections::HashMap;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let probe_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, true),
        Field::new("pv", DataType::Int64, false),
    ])
    .with_global_ids();
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, false),
    ])
    .with_global_ids();
    let pk_col = goose_ir::col_ref(probe_schema.field(0));
    let bk_col = goose_ir::col_ref(build_schema.field(0));
    let n = 500i64;
    let mut p_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    p_keys.push(ScalarValue::Null(DataType::Int64));
    let p_vals: Vec<ScalarValue> = (0..=n).map(ScalarValue::Int64).collect();
    let mut b_keys: Vec<ScalarValue> = (0..n).map(ScalarValue::Int64).collect();
    b_keys.push(ScalarValue::Null(DataType::Int64));
    let b_vals: Vec<ScalarValue> = (0..=n).map(|i| ScalarValue::Int64(i * 10)).collect();

    let probe_batch = RowVector::new(
        Arc::new(probe_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &p_keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &p_vals).unwrap(),
        ],
    )
    .unwrap();
    let build_batch = RowVector::new(
        Arc::new(build_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &b_keys).unwrap(),
            Vector::from_scalars(&DataType::Int64, &b_vals).unwrap(),
        ],
    )
    .unwrap();
    let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    catalog.insert(
        "probe_t".to_string(),
        Arc::new(MemoryTableSource::new(
            "probe_t",
            probe_schema.clone(),
            vec![probe_batch],
        )),
    );
    catalog.insert(
        "build_t".to_string(),
        Arc::new(MemoryTableSource::new(
            "build_t",
            build_schema.clone(),
            vec![build_batch],
        )),
    );

    let make_join = |join_type: JoinType, null_safe: bool| {
        let mut fields = probe_schema.fields.clone();
        fields.extend(build_schema.fields.clone());
        PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe_t", probe_schema.clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build_t", build_schema.clone()),
            }),
            join_type,
            on: vec![(pk_col.clone(), bk_col.clone())],
            null_equals_null: vec![null_safe],
            filter: None,
            output_projection: None,
            build_side: crate::planner::BuildSide::Right,
            schema: Schema::new(fields.into_vec()),
        }
    };

    let build_pipeline_out = |node: &ExecutionProfileNode| -> u64 {
        fn find_join(node: &ExecutionProfileNode) -> Option<&ExecutionProfileNode> {
            if node.operator.starts_with("HashJoin") {
                return Some(node);
            }
            for child in &node.children {
                if let Some(found) = find_join(child) {
                    return Some(found);
                }
            }
            None
        }
        let join = find_join(node).expect("missing HashJoin profile");
        join.children
            .get(1)
            .expect("missing HashJoin build child profile")
            .metrics
            .rows_out
    };

    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    let incoming = vec![RuntimeFilter::from_i64_range("pk", 10, 19, 0.02).advisory()];

    // 1. Inner join: incoming advisory RF forwards to build_t, pruning its build input to 10 rows.
    let inner_plan = make_join(JoinType::Inner, false);
    let res = run_pipeline_with_filters(
        &inner_plan,
        PipelineSinkKind::Collect,
        &ctx,
        incoming.clone(),
    )
    .unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        10,
        "inner build side should be pruned by forwarded advisory RF"
    );
    let GlobalSinkResult::Batches(stream) = res.sink_result else {
        panic!("expected batches");
    };
    let mut out_rows = 0usize;
    while let Some(batch) = stream.next_batch().unwrap() {
        out_rows += batch.active_rows();
    }
    assert_eq!(out_rows, 10);

    // 2. Null-safe Inner join (IS NOT DISTINCT FROM): must NOT forward non-null advisory RF.
    let null_safe_plan = make_join(JoinType::Inner, true);
    let res = run_pipeline_with_filters(
        &null_safe_plan,
        PipelineSinkKind::Collect,
        &ctx,
        incoming.clone(),
    )
    .unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        (n + 1) as u64,
        "null-safe join must not forward advisory RF to build side"
    );

    // 3. Full outer join: must NOT forward advisory RF to build side (unmatched build rows stay).
    let full_plan = make_join(JoinType::Full, false);
    let res =
        run_pipeline_with_filters(&full_plan, PipelineSinkKind::Collect, &ctx, incoming).unwrap();
    assert_eq!(
        build_pipeline_out(&res.profile),
        (n + 1) as u64,
        "full outer join must not forward advisory RF to build side"
    );
}

#[test]
fn left_build_reuses_only_a_completed_inner_domain_and_preserves_unmatched_rows() {
    use goose_ir::BinaryOp;
    use goose_ir::Expr;
    use goose_ir::JoinType;
    use goose_vector::MemoryTableSource;

    let mut catalog = std::collections::HashMap::new();
    let path = std::env::temp_dir().join(format!("{}.parquet", goose_io::new_run_id()));
    let mut scan = |name: &str, keys: Vec<i64>| {
        let schema = Schema::new(vec![Field::new(name, DataType::Int64, true)]).with_global_ids();
        let values: Vec<_> = keys.into_iter().map(ScalarValue::Int64).collect();
        let batch = RowVector::new(
            Arc::new(schema.clone()),
            vec![Vector::from_scalars(&DataType::Int64, &values).unwrap()],
        )
        .unwrap();
        let source: Arc<dyn TableSource> = if name == "dk" {
            let mut writer = goose_io::StreamingParquetWriter::new(&path, &schema, 32).unwrap();
            writer.write_batch(&batch).unwrap();
            writer.finish().unwrap();
            Arc::new(goose_io::ParquetTableSource::open(name, vec![path.clone()]).unwrap())
        } else {
            Arc::new(MemoryTableSource::new(name, schema.clone(), vec![batch]))
        };
        catalog.insert(name.to_owned(), source);
        TableScanSpec::new(name, schema)
    };
    let fact = scan("fk", vec![0, 1, 2]);
    let mut dimension = scan("dk", (0..512).collect());
    dimension.filters.push(Expr::BinaryExpr {
        left: Box::new(goose_ir::col_ref(dimension.schema.field(0))),
        op: BinaryOp::Lt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(2))),
        data_type: DataType::Boolean,
    });
    let detail = scan("rk", std::iter::once(0).chain(2..512).chain([0]).collect());
    let cfg = ExecutionConfig::default()
        .with_num_drivers(2)
        .with_morsel_size(64);
    let ctx = ExecutionContext::local(&cfg, &catalog);
    for (producer_null_safe, consumer_null_safe, expected_build) in
        [(false, false, 2), (true, false, 512), (false, true, 512)]
    {
        let join = |left: PhysicalPlan, spec: TableScanSpec, ty, null_safe| {
            let fk_col = goose_ir::col_ref(left.schema().field(0));
            let rhs_col = goose_ir::col_ref(spec.schema.field(0));
            let mut fields = left.schema().fields;
            fields.extend(spec.schema.fields.clone());
            PhysicalPlan::HashJoin {
                left: Box::new(left),
                right: Box::new(PhysicalPlan::Scan { spec }),
                join_type: ty,
                on: vec![(fk_col, rhs_col)],
                null_equals_null: vec![null_safe],
                filter: None,
                output_projection: None,
                build_side: crate::planner::BuildSide::Right,
                schema: Schema::new(fields.into_vec()),
            }
        };
        let inner = join(
            PhysicalPlan::Scan { spec: fact.clone() },
            dimension.clone(),
            JoinType::Inner,
            producer_null_safe,
        );
        let plan = join(inner, detail.clone(), JoinType::Left, consumer_null_safe);
        let (out, prof) = crate::engine::execute_node(&plan, &ctx, &mut None).unwrap();
        assert_eq!(
            prof.children[1].metrics.rows_out, expected_build,
            "{prof:?}"
        );
        let mut rows = Vec::new();
        for batch in out {
            for i in 0..batch.num_rows {
                rows.push((batch.columns[0].is_null(i), batch.columns[2].is_null(i)));
            }
        }
        rows.sort_unstable();
        assert_eq!(rows, [(false, false), (false, false), (false, true)]);
    }
    std::fs::remove_file(path).unwrap();
}

#[test]
fn distributed_split_scan_preserves_total_bytes_for_partial_or_overhead_sources() {
    use goose_vector::CustomMorsel;
    use goose_vector::IoMorsel;
    use goose_vector::ScanPlanStats;

    #[derive(Debug, Clone)]
    struct WeightedSplit(Option<u64>);

    impl CustomMorsel for WeightedSplit {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn planned_scan_bytes(&self) -> Option<u64> {
            self.0
        }

        fn locality_key(&self) -> Option<&str> {
            Some("split-file")
        }
    }

    struct SplitBytesSource {
        schema: Schema,
        weights: Vec<Option<u64>>,
        total_bytes: u64,
        from_ranges: bool,
    }

    impl TableSource for SplitBytesSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            "split_bytes"
        }

        fn schema(&self) -> &Schema {
            &self.schema
        }

        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(self.total_bytes)
        }

        fn split_scan_bytes_from_ranges(&self) -> bool {
            self.from_ranges
        }

        fn plan_morsels(
            &self,
            _req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
            let morsels = self
                .weights
                .iter()
                .map(|w| IoMorsel::Custom(Arc::new(WeightedSplit(*w))))
                .collect();
            Ok((
                morsels,
                ScanPlanStats {
                    bytes_scanned: self.total_bytes,
                    ..Default::default()
                },
            ))
        }

        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
            Ok(vec![])
        }
    }

    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let cfg = ExecutionConfig::default().with_morsel_size(8);
    let cases = [
        // Partial range weights with opt-in range accounting: must fall back to 100.
        (vec![None, Some(40)], 100_u64, true),
        (vec![Some(40), None], 100_u64, true),
        // Partial range weights on non-opt-in source: must still aggregate to 100.
        (vec![None, Some(40)], 100_u64, false),
        // Header overhead excluded from range weights (e.g. CSV): aggregate must stay 100.
        (vec![Some(40), Some(40)], 100_u64, false),
    ];
    for (weights, total_bytes, from_ranges) in cases {
        let source: Arc<dyn TableSource> = Arc::new(SplitBytesSource {
            schema: schema.clone(),
            weights: weights.clone(),
            total_bytes,
            from_ranges,
        });
        let catalog = [("split_bytes".to_string(), source)].into_iter().collect();
        let spec = TableScanSpec::new("split_bytes", schema.clone());
        let plan = PhysicalPlan::Scan { spec };
        let run = |worker_shard| {
            let mut ctx = ExecutionContext::local(&cfg, &catalog);
            ctx.worker_shard = worker_shard;
            run_pipeline_with_filters(&plan, PipelineSinkKind::Collect, &ctx, vec![])
                .unwrap()
                .profile
        };
        assert_eq!(
            run(None).metrics.bytes_scanned,
            total_bytes,
            "local weights={weights:?}"
        );
        assert_eq!(
            run(Some((0, 1))).metrics.bytes_scanned,
            total_bytes,
            "single-worker weights={weights:?}"
        );
        let mut root = run(Some((0, 2)));
        let other = run(Some((1, 2)));
        root.metrics.merge_from(&other.metrics);
        assert_eq!(
            root.metrics.bytes_scanned, total_bytes,
            "split weights={weights:?}"
        );
    }

    // Columnar source where partial page pruning shrinks range weights below the
    // whole-row-group total (`40 < 100`), and an empty filter rejects all ranges (`0`):
    // local, single-worker, whole-file, and split modes must all report the same bytes.
    struct PagePrunedColumnarSource {
        schema: Schema,
        whole_files: bool,
        whole_file_assignments: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl TableSource for PagePrunedColumnarSource {
        fn as_any(&self) -> &dyn std::any::Any {
            self
        }

        fn name(&self) -> &str {
            "page_pruned"
        }

        fn schema(&self) -> &Schema {
            &self.schema
        }

        fn estimated_size_bytes(&self) -> Option<u64> {
            Some(100)
        }

        fn prefers_cache_affinity(&self) -> bool {
            true
        }

        fn supports_unprojected_filters(&self) -> bool {
            true
        }

        fn split_scan_bytes_from_ranges(&self) -> bool {
            true
        }

        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), goose_vector::IoError> {
            if req
                .runtime_filters
                .iter()
                .any(|rf| matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty))
            {
                return Ok((vec![], ScanPlanStats::default()));
            }
            Ok((
                vec![IoMorsel::Custom(Arc::new(WeightedSplit(Some(40))))],
                ScanPlanStats {
                    bytes_scanned: 100,
                    ..Default::default()
                },
            ))
        }

        fn plan_worker_files(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
            _shared_filters: usize,
            assign: &mut goose_vector::source::FileOwners<'_>,
        ) -> exn::Result<Option<(Vec<IoMorsel>, ScanPlanStats)>, goose_vector::IoError> {
            if !self.whole_files {
                return Ok(None);
            }
            let Some(owners) = assign(&[("part-0.parquet", 50), ("part-1.parquet", 50)]) else {
                return Ok(None);
            };
            self.whole_file_assignments
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if req
                .runtime_filters
                .iter()
                .any(|rf| matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty))
            {
                return Ok(Some((vec![], ScanPlanStats::default())));
            }
            let owned = owners.iter().filter(|&&own| own).count();
            let morsels = (0..owned)
                .map(|_| IoMorsel::Custom(Arc::new(WeightedSplit(Some(20)))))
                .collect();
            Ok(Some((
                morsels,
                ScanPlanStats {
                    bytes_scanned: (owned as u64) * 50,
                    ..Default::default()
                },
            )))
        }

        fn read_morsel(
            &self,
            _morsel: &IoMorsel,
            _batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, goose_vector::IoError> {
            Ok(vec![])
        }
    }

    let mut policy = cfg.stage_split_policy(2);
    policy.worker_ring = vec![21, 22].into();
    policy.all_loopback = true;
    let whole_file_assignments = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let run_pruned = |whole_files, worker_shard, with_policy, with_local_empty| {
        let source: Arc<dyn TableSource> = Arc::new(PagePrunedColumnarSource {
            schema: schema.clone(),
            whole_files,
            whole_file_assignments: Arc::clone(&whole_file_assignments),
        });
        let catalog = [("page_pruned".to_string(), source)].into_iter().collect();
        let spec = TableScanSpec::new("page_pruned", schema.clone());
        let plan = PhysicalPlan::Scan { spec };
        let mut ctx = ExecutionContext::local(&cfg, &catalog);
        ctx.worker_shard = worker_shard;
        if with_policy {
            ctx.stage_split_policy = Some(policy.clone());
        }
        let mut filters =
            vec![RuntimeFilter::from_i64_range("v", 0, 63, 0.5).with_producer_join_id(0)];
        if with_local_empty {
            filters.push(RuntimeFilter::empty("v").with_producer_join_id(1));
        }
        let profile = run_pipeline_with_filters(&plan, PipelineSinkKind::Collect, &ctx, filters)
            .unwrap()
            .profile;
        assert!(
            profile.operator.starts_with("MorselScanExec"),
            "{}",
            profile.operator
        );
        profile
    };

    for (with_local_empty, expected) in [(false, 40_u64), (true, 0_u64)] {
        assert_eq!(
            run_pruned(false, None, false, with_local_empty)
                .metrics
                .bytes_scanned,
            expected,
            "local with_local_empty={with_local_empty}"
        );
        assert_eq!(
            run_pruned(false, Some((0, 1)), false, with_local_empty)
                .metrics
                .bytes_scanned,
            expected,
            "single-worker with_local_empty={with_local_empty}"
        );

        let mut split_root = run_pruned(false, Some((0, 2)), true, with_local_empty);
        let split_other = run_pruned(false, Some((1, 2)), true, with_local_empty);
        split_root.metrics.merge_from(&split_other.metrics);
        assert_eq!(
            split_root.metrics.bytes_scanned, expected,
            "two-worker split with_local_empty={with_local_empty}"
        );

        let before = whole_file_assignments.load(std::sync::atomic::Ordering::Relaxed);
        let mut whole_root = run_pruned(true, Some((0, 2)), true, with_local_empty);
        let whole_other = run_pruned(true, Some((1, 2)), true, with_local_empty);
        assert_eq!(
            whole_file_assignments.load(std::sync::atomic::Ordering::Relaxed) - before,
            2,
            "expected whole-file placement on both shards"
        );
        whole_root.metrics.merge_from(&whole_other.metrics);
        assert_eq!(
            whole_root.metrics.bytes_scanned, expected,
            "whole-file placement with_local_empty={with_local_empty}"
        );
    }
}
