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

//! Operator identities and measurements are stable across scheduling and fusion.

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue::Int64;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::TableScanSpec;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_test_kit::fixtures::batches_to_rows;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::TableSource;
use goose_vector::Vector;

use super::tile_oracle::Catalog;
use super::tile_oracle::group;

#[test]
fn profile_owns_the_build_groups_scan_and_sort_scratch_across_drivers() {
    use goose_exec::ProfileOperatorKind as Kind;
    let fact = Schema::from_fields([
        Field::non_null("key", DataType::Int64),
        Field::non_null("value", DataType::Int64),
    ])
    .with_global_ids();
    let dim = Schema::from_fields([
        Field::non_null("id", DataType::Int64),
        Field::non_null("bucket", DataType::Int64),
    ])
    .with_global_ids();
    let rows = (0..131_073).map(|i| Int64(i % 1024)).collect::<Vec<_>>();
    let column = Vector::from_scalars(&DataType::Int64, &rows).unwrap();
    let data = RowVector::new(Arc::new(fact.clone()), vec![column.clone(), column]).unwrap();
    let tables: Catalog = HashMap::from([(
        "fact".to_owned(),
        Arc::new(MemoryTableSource::new("fact", fact.clone(), vec![data])) as Arc<dyn TableSource>,
    )]);
    let scan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("fact", fact.clone()),
    };
    let join = PhysicalPlan::HashJoin {
        left: Box::new(PhysicalPlan::Filter {
            input: Box::new(scan),
            predicate: col_ref(fact.field(1)).gt(lit(0_i64)),
        }),
        right: Box::new(PhysicalPlan::Values {
            schema: dim.clone(),
            rows: (0..1024).map(|i| vec![Int64(i), Int64(i % 73)]).collect(),
        }),
        build_side: Default::default(),
        join_type: JoinType::Inner,
        on: vec![(col_ref(fact.field(0)), col_ref(dim.field(0)))],
        null_equals_null: vec![false],
        filter: None,
        schema: fact.merge(&dim),
        output_projection: None,
    };
    let agg = group(join, col_ref(dim.field(1)), col_ref(fact.field(1)));
    let sort = SortExpr::new(col_ref(agg.schema().field(1)), true, false);
    for (drivers, top) in [(1, false), (3, true)] {
        let plan = if top {
            PhysicalPlan::TopN {
                input: Box::new(agg.clone()),
                exprs: vec![sort.clone()],
                fetch: 5,
            }
        } else {
            PhysicalPlan::Sort {
                input: Box::new(agg.clone()),
                exprs: vec![sort.clone()],
            }
        };
        let config = ExecutionConfig::default()
            .with_host(goose_ir::GlobalContext::builder_from_host().build())
            .with_num_drivers(drivers)
            .with_batch_size(4096);
        let pool = MemoryPool::new(128 << 20);
        let mut ctx = ExecutionContext::local(&config, &tables).with_memory_pool(pool.clone());
        let dir = tempfile::tempdir().unwrap();
        ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(
            dir.path().to_path_buf(),
        )));
        let (out, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(batches_to_rows(&out).len(), if top { 5 } else { 73 });
        assert_eq!(pool.reserved_bytes(), 0);
        let root = profile.root.as_ref().unwrap();
        let owners = root.sum_metric(|node| {
            if matches!(
                node.kind,
                Kind::Scan { .. } | Kind::HashJoin | Kind::HashAgg(_) | Kind::TopN | Kind::Sort
            ) {
                assert!(
                    node.metrics.peak_reserved_bytes > 0,
                    "missing watermark on {}: {}",
                    node.operator,
                    profile.format_tree()
                );
                assert!(node.metrics.peak_reserved_bytes <= profile.peak_memory_bytes);
                1
            } else {
                0
            }
        });
        assert_eq!(owners, 4);
        for id in [0, 1, 2, 4] {
            let op = profile.operator(goose_ir::PlanId::new(id)).unwrap();
            let phase = op
                .metrics
                .phases
                .as_deref()
                .unwrap_or_else(|| panic!("no phase on {}", op.operator));
            assert!(phase.wall_time_ns > 0, "{phase:?}");
            if ctx
                .config
                .host
                .as_ref()
                .and_then(|host| host.thread_cpu_time_ns())
                .is_some()
            {
                assert!(phase.self_cpu_ns.is_some(), "{phase:?}");
            }
            if id == 2 {
                assert_eq!(phase.build_cpu_ns, phase.self_cpu_ns);
                assert!(
                    phase.probe_cpu_ns.is_none(),
                    "fused probe must not be reported as exact"
                );
            }
            if id == 1 && phase.self_cpu_ns.is_some() {
                assert!(phase.finalize_cpu_ns.is_some(), "{phase:?}");
            }
        }
        // The build opens first. Its identity still follows the entire
        // probe subtree, including Filter when it is fused with the join.
        let mut rows_by_id = Vec::new();
        let mut next = 0_u32;
        plan.visit(&mut |_| {
            let id = goose_ir::PlanId::new(next);
            let node = profile.operator(id).unwrap_or_else(|| {
                panic!("missing {id}: {compact}", compact = profile.format_tree())
            });
            assert_eq!(node.metrics.plan_id, Some(id));
            rows_by_id.push(node.metrics.rows_out);
            next += 1;
        });
        assert_eq!(
            rows_by_id,
            [if top { 5 } else { 73 }, 73, 130944, 130944, 131073, 1024]
        );
        let join_id = goose_ir::PlanId::new(2);
        let filter_id = goose_ir::PlanId::new(3);
        let pipeline = profile
            .pipelines
            .iter()
            .find(|p| p.operator_ids.contains(&join_id))
            .unwrap();
        assert!(
            pipeline.operator_ids.starts_with(&[filter_id, join_id]),
            "{pipeline:?}"
        );
        assert_eq!(pipeline.input_rows, 131_073);
        assert!(pipeline.num_blocks >= 1);
        assert!(pipeline.num_phys_regs > 0);
        assert!(pipeline.driver_scratch_bytes >= usize::from(pipeline.num_phys_regs) * 64 * 8);
        assert!(pipeline.compute_wall_ns > 0);
        assert!(pipeline.sampled_tiles > 0);
        assert_eq!(pipeline.sampled_tiles, pipeline.tiles.div_ceil(64));
        let mut sampled = 0;
        for &id in &pipeline.operator_ids {
            let m = &profile.operator(id).unwrap().metrics;
            assert_eq!(m.pipeline_id, Some(pipeline.id));
            sampled += m.sampled_fused_cpu_ns.unwrap_or_default();
        }
        if pipeline.compute_cpu_ns != 0 {
            assert_eq!(sampled, pipeline.compute_cpu_ns);
        }
        let text = goose_exec::CardinalityProfile::default().format_tree(&profile, false);
        assert!(
            text.contains("Pipeline ") && text.contains("sampled fused CPU"),
            "{text}"
        );
        if profile
            .operator(join_id)
            .unwrap()
            .metrics
            .phases
            .as_ref()
            .unwrap()
            .build_cpu_ns
            .is_some()
        {
            for label in ["Source CPU", "Build CPU", "Finalize CPU", "Merge CPU"] {
                assert!(text.contains(label), "{text}");
            }
            assert!(!text.contains("Probe CPU"), "{text}");
        }
        // Reuse the stage twice. Worker-local IDs and CPU weights must
        // follow the new occurrence, even with an empty peer.
        let mut remote = goose_exec::ExecutionProfile {
            exchange_profiles: HashMap::from([(2, root.clone()), (3, root.clone())]),
            ..Default::default()
        };
        let terminal = *pipeline.operator_ids.last().unwrap();
        let snapshot = profile.operator(terminal).unwrap().metrics.clone();
        let mut merged = snapshot.clone();
        let empty = goose_exec::metrics::MetricsSnapshot {
            pipeline: Some(Box::default()),
            ..Default::default()
        };
        merged.merge_from(&empty);
        assert_eq!(
            merged.pipeline.as_ref().unwrap().cpu_observed,
            pipeline.cpu_observed
        );
        remote.index_exchange_profiles();
        remote.index_exchange_profiles();
        assert_eq!(remote.pipelines.len(), 2 * profile.pipelines.len());
        for segment in &remote.pipelines {
            for &id in &segment.operator_ids {
                let op = remote.operator(id).unwrap();
                assert_eq!(op.metrics.pipeline_id, Some(segment.id));
            }
        }
        // A VALUES source may also own its materialized build input.
        let charged = root.sum_metric(|n| u64::from(n.metrics.peak_reserved_bytes != 0)) as usize;
        let compact = profile.format_tree();
        assert_eq!(
            compact
                .lines()
                .skip(1)
                .filter(|line| line.contains("peak_reserved_bytes="))
                .count(),
            charged,
            "{compact}"
        );
        for verbose in [false, true] {
            let text = goose_exec::CardinalityProfile::default().format_tree(&profile, verbose);
            assert_eq!(
                text.lines()
                    .filter(|line| line
                        .trim_start_matches([' ', '│'])
                        .starts_with("peak reserved "))
                    .count(),
                charged,
                "{text}"
            );
        }
    }
}

#[test]
fn membership_maintains_the_mark_and_filter_occurrences() {
    use goose_exec::FastPath;
    use goose_exec::FastPathSet;
    use goose_ir::PlanId;
    let lhs = Schema::from_fields([Field::non_null("probe", DataType::Int64)]).with_global_ids();
    let rhs = Schema::from_fields([Field::non_null("member", DataType::Int64)]).with_global_ids();
    let mark = Schema::from_fields([Field::nullable("flag", DataType::Boolean)]).with_global_ids();
    let plan = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::HashJoin {
            left: Box::new(PhysicalPlan::Values {
                schema: lhs.clone(),
                rows: (0..129).map(|n| vec![Int64(n)]).collect(),
            }),
            right: Box::new(PhysicalPlan::Values {
                schema: rhs.clone(),
                rows: vec![vec![Int64(2)], vec![Int64(100)]],
            }),
            join_type: JoinType::LeftMarkIn,
            build_side: Default::default(),
            on: vec![(col_ref(lhs.field(0)), col_ref(rhs.field(0)))],
            null_equals_null: vec![false],
            schema: lhs.merge(&mark),
            filter: None,
            output_projection: None,
        }),
        predicate: goose_ir::unary(goose_ir::UnaryOp::Not, col_ref(mark.field(0))),
    };
    let tables = Catalog::new();
    for disabled in [
        FastPathSet::default(),
        FastPathSet::default().with(FastPath::JoinNotInFused),
    ] {
        let mut cfg = ExecutionConfig::default()
            .with_disabled_fast_paths(disabled)
            .with_batch_size(64);
        cfg.num_drivers = 1;
        let ctx =
            ExecutionContext::local(&cfg, &tables).with_memory_pool(MemoryPool::new(16 << 20));
        let (rows, profile) = execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(batches_to_rows(&rows).len(), 127);
        for (i, expected) in [127, 129, 129, 2].into_iter().enumerate() {
            let node = profile
                .operator(PlanId::new(i as u32))
                .unwrap_or_else(|| panic!("missing occurrence {i}: {}", profile.format_tree()));
            assert_eq!(node.metrics.rows_out, expected, "{}", profile.format_tree());
        }
        assert_eq!(
            profile.operator(PlanId::new(0)).unwrap().metrics.rows_in,
            129
        );
        assert_eq!(
            profile.operator(PlanId::new(1)).unwrap().metrics.rows_in,
            131
        );
    }
}
