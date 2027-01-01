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
