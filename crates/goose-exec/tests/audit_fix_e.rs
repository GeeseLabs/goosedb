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
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_exec::PhysicalPlan;
use goose_exec::execute_physical_plan;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_test_utils::run_slt_str;
use goose_vector::IoError;
use goose_vector::IoMorsel;
use goose_vector::MemoryTableSource;
use goose_vector::RowVector;
use goose_vector::ScanPlanStats;
use goose_vector::TableSource;
use goose_vector::Vector;

#[test]
fn distinct_branches_share_each_input_group_key() {
    let config = ExecutionConfig::default()
        .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 2 });
    run_slt_str(
        &mut SessionContext::with_config(config),
        "query IIT rowsort
         SELECT COUNT(DISTINCT x), COUNT(*), MAX(UUID()) <> MAX(UUID())
         FROM (VALUES (1), (2)) t(x) GROUP BY UUID()
         ----
         1 1 true
         1 1 true",
        "volatile grouping",
    )
    .unwrap();
}

#[test]
fn volatile_filters_use_independent_masks() {
    let context = goose_ir::GlobalContext::isolated()
        .simulation(goose_ir::runtime::SimRuntime::from_seed(7))
        .build();
    let _entered = context.enter();
    run_slt_str(
        &mut SessionContext::new(),
        "query T
         SELECT COUNT(*) > 0 FROM (
           SELECT COUNT(*) FILTER (WHERE RANDOM() < 0.5) AS first_count,
                  COUNT(*) FILTER (WHERE RANDOM() < 0.5) AS second_count
           FROM generate_series(1, 128) t(x) GROUP BY x
         ) counts WHERE first_count <> second_count
         ----
         true",
        "volatile filters",
    )
    .unwrap();
}

#[test]
fn aggregate_arguments_keep_signed_zero() {
    run_slt_str(
        &mut SessionContext::new(),
        "query RR
         SELECT MIN(1e0/0e0), MIN(1e0/-0e0)
         ----
         inf -inf",
        "signed zeros",
    )
    .unwrap();
}

#[test]
fn unbounded_range_endpoints_include_nulls() {
    run_slt_str(
        &mut SessionContext::new(),
        "query IIII nosort
         SELECT COUNT(*) OVER (ORDER BY k NULLS FIRST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING),
                COUNT(*) OVER (ORDER BY k NULLS LAST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING),
                COUNT(*) OVER (ORDER BY k NULLS LAST RANGE BETWEEN UNBOUNDED PRECEDING AND 1 FOLLOWING),
                COUNT(*) OVER (ORDER BY k NULLS FIRST RANGE BETWEEN 1 PRECEDING AND UNBOUNDED FOLLOWING)
         FROM (VALUES (NULL), (1), (3)) t(k) ORDER BY k NULLS FIRST
         ----
         1 1 3 3
         2 3 1 2
         3 2 2 1",
        "range offsets",
    )
    .unwrap();
}

#[test]
fn ilike_preserves_wildcards_and_escape_case() {
    run_slt_str(
        &mut SessionContext::new(),
        "query TTTT
         SELECT 'a' ILIKE 'a' ESCAPE 'A', 'İ' NOT ILIKE '_', 'ΟΣ' ILIKE '%Σ', NULL ILIKE '_'
         ----
         true true true NULL

         query T nosort
         SELECT s ILIKE p ESCAPE e FROM (VALUES
           ('a','a','A'), ('%','A%','A'), ('A','AA','A'), ('İ','_',''),
           ('İ','__',''), ('ΟΣ','%Σ',''), ('a.b','A_B','!'),
           ('_', '._', '.'), ('%', 'İ%', 'İ')) t(s,p,e)
         ----
         true
         true
         true
         false
         true
         true
         true
         true
         true",
        "ilike",
    )
    .unwrap();
}

struct StreamingSource {
    input: MemoryTableSource,
    emitted: AtomicUsize,
    cancelled: AtomicBool,
}

impl TableSource for StreamingSource {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }

    fn name(&self) -> &str {
        self.input.name()
    }

    fn schema(&self) -> &Schema {
        self.input.schema()
    }

    fn estimated_size_bytes(&self) -> Option<u64> {
        None
    }

    fn plan_morsels(
        &self,
        projection: Option<&[usize]>,
        filters: &[Expr],
        size: usize,
    ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
        self.input.plan_morsels(projection, filters, size)
    }

    fn read_morsel(&self, _: &IoMorsel, _: usize) -> exn::Result<Vec<RowVector>, IoError> {
        unreachable!("expected streaming scan")
    }

    fn read_morsel_streaming(
        &self,
        morsel: &IoMorsel,
        size: usize,
        _: usize,
        emit: &mut dyn FnMut(RowVector) -> exn::Result<bool, IoError>,
    ) -> exn::Result<(), IoError> {
        let batch = self.input.read_morsel(morsel, size)?.pop().unwrap();
        for _ in 0..100 {
            self.emitted.fetch_add(1, Ordering::Relaxed);
            if !emit(batch.clone())? {
                break;
            }
            self.cancelled.store(true, Ordering::Release);
        }
        Ok(())
    }
}

fn streaming_source() -> Arc<StreamingSource> {
    let schema = Schema::new(vec![Field::new("v", DataType::Int64, false)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(ScalarValue::Int64(42), 1)],
    )
    .unwrap();
    Arc::new(StreamingSource {
        input: MemoryTableSource::new("streamed", schema, vec![batch]),
        emitted: AtomicUsize::new(0),
        cancelled: AtomicBool::new(false),
    })
}

#[test]
fn limit_stops_the_streaming_callback_after_one_batch() {
    let source = streaming_source();
    let mut ctx = SessionContext::new();
    ctx.register_table("streamed", source.clone());
    run_slt_str(
        &mut ctx,
        "query I\nSELECT v FROM streamed LIMIT 1\n----\n42",
        "limit",
    )
    .unwrap();
    assert_eq!(source.emitted.load(Ordering::Relaxed), 1);
}

#[test]
fn streaming_callback_checks_cancellation_between_batches() {
    let source = streaming_source();
    let mut session = SessionContext::new();
    session.register_table("streamed", source.clone());
    let plan = PhysicalPlan::Scan {
        spec: TableScanSpec::new("streamed", source.schema().clone()),
    };
    let pool = MemoryPool::new(1 << 20);
    let ctx = ExecutionContext::local(session.config(), session.catalog())
        .with_cancelled(&source.cancelled)
        .with_memory_pool(pool.clone());
    let error = execute_physical_plan(&plan, &ctx).unwrap_err();
    assert_eq!(error.code, ErrorCode::Cancelled);
    assert_eq!(source.emitted.load(Ordering::Relaxed), 2);
    assert_eq!(pool.reserved_bytes(), 0);
}
