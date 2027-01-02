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

//! Internal hooks re-exported exclusively under the `test-utils` feature for
//! unit tests in `tests/unit.rs`. Default production builds never compile this
//! module.

use std::sync::Arc;

use goose_ir::Expr;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::ExecError;
use crate::MemoryReservation;
use crate::spill_arbiter::SpillConsumer;
use crate::spill_arbiter::SpillWork;

impl SpillConsumer for parking_lot::Mutex<MemoryReservation> {
    fn reclaimable_bytes(&self) -> usize {
        self.lock().releasable_charge()
    }

    fn spill(&self, _work: &mut SpillWork) -> exn::Result<usize, ExecError> {
        let mut reservation = self.lock();
        let freed = reservation.releasable_charge();
        reservation.clear();
        Ok(freed)
    }
}

mod ext_exec;
pub mod ext {
    pub use crate::test_utils::config::ExecutionConfigTestExt;
    pub use crate::test_utils::expr_compile::CompiledProgramTestExt;
    pub use crate::test_utils::expr_compile::ExprCompilerTestExt;
    pub use crate::test_utils::ext_exec::*;
    pub use crate::test_utils::global::ExecGlobalContextTestExt;
    pub use crate::test_utils::memory_pool::MemoryPoolTestExt;
    pub use crate::test_utils::memory_pool::MemoryReservationTestExt;
    pub use crate::test_utils::metrics::CardinalityProfileTestExt;
    pub use crate::test_utils::metrics::tails::BucketSummaryTestExt;
    pub use crate::test_utils::metrics::tails::DistributionTestExt;
    pub use crate::test_utils::metrics::tails::TaskStageTestExt;
    pub use crate::test_utils::pool::DriverBlockTestExt;
    pub use crate::test_utils::pool::DriverSignalTestExt;
    pub use crate::test_utils::pool::DriverTicketTestExt;
    pub use crate::test_utils::pool::MorselThreadPoolTestExt;
}

pub mod config {
    pub use crate::config::*;
    use crate::test_utils::*;

    pub trait ExecutionConfigTestExt {
        fn target_morsel_bytes(&self) -> usize;
        fn stage_split_policy(&self, num_participants: usize) -> crate::stage::StageSplitPolicy;
        fn effective_morsel_size(
            &self,
            schema: &Schema,
            projection: Option<&[usize]>,
            has_filters: bool,
        ) -> usize;
    }

    impl ExecutionConfigTestExt for ExecutionConfig {
        fn target_morsel_bytes(&self) -> usize {
            self.target_morsel_bytes()
        }

        fn stage_split_policy(&self, num_participants: usize) -> crate::stage::StageSplitPolicy {
            self.stage_split_policy(num_participants)
        }

        fn effective_morsel_size(
            &self,
            schema: &Schema,
            projection: Option<&[usize]>,
            has_filters: bool,
        ) -> usize {
            self.effective_morsel_size(schema, projection, has_filters)
        }
    }
}

pub mod expr_compile {
    pub use crate::expr_compile::cache::*;
    pub use crate::expr_compile::*;
    use crate::test_utils::*;

    pub mod dag {
        pub use crate::expr_compile::dag::*;
    }
    pub mod matchers {
        pub use crate::expr_compile::matchers::*;
    }
    pub mod prepare {
        pub use crate::expr_compile::prepare::*;
    }

    pub fn eval_expr(
        expr: &goose_ir::Expr,
        batch: &goose_vector::RowVector,
    ) -> exn::Result<goose_vector::Vector, crate::ExecError> {
        crate::expr_compile::ExprCompiler::eval_expr(expr, batch)
    }

    pub fn eval_expr_with_active(
        expr: &goose_ir::Expr,
        batch: &goose_vector::RowVector,
        active: Option<&goose_vector::SelectivityVector>,
    ) -> exn::Result<goose_vector::Vector, crate::ExecError> {
        crate::expr_compile::ExprCompiler::eval_expr_with_active(expr, batch, active)
    }

    pub fn eval_filter(
        expr: &goose_ir::Expr,
        batch: &goose_vector::RowVector,
    ) -> exn::Result<goose_vector::SelectivityVector, crate::ExecError> {
        crate::expr_compile::ExprCompiler::eval_filter(expr, batch)
    }

    pub fn eval_filter_with_active(
        expr: &goose_ir::Expr,
        batch: &goose_vector::RowVector,
        active: Option<&goose_vector::SelectivityVector>,
    ) -> exn::Result<goose_vector::SelectivityVector, crate::ExecError> {
        crate::expr_compile::ExprCompiler::eval_filter_with_active(expr, batch, active)
    }

    pub trait ExprCompilerTestExt {
        fn compile_unspecialized(
            exprs: &[Expr],
            schema: Arc<Schema>,
        ) -> exn::Result<CompiledProgram, ExecError>;
    }

    impl ExprCompilerTestExt for ExprCompiler {
        fn compile_unspecialized(
            exprs: &[Expr],
            schema: Arc<Schema>,
        ) -> exn::Result<CompiledProgram, ExecError> {
            ExprCompiler::compile_unspecialized(exprs, schema)
        }
    }

    pub trait CompiledProgramTestExt: Sized {
        fn matches_batch_schema(&self, batch: &RowVector) -> bool;
        fn try_eval_one_trusted(
            &self,
            batch: &RowVector,
            active: Option<&SelectivityVector>,
        ) -> Option<exn::Result<Vector, ExecError>>;
        fn bound_slots_ref(&self) -> &[crate::expr_compile::prepare::BoundSlot];
        fn decimal_bound_slots_ref(&self) -> &[(usize, u8)];
        fn block_ref(&self) -> &Arc<crate::expr_compile::dag::DagBlock>;
    }

    impl CompiledProgramTestExt for CompiledProgram {
        fn matches_batch_schema(&self, batch: &RowVector) -> bool {
            self.matches_batch_schema(batch)
        }

        fn try_eval_one_trusted(
            &self,
            batch: &RowVector,
            active: Option<&SelectivityVector>,
        ) -> Option<exn::Result<Vector, ExecError>> {
            self.try_eval_one_trusted(batch, active)
        }

        fn bound_slots_ref(&self) -> &[crate::expr_compile::prepare::BoundSlot] {
            self.bound_slots_ref()
        }

        fn decimal_bound_slots_ref(&self) -> &[(usize, u8)] {
            self.decimal_bound_slots_ref()
        }

        fn block_ref(&self) -> &Arc<crate::expr_compile::dag::DagBlock> {
            self.block_ref()
        }
    }
}

pub mod flow {
    pub use crate::flow::*;

    pub fn enter_op(
        metrics: &crate::metrics::OperatorMetrics,
    ) -> Option<goose_vector::ThreadFlowOpGuard> {
        crate::flow::enter_op(metrics)
    }

    pub struct ThreadHeatSample<'a> {
        pub id: String,
        pub cpu_busy: f64,
        pub op: Option<&'a str>,
    }

    pub struct ThreadCpuTracker(crate::flow::ThreadCpuTracker);

    impl ThreadCpuTracker {
        pub fn new() -> Self {
            Self(crate::flow::ThreadCpuTracker::new())
        }

        pub fn compute<'a>(
            &mut self,
            t_ns: u64,
            snapshots: Option<Vec<goose_vector::ThreadCpuSnapshot>>,
            nodes: &'a [FlowPlanNode],
        ) -> Vec<ThreadHeatSample<'a>> {
            self.0
                .compute(t_ns, snapshots, nodes)
                .into_iter()
                .map(|s| ThreadHeatSample {
                    id: s.id,
                    cpu_busy: s.cpu_busy,
                    op: s.op,
                })
                .collect()
        }
    }

    impl Default for ThreadCpuTracker {
        fn default() -> Self {
            Self::new()
        }
    }
}

pub mod global {
    pub use crate::global::*;

    pub trait ExecGlobalContextTestExt {
        fn has_morsel_pool(&self) -> bool;
    }

    impl ExecGlobalContextTestExt for crate::ExecGlobalContext {
        fn has_morsel_pool(&self) -> bool {
            self.has_morsel_pool()
        }
    }
}

pub mod memory_pool {
    use std::sync::Arc;

    use goose_vector::RowVector;

    use crate::ExecError;
    pub use crate::memory_pool::*;
    use crate::spill_arbiter::SpillArbiter;

    pub fn estimate_batches_bytes(batches: &[RowVector]) -> usize {
        crate::memory_pool::estimate_batches_bytes(batches)
    }

    pub fn spill_partitions(volume: usize, pool: Option<&MemoryPool>) -> usize {
        crate::memory_pool::spill_partitions(volume, pool)
    }

    pub fn compute_scan_slot_bytes(
        target_bytes: usize,
        limit_bytes: usize,
        available_bytes: usize,
        effective_drivers: usize,
        scan_width: usize,
        batch_size: usize,
        deferred: bool,
    ) -> (usize, usize) {
        crate::engine::pipeline::compute_scan_slot_bytes(
            target_bytes,
            limit_bytes,
            available_bytes,
            effective_drivers,
            scan_width,
            batch_size,
            deferred,
        )
    }

    pub use crate::engine::pipeline::ScanHeadroomInput;

    pub fn compute_scan_headroom_and_rows(input: ScanHeadroomInput) -> (usize, usize) {
        crate::engine::pipeline::compute_scan_headroom_and_rows(input)
    }

    pub trait MemoryPoolTestExt {
        fn for_operator(self: &Arc<Self>, metrics: &Arc<crate::OperatorMetrics>) -> Arc<Self>;
        fn spill_arbiter_ref(&self) -> &Arc<SpillArbiter>;
        fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self>;
        fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self>;
        fn child_with_arbiter(
            self: &Arc<Self>,
            limit_bytes: usize,
            arbiter: Arc<SpillArbiter>,
        ) -> Arc<Self>;
        fn available_bytes(&self) -> usize;
        fn enter_eval_memory_scope(
            self: &Arc<Self>,
        ) -> Option<goose_vector::eval_memory::EvalMemoryScope>;
        fn live_slab_count(&self) -> usize;
        fn reservation_max_quantum(&self) -> usize;
    }

    impl MemoryPoolTestExt for MemoryPool {
        fn for_operator(self: &Arc<Self>, metrics: &Arc<crate::OperatorMetrics>) -> Arc<Self> {
            MemoryPool::for_operator(self, metrics)
        }

        fn spill_arbiter_ref(&self) -> &Arc<SpillArbiter> {
            &self.spill_arbiter
        }

        fn for_execution(parent: Option<&Arc<Self>>, limit: Option<usize>) -> Arc<Self> {
            MemoryPool::for_execution(parent, limit)
        }

        fn child(self: &Arc<Self>, limit_bytes: usize) -> Arc<Self> {
            self.child(limit_bytes)
        }

        fn child_with_arbiter(
            self: &Arc<Self>,
            limit_bytes: usize,
            arbiter: Arc<SpillArbiter>,
        ) -> Arc<Self> {
            self.child_with_arbiter(limit_bytes, arbiter)
        }

        fn available_bytes(&self) -> usize {
            self.available_bytes()
        }

        fn enter_eval_memory_scope(
            self: &Arc<Self>,
        ) -> Option<goose_vector::eval_memory::EvalMemoryScope> {
            self.enter_eval_memory_scope()
        }

        fn live_slab_count(&self) -> usize {
            self.live_slab_count()
        }

        fn reservation_max_quantum(&self) -> usize {
            self.reservation_max_quantum()
        }
    }

    pub trait MemoryReservationTestExt {
        fn releasable_charge(&self) -> usize;
        fn slack_bytes(&self) -> usize;
        fn exclusive_bytes(&self) -> usize;
        fn pool(&self) -> Option<&Arc<MemoryPool>>;
        fn sync_shared_slabs(&mut self, next: SharedSlabs) -> exn::Result<(), ExecError>;
        fn resize_state(&mut self, private: usize, next: SharedSlabs)
        -> exn::Result<(), ExecError>;
        fn charge_batch(
            &mut self,
            private: usize,
            slabs: SharedSlabs,
            donor: Option<&mut Self>,
        ) -> exn::Result<(), ExecError>;
        fn charge_batch_with_exclusive(
            &mut self,
            private: usize,
            exclusive: usize,
            slabs: SharedSlabs,
            donor: Option<&mut Self>,
        ) -> exn::Result<(), ExecError>;
        fn promote_exclusive_slabs(
            &mut self,
            batch: &goose_vector::RowVector,
        ) -> exn::Result<(), ExecError>;
        fn shrink_to(&mut self, private: usize, live_slabs: SharedSlabs);
        fn clear(&mut self);
    }

    impl MemoryReservationTestExt for MemoryReservation {
        fn releasable_charge(&self) -> usize {
            self.releasable_charge()
        }

        fn slack_bytes(&self) -> usize {
            self.slack_bytes()
        }

        fn exclusive_bytes(&self) -> usize {
            self.exclusive_bytes()
        }

        fn pool(&self) -> Option<&Arc<MemoryPool>> {
            self.pool()
        }

        fn sync_shared_slabs(&mut self, next: SharedSlabs) -> exn::Result<(), ExecError> {
            self.sync_shared_slabs(next)
        }

        fn resize_state(
            &mut self,
            private: usize,
            next: SharedSlabs,
        ) -> exn::Result<(), ExecError> {
            self.resize_state(private, next)
        }

        fn charge_batch(
            &mut self,
            private: usize,
            slabs: SharedSlabs,
            donor: Option<&mut Self>,
        ) -> exn::Result<(), ExecError> {
            self.charge_batch(private, slabs, donor)
        }

        fn charge_batch_with_exclusive(
            &mut self,
            private: usize,
            exclusive: usize,
            slabs: SharedSlabs,
            donor: Option<&mut Self>,
        ) -> exn::Result<(), ExecError> {
            self.charge_batch_with_exclusive(private, exclusive, slabs, donor)
        }

        fn promote_exclusive_slabs(
            &mut self,
            batch: &goose_vector::RowVector,
        ) -> exn::Result<(), ExecError> {
            self.promote_exclusive_slabs(batch)
        }

        fn shrink_to(&mut self, private: usize, live_slabs: SharedSlabs) {
            self.shrink_to(private, live_slabs);
        }

        fn clear(&mut self) {
            self.clear();
        }
    }
}

pub mod metrics {
    pub use crate::metrics::*;

    pub trait CardinalityProfileTestExt: Sized {
        fn pushed_filters_len(&self) -> usize;
        fn with_result_rows(estimate: goose_ir::stats::Estimate<f64>) -> Self;
    }

    impl CardinalityProfileTestExt for CardinalityProfile {
        fn pushed_filters_len(&self) -> usize {
            self.pushed_filters_len()
        }

        fn with_result_rows(estimate: goose_ir::stats::Estimate<f64>) -> Self {
            CardinalityProfile::with_result_rows(estimate)
        }
    }

    pub mod analysis_tree {
        pub use crate::metrics::analysis_tree::*;
    }
    pub mod cardinality {
        pub use crate::metrics::cardinality::*;
    }
    pub mod shuffle {
        pub use crate::metrics::shuffle::*;

        pub const MAX_PEERS: usize = crate::metrics::shuffle::MAX_PEERS;

        pub struct PeerCountersHandle(crate::metrics::shuffle::PeerCounters);

        #[derive(Default)]
        pub struct ShuffleRecorder(crate::metrics::shuffle::ShuffleRecorder);

        impl ShuffleRecorder {
            pub fn peer(&self, edge: ShuffleEdge) -> PeerCountersHandle {
                PeerCountersHandle(self.0.peer(edge))
            }

            pub fn snapshot(&self) -> ShuffleProfile {
                self.0.snapshot()
            }
        }

        pub fn record(peer: &PeerCountersHandle, values: &[(ShuffleMetric, u64)]) {
            crate::metrics::shuffle::record(&peer.0, values);
        }
    }
    pub mod tails {
        pub use crate::metrics::tails::*;

        pub const KEEP: usize = crate::metrics::tails::KEEP;
        pub const DETAIL: usize = crate::metrics::tails::DETAIL;

        pub fn partition(
            wall: u64,
            path: Option<goose_ir::task_path::Sample>,
        ) -> ([u64; 6], goose_ir::task_path::RestBreakdown) {
            crate::metrics::tails::partition(wall, path)
        }

        pub trait DistributionTestExt {
            fn add(&mut self, x: u64);
        }

        impl DistributionTestExt for Distribution {
            fn add(&mut self, x: u64) {
                self.add(x);
            }
        }

        pub trait TaskStageTestExt {
            fn record(&mut self, attempt: Attempt, detail: bool);
        }

        impl TaskStageTestExt for TaskStage {
            fn record(&mut self, attempt: Attempt, detail: bool) {
                self.record(attempt, detail);
            }
        }

        pub trait BucketSummaryTestExt: Sized {
            fn new(rows: &[u64], bytes: &[u64]) -> Self;
        }

        impl BucketSummaryTestExt for BucketSummary {
            fn new(rows: &[u64], bytes: &[u64]) -> Self {
                BucketSummary::new(rows, bytes)
            }
        }
    }
}

pub mod morsel {
    pub use crate::pool::morsel::*;
}

pub mod operators {
    pub use crate::operators::*;

    pub mod asof_join {
        pub use crate::operators::asof_join::*;
    }
    pub mod distinct {
        pub use crate::operators::distinct::*;
    }
    pub mod exchange {
        pub use crate::expr_compile::cache::*;
        pub use crate::operators::exchange::*;

        pub fn partition_batch(
            batch: goose_vector::RowVector,
            partitioning: &goose_ir::Partitioning,
            num_partitions: usize,
            rr_counter: &std::sync::atomic::AtomicUsize,
        ) -> exn::Result<Vec<(usize, goose_vector::RowVector)>, crate::ExecError> {
            crate::operators::exchange::partition_batch(
                batch,
                partitioning,
                num_partitions,
                rr_counter,
            )
        }
    }
    pub mod expand {
        pub use crate::operators::expand::*;
    }
    pub mod filter {
        pub use crate::operators::filter::*;
    }
    pub mod hash_agg {
        pub use crate::operators::hash_agg::adaptive::AdaptiveState;
        pub use crate::operators::hash_agg::adaptive::DriverAggState;
        pub use crate::operators::hash_agg::exec::HashAggExec;
        pub use crate::operators::hash_agg::exec::Ingest;
        pub use crate::operators::hash_agg::numeric::WideDecimal;
        pub use crate::operators::hash_agg::slot::RollupPruneSpec;
        pub use crate::operators::hash_agg::slot::columnar::ColumnarAccs;
        pub use crate::operators::hash_agg::slot::scalar::AggSlot;
        pub use crate::operators::hash_agg::slot::scalar::DecimalAverage;
        pub use crate::operators::hash_agg::slot::spec::AggSpec;
        pub use crate::operators::hash_agg::table::GenericAggTable;
        pub use crate::operators::hash_agg::*;

        pub fn decode_dict_column(
            column: &goose_vector::Vector,
            labels: &goose_vector::Vector,
        ) -> exn::Result<goose_vector::Vector, crate::ExecError> {
            crate::operators::hash_agg::decode_dict_column(column, labels)
        }

        pub mod adaptive {
            pub use crate::operators::hash_agg::adaptive::*;
        }
        pub mod count_distinct {
            pub use crate::operators::hash_agg::count_distinct::*;
        }
        pub mod exec {
            pub use crate::operators::hash_agg::exec::*;
        }
        pub mod extended {
            pub use crate::operators::hash_agg::extended::*;
        }
        pub mod filtered {
            pub use crate::operators::hash_agg::filtered::*;

            pub fn same_fixed_point_operand(left: &goose_ir::Expr, right: &goose_ir::Expr) -> bool {
                crate::operators::hash_agg::filtered::same_fixed_point_operand(left, right)
            }

            pub fn adjusted_decimal_product(
                operands: [&goose_ir::Expr; 2],
                previous: [Option<&goose_vector::Vector>; 2],
                output: &goose_ir::DataType,
                batch: &goose_vector::RowVector,
                active: Option<&goose_vector::SelectivityVector>,
            ) -> Option<goose_vector::Vector> {
                crate::operators::hash_agg::filtered::adjusted_decimal_product(
                    operands, previous, output, batch, active,
                )
            }
        }
        pub mod index_budget {
            pub use crate::operators::hash_agg::index_budget::*;
        }
        pub mod moments {
            pub use crate::operators::hash_agg::moments::*;
        }
        pub mod numeric {
            pub use crate::operators::hash_agg::numeric::wide_decimal::SUM_OVERFLOW;
            pub use crate::operators::hash_agg::numeric::wide_decimal::SUM_VALID;
            pub use crate::operators::hash_agg::numeric::*;
        }
        pub mod ordered {
            pub use crate::operators::hash_agg::ordered::*;
        }
        pub mod packed {
            pub use crate::operators::hash_agg::packed::*;
        }
        pub mod perfect {
            pub use crate::operators::hash_agg::perfect::*;
        }
        pub mod rollup {
            pub use crate::operators::hash_agg::rollup::exec::*;
        }
        pub mod shared {
            pub use crate::operators::hash_agg::shared::*;
        }
        pub mod slot {
            pub use crate::operators::hash_agg::slot::columnar::ColumnarAccs;
            pub use crate::operators::hash_agg::slot::scalar::AggSlot;
            pub use crate::operators::hash_agg::slot::scalar::DecimalAverage;
            pub use crate::operators::hash_agg::slot::typed::TypedAccCol;
            pub use crate::operators::hash_agg::slot::*;

            pub mod scalar {
                pub use crate::operators::hash_agg::slot::scalar::*;
            }
            pub mod typed {
                pub use crate::operators::hash_agg::slot::typed::*;
            }
            pub mod update {
                pub use crate::operators::hash_agg::slot::update::*;
            }
        }
        pub mod spill {
            pub use crate::operators::hash_agg::spill::*;
        }
        pub mod table {
            pub use crate::operators::hash_agg::table::*;

            pub mod arena {
                pub use crate::operators::hash_agg::table::arena::*;
            }
        }
    }
    pub mod ie_join {
        pub use crate::operators::ie_join::*;
    }
    pub mod hash_join {
        pub use crate::operators::hash_join::assemble::take_with_null_sentinel;
        pub use crate::operators::hash_join::build::ExactRfTarget;
        pub use crate::operators::hash_join::build::HashJoinBuildSpec;
        pub use crate::operators::hash_join::build::InputCharge;
        pub use crate::operators::hash_join::table::*;
        pub use crate::operators::hash_join::*;

        pub mod build {
            pub use crate::operators::hash_join::build::*;
        }
        pub mod filter {
            pub use crate::operators::hash_join::advisory::*;
            pub use crate::operators::hash_join::filter::*;
        }
        pub mod lookup {
            pub use crate::operators::hash_join::lookup::*;
        }
        pub mod probe {
            pub use crate::operators::hash_join::probe::*;
        }
        pub mod spill {
            pub use crate::operators::hash_join::spill::*;
        }
    }
    pub mod ordering {
        pub use crate::operators::ordering::*;

        pub fn concat_batches(
            schema: std::sync::Arc<goose_ir::Schema>,
            batches: &[goose_vector::RowVector],
            drivers: usize,
        ) -> exn::Result<goose_vector::RowVector, crate::ExecError> {
            crate::operators::ordering::concat_batches(schema, batches, drivers)
        }

        pub fn sort_row_indices<T: Copy + Send + Sync>(
            rows: &mut [T],
            drivers: usize,
            cmp: impl Fn(&T, &T) -> std::cmp::Ordering + Sync,
        ) {
            crate::operators::ordering::sort_row_indices(rows, drivers, cmp);
        }

        pub fn compare_scalars_with_sort(
            a: &goose_ir::ScalarValue,
            b: &goose_ir::ScalarValue,
            s: &goose_ir::SortExpr,
        ) -> std::cmp::Ordering {
            crate::operators::ordering::compare_scalars_with_sort(a, b, s)
        }

        pub fn comparator<'a>(
            keys: &'a [goose_vector::FlatVector],
            specs: &[goose_ir::SortExpr],
        ) -> Box<dyn Fn(usize, usize) -> std::cmp::Ordering + Sync + Send + 'a> {
            crate::operators::ordering::comparator(keys, specs)
        }
    }
    pub mod project {
        pub use crate::operators::project::*;

        /// Exercise the installed lane projection directly.
        pub fn eval_lane_outputs(
            project: &ProjectOp,
            batch: &goose_vector::RowVector,
        ) -> Option<exn::Result<Vec<goose_vector::Vector>, crate::ExecError>> {
            project.lane_project.get()?.as_ref()?.try_eval(batch)
        }
    }
    pub mod sort {
        pub use crate::operators::ordering::compare_vector_row_to_scalar;
        pub use crate::operators::sort::cutoff::TopNCutoff;
        pub use crate::operators::sort::heap_topn::HEAP_SLOT;
        pub use crate::operators::sort::heap_topn::HeapItem;
        pub use crate::operators::sort::heap_topn::LocalTopNState;
        pub use crate::operators::sort::heap_topn::heap_candidate_bytes;
        pub use crate::operators::sort::heap_topn::merge_topn_states;
        pub use crate::operators::sort::heap_topn::sort_candidates;
        pub use crate::operators::sort::heap_topn::topn_batch_workspace;
        pub use crate::operators::sort::merge::FinishSortParams;
        pub use crate::operators::sort::merge::LocalSortState;
        pub use crate::operators::sort::merge::SortOutput;
        pub use crate::operators::sort::merge::finish_sort_states;
        pub use crate::operators::sort::programs::SortPrograms;
        pub use crate::operators::sort::*;

        pub fn compare_scalars_with_sort(
            a: &goose_ir::ScalarValue,
            b: &goose_ir::ScalarValue,
            s: &goose_ir::SortExpr,
        ) -> std::cmp::Ordering {
            crate::operators::ordering::compare_scalars_with_sort(a, b, s)
        }

        pub fn sort_batches_parallel(
            batches: Vec<goose_vector::RowVector>,
            schema: std::sync::Arc<goose_ir::Schema>,
            sort_exprs: &[goose_ir::SortExpr],
            batch_size: usize,
            drivers: usize,
            output: std::ops::Range<usize>,
        ) -> exn::Result<Vec<goose_vector::RowVector>, crate::ExecError> {
            crate::operators::sort::sort_batches_parallel(
                batches, schema, sort_exprs, batch_size, drivers, output,
            )
        }

        pub fn spill_slice(
            batch: &goose_vector::RowVector,
            start: usize,
            len: usize,
            pool: Option<&std::sync::Arc<crate::MemoryPool>>,
        ) -> exn::Result<(goose_vector::RowVector, crate::MemoryReservation), crate::ExecError>
        {
            crate::operators::sort::spill_slice(batch, start, len, pool)
        }

        pub fn count_fallible_ops(expr: &goose_ir::Expr, schema: &goose_ir::Schema) -> usize {
            crate::operators::sort::count_fallible_ops(expr, schema)
        }

        pub fn compact_dictionary_columns(
            batch: &goose_vector::RowVector,
            active: Option<&goose_vector::SelectivityVector>,
            referenced: &[bool],
            scratch: &mut crate::MemoryReservation,
            seen: &mut goose_ir::hash::TableSet<usize>,
            added_ids: Option<&mut Vec<usize>>,
        ) -> exn::Result<goose_vector::RowVector, crate::ExecError> {
            crate::operators::sort::compact_dictionary_columns(
                batch, active, referenced, scratch, seen, added_ids,
            )
        }

        pub fn descriptor_bytes(ty: &goose_ir::DataType, len: usize) -> usize {
            crate::operators::sort::descriptor_bytes(ty, len)
        }

        pub fn input_allocations(
            batch: &goose_vector::RowVector,
        ) -> goose_ir::hash::TableSet<usize> {
            crate::operators::sort::input_allocations(batch)
        }

        pub mod cutoff {
            pub use crate::operators::sort::cutoff::*;
        }
        pub mod merge {
            pub use crate::operators::sort::merge::*;
        }
        pub mod merge_ranges {
            pub use crate::operators::sort::merge_ranges::*;
        }
    }
    pub mod subquery_join {
        pub use crate::operators::subquery_join::exec::*;
    }
    pub mod unnest {
        pub use crate::operators::unnest::*;
    }
    pub mod window {
        pub use crate::operators::window::*;

        pub mod frames {
            pub use crate::operators::window::frames::*;
        }
        pub mod keys {
            pub use crate::operators::window::keys::*;
        }
        pub mod spill {
            pub use crate::operators::window::spill::ordered::ValueCursor;
            pub use crate::operators::window::spill::ordered::input_allocations;
            pub use crate::operators::window::spill::runs::RunWriter;
            pub use crate::operators::window::spill::runs::WindowPartitionWriters;
            pub use crate::operators::window::spill::runs::materialize_rows;
            pub use crate::operators::window::spill::runs::sort_spill_reader_streaming;
            pub use crate::operators::window::spill::*;

            pub mod extrema {
                pub use crate::operators::window::spill::extrema::*;
            }
            pub mod runs {
                pub use crate::operators::window::spill::runs::*;
            }
        }
        pub mod unordered {
            pub use crate::operators::window::unordered::*;
        }
    }
    pub mod witness {
        pub use crate::operators::witness::*;
    }
    pub mod witness_groups {
        pub use crate::operators::witness_groups::*;
    }
}

pub mod pool {
    pub use crate::pool::*;
    use crate::test_utils::*;

    pub fn current_pipeline_driver() -> Option<(usize, usize)> {
        crate::pool::current_pipeline_driver()
    }

    pub mod credit {
        pub use crate::pool::credit::*;
    }
    pub mod profiling {
        pub use crate::pool::profiling::*;
    }
    pub mod sim {
        pub use crate::pool::sim::*;
    }

    #[derive(Clone)]
    pub struct DetachedScopeFixture(crate::pool::DetachedScopeFixture);

    impl DetachedScopeFixture {
        pub fn new(remaining: usize, in_flight: usize) -> Self {
            Self(crate::pool::DetachedScopeFixture::new(remaining, in_flight))
        }

        pub fn push_ready(&self, drivers: &[usize]) {
            self.0.push_ready(drivers);
        }

        pub fn unwind_scope_completion(&self) {
            self.0.unwind_scope_completion();
        }

        pub fn unwind_claim_settlement(&self) {
            self.0.unwind_claim_settlement();
        }

        pub fn notify_done_cv(&self) -> bool {
            self.0.notify_done_cv()
        }

        pub fn completion_state(&self) -> (bool, usize, usize) {
            self.0.completion_state()
        }

        pub fn queue_state(&self) -> (bool, bool, usize) {
            self.0.queue_state()
        }

        pub fn run_claim(&self, driver: usize, nested: bool) {
            self.0.run_claim(driver, nested);
        }
    }

    pub struct NodePoolGuard {
        _scope: crate::pool::NodePoolScope,
    }

    pub trait DriverBlockTestExt {
        fn wait_local(&self);
    }

    impl DriverBlockTestExt for DriverBlock {
        fn wait_local(&self) {
            self.wait_local();
        }
    }

    pub trait DriverSignalTestExt {
        fn generation(&self) -> u64;
        fn notify(&self);
    }

    impl DriverSignalTestExt for DriverSignal {
        fn generation(&self) -> u64 {
            self.generation()
        }

        fn notify(&self) {
            self.notify();
        }
    }

    pub trait DriverTicketTestExt: Sized {
        fn new(signal: &Arc<DriverSignal>, observed: u64) -> Self;
    }

    impl DriverTicketTestExt for DriverTicket {
        fn new(signal: &Arc<DriverSignal>, observed: u64) -> Self {
            DriverTicket::new(signal, observed)
        }
    }

    pub trait MorselThreadPoolTestExt: Sized {
        fn new(num_workers: usize) -> Self;
        fn for_worker(threads: usize) -> Self;
        fn enter_worker(pool: Option<Arc<Self>>) -> NodePoolGuard;
        fn effective_workers(rows: usize, work_units_per_row: usize, max_drivers: usize) -> usize;
        fn map<T: Send + Sync>(
            &self,
            count: usize,
            drivers: usize,
            f: impl Fn(usize) -> T + Sync,
        ) -> Vec<T>;
        fn worker_usage(&self) -> Vec<crate::pool::profiling::DriverUsage>;
        fn simulates(&self, runtime: &Arc<goose_ir::runtime::SimRuntime>) -> bool;
    }

    impl MorselThreadPoolTestExt for MorselThreadPool {
        fn new(num_workers: usize) -> Self {
            MorselThreadPool::new(num_workers)
        }

        fn for_worker(threads: usize) -> Self {
            MorselThreadPool::for_worker(threads)
        }

        fn enter_worker(pool: Option<Arc<Self>>) -> NodePoolGuard {
            NodePoolGuard {
                _scope: MorselThreadPool::enter_worker(pool),
            }
        }

        fn effective_workers(rows: usize, work_units_per_row: usize, max_drivers: usize) -> usize {
            MorselThreadPool::effective_workers(rows, work_units_per_row, max_drivers)
        }

        fn map<T: Send + Sync>(
            &self,
            count: usize,
            drivers: usize,
            f: impl Fn(usize) -> T + Sync,
        ) -> Vec<T> {
            self.map(count, drivers, f)
        }

        fn worker_usage(&self) -> Vec<crate::pool::profiling::DriverUsage> {
            self.worker_usage()
        }

        fn simulates(&self, runtime: &Arc<goose_ir::runtime::SimRuntime>) -> bool {
            self.simulates(runtime)
        }
    }
}

pub mod primitives {
    pub use crate::engine::grouping::sink::AggregateOutcome;

    pub mod compact {
        pub use crate::primitives::compact::*;
    }
    pub mod hash {
        pub use crate::primitives::hash::*;
    }
    pub mod key_pack {
        pub use crate::primitives::key_pack::*;
    }
    pub mod lane_ir {
        pub use crate::primitives::lane_ir::*;

        pub fn aggregate_plan(
            agg: &std::sync::Arc<crate::operators::hash_agg::HashAggExec>,
            schema: &goose_ir::Schema,
        ) -> Option<std::sync::Arc<crate::primitives::pipeline::FusedAggPlan>> {
            crate::primitives::pipeline::FusedAggPlan::try_compile(
                agg,
                schema,
                &mut Vec::new(),
                0,
                crate::pool::try_active_driver_host(),
            )
        }

        /// Lowers `expr` through `LaneLowerer::with_host_calls()` (asserting 100% lowering with
        /// zero fallback) and evaluates it directly via `LaneProjectEval` / `LaneProgram`.
        pub fn eval_lane_expr_host(
            expr: &goose_ir::Expr,
            batch: &goose_vector::RowVector,
        ) -> exn::Result<goose_vector::Vector, crate::ExecError> {
            let compiled = crate::expr_compile::ExprCompiler::compile_one(expr, &batch.schema)?;
            let out_dt = compiled.output_types()[0].clone();
            let mut lowerer = LaneLowerer::new(&batch.schema).with_host_calls();
            let lowered = lowerer
                .lower_checked(&batch.schema, None, &compiled)
                .expect("LaneLowerer::with_host_calls must cover every bound expression");
            let program = lowerer.finish();

            let n = batch.num_rows;
            if n == 0 {
                return Ok(goose_vector::Vector::new_null(out_dt, 0));
            }
            let view = crate::primitives::span::HostBatchView::with_selection(
                batch,
                Some(&program.used_cols),
                batch.selection.as_ref(),
            )
            .expect("HostBatchView covers span columns");
            let mut mat =
                crate::primitives::lane_ir::materializer::LaneMaterializer::try_with_capacity(
                    &out_dt, n,
                )?;
            if let Some(sel_indices) = view.sel_slice() {
                mat.pad_sparse_init(n, sel_indices.len() < n);
            }
            let mut regs = TileRegisterFile::for_program(&program);
            let mut vecs = TileVecFile::for_program(&program);
            let offsets = std::array::from_fn::<_, TILE_LANES, _>(|i| i as u8);
            if let Some(sel_indices) = view.sel_slice() {
                let active_n = sel_indices.len();
                let mut base = 0usize;
                while base < active_n {
                    let tile_len = (active_n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let mut host = TileHostEnv {
                        batch,
                        vecs: &mut vecs,
                    };
                    // SAFETY: `view` borrows live spans and selection indices for `0..active_n`.
                    let out = unsafe {
                        eval_tile_masked_with_host(
                            &program,
                            view.cols_slice(),
                            &mut [],
                            TileSlice {
                                sel: Some(sel_indices),
                                base_idx: base,
                                tile_len,
                                active_mask: full_mask,
                            },
                            &mut regs,
                            Some(&mut host),
                        )
                    };
                    if out.error_mask != 0 {
                        let err = out
                            .sql_error_with_host(&program, &regs, Some(&mut vecs))
                            .unwrap_or_else(|| exn::Exn::new(out.error_kind.into_exec_error()));
                        vecs.clear_tile();
                        return Err(err);
                    }
                    let tile_view = crate::primitives::lane_ir::operators::TileRegView {
                        program: &program,
                        regs: &regs,
                        vecs: Some(&vecs),
                    };
                    mat.write_sparse_tile(
                        sel_indices,
                        base,
                        tile_len,
                        full_mask,
                        tile_view,
                        lowered.reg,
                    )?;
                    vecs.clear_tile();
                    base += tile_len;
                }
            } else {
                let mut base = 0usize;
                while base < n {
                    let tile_len = (n - base).min(TILE_LANES);
                    let full_mask = tile_mask_for_len(tile_len);
                    let mut host = TileHostEnv {
                        batch,
                        vecs: &mut vecs,
                    };
                    // SAFETY: `view` borrows live dense spans for `0..n`.
                    let out = unsafe {
                        eval_tile_masked_with_host(
                            &program,
                            view.cols_slice(),
                            &mut [],
                            TileSlice {
                                sel: None,
                                base_idx: base,
                                tile_len,
                                active_mask: full_mask,
                            },
                            &mut regs,
                            Some(&mut host),
                        )
                    };
                    if out.error_mask != 0 {
                        let err = out
                            .sql_error_with_host(&program, &regs, Some(&mut vecs))
                            .unwrap_or_else(|| exn::Exn::new(out.error_kind.into_exec_error()));
                        vecs.clear_tile();
                        return Err(err);
                    }
                    let lanes = (tile_len < TILE_LANES).then_some(&offsets[..tile_len]);
                    let tile_view = crate::primitives::lane_ir::operators::TileRegView {
                        program: &program,
                        regs: &regs,
                        vecs: Some(&vecs),
                    };
                    mat.append_tile(base, full_mask, lanes, tile_view, lowered.reg)?;
                    vecs.clear_tile();
                    base += tile_len;
                }
            }
            mat.into_vector(n)
        }

        /// Lowers `predicate` through `TilePredicate::try_compile` and evaluates it directly via
        /// `LaneProgram` (asserting 100% lowering coverage).
        pub fn eval_lane_filter_host(
            predicate: &goose_ir::Expr,
            batch: &goose_vector::RowVector,
        ) -> exn::Result<goose_vector::SelectivityVector, crate::ExecError> {
            let mut lowerer = LaneLowerer::new(&batch.schema).with_host_calls();
            lowerer
                .lower_filter(predicate, &batch.schema)
                .expect("LaneLowerer::with_host_calls must cover every bound filter");
            let program = lowerer.finish();

            let n = batch.num_rows;
            if n == 0
                || batch
                    .selection
                    .as_ref()
                    .is_some_and(goose_vector::SelectivityVector::is_empty_selection)
            {
                return Ok(goose_vector::SelectivityVector::empty(n));
            }
            let view = crate::primitives::span::HostBatchView::with_selection(
                batch,
                Some(&program.used_cols),
                batch.selection.as_ref(),
            )
            .expect("HostBatchView covers span columns");
            let mut regs = TileRegisterFile::for_program(&program);
            let mut vecs = TileVecFile::for_program(&program);
            let mut kept = Vec::new();
            let sel = view.sel_slice();
            let total = view.active_len() as usize;
            let mut base = 0usize;
            while base < total {
                let tile_len = (total - base).min(TILE_LANES);
                let full_mask = tile_mask_for_len(tile_len);
                let mut host = TileHostEnv {
                    batch,
                    vecs: &mut vecs,
                };
                // SAFETY: `view` borrows live spans and selection indices for `0..total`.
                let out = unsafe {
                    eval_tile_masked_with_host(
                        &program,
                        view.cols_slice(),
                        &mut [],
                        TileSlice {
                            sel,
                            base_idx: base,
                            tile_len,
                            active_mask: full_mask,
                        },
                        &mut regs,
                        Some(&mut host),
                    )
                };
                if out.error_mask != 0 {
                    let err = out
                        .sql_error_with_host(&program, &regs, Some(&mut vecs))
                        .unwrap_or_else(|| exn::Exn::new(out.error_kind.into_exec_error()));
                    vecs.clear_tile();
                    return Err(err);
                }
                let mut m = out.active_mask;
                while m != 0 {
                    let lane = m.trailing_zeros() as usize;
                    let row = match sel {
                        Some(indices) => indices[base + lane],
                        None => (base + lane) as u32,
                    };
                    kept.push(row);
                    m &= m - 1;
                }
                vecs.clear_tile();
                base += tile_len;
            }
            goose_vector::SelectivityVector::try_from_sorted_u32_indices(n, &kept, |_| Ok(()))
                .map_err(crate::ExecError::from_vector)
        }
    }
    pub mod tile {
        use std::sync::Arc;

        use goose_ir::Schema;
        use goose_vector::RowVector;

        use crate::engine::steps::StreamStep;
        use crate::error::ExecError;
        use crate::metrics::ExecutionProfileNode;
        use crate::operators::filter::FilterOp;
        use crate::operators::project::ProjectOp;
        use crate::primitives::tile::TileCompiler;
        use crate::primitives::tile::TileProgram;

        impl crate::operators::hash_join::HashJoinTable {
            /// Drive the actual fanout connector with an explicit pair range.
            pub fn probe_cross_range(
                self: &Arc<Self>,
                batch: &RowVector,
                spec: &crate::operators::hash_join::ProbeSpec<'_>,
                pairs: std::ops::Range<usize>,
                stop: impl Fn() -> bool,
                mut emit: impl FnMut(RowVector) -> exn::Result<(), ExecError>,
            ) -> exn::Result<(), ExecError> {
                if pairs.is_empty() || stop() {
                    return Ok(());
                }
                let step = StreamStep::HashJoinProbe {
                    table: self.clone(),
                    probe_keys: spec.probe_keys.to_vec().into(),
                    residual_filter: spec.residual_filter.cloned(),
                    probe_schema: batch.schema.as_ref().clone(),
                    output_schema: spec.output_schema.clone(),
                    output_projection: spec.output_projection.cloned(),
                    batch_size: spec.batch_size,
                    early_stop: false,
                    name: "Cross".to_owned(),
                    right_profile: ExecutionProfileNode {
                        kind: crate::ProfileOperatorKind::Values,
                        operator: "Values".to_owned(),
                        rf_meta: Default::default(),
                        metrics: Default::default(),
                        children: vec![],
                    },
                };
                let program =
                    TileCompiler::compile(batch.schema.clone(), vec![step], self.host.clone())
                        .map_err(|_| ExecError::type_mismatch("Invalid cross product"))?;
                let check = || {
                    if stop() {
                        exn::bail!(ExecError::cancelled("Cancelled while expanding candidates"));
                    }
                    Ok(())
                };
                program.feed(batch.clone(), Some(pairs), &check, |out| {
                    emit(out)?;
                    Ok(if stop() {
                        std::ops::ControlFlow::Break(())
                    } else {
                        std::ops::ControlFlow::Continue(())
                    })
                })
            }
        }

        pub enum ChainStep {
            Filter { op: FilterOp, name: String },
            Project { op: ProjectOp, name: String },
        }

        pub struct TileHarness(Box<TileProgram>);

        impl TileHarness {
            pub fn try_compile(
                input_schema: Arc<Schema>,
                steps: Vec<ChainStep>,
                host: Arc<goose_ir::GlobalContext>,
            ) -> Option<Self> {
                let internal = steps
                    .into_iter()
                    .map(|s| match s {
                        ChainStep::Filter { op, name } => StreamStep::Filter { op, name },
                        ChainStep::Project { op, name } => StreamStep::Project { op, name },
                    })
                    .collect();
                TileCompiler::compile(input_schema, internal, Some(host))
                    .ok()
                    .map(Self)
            }

            pub fn process(&self, batch: RowVector) -> exn::Result<Option<RowVector>, ExecError> {
                self.0.process(batch, &|| Ok(()))
            }

            pub fn profile_node(&self, child: ExecutionProfileNode) -> ExecutionProfileNode {
                self.0.profile_node(child)
            }

            pub fn program_stats(&self) -> (usize, usize) {
                self.0.program_stats()
            }
        }
    }
    pub mod open_addr {
        pub use crate::primitives::open_addr::*;
    }
    pub mod radix_scatter {
        pub use crate::primitives::radix_scatter::*;
    }
    pub mod scatter_agg {
        pub use crate::primitives::scatter_agg::*;
    }
    pub mod span {
        pub use crate::primitives::span::*;
    }
}

pub mod spill_arbiter {
    pub use crate::spill_arbiter::*;
}

pub mod spill_buffer {
    pub use crate::spill_buffer::*;
}

pub mod fault {
    use std::sync::Arc;

    use crate::MemoryPool;
    use crate::MemoryReservation;

    /// Tight memory-budget harness backed by a bounded [`MemoryPool`].
    ///
    /// Admits up to `budget_bytes` of live reservations and rejects growth past that
    /// ceiling with `ErrorCode::MemoryLimitExceeded`. Call [`Self::assert_clean`] at
    /// teardown to verify every reservation rolled back to zero.
    #[derive(Debug)]
    pub struct FailAfterNBytes {
        pool: Arc<MemoryPool>,
    }

    impl FailAfterNBytes {
        /// Creates a tight-budget harness capped at `budget_bytes`.
        pub fn new(budget_bytes: usize) -> Self {
            Self {
                pool: tight_memory_pool(budget_bytes),
            }
        }

        /// Returns a shared handle to the bounded [`MemoryPool`].
        pub fn pool(&self) -> Arc<MemoryPool> {
            Arc::clone(&self.pool)
        }

        /// Creates a [`MemoryReservation`] charged against this tight budget.
        pub fn reservation(&self, label: &'static str) -> MemoryReservation {
            MemoryReservation::new(Some(self.pool()), label)
        }

        pub fn budget_bytes(&self) -> usize {
            self.pool.limit_bytes()
        }

        pub fn reserved_bytes(&self) -> usize {
            self.pool.reserved_bytes()
        }

        pub fn peak_bytes(&self) -> usize {
            self.pool.peak_bytes()
        }

        /// Asserts that all reservations against this budget have been released.
        ///
        /// # Panics
        ///
        /// Panics if `reserved_bytes() != 0`.
        pub fn assert_clean(&self) {
            let reserved = self.reserved_bytes();
            assert_eq!(
                reserved,
                0,
                "tight memory budget leaked {reserved} reserved bytes (budget={}, peak={})",
                self.budget_bytes(),
                self.peak_bytes()
            );
        }
    }

    /// Constructs a bounded [`MemoryPool`] limited to `budget_bytes`.
    pub fn tight_memory_pool(budget_bytes: usize) -> Arc<MemoryPool> {
        MemoryPool::new(budget_bytes)
    }
}

pub mod engine;

pub mod planner;
