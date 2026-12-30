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

use goose_ir::SortExpr;

use crate::ExecError;
use crate::ExecutionContext;
use crate::OperatorMetrics;
use crate::PhysicalPlan;
use crate::ScanTiming;
use crate::metrics::OutputSchedule;
use crate::planner::WitnessSpec;
use crate::wire_buf::BufReader;

pub trait BufReaderTestExt<'a>: Sized {
    fn initial_capacity<T>(&self, len: usize) -> usize;
    fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, ExecError>,
    ) -> exn::Result<Option<T>, ExecError>;
}
impl<'a> BufReaderTestExt<'a> for BufReader<'a> {
    fn initial_capacity<T>(&self, len: usize) -> usize {
        BufReader::initial_capacity::<T>(self, len)
    }
    fn read_opt<T>(
        &mut self,
        decode: impl FnOnce(&mut Self) -> exn::Result<T, ExecError>,
    ) -> exn::Result<Option<T>, ExecError> {
        BufReader::read_opt(self, decode)
    }
}
pub trait PhysicalPlanTestExt: Sized {
    fn produces_ordered_rows(&self) -> bool;
    fn ordered_on(&self, keys: &[SortExpr]) -> bool;
    fn require_order(self, keys: &[SortExpr]) -> Self;
}
impl PhysicalPlanTestExt for PhysicalPlan {
    fn produces_ordered_rows(&self) -> bool {
        PhysicalPlan::produces_ordered_rows(self)
    }
    fn ordered_on(&self, keys: &[SortExpr]) -> bool {
        PhysicalPlan::ordered_on(self, keys)
    }
    fn require_order(self, keys: &[SortExpr]) -> Self {
        PhysicalPlan::require_order(self, keys)
    }
}
pub trait WitnessSpecTestExt: Sized {
    fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError>;
    fn set_candidate_rows(&mut self, rows: usize);
    fn set_witness_rows(&mut self, rows: u64);
}
impl WitnessSpecTestExt for WitnessSpec {
    fn summarize(&self, plan: PhysicalPlan) -> exn::Result<PhysicalPlan, ExecError> {
        WitnessSpec::summarize(self, plan)
    }
    fn set_candidate_rows(&mut self, rows: usize) {
        self.candidate_rows = Some(rows);
    }
    fn set_witness_rows(&mut self, rows: u64) {
        self.witness_rows = rows;
    }
}
pub trait OperatorMetricsTestExt: Sized {
    fn new_join() -> Arc<Self>;
    fn record_scan_timing(&self, timing: &ScanTiming);
    fn record_claim_ns(&self, ns: u64);
}
impl OperatorMetricsTestExt for OperatorMetrics {
    fn new_join() -> Arc<Self> {
        OperatorMetrics::new_join()
    }
    fn record_scan_timing(&self, timing: &ScanTiming) {
        OperatorMetrics::record_scan_timing(self, timing)
    }
    fn record_claim_ns(&self, ns: u64) {
        OperatorMetrics::record_claim_ns(self, ns)
    }
}
pub trait OutputScheduleTestExt: Sized {
    fn merge(&mut self, other: &Self);
}
impl OutputScheduleTestExt for OutputSchedule {
    fn merge(&mut self, other: &Self) {
        OutputSchedule::merge(self, other)
    }
}
pub trait ExecutionContextTestExt<'a>: Sized {
    fn set_parent_cancelled(&mut self, flag: &'a std::sync::atomic::AtomicBool);
    fn check_cancelled(&self) -> exn::Result<(), ExecError>;
    fn set_cte_cache(&mut self, cache: &'a TestCteCache);
}
impl<'a> ExecutionContextTestExt<'a> for ExecutionContext<'a> {
    fn set_parent_cancelled(&mut self, flag: &'a std::sync::atomic::AtomicBool) {
        self.parent_cancelled = Some(flag);
    }
    fn check_cancelled(&self) -> exn::Result<(), ExecError> {
        ExecutionContext::check_cancelled(self)
    }
    fn set_cte_cache(&mut self, cache: &'a TestCteCache) {
        self.cte_results = Some(&cache.0);
    }
}
#[derive(Default)]
pub struct TestCteCache(crate::engine::CteResults);
