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

//! Reusable second-order [`MetaFuzzHarness`] providing:
//! - Deterministic `SplitMixRng` seed progression
//! - Generic minimal failing-seed & failing-candidate shrinker ([`MetaFuzzHarness::shrink`],
//!   [`MetaFuzzHarness::shrink_predicate_conjuncts`])
//! - Five universal truth-oracle entrypoints ready for lightweight generator plugins:
//!   1. `Opt == Unopt` (+ independent row-by-row `eval_oracle` verification)
//!   2. Three-valued logic partitioning (`TLP`)
//!   3. Storage pruning equivalence (full scan vs Parquet row-group / page-index pruned scan)
//!   4. Four-pillar resource conservation (bounded memory + spill, scan budget, cancellation,
//!      deadline, verifying zero leak `pool.reserved_bytes() == 0`)
//!   5. O(1) peak memory slope across scaling input cardinalities (`N` vs `4N`).

use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_exec::ExecutionConfig;
use goose_exec::MemoryPool;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_ir::verify::Phase;
use goose_session::PlannedQuery;
use goose_session::QueryExecution;
use goose_session::SessionContext;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;
use goose_vector::QueryDeadline;
use goose_vector::ScanByteBudget;

use crate::TestUtilError;
use crate::fixtures::concat_batches_to_rows;
use crate::fixtures::exec_query_rows;
use crate::fixtures::exec_unoptimized_rows;
use crate::fixtures::row_policy;
use crate::oracle::eval_oracle;

/// Structured failure captured by [`MetaFuzzHarness::run_seeds`], carrying the failing seed,
/// shrunk minimal reproducer, and diagnostic message.
#[derive(Debug, Clone)]
pub struct FuzzFailure {
    pub seed: u64,
    pub original_case: String,
    pub minimal_case: String,
    pub error: String,
}

/// Peak memory observations produced by [`MetaFuzzHarness::check_o1_memory_slope`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SlopeStats {
    pub small_rows: usize,
    pub large_rows: usize,
    pub small_peak_bytes: usize,
    pub large_peak_bytes: usize,
    pub growth_ratio: f64,
}

/// Reusable differential fuzzing & verification harness with built-in deterministic PRNG,
/// delta shrinker, and the five universal GooseDB truth oracles.
#[derive(Debug, Clone)]
pub struct MetaFuzzHarness {
    base_seed: u64,
    max_shrink_steps: usize,
}

fn count_regular_files(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0;
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += count_regular_files(&path);
        } else {
            total += 1;
        }
    }
    total
}

fn run_stream_rows(
    session: &SessionContext,
    sql: &str,
    execution: QueryExecution,
) -> exn::Result<Vec<Vec<goose_ir::ScalarValue>>, TestUtilError> {
    let stmt_ctx = session.statement_context(execution);
    let statement = stmt_ctx
        .query_logical_plan(sql)
        .map_err(TestUtilError::from_dataframe)?;
    let schema = statement.schema();
    let stream = PlannedQuery {
        ctx: &stmt_ctx,
        plan: (*statement).clone(),
        sink: None,
    }
    .prepare_lazy_stream(|_| ())
    .map_err(TestUtilError::from_dataframe)?;
    let mut batches = Vec::new();
    for batch in stream {
        batches.push(batch.map_err(TestUtilError::from_dataframe)?);
    }
    concat_batches_to_rows(Arc::new(schema), &batches).map_err(TestUtilError::from_vector)
}

impl MetaFuzzHarness {
    /// Creates a harness anchored to `base_seed`.
    pub fn new(base_seed: u64) -> Self {
        Self {
            base_seed,
            max_shrink_steps: 128,
        }
    }

    /// Configures the maximum number of shrink attempts when minimizing a failing case.
    pub fn with_max_shrink_steps(mut self, steps: usize) -> Self {
        self.max_shrink_steps = steps;
        self
    }

    /// Derives a deterministic [`SplitMixRng`] for a specific `seed_index`.
    pub fn rng_for_seed(&self, seed_index: u64) -> SplitMixRng {
        SplitMixRng::new(self.base_seed ^ seed_index.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    /// Runs `rounds` deterministic seeds through `generator` and `oracle`, automatically
    /// invoking `shrinker` on the first failure to minimize the counterexample.
    pub fn run_seeds<T, G, O, S>(
        &self,
        rounds: u64,
        mut generator: G,
        mut oracle: O,
        mut shrinker: S,
    ) -> std::result::Result<u64, FuzzFailure>
    where
        T: Clone + std::fmt::Display,
        G: FnMut(&mut SplitMixRng) -> T,
        O: FnMut(&T) -> exn::Result<(), TestUtilError>,
        S: FnMut(&T) -> Vec<T>,
    {
        for seed in 0..rounds {
            let mut rng = self.rng_for_seed(seed);
            let case = generator(&mut rng);
            if let Err(err) = oracle(&case) {
                let (minimal, min_err) =
                    self.shrink(case.clone(), err.to_string(), &mut oracle, &mut shrinker);
                return Err(FuzzFailure {
                    seed,
                    original_case: case.to_string(),
                    minimal_case: minimal.to_string(),
                    error: min_err,
                });
            }
        }
        Ok(rounds)
    }

    /// Greedy delta shrinker: repeatedly replaces `candidate` with the first smaller neighbor
    /// from `neighbors` that still fails `oracle`, up to `max_shrink_steps`.
    pub fn shrink<T, O, S>(
        &self,
        mut best: T,
        mut best_err: String,
        oracle: &mut O,
        neighbors: &mut S,
    ) -> (T, String)
    where
        O: FnMut(&T) -> exn::Result<(), TestUtilError>,
        S: FnMut(&T) -> Vec<T>,
    {
        let mut steps = 0usize;
        while steps < self.max_shrink_steps {
            let mut improved = false;
            for next in neighbors(&best) {
                steps += 1;
                if let Err(err) = oracle(&next) {
                    best = next;
                    best_err = err.to_string();
                    improved = true;
                    break;
                }
                if steps >= self.max_shrink_steps {
                    break;
                }
            }
            if !improved {
                break;
            }
        }
        (best, best_err)
    }

    /// Convenience delta shrinker for conjunction-structured SQL predicates (`a AND b AND c`),
    /// returning candidates with single conjuncts dropped.
    pub fn shrink_predicate_conjuncts(pred: &str) -> Vec<String> {
        let parts: Vec<&str> = pred.split(" AND ").map(str::trim).collect();
        if parts.len() <= 1 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(parts.len());
        for drop_idx in 0..parts.len() {
            let reduced: Vec<&str> = parts
                .iter()
                .enumerate()
                .filter_map(|(i, p)| (i != drop_idx).then_some(*p))
                .collect();
            if !reduced.is_empty() {
                out.push(reduced.join(" AND "));
            }
        }
        out
    }

    /// **Oracle 1 (`Opt == Unopt` + Independent Reference Oracle)**:
    /// Verifies `Phase::Bound`, `Phase::Optimized`, independent row-by-row
    /// `eval_oracle(raw) == eval_oracle(opt)`, and `exec(unopt) == exec(opt) == eval_oracle(raw)`.
    pub fn check_opt_eq_unopt(
        session: &SessionContext,
        sql: &str,
        ordered: bool,
    ) -> exn::Result<usize, TestUtilError> {
        let plan = session
            .query_logical_plan(sql)
            .map_err(TestUtilError::from_dataframe)?;
        plan.verify(Phase::Bound)
            .map_err(|e| exn::Exn::new(TestUtilError::internal(e.to_string())))?;
        let raw_oracle = eval_oracle(&plan, session)?;
        let opt = session
            .optimize_logical(&plan)
            .map_err(TestUtilError::from_dataframe)?;
        opt.verify(Phase::Optimized)
            .map_err(|e| exn::Exn::new(TestUtilError::internal(e.to_string())))?;
        let opt_oracle = eval_oracle(&opt, session)?;
        let policy = row_policy(ordered);
        compare_rows(&raw_oracle, &opt_oracle, &policy).map_err(|e| {
            exn::Exn::new(TestUtilError::internal(format!(
                "Oracle1 (raw vs opt oracle) mismatch:\n{sql}\n{e}"
            )))
        })?;

        if crate::fuzz::plan_uses_only_live_exec_ops(&opt) {
            let opt_exec = exec_query_rows(session, sql)?;
            compare_rows(&raw_oracle, &opt_exec, &policy).map_err(|e| {
                exn::Exn::new(TestUtilError::internal(format!(
                    "Oracle1 (oracle vs opt exec) mismatch:\n{sql}\n{e}"
                )))
            })?;
            match exec_unoptimized_rows(session, sql) {
                Ok(unopt_exec) => {
                    compare_rows(&unopt_exec, &opt_exec, &policy).map_err(|e| {
                        exn::Exn::new(TestUtilError::internal(format!(
                            "Oracle1 (unopt exec vs opt exec) mismatch:\n{sql}\n{e}"
                        )))
                    })?;
                }
                Err(e) if e.message.to_ascii_lowercase().contains("decorrelat") => {}
                Err(e) => return Err(e),
            }
        }
        Ok(raw_oracle.len())
    }

    /// **Oracle 2 (`TLP`)**:
    /// Verifies three-valued logic partitioning (`P`, `NOT (P)`, `(P) IS NULL`) sums to the exact
    /// multiset of rows produced without the predicate.
    pub fn check_tlp(
        session: &SessionContext,
        table: &str,
        cols: &str,
        predicate: &str,
    ) -> exn::Result<usize, TestUtilError> {
        crate::fuzz::assert_tlp_partition(session, table, cols, predicate)
    }

    /// **Oracle 3 (Pruning Equivalence)**:
    /// Exports `table` to Parquet at `parquet_path`, then verifies that
    /// `SELECT <cols> FROM <table> WHERE <predicate>` (full memory scan) produces the exact same
    /// multiset as `SELECT <cols> FROM '<parquet_path>' WHERE <predicate>` (row-group +
    /// page-index pruned scan).
    pub fn check_pruning_equivalence(
        session: &mut SessionContext,
        table: &str,
        cols: &str,
        predicate: &str,
        parquet_path: &Path,
    ) -> exn::Result<usize, TestUtilError> {
        let escaped = parquet_path.display().to_string().replace('\'', "''");
        session
            .execute_etl_sql(&format!(
                "COPY (SELECT * FROM {table}) TO '{escaped}' WITH (FORMAT PARQUET, OVERWRITE true)"
            ))
            .map_err(TestUtilError::from_dataframe)?;
        let mem_rows = exec_query_rows(
            session,
            &format!("SELECT {cols} FROM {table} WHERE {predicate}"),
        )?;
        let pq_rows = exec_query_rows(
            session,
            &format!("SELECT {cols} FROM '{escaped}' WHERE {predicate}"),
        )?;
        compare_rows(&mem_rows, &pq_rows, &ResultPolicy::unordered()).map_err(|e| {
            exn::Exn::new(TestUtilError::internal(format!(
                "Oracle3 (pruning equivalence) mismatch on {table} ({predicate}): {e}"
            )))
        })?;
        Ok(mem_rows.len())
    }

    /// **Oracle 4 (Four-Pillar Resource Conservation)**:
    /// Executes `sql` under (a) tight memory cap with spill parity against unconstrained execution,
    /// (b) pre-cancelled cancellation token, (c) expired `QueryDeadline`, and (d) optional 1-byte
    /// `ScanByteBudget` on a Parquet scan, asserting zero residual memory
    /// (`pool.reserved_bytes() == 0`) and zero leftover spill files after every path.
    pub fn check_resource_conservation(
        host: &Arc<GlobalContext>,
        spill_dir: &Path,
        setup_sql: &[&str],
        sql: &str,
        tight_memory_bytes: usize,
        parquet_scan_sql: Option<&str>,
    ) -> exn::Result<(), TestUtilError> {
        let config = ExecutionConfig::for_host(host).with_memory_limit_bytes(Some(64 << 20));
        let mut session = SessionContext::with_config_for_host(config, Arc::clone(host))
            .with_spill_dir(spill_dir);
        for stmt in setup_sql {
            session
                .execute_etl_sql(stmt)
                .map_err(TestUtilError::from_dataframe)?;
        }

        // (a) Unconstrained vs tight-memory spilled execution + zero leak
        let full_pool = MemoryPool::for_host(64 << 20, Arc::clone(host));
        let mut full_exec = QueryExecution::default();
        full_exec.query_pool = Some(Arc::clone(&full_pool));
        let full = run_stream_rows(&session, sql, full_exec)?;
        assert_eq!(full_pool.reserved_bytes(), 0);
        assert_eq!(count_regular_files(spill_dir), 0);

        let mut tight_session = session.fork();
        tight_session.clamp_memory_limit(tight_memory_bytes);
        let tight_pool = MemoryPool::for_host(tight_memory_bytes, Arc::clone(host));
        let mut tight_exec = QueryExecution::default();
        tight_exec.query_pool = Some(Arc::clone(&tight_pool));
        let tight = run_stream_rows(&tight_session, sql, tight_exec)?;
        compare_rows(&full, &tight, &ResultPolicy::unordered()).map_err(|e| {
            exn::Exn::new(TestUtilError::internal(format!(
                "Oracle4 (spill parity) mismatch: {e}"
            )))
        })?;
        assert_eq!(tight_pool.reserved_bytes(), 0);
        assert_eq!(count_regular_files(spill_dir), 0);

        // (b) Cooperative cancellation + zero leak
        let cancel = Arc::new(AtomicBool::new(true));
        let cancel_exec = session.query_execution(cancel, ScanByteBudget::new(None));
        let cancel_pool = cancel_exec.query_pool.clone().expect("query pool");
        let err =
            run_stream_rows(&session, sql, cancel_exec).expect_err("cancelled query must fail");
        if err.code != ErrorCode::Cancelled {
            exn::bail!(TestUtilError::internal(format!(
                "Oracle4 expected Cancelled, got {:?}: {err}",
                err.code
            )));
        }
        assert_eq!(cancel_pool.reserved_bytes(), 0);
        assert_eq!(count_regular_files(spill_dir), 0);

        // (c) Expired deadline + zero leak
        let deadline_pool = MemoryPool::for_host(64 << 20, Arc::clone(host));
        let mut deadline_exec = QueryExecution::default();
        deadline_exec.query_pool = Some(Arc::clone(&deadline_pool));
        deadline_exec.query_deadline = QueryDeadline::after_ms_for_host(host, Some(0));
        let err = run_stream_rows(&session, sql, deadline_exec)
            .expect_err("expired deadline query must fail");
        let deadline_msg = err.to_string().to_ascii_lowercase();
        if err.code != ErrorCode::Timeout
            && !(err.code == ErrorCode::Cancelled && deadline_msg.contains("deadline"))
        {
            exn::bail!(TestUtilError::internal(format!(
                "Oracle4 expected Timeout or deadline Cancelled, got {:?}: {err}",
                err.code
            )));
        }
        assert_eq!(deadline_pool.reserved_bytes(), 0);
        assert_eq!(count_regular_files(spill_dir), 0);

        // (d) ScanByteBudget enforcement + zero leak (optional Parquet scan)
        if let Some(pq_sql) = parquet_scan_sql {
            let budget_pool = MemoryPool::for_host(64 << 20, Arc::clone(host));
            let mut budget_exec = QueryExecution::default();
            budget_exec.query_pool = Some(Arc::clone(&budget_pool));
            budget_exec.scan_byte_budget = Some(ScanByteBudget::new(Some(1)));
            let err = run_stream_rows(&session, pq_sql, budget_exec)
                .expect_err("1-byte ScanByteBudget must fail");
            let msg = err.to_string().to_ascii_lowercase();
            if !msg.contains("scan")
                && !msg.contains("budget")
                && err.code != ErrorCode::MemoryLimitExceeded
                && err.code != ErrorCode::QuotaExceeded
            {
                exn::bail!(TestUtilError::internal(format!(
                    "Oracle4 unexpected ScanByteBudget error ({:?}): {err}",
                    err.code
                )));
            }
            assert_eq!(budget_pool.reserved_bytes(), 0);
            assert_eq!(count_regular_files(spill_dir), 0);
        }
        Ok(())
    }

    /// **Oracle 5 (O(1) Peak Memory Slope)**:
    /// Measures peak [`MemoryPool`] allocation while streaming `sql_for_rows(small_rows)` vs
    /// `sql_for_rows(large_rows)` (e.g. `N` vs `4N`) and verifies peak memory growth stays below
    /// `max_growth_ratio` (and returns to `0` after completion).
    pub fn check_o1_memory_slope(
        small_rows: usize,
        large_rows: usize,
        max_growth_ratio: f64,
        memory_limit_bytes: usize,
        sql_for_rows: impl Fn(usize) -> String,
    ) -> exn::Result<SlopeStats, TestUtilError> {
        let measure = |n: usize| -> exn::Result<usize, TestUtilError> {
            let host = GlobalContext::isolated().build();
            let config = ExecutionConfig::for_host(&host)
                .with_num_drivers(1)
                .with_memory_limit_bytes(Some(memory_limit_bytes));
            let session = SessionContext::with_config_for_host(config, Arc::clone(&host));
            let pool = MemoryPool::for_host(memory_limit_bytes, Arc::clone(&host));
            let mut exec = QueryExecution::default();
            exec.query_pool = Some(Arc::clone(&pool));
            let stmt_ctx = session.statement_context(exec);
            let sql = sql_for_rows(n);
            let statement = stmt_ctx
                .query_logical_plan(&sql)
                .map_err(TestUtilError::from_dataframe)?;
            let stream = PlannedQuery {
                ctx: &stmt_ctx,
                plan: (*statement).clone(),
                sink: None,
            }
            .prepare_lazy_stream(|_| ())
            .map_err(TestUtilError::from_dataframe)?;
            for batch in stream {
                let _ = batch.map_err(TestUtilError::from_dataframe)?;
            }
            if pool.reserved_bytes() != 0 {
                exn::bail!(TestUtilError::internal(format!(
                    "Oracle5 memory leak after stream ({n} rows): {} bytes still reserved",
                    pool.reserved_bytes()
                )));
            }
            Ok(pool.peak_bytes())
        };

        let small_peak_bytes = measure(small_rows)?;
        let large_peak_bytes = measure(large_rows)?;
        let growth_ratio = if small_peak_bytes == 0 {
            if large_peak_bytes == 0 {
                1.0
            } else {
                f64::INFINITY
            }
        } else {
            (large_peak_bytes as f64) / (small_peak_bytes as f64)
        };
        if growth_ratio > max_growth_ratio {
            exn::bail!(TestUtilError::internal(format!(
                "Oracle5 O(1) memory slope exceeded: small({small_rows})={small_peak_bytes}B, \
                 large({large_rows})={large_peak_bytes}B, ratio={growth_ratio:.2} > {max_growth_ratio:.2}"
            )));
        }
        Ok(SlopeStats {
            small_rows,
            large_rows,
            small_peak_bytes,
            large_peak_bytes,
            growth_ratio,
        })
    }
}
