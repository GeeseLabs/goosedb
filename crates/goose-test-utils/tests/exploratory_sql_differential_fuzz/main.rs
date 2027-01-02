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

//! Order-2 exploratory SQL (`PIVOT`, `UNPIVOT`, `SUMMARIZE`, `DISTINCT ON`,
//! `EXCLUDE/REPLACE/RENAME`, `ASOF`, `LATERAL`) and relational optimizer differential suite
//! across four execution engines (`Unopt == Opt == 48 KiB DiskSpill == 3-Worker Distributed`)
//! with memory and disk-spill conservation checks.

mod generator;
mod snipers;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use generator::gen_order2_case;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_ir::GlobalContext;
use goose_session::PlannedQuery;
use goose_session::QueryExecution;
use goose_session::SessionContext;
use goose_test_kit::comparison::Comparison;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::exec_query_rows;
use goose_test_utils::fixtures::exec_unoptimized_rows;
use snipers::FuzzCase;
use snipers::Rng;
use snipers::STATES;
use snipers::curated_sniper_queries;

#[derive(Clone)]
struct BugRecord {
    class_key: String,
    first_seed: usize,
    transition: (usize, usize),
    hits: usize,
    original_sql: String,
    shrunk_sql: String,
    detail: String,
}

fn count_files_recursive(dir: &Path) -> usize {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0;
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            total += count_files_recursive(&p);
        } else {
            total += 1;
        }
    }
    total
}

fn setup_session(spill_dir: &Path) -> (SessionContext, Arc<GlobalContext>) {
    let host = GlobalContext::isolated().build();
    let config = ExecutionConfig::for_host(&host).with_memory_limit_bytes(Some(64 * 1024 * 1024));
    let mut session =
        SessionContext::with_config_for_host(config, Arc::clone(&host)).with_spill_dir(spill_dir);

    let use_parse_json = session
        .execute_etl_sql("SELECT PARSE_JSON('{\"k\":1}')")
        .is_ok();
    let mk_var = |js: &str| -> String {
        if use_parse_json {
            format!("PARSE_JSON('{js}')")
        } else {
            format!("CAST('{js}' AS VARIANT)")
        }
    };

    session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_sales (
                id BIGINT, dim_id BIGINT, sym VARCHAR, tier_tag VARCHAR,
                ts BIGINT, qty BIGINT, extreme_i BIGINT, amt DECIMAL(12, 2),
                score DOUBLE, dt DATE, meta VARIANT
            )",
        )
        .unwrap();

    let ins = format!(
        "INSERT INTO t_sales VALUES
        (1, 1, 'AAPL', 'enterprise_tier_platinum_gt16', 10, 1, -9223372036854775807, 10.50, 2.25, DATE '2025-01-01', {}),
        (2, 1, 'AAPL', 'enterprise_tier_platinum_gt16', 25, 2, 9223372036854775806, 25.00, -16.50, DATE '2025-01-15', {}),
        (3, 1, 'GOOG', 'gold', 40, 0, 9223372036854775807, -150.25, NULL, DATE '2024-12-31', {}),
        (4, 2, 'GOOG', 'starter_tier_silver_gt16_xyz', 10, 3, 0, 100.75, 32.75, DATE '2025-01-01', NULL),
        (5, 2, 'NVDA_LONG_TICKER_SYMBOL_gt16B', 'starter_tier_silver_gt16_xyz', 55, 4, -1, 500.00, 128.00, DATE '2025-02-28', {}),
        (6, 2, 'NVDA_LONG_TICKER_SYMBOL_gt16B', '42', 100, 5, 42, 0.00, NULL, DATE '2025-02-28', {}),
        (7, 3, 'AAPL', 'gold', 0, -3, 100, 40.25, -0.50, DATE '2025-01-15', {}),
        (8, -5, 'GOOG', 'enterprise_tier_platinum_gt16', -10, 2, -100, 80.00, 4.00, DATE '2024-12-31', {}),
        (9, 99, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
        (10, NULL, 'AAPL', 'gold', 5, 1, 7, 10.00, 16.25, DATE '2025-01-01', {}),
        (11, NULL, 'GOOG', 'starter_tier_silver_gt16_xyz', 25, 0, 7, 25.00, 64.50, DATE '2025-01-15', {}),
        (12, NULL, 'NVDA_LONG_TICKER_SYMBOL_gt16B', 'enterprise_tier_platinum_gt16', -5, 4, 0, 500.00, NULL, NULL, NULL)",
        mk_var("{\"seg\":\"enterprise_north_america_01\",\"ok\":true}"),
        mk_var("{\"seg\":\"enterprise_north_america_02\",\"ok\":true}"),
        mk_var("{\"seg\":\"short\",\"v\":0}"),
        mk_var("{\"arr\":[1,2,3],\"long\":\"payload_exceeding_sixteen_bytes\"}"),
        mk_var("{\"n\":42}"),
        mk_var("{\"neg\":-3}"),
        mk_var("{\"neg_dim\":true}"),
        mk_var("{\"null_dim\":1}"),
        mk_var("{\"null_dim\":2}"),
    );
    session.execute_etl_sql(&ins).unwrap();

    session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_dim (
                id BIGINT, tier VARCHAR, sym VARCHAR, ts BIGINT,
                ref_price DECIMAL(12, 2), label VARCHAR
            )",
        )
        .unwrap();
    session
        .execute_etl_sql(
            "INSERT INTO t_dim VALUES
            (1, 'A', 'AAPL', 0, 9.50, 'dim_apple_epoch_zero_long_label'),
            (2, 'A', 'AAPL', 20, 22.00, 'dim_apple_twenty_long_label_01'),
            (2, 'B', 'GOOG', 10, 95.25, 'dim_google_ten_duplicate_id_two'),
            (3, 'B', 'GOOG', 35, 110.00, 'dim_google_thirty_five_long_str'),
            (4, 'A', 'NVDA_LONG_TICKER_SYMBOL_gt16B', 50, 480.50, 'dim_nvidia_fifty_long_label_xyz'),
            (-5, 'B', 'NVDA_LONG_TICKER_SYMBOL_gt16B', 100, 510.00, 'dim_negative_five_key_long_lbl'),
            (0, 'C', 'AAPL', -20, 5.00, 'dim_zero_key_negative_ts_long_'),
            (77, 'A', 'MSFT_UNMATCHED_LONG_SYMBOL', 15, 300.00, 'dim_unmatched_seventy_seven_lg'),
            (NULL, 'B', NULL, NULL, NULL, NULL)",
        )
        .unwrap();

    if session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_uniq (
                u_id BIGINT PRIMARY KEY, u_tier VARCHAR, u_code VARCHAR,
                u_weight DECIMAL(12, 2), u_ts BIGINT
            )",
        )
        .is_err()
    {
        session
            .execute_etl_sql(
                "CREATE TEMP TABLE t_uniq (
                    u_id BIGINT, u_tier VARCHAR, u_code VARCHAR,
                    u_weight DECIMAL(12, 2), u_ts BIGINT
                )",
            )
            .unwrap();
    }
    session
        .execute_etl_sql(
            "INSERT INTO t_uniq VALUES
            (1, 'A', 'uniq_code_alpha_long_string_01', 1.50, 10),
            (2, 'B', 'uniq_code_beta_long_string_002', 2.75, 25),
            (3, 'A', 'uniq_code_gamma_long_string_03', 0.00, 0),
            (4, 'C', 'uniq_code_delta_long_string_04', -4.25, 50),
            (-5, 'B', 'uniq_code_neg_five_long_str_05', 10.00, -10),
            (0, 'A', 'uniq_code_zero_key_long_str_06', 5.50, 100)",
        )
        .unwrap();

    session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_empty (
                id BIGINT, dim_id BIGINT, sym VARCHAR, ts BIGINT,
                qty BIGINT, amt DECIMAL(12, 2)
            )",
        )
        .unwrap();

    (session, host)
}

fn check_conservation(pool: &Arc<MemoryPool>, spill_dir: &Path) -> Result<(), (String, String)> {
    if pool.reserved_bytes() != 0 {
        return Err((
            "SessionPoolLeak".to_string(),
            format!("session pool leaked {} bytes", pool.reserved_bytes()),
        ));
    }
    if count_files_recursive(spill_dir) != 0 {
        return Err((
            "DiskSpillLeak".to_string(),
            format!("leftover_files={}", count_files_recursive(spill_dir)),
        ));
    }
    Ok(())
}

fn run_with_pool(
    session: &SessionContext,
    sql: &str,
    pool: &Arc<MemoryPool>,
) -> Result<Vec<Vec<goose_ir::ScalarValue>>, String> {
    let mut exec = QueryExecution::default();
    exec.query_pool = Some(Arc::clone(pool));
    let stmt_ctx = session.statement_context(exec);
    let statement = stmt_ctx
        .query_logical_plan(sql)
        .map_err(|e| format!("bind failed: {e}"))?;
    let schema = statement.schema();
    let stream = PlannedQuery {
        ctx: &stmt_ctx,
        plan: (*statement).clone(),
        sink: None,
    }
    .prepare_lazy_stream(|_| ())
    .map_err(|e| format!("prepare stream failed: {e}"))?;
    let mut batches = Vec::new();
    for batch in stream {
        batches.push(batch.map_err(|e| format!("exec stream failed: {e}"))?);
    }
    concat_batches_to_rows(Arc::new(schema), &batches).map_err(|e| format!("rows: {e}"))
}

fn is_unoptimized_subquery_err(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("decorrelat")
        || lower.contains("subquery")
        || lower.contains("outercolumn")
        || lower.contains("outer column")
}

struct FourWayHarness<'a> {
    session: &'a SessionContext,
    host: &'a Arc<GlobalContext>,
    spill_dir: &'a Path,
}

impl FourWayHarness<'_> {
    fn check(
        &self,
        sql: &str,
        unopt_ref_sql: Option<&str>,
        ordered: bool,
        eval_counter: &mut usize,
    ) -> Result<(), (String, String)> {
        *eval_counter += 1;
        let policy = if ordered {
            ResultPolicy::ordered()
        } else {
            ResultPolicy::unordered()
        };

        let rows_unopt_opt = match exec_unoptimized_rows(self.session, sql) {
            Ok(rows) => Some(rows),
            Err(e) if is_unoptimized_subquery_err(&e.to_string()) => {
                if let Some(ref_q) = unopt_ref_sql {
                    let ref_rows = exec_unoptimized_rows(self.session, ref_q).map_err(|re| {
                        (
                            "UnoptRefExecErr".to_string(),
                            format!("unopt ref_sql failed: {re}\nref_sql={ref_q}"),
                        )
                    })?;
                    Some(ref_rows)
                } else {
                    None
                }
            }
            Err(e) => {
                return Err(("UnoptExecErr".to_string(), format!("unopt failed: {e}")));
            }
        };

        let opt_pool = MemoryPool::for_host(64 << 20, Arc::clone(self.host));
        let rows_opt = run_with_pool(self.session, sql, &opt_pool).map_err(|e| {
            let _ = check_conservation(&opt_pool, self.spill_dir);
            ("OptExecErr".to_string(), format!("opt failed: {e}"))
        })?;
        check_conservation(&opt_pool, self.spill_dir)?;

        if let Some(ref rows_unopt) = rows_unopt_opt
            && let Err(diff) = compare_rows(rows_unopt, &rows_opt, &policy)
        {
            return Err((
                "UnoptVsOptMismatch".to_string(),
                format!("unopt != opt:\n{diff}\nunopt={rows_unopt:?}\nopt={rows_opt:?}"),
            ));
        }

        let baseline = rows_unopt_opt.as_ref().unwrap_or(&rows_opt);
        let mut spill_sess = self.session.fork();
        spill_sess.clamp_memory_limit(192 * 1024);
        let spill_pool = MemoryPool::for_host(192 * 1024, Arc::clone(self.host));
        let rows_spill = run_with_pool(&spill_sess, sql, &spill_pool).map_err(|e| {
            let _ = check_conservation(&spill_pool, self.spill_dir);
            (
                "SpillExecErr".to_string(),
                format!("tight-spill (192 KiB) failed: {e}"),
            )
        })?;
        check_conservation(&spill_pool, self.spill_dir)?;
        if let Err(diff) = compare_rows(baseline, &rows_spill, &policy) {
            return Err((
                "BaselineVsSpillMismatch".to_string(),
                format!("baseline != spill:\n{diff}\nbaseline={baseline:?}\nspill={rows_spill:?}"),
            ));
        }

        // Strict sub-batch memory cap (48 KiB): must either match baseline or fail cleanly with
        // MemoryLimitExceeded while conserving 100% of query memory and spill files.
        let mut tight_sess = self.session.fork();
        tight_sess.clamp_memory_limit(48 * 1024);
        let tight_pool = MemoryPool::for_host(48 * 1024, Arc::clone(self.host));
        match run_with_pool(&tight_sess, sql, &tight_pool) {
            Ok(rows_tight) => {
                check_conservation(&tight_pool, self.spill_dir)?;
                if let Err(diff) = compare_rows(baseline, &rows_tight, &policy) {
                    return Err((
                        "BaselineVsTight48kMismatch".to_string(),
                        format!(
                            "baseline != 48 KiB spill:\n{diff}\nbaseline={baseline:?}\ntight={rows_tight:?}"
                        ),
                    ));
                }
            }
            Err(e) if e.contains("exceeded query memory limit") => {
                check_conservation(&tight_pool, self.spill_dir)?;
            }
            Err(e) => {
                let _ = check_conservation(&tight_pool, self.spill_dir);
                return Err((
                    "Tight48kNonOomErr".to_string(),
                    format!("48 KiB cap failed with non-OOM error: {e}"),
                ));
            }
        }

        let dist_cfg = ExecutionConfig::for_host(self.host)
            .with_memory_limit_bytes(Some(16 * 1024 * 1024))
            .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
        let mut dist_sess = SessionContext::with_config_for_host(dist_cfg, Arc::clone(self.host))
            .with_spill_dir(self.spill_dir);
        for (name, source) in self.session.catalog() {
            dist_sess.register_table(name, Arc::clone(source));
        }
        let rows_dist = exec_query_rows(&dist_sess, sql).map_err(|e| {
            (
                "DistExecErr".to_string(),
                format!("distributed failed: {e}"),
            )
        })?;
        let dist_policy = if sql.trim_start().starts_with("SUMMARIZE") {
            let std_ulp = Comparison::Ulp {
                max: 4,
                justification: "SUMMARIZE std column uses parallel floating-point Welford reduction across distributed workers",
            };
            policy.clone().with_column(6, std_ulp)
        } else {
            policy
        };
        if let Err(diff) = compare_rows(baseline, &rows_dist, &dist_policy) {
            return Err((
                "BaselineVsDistMismatch".to_string(),
                format!("baseline != dist:\n{diff}\nbaseline={baseline:?}\ndist={rows_dist:?}"),
            ));
        }
        if count_files_recursive(self.spill_dir) != 0 {
            return Err((
                "DistSpillLeak".to_string(),
                format!(
                    "leftover spill files={}",
                    count_files_recursive(self.spill_dir)
                ),
            ));
        }

        Ok(())
    }
}

type CaseCheckResult = Result<(), (String, String)>;
type CaseCheckFn<'a> = dyn FnMut(&str, Option<&str>, bool) -> CaseCheckResult + 'a;

fn shrink_sql(case: &FuzzCase, want_class: &str, test_fn: &mut CaseCheckFn<'_>) -> String {
    let mut best = case.sql.clone();
    let mut candidates: Vec<(String, Option<String>, bool)> = Vec::new();

    if let Some(rest) = best.strip_prefix("WITH ")
        && let Some(as_pos) = rest.find(" AS (")
    {
        let alias = &rest[..as_pos];
        let after_open = &rest[as_pos + 5..];
        let mut depth = 1i32;
        let mut end_idx = None;
        for (idx, ch) in after_open.char_indices() {
            if ch == '(' {
                depth += 1;
            } else if ch == ')' {
                depth -= 1;
                if depth == 0 {
                    end_idx = Some(idx);
                    break;
                }
            }
        }
        if let Some(ei) = end_idx {
            let cte_body = &after_open[..ei];
            let outer_sql = after_open[ei + 1..].trim();
            candidates.push((cte_body.to_string(), None, false));
            let simple_cte = format!(
                "WITH {alias} AS (SELECT id, dim_id, sym, tier_tag, ts, qty, amt FROM t_sales) {outer_sql}"
            );
            let simple_ref = case.unopt_ref_sql.as_ref().and_then(|rq| {
                let r_rest = rq.strip_prefix("WITH ")?;
                let r_pos = r_rest.find(" AS (")?;
                let r_after = &r_rest[r_pos + 5..];
                let mut d = 1i32;
                let mut r_end = None;
                for (idx, ch) in r_after.char_indices() {
                    if ch == '(' {
                        d += 1;
                    } else if ch == ')' {
                        d -= 1;
                        if d == 0 {
                            r_end = Some(idx);
                            break;
                        }
                    }
                }
                let rei = r_end?;
                let r_outer = r_after[rei + 1..].trim();
                Some(format!(
                    "WITH {alias} AS (SELECT id, dim_id, sym, tier_tag, ts, qty, amt FROM t_sales) {r_outer}"
                ))
            });
            candidates.push((simple_cte, simple_ref, case.ordered));
        }
    }

    for (cand, cand_ref, cand_ord) in candidates {
        if cand.len() < best.len()
            && let Err((cls, _)) = test_fn(&cand, cand_ref.as_deref(), cand_ord)
            && cls == want_class
        {
            best = cand;
        }
    }
    best
}

#[test]
fn exploratory_sql_optimizer_distributed_spill_fuzz() {
    let spill_dir = tempfile::tempdir().unwrap();
    let (session, host) = setup_session(spill_dir.path());
    let harness = FourWayHarness {
        session: &session,
        host: &host,
        spill_dir: spill_dir.path(),
    };

    let mut rng = Rng::from_seed(0x2027_0401_BEEF_CAFE);
    let snipers = curated_sniper_queries();
    let total_seeds = 215usize;

    let mut transition_hits = [[0usize; 10]; 10];
    let mut eval_count = 0usize;
    let mut bugs: BTreeMap<String, BugRecord> = BTreeMap::new();
    let mut prev_state = rng.pick(10);

    for seed in 0..total_seeds {
        let case = if seed < snipers.len() {
            snipers[seed].clone()
        } else {
            let cur = rng.pick(10);
            let pair = (prev_state, cur);
            prev_state = cur;
            gen_order2_case(&mut rng, pair.0, pair.1)
        };
        let (s1, s2) = case.transition;
        transition_hits[s1][s2] += 1;

        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut local_evals = 0usize;
            let res = harness.check(
                &case.sql,
                case.unopt_ref_sql.as_deref(),
                case.ordered,
                &mut local_evals,
            );
            (res, local_evals)
        }));

        match outcome {
            Ok((Ok(()), le)) => {
                eval_count += le;
            }
            Ok((Err((cls, detail)), le)) => {
                eval_count += le;
                let sig = format!("{cls}::{}->{}", STATES[s1], STATES[s2]);
                if let Some(rec) = bugs.get_mut(&sig) {
                    rec.hits += 1;
                } else {
                    let shrunk = shrink_sql(&case, &cls, &mut |cand, cref, ord| {
                        harness.check(cand, cref, ord, &mut eval_count)
                    });
                    bugs.insert(
                        sig.clone(),
                        BugRecord {
                            class_key: sig,
                            first_seed: seed,
                            transition: (s1, s2),
                            hits: 1,
                            original_sql: case.sql,
                            shrunk_sql: shrunk,
                            detail,
                        },
                    );
                }
            }
            Err(panic_payload) => {
                eval_count += 1;
                let msg = if let Some(s) = panic_payload.downcast_ref::<&str>() {
                    (*s).to_string()
                } else if let Some(s) = panic_payload.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unknown panic".to_string()
                };
                let sig = format!("PANIC::{}->{}", STATES[s1], STATES[s2]);
                bugs.entry(sig.clone())
                    .and_modify(|r| r.hits += 1)
                    .or_insert(BugRecord {
                        class_key: sig,
                        first_seed: seed,
                        transition: (s1, s2),
                        hits: 1,
                        original_sql: case.sql.clone(),
                        shrunk_sql: case.sql,
                        detail: msg,
                    });
            }
        }
    }

    assert!(eval_count >= total_seeds);
    let covered_transitions: usize = transition_hits.iter().flatten().filter(|&&c| c > 0).count();
    assert!(
        covered_transitions >= 80,
        "expected broad 10x10 transition coverage, got {covered_transitions}"
    );
    if !bugs.is_empty() {
        let mut report = String::new();
        for (idx, b) in bugs.values().enumerate() {
            use std::fmt::Write;
            let _ = writeln!(
                report,
                "\n[BUG #{}] key={} seed={} transition=({} -> {}) hits={}\nSHRUNK SQL: {}\nORIG SQL:   {}\nDETAIL: {}",
                idx + 1,
                b.class_key,
                b.first_seed,
                STATES[b.transition.0],
                STATES[b.transition.1],
                b.hits,
                b.shrunk_sql,
                b.original_sql,
                b.detail
            );
        }
        panic!(
            "Exploratory SQL meta-fuzzer detected {} distinct bug class(es):{report}",
            bugs.len()
        );
    }
}
