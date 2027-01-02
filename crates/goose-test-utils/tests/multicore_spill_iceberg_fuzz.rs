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

//! Multi-core (`1/8/16` drivers), tight-memory spill / clean OOM, 3-worker distributed,
//! pre-cancellation zero-leak, and Iceberg v3 DML/OPTIMIZE/time-travel/EXPLAIN JSON meta-fuzzer.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fmt::{self};
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use goose_exec::ExecutionConfig;
use goose_exec::ExecutionMode;
use goose_exec::MemoryPool;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_session::PlannedQuery;
use goose_session::QueryExecution;
use goose_session::SessionContext;
use goose_session::SqlOutput;
use goose_test_kit::comparison::ResultPolicy;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fixtures::SplitMixRng;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::fixtures::exec_query_rows;
use goose_test_utils::fixtures::exec_unoptimized_rows;
use goose_test_utils::fixtures::output_to_rows;
use goose_vector::ScanByteBudget;

#[derive(Debug, Default, Clone)]
struct TransitionHits {
    axis_a_seeds: usize,
    eval_oracle_hits: usize,
    unopt_1t_hits: usize,
    large_morsel_equal_width_hits: usize,
    empty_dim_hits: usize,
    join_inner_hits: usize,
    join_left_non_preserved_hits: usize,
    join_right_hits: usize,
    join_full_outer_hits: usize,
    exists_semi_anti_hits: usize,
    cross_side_or_hits: usize,
    agg_combinable_hits: usize,
    agg_distinct_hits: usize,
    subquery_group_join_hits: usize,
    topn_hits: usize,
    full_sort_hits: usize,
    window_rank_self_join_hits: usize,
    spill_parity_hits: usize,
    oom_clean_hits: usize,
    distributed_3worker_hits: usize,
    pre_cancelled_zero_leak_hits: usize,
    zero_leak_verifications: usize,
    axis_b_seeds: usize,
    iceberg_v3_create_hits: usize,
    iceberg_insert_hits: usize,
    iceberg_delete_hits: usize,
    iceberg_update_hits: usize,
    iceberg_merge_hits: usize,
    iceberg_optimize_hits: usize,
    iceberg_time_travel_hits: usize,
    iceberg_pruned_scan_hits: usize,
    iceberg_explain_json_hits: usize,
}

impl TransitionHits {
    fn assert_all_regimes_covered(&self) {
        let checks = [
            ("axis_a_seeds", self.axis_a_seeds),
            ("eval_oracle_hits", self.eval_oracle_hits),
            ("unopt_1t_hits", self.unopt_1t_hits),
            (
                "large_morsel_equal_width_hits",
                self.large_morsel_equal_width_hits,
            ),
            ("empty_dim_hits", self.empty_dim_hits),
            ("join_inner_hits", self.join_inner_hits),
            (
                "join_left_non_preserved_hits",
                self.join_left_non_preserved_hits,
            ),
            ("join_right_hits", self.join_right_hits),
            ("join_full_outer_hits", self.join_full_outer_hits),
            ("exists_semi_anti_hits", self.exists_semi_anti_hits),
            ("cross_side_or_hits", self.cross_side_or_hits),
            ("agg_combinable_hits", self.agg_combinable_hits),
            ("agg_distinct_hits", self.agg_distinct_hits),
            ("subquery_group_join_hits", self.subquery_group_join_hits),
            ("topn_hits", self.topn_hits),
            ("full_sort_hits", self.full_sort_hits),
            (
                "window_rank_self_join_hits",
                self.window_rank_self_join_hits,
            ),
            ("spill_parity_hits", self.spill_parity_hits),
            ("oom_clean_hits", self.oom_clean_hits),
            ("distributed_3worker_hits", self.distributed_3worker_hits),
            (
                "pre_cancelled_zero_leak_hits",
                self.pre_cancelled_zero_leak_hits,
            ),
            ("zero_leak_verifications", self.zero_leak_verifications),
            ("axis_b_seeds", self.axis_b_seeds),
            ("iceberg_v3_create_hits", self.iceberg_v3_create_hits),
            ("iceberg_insert_hits", self.iceberg_insert_hits),
            ("iceberg_delete_hits", self.iceberg_delete_hits),
            ("iceberg_update_hits", self.iceberg_update_hits),
            ("iceberg_merge_hits", self.iceberg_merge_hits),
            ("iceberg_optimize_hits", self.iceberg_optimize_hits),
            ("iceberg_time_travel_hits", self.iceberg_time_travel_hits),
            ("iceberg_pruned_scan_hits", self.iceberg_pruned_scan_hits),
            ("iceberg_explain_json_hits", self.iceberg_explain_json_hits),
        ];
        for (name, count) in checks {
            assert!(
                count > 0,
                "regime `{name}` had 0 hits! Full summary:\n{self:#?}"
            );
        }
    }
}

fn run_fuzz_suite<T, G, O, S>(
    label: &str,
    base_seed: u64,
    rounds: usize,
    mut generator: G,
    mut oracle: O,
    mut shrinker: S,
    hits: &RefCell<TransitionHits>,
) where
    T: Clone + fmt::Display,
    G: FnMut(u64, usize) -> T,
    O: FnMut(&T, bool) -> Result<(), String>,
    S: FnMut(&T) -> Vec<T>,
{
    let mut master = SplitMixRng::new(base_seed);
    for ordinal in 0..rounds {
        let seed = master.next_u64();
        let case = generator(seed, ordinal);
        if let Err(initial_err) = oracle(&case, true) {
            let (mut best_case, mut best_err) = (case, initial_err);
            for _ in 0..32 {
                let Some((cand, err)) = shrinker(&best_case)
                    .into_iter()
                    .find_map(|c| oracle(&c, false).err().map(|e| (c, e)))
                else {
                    break;
                };
                (best_case, best_err) = (cand, err);
            }
            let snap = hits.borrow().clone();
            panic!(
                "[{label}] failure on seed=0x{seed:016x} (ordinal={ordinal})!\nShrunk: {best_case}\nError:\n{best_err}\nHits:\n{snap:#?}"
            );
        }
    }
}

fn rng_bool(rng: &mut SplitMixRng, num: u64, den: u64) -> bool {
    rng.gen_range(0, den) < num
}

fn count_regular_files(dir: &Path) -> usize {
    std::fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .map(|e| match e.file_type() {
            Ok(ft) if ft.is_file() => 1,
            Ok(ft) if ft.is_dir() => count_regular_files(&e.path()),
            _ => 0,
        })
        .sum()
}

fn gen_skewed_key(rng: &mut SplitMixRng) -> Option<i64> {
    match rng.gen_range(0, 100) {
        0..=9 => None,
        10..=49 => Some(rng.gen_range(0, 6) as i64),
        50..=84 => Some(rng.gen_range(0, 40) as i64),
        _ => Some((rng.gen_range(0, 160) as i64) - 25),
    }
}

fn fmt_opt_i64(v: Option<i64>) -> String {
    match v {
        None => "NULL".into(),
        Some(i64::MIN) => "(-9223372036854775807 - 1)".into(),
        Some(x) => x.to_string(),
    }
}

fn fmt_f64_sql(c: u64) -> &'static str {
    [
        "0.0", "-0.0", "0.125", "-0.125", "0.375", "-0.625", "1024.5", "-2048.25", "NULL",
    ][(c as usize) % 9]
}

fn fmt_extreme_i64(c: u64) -> &'static str {
    [
        "(-9223372036854775807 - 1)",
        "-9223372036854775807",
        "-4294967296",
        "-1",
        "0",
        "1",
        "4294967296",
        "9223372036854775806",
        "9223372036854775807",
        "NULL",
    ][(c as usize) % 10]
}

#[derive(Clone, Debug)]
struct AxisACase {
    seed: u64,
    ordinal: usize,
    fact_rows: usize,
    dim_a_rows: usize,
    dim_b_rows: usize,
    equal_width_fact: bool,
    families: [usize; 2],
}

impl fmt::Display for AxisACase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AxisACase(seed=0x{:016x}, fact={}, dim_a={}, dim_b={}, eq_width={}, fam={:?})",
            self.seed,
            self.fact_rows,
            self.dim_a_rows,
            self.dim_b_rows,
            self.equal_width_fact,
            self.families
        )
    }
}

fn clone_with_config(
    base: &SessionContext,
    config: ExecutionConfig,
    host: &Arc<GlobalContext>,
    spill_dir: &Path,
) -> SessionContext {
    let mut ctx =
        SessionContext::with_config_for_host(config, Arc::clone(host)).with_spill_dir(spill_dir);
    for (name, source) in base.catalog() {
        ctx.register_table(name, Arc::clone(source));
    }
    ctx
}

fn run_stream_with_exec(
    session: &SessionContext,
    sql: &str,
    exec: QueryExecution,
) -> Result<Vec<Vec<ScalarValue>>, String> {
    let stmt_ctx = session.statement_context(exec);
    let statement = stmt_ctx
        .query_logical_plan(sql)
        .map_err(|e| format!("{e}"))?;
    let schema = statement.schema();
    let stream = PlannedQuery {
        ctx: &stmt_ctx,
        plan: (*statement).clone(),
        sink: None,
    }
    .prepare_lazy_stream(|_| ())
    .map_err(|e| format!("{e}"))?;
    let mut batches = Vec::new();
    for batch in stream {
        batches.push(batch.map_err(|e| format!("{e}"))?);
    }
    concat_batches_to_rows(Arc::new(schema), &batches).map_err(|e| format!("{e}"))
}

fn populate_axis_a(session: &mut SessionContext, case: &AxisACase) -> Result<(), String> {
    let mut rng = SplitMixRng::new(case.seed ^ 0xA515_A001);
    let ddl = if case.equal_width_fact {
        "CREATE TEMP TABLE t_fact (id BIGINT, k BIGINT, grp BIGINT, v BIGINT, eb BIGINT, d DOUBLE)"
    } else {
        "CREATE TEMP TABLE t_fact (id BIGINT, k BIGINT, grp BIGINT, v BIGINT, eb BIGINT, d DOUBLE, tag VARCHAR, s VARCHAR)"
    };
    session
        .execute_etl_sql(ddl)
        .map_err(|e| format!("create t_fact: {e}"))?;

    let tags = [
        "NULL",
        "'A'",
        "'B'",
        "'C'",
        "'shared_prefix_tag_alpha_01'",
        "'shared_prefix_tag_alpha_02'",
    ];
    let strs = [
        "NULL",
        "'goose_shared_pfx__0001_alpha'",
        "'goose_shared_pfx__0001_beta_tail'",
        "'goose_shared_pfx__0002_gamma'",
        "'goose_shared_pfx__0003_delta_extra'",
        "'goose_shared_pfx__0004_omega'",
    ];

    for start in (0..case.fact_rows).step_by(500) {
        let end = (start + 500).min(case.fact_rows);
        let mut sql = String::with_capacity((end - start) * 88 + 32);
        sql.push_str("INSERT INTO t_fact VALUES ");
        for id in start..end {
            if id > start {
                sql.push(',');
            }
            let k = fmt_opt_i64(gen_skewed_key(&mut rng));
            let grp = if rng_bool(&mut rng, 1, 14) {
                "NULL".into()
            } else {
                rng.gen_range(0, 12).to_string()
            };
            let v = if rng_bool(&mut rng, 1, 10) {
                "NULL".into()
            } else {
                ((rng.gen_range(0, 200_001) as i64) - 100_000).to_string()
            };
            let (eb, d) = (fmt_extreme_i64(rng.next_u64()), fmt_f64_sql(rng.next_u64()));
            if case.equal_width_fact {
                let _ = write!(sql, "({id},{k},{grp},{v},{eb},{d})");
            } else {
                let (tag, s) = (
                    tags[(rng.next_u64() as usize) % tags.len()],
                    strs[(rng.next_u64() as usize) % strs.len()],
                );
                let _ = write!(sql, "({id},{k},{grp},{v},{eb},{d},{tag},{s})");
            }
        }
        session
            .execute_etl_sql(&sql)
            .map_err(|e| format!("insert t_fact: {e}"))?;
    }

    session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_dim_a (a_id BIGINT, k BIGINT, tag VARCHAR, s VARCHAR, note VARCHAR, av BIGINT)",
        )
        .map_err(|e| format!("create t_dim_a: {e}"))?;
    if case.dim_a_rows > 0 {
        let notes = [
            "NULL",
            "'note_shared_prefix_keep_001'",
            "'note_shared_prefix_skip_row'",
            "'please_skip_filtered'",
        ];
        let dtags = ["NULL", "'A'", "'B'", "'C'"];
        let mut sql = String::from("INSERT INTO t_dim_a VALUES ");
        for a_id in 0..case.dim_a_rows {
            if a_id > 0 {
                sql.push(',');
            }
            let k = fmt_opt_i64(gen_skewed_key(&mut rng));
            let (tag, s, note) = (
                dtags[(rng.next_u64() as usize) % 4],
                strs[(rng.next_u64() as usize) % strs.len()],
                notes[(rng.next_u64() as usize) % 4],
            );
            let av = if rng_bool(&mut rng, 1, 8) {
                "NULL".into()
            } else {
                ((rng.gen_range(0, 10_000) as i64) - 5_000).to_string()
            };
            let _ = write!(sql, "({a_id},{k},{tag},{s},{note},{av})");
        }
        session
            .execute_etl_sql(&sql)
            .map_err(|e| format!("insert t_dim_a: {e}"))?;
    }

    session
        .execute_etl_sql(
            "CREATE TEMP TABLE t_dim_b (b_id BIGINT, k BIGINT, tag VARCHAR, bv BIGINT, bd DOUBLE)",
        )
        .map_err(|e| format!("create t_dim_b: {e}"))?;
    if case.dim_b_rows > 0 {
        let dtags = ["NULL", "'A'", "'B'", "'C'"];
        let mut sql = String::from("INSERT INTO t_dim_b VALUES ");
        for b_id in 0..case.dim_b_rows {
            if b_id > 0 {
                sql.push(',');
            }
            let (k, tag) = (
                fmt_opt_i64(gen_skewed_key(&mut rng)),
                dtags[(rng.next_u64() as usize) % 4],
            );
            let (bv, bd) = (
                (rng.gen_range(0, 4_000) as i64) - 2_000,
                fmt_f64_sql(rng.next_u64()),
            );
            let _ = write!(sql, "({b_id},{k},{tag},{bv},{bd})");
        }
        session
            .execute_etl_sql(&sql)
            .map_err(|e| format!("insert t_dim_b: {e}"))?;
    }
    Ok(())
}

fn build_query(
    family: usize,
    case: &AxisACase,
    rng: &mut SplitMixRng,
    h: Option<&RefCell<TransitionHits>>,
) -> (String, bool) {
    let lim = 5 + (rng.gen_range(0, 25) as usize);
    let fam = family % 8;
    if let Some(hc) = h {
        let mut m = hc.borrow_mut();
        match fam {
            0 => {
                m.join_left_non_preserved_hits += 1;
                m.agg_combinable_hits += 1;
                m.topn_hits += 1;
            }
            1 => {
                m.join_inner_hits += 1;
                m.cross_side_or_hits += 1;
                m.full_sort_hits += 1;
            }
            2 => {
                m.join_right_hits += 1;
                m.agg_combinable_hits += 1;
                m.full_sort_hits += 1;
            }
            3 => {
                m.join_full_outer_hits += 1;
                m.agg_combinable_hits += 1;
                m.full_sort_hits += 1;
            }
            4 => {
                m.exists_semi_anti_hits += 1;
                m.agg_combinable_hits += 1;
                m.agg_distinct_hits += 1;
            }
            5 => {
                m.join_inner_hits += 1;
                m.subquery_group_join_hits += 1;
                m.agg_combinable_hits += 1;
                m.topn_hits += 1;
            }
            6 => {
                m.window_rank_self_join_hits += 1;
                m.join_inner_hits += 1;
                m.topn_hits += 1;
            }
            _ => {
                m.full_sort_hits += 1;
                m.agg_combinable_hits += 1;
            }
        }
    }
    match fam {
        0 => (
            format!(
                "SELECT f.grp, a.tag, COUNT(*) AS cnt, SUM(f.v) AS sv, MIN(a.s) AS mins, MAX(a.s) AS maxs, MIN(f.eb) AS mineb \
                 FROM t_fact f LEFT JOIN t_dim_a a ON f.k = a.k AND a.note NOT LIKE '%skip%' \
                 WHERE f.d IS NOT NULL OR a.av IS NULL GROUP BY f.grp, a.tag \
                 ORDER BY cnt DESC, f.grp ASC, a.tag ASC LIMIT {lim}"
            ),
            true,
        ),
        1 => (
            "SELECT f.id, a.a_id, b.b_id, a.tag AS atag, b.tag AS btag, f.v, a.s \
             FROM t_fact f INNER JOIN t_dim_a a ON f.k = a.k INNER JOIN t_dim_b b ON f.grp = b.k \
             WHERE (a.tag = 'A' AND b.tag = 'B') OR (a.tag = 'B' AND b.tag = 'A') \
             ORDER BY f.v DESC, f.id ASC, a.a_id ASC, b.b_id ASC"
                .into(),
            true,
        ),
        2 => (
            "SELECT a.k, a.tag, COUNT(*) AS cnt, SUM(f.v) AS sv, MIN(a.s) AS mins, MAX(a.s) AS maxs \
             FROM t_fact f RIGHT JOIN t_dim_a a ON f.k = a.k GROUP BY a.k, a.tag ORDER BY a.k ASC, a.tag ASC"
                .into(),
            true,
        ),
        3 => (
            "SELECT COALESCE(f.k, a.k, -999) AS ck, a.tag, COUNT(*) AS cnt, SUM(f.v) AS sv, MAX(f.eb) AS maxeb, MIN(a.s) AS mins \
             FROM t_fact f FULL OUTER JOIN t_dim_a a ON f.k = a.k \
             GROUP BY COALESCE(f.k, a.k, -999), a.tag ORDER BY ck ASC, a.tag ASC"
                .into(),
            true,
        ),
        4 => {
            let (dist, mm) = if case.equal_width_fact {
                ("COUNT(DISTINCT f.k)", "MIN(f.eb) AS minx, MAX(f.eb) AS maxx")
            } else {
                ("COUNT(DISTINCT f.tag)", "MIN(f.s) AS minx, MAX(f.s) AS maxx")
            };
            (
                format!(
                    "SELECT f.grp, COUNT(*) AS cnt, {dist} AS dc, SUM(f.v) AS sv, {mm} FROM t_fact f \
                     WHERE EXISTS (SELECT 1 FROM t_dim_a a WHERE a.k = f.k AND a.note NOT LIKE '%skip%') \
                       AND NOT EXISTS (SELECT 1 FROM t_dim_b b WHERE b.k = f.k AND b.tag = 'C') GROUP BY f.grp"
                ),
                false,
            )
        }
        5 => (
            format!(
                "SELECT a.a_id, a.k, a.tag, a.s, g.sv, g.cnt FROM t_dim_a a \
                 INNER JOIN (SELECT k, SUM(v) AS sv, COUNT(*) AS cnt FROM t_fact GROUP BY k) g ON a.k = g.k \
                 WHERE a.note IS NULL OR a.note NOT LIKE '%skip%' ORDER BY g.sv DESC, a.a_id ASC LIMIT {lim}"
            ),
            true,
        ),
        6 => {
            let mr = 6 + (rng.gen_range(0, 12) as usize);
            (
                format!(
                    "WITH w AS (SELECT id, grp, k, v, \
                        ROW_NUMBER() OVER (PARTITION BY grp ORDER BY k ASC, id ASC) AS rn, \
                        RANK() OVER (PARTITION BY grp ORDER BY k ASC) AS rnk, \
                        DENSE_RANK() OVER (PARTITION BY grp ORDER BY k ASC) AS drnk FROM t_fact) \
                     SELECT w1.grp, w1.id, w2.id AS pid, w1.rn, w1.rnk, w1.drnk, w1.v - w2.v AS dv \
                     FROM w w1 INNER JOIN w w2 ON w1.grp = w2.grp AND w1.rn = w2.rn + 1 \
                     WHERE w1.rn <= {mr} ORDER BY w1.grp ASC, w1.rn ASC, w1.id ASC LIMIT {lim}"
                ),
                true,
            )
        }
        _ if rng_bool(rng, 1, 2) => (
            "SELECT id, k, grp, v, eb, d FROM t_fact WHERE v IS NOT NULL OR d IS NULL ORDER BY k ASC, v DESC, eb ASC, id ASC"
                .into(),
            true,
        ),
        _ => (
            "SELECT id, k, COUNT(*) AS cnt, SUM(v) AS sv, MAX(eb) AS meb FROM t_fact GROUP BY id, k"
                .into(),
            false,
        ),
    }
}

fn is_clean_oom(msg: &str) -> bool {
    let l = msg.to_ascii_lowercase();
    ["memory", "oom", "out of", "spill", "budget", "limit"]
        .iter()
        .any(|k| l.contains(k))
}

fn is_subquery_needs_decorrelation(msg: &str) -> bool {
    let l = msg.to_ascii_lowercase();
    l.contains("decorrelat") || l.contains("subquery") || l.contains("outercolumn")
}

fn run_axis_a_case(
    case: &AxisACase,
    host: &Arc<GlobalContext>,
    hits: Option<&RefCell<TransitionHits>>,
) -> Result<(), String> {
    let tmp = tempfile::tempdir().map_err(|e| format!("tempdir: {e}"))?;
    let spill_dir = tmp.path().join("spill");
    std::fs::create_dir_all(&spill_dir).map_err(|e| format!("mkdir spill: {e}"))?;

    {
        let base_cfg = ExecutionConfig::for_host(host)
            .with_num_drivers(1)
            .with_memory_limit_bytes(Some(64 << 20));
        let mut session = SessionContext::with_config_for_host(base_cfg, Arc::clone(host))
            .with_spill_dir(&spill_dir);
        populate_axis_a(&mut session, case)?;

        let mut qrng = SplitMixRng::new(case.seed ^ 0x5EED_CAFE);
        for (q_idx, &fam) in case.families.iter().enumerate() {
            let (sql, ordered) = build_query(fam, case, &mut qrng, hits);
            let policy = if ordered {
                ResultPolicy::ordered()
            } else {
                ResultPolicy::unordered()
            };
            let raw_plan = session
                .query_logical_plan(&sql)
                .map_err(|e| format!("plan `{sql}`: {e}"))?;

            let leg2 = match exec_unoptimized_rows(&session, &sql) {
                Ok(rows) => {
                    if let Some(h) = hits {
                        h.borrow_mut().unopt_1t_hits += 1;
                    }
                    rows
                }
                Err(e) if is_subquery_needs_decorrelation(&e.to_string()) => {
                    exec_query_rows(&session, &sql)
                        .map_err(|e2| format!("1t opt failed `{sql}`: {e2}"))?
                }
                Err(e) => return Err(format!("1t unopt failed `{sql}`: {e}")),
            };

            let baseline = if case.fact_rows <= 600 {
                let ora = eval_oracle(&raw_plan, &session)
                    .map_err(|e| format!("eval_oracle `{sql}`: {e}"))?;
                compare_rows(&ora, &leg2, &policy)
                    .map_err(|d| format!("1t vs eval_oracle mismatch `{sql}`:\n{d}"))?;
                if let Some(h) = hits {
                    h.borrow_mut().eval_oracle_hits += 1;
                }
                ora
            } else {
                leg2
            };

            for th in [8usize, 16] {
                let cfg = ExecutionConfig::for_host(host)
                    .with_num_drivers(th)
                    .with_memory_limit_bytes(Some(64 << 20));
                let th_sess = clone_with_config(&session, cfg, host, &spill_dir);
                let pool = MemoryPool::for_host(64 << 20, Arc::clone(host));
                let mut exec = QueryExecution::default();
                exec.query_pool = Some(Arc::clone(&pool));
                let rows = run_stream_with_exec(&th_sess, &sql, exec)
                    .map_err(|e| format!("{th}t opt failed `{sql}`: {e}"))?;
                if pool.reserved_bytes() != 0 {
                    return Err(format!("{th}t pool leak: {}", pool.reserved_bytes()));
                }
                compare_rows(&baseline, &rows, &policy)
                    .map_err(|d| format!("{th}t mismatch `{sql}`:\n{d}"))?;
            }

            for (limit, is_primary) in [(128 * 1024usize, true), (512usize, false)] {
                if !is_primary && !(case.ordinal.is_multiple_of(8) && q_idx == 1) {
                    continue;
                }
                let cfg = ExecutionConfig::for_host(host)
                    .with_num_drivers(8)
                    .with_memory_limit_bytes(Some(limit));
                let sp_sess = clone_with_config(&session, cfg, host, &spill_dir);
                let sp_pool = MemoryPool::for_host(limit, Arc::clone(host));
                let mut sp_exec = QueryExecution::default();
                sp_exec.query_pool = Some(Arc::clone(&sp_pool));
                match run_stream_with_exec(&sp_sess, &sql, sp_exec) {
                    Ok(rows) => {
                        if sp_pool.reserved_bytes() != 0 {
                            return Err(format!(
                                "pool leak after {limit}B spill: {}",
                                sp_pool.reserved_bytes()
                            ));
                        }
                        compare_rows(&baseline, &rows, &policy)
                            .map_err(|d| format!("8t {limit}B spill mismatch `{sql}`:\n{d}"))?;
                        if is_primary && let Some(h) = hits {
                            h.borrow_mut().spill_parity_hits += 1;
                        }
                    }
                    Err(e) => {
                        if !is_clean_oom(&e) {
                            return Err(format!("non-OOM error at {limit}B on `{sql}`: {e}"));
                        }
                        if sp_pool.reserved_bytes() != 0 {
                            return Err(format!(
                                "pool leak after {limit}B OOM: {}",
                                sp_pool.reserved_bytes()
                            ));
                        }
                        if let Some(h) = hits {
                            h.borrow_mut().oom_clean_hits += 1;
                        }
                    }
                }
            }

            if case.ordinal.is_multiple_of(4) && q_idx == 0 {
                let dist_cfg = ExecutionConfig::for_host(host)
                    .with_num_drivers(4)
                    .with_memory_limit_bytes(Some(16 << 20))
                    .with_execution_mode(ExecutionMode::DistributedInProcess { num_workers: 3 });
                let dist_sess = clone_with_config(&session, dist_cfg, host, &spill_dir);
                let dist_rows = exec_query_rows(&dist_sess, &sql)
                    .map_err(|e| format!("3-worker distributed `{sql}`: {e}"))?;
                compare_rows(&baseline, &dist_rows, &policy)
                    .map_err(|d| format!("3-worker distributed mismatch `{sql}`:\n{d}"))?;

                let cancel_flag = Arc::new(AtomicBool::new(true));
                let local_cancel_cfg = ExecutionConfig::for_host(host)
                    .with_num_drivers(16)
                    .with_memory_limit_bytes(Some(64 << 20));
                let local_cancel_sess =
                    clone_with_config(&session, local_cancel_cfg, host, &spill_dir);
                let local_cancel_exec = local_cancel_sess
                    .query_execution(Arc::clone(&cancel_flag), ScanByteBudget::new(None));
                let local_cancel_pool = local_cancel_exec.query_pool.clone().expect("pool");
                let _ = run_stream_with_exec(&local_cancel_sess, &sql, local_cancel_exec);
                if local_cancel_pool.reserved_bytes() != 0 {
                    return Err(format!(
                        "local cancel leak: {}",
                        local_cancel_pool.reserved_bytes()
                    ));
                }

                let dist_cancel_exec =
                    dist_sess.query_execution(cancel_flag, ScanByteBudget::new(None));
                let dist_cancel_pool = dist_cancel_exec.query_pool.clone().expect("pool");
                let _ = run_stream_with_exec(&dist_sess, &sql, dist_cancel_exec);
                if dist_cancel_pool.reserved_bytes() != 0 {
                    return Err(format!(
                        "distributed cancel leak: {}",
                        dist_cancel_pool.reserved_bytes()
                    ));
                }

                if let Some(h) = hits {
                    let mut m = h.borrow_mut();
                    m.distributed_3worker_hits += 1;
                    m.pre_cancelled_zero_leak_hits += 1;
                }
            }
        }
    }

    let leftover = count_regular_files(&spill_dir);
    if leftover != 0 {
        return Err(format!("leftover spill files: {leftover}"));
    }
    if let Some(h) = hits {
        let mut m = h.borrow_mut();
        m.axis_a_seeds += 1;
        m.zero_leak_verifications += 1;
        if case.fact_rows > 4096 && case.equal_width_fact {
            m.large_morsel_equal_width_hits += 1;
        }
        if case.dim_a_rows == 0 || case.dim_b_rows == 0 {
            m.empty_dim_hits += 1;
        }
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct EventRow {
    id: i64,
    part: Option<String>,
    val: Option<i64>,
    flag: Option<bool>,
}

#[derive(Clone, Debug)]
enum IceOp {
    Insert(Vec<EventRow>),
    DeleteByPartAndMod {
        part: &'static str,
        rem: i64,
    },
    UpdateAddVal {
        min_id: i64,
        max_id: i64,
        delta: i64,
    },
    Merge(Vec<EventRow>),
    Optimize,
}

#[derive(Clone, Debug)]
struct AxisBCase {
    seed: u64,
    ordinal: usize,
    ops: Vec<IceOp>,
}

impl fmt::Display for AxisBCase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "AxisBCase(seed=0x{:016x}, ops_len={})",
            self.seed,
            self.ops.len()
        )
    }
}

fn fmt_event_sql(r: &EventRow) -> String {
    let p = r
        .part
        .as_ref()
        .map_or_else(|| "NULL".into(), |s| format!("'{s}'"));
    let fl = r.flag.map_or_else(|| "NULL".into(), |b| b.to_string());
    format!("({},{p},{},{fl})", r.id, fmt_opt_i64(r.val))
}

fn collect_jsons(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for p in entries.flatten().map(|e| e.path()) {
        if p.is_dir() {
            collect_jsons(&p, out);
        } else if p.extension().and_then(|x| x.to_str()) == Some("json") {
            out.push(p);
        }
    }
}

fn latest_snapshot_id(dir: &Path) -> Result<Option<i64>, String> {
    let mut files = Vec::new();
    collect_jsons(dir, &mut files);
    files.sort();
    let mut best: Option<(i64, i64)> = None;
    for path in files {
        let Ok(txt) = std::fs::read_to_string(&path) else {
            continue;
        };
        let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) else {
            continue;
        };
        if let Some(fv) = val
            .get("format-version")
            .and_then(serde_json::Value::as_i64)
            && fv != 3
        {
            return Err(format!("expected Iceberg format-version 3, got {fv}"));
        }
        let seq = val
            .get("last-sequence-number")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0);
        if let Some(sid) = val
            .get("current-snapshot-id")
            .and_then(serde_json::Value::as_i64)
            && sid >= 0
            && best.is_none_or(|(bseq, _)| seq >= bseq)
        {
            best = Some((seq, sid));
        }
    }
    Ok(best.map(|(_, id)| id))
}

fn materialize_shadow(
    ref_sess: &mut SessionContext,
    rows: &[EventRow],
    pruned: bool,
) -> Result<Vec<Vec<ScalarValue>>, String> {
    let _ = ref_sess.execute_etl_sql("DROP TABLE IF EXISTS exp_t");
    ref_sess
        .execute_etl_sql(
            "CREATE TEMP TABLE exp_t (id BIGINT, part VARCHAR, val BIGINT, flag BOOLEAN)",
        )
        .map_err(|e| format!("exp_t: {e}"))?;
    if !rows.is_empty() {
        let vals: Vec<String> = rows.iter().map(fmt_event_sql).collect();
        ref_sess
            .execute_etl_sql(&format!("INSERT INTO exp_t VALUES {}", vals.join(",")))
            .map_err(|e| format!("ins exp_t: {e}"))?;
    }
    let q = if pruned {
        "SELECT val, id FROM exp_t"
    } else {
        "SELECT id, part, val, flag FROM exp_t"
    };
    output_to_rows(
        ref_sess
            .execute_etl_sql(q)
            .map_err(|e| format!("sel exp_t: {e}"))?,
    )
    .map_err(|e| format!("rows exp_t: {e}"))
}

fn has_metrics_and_children(v: &serde_json::Value) -> (bool, bool) {
    match v {
        serde_json::Value::Object(m) => m.values().fold(
            (m.contains_key("metrics"), m.contains_key("children")),
            |(am, ac), x| {
                let (xm, xc) = has_metrics_and_children(x);
                (am || xm, ac || xc)
            },
        ),
        serde_json::Value::Array(a) => a.iter().fold((false, false), |(am, ac), x| {
            let (xm, xc) = has_metrics_and_children(x);
            (am || xm, ac || xc)
        }),
        _ => (false, false),
    }
}

fn gen_axis_b_case(seed: u64, ordinal: usize) -> AxisBCase {
    let mut rng = SplitMixRng::new(seed ^ 0x1CEB_E003);
    let parts = ["us", "eu", "ap"];
    let mut next_id = 1i64;
    let mk_batch = |n: usize, r: &mut SplitMixRng, nid: &mut i64| -> Vec<EventRow> {
        (0..n)
            .map(|_| {
                let id = *nid;
                *nid += 1;
                EventRow {
                    id,
                    part: (!rng_bool(r, 1, 10))
                        .then(|| parts[(r.next_u64() as usize) % 3].to_string()),
                    val: (!rng_bool(r, 1, 8)).then(|| (r.gen_range(0, 500) as i64) - 100),
                    flag: (!rng_bool(r, 1, 10)).then(|| rng_bool(r, 1, 2)),
                }
            })
            .collect()
    };
    let b1 = mk_batch(18 + (rng.gen_range(0, 14) as usize), &mut rng, &mut next_id);
    let b2 = mk_batch(12 + (rng.gen_range(0, 14) as usize), &mut rng, &mut next_id);
    let del1 = IceOp::DeleteByPartAndMod {
        part: parts[(rng.next_u64() as usize) % 3],
        rem: rng.gen_range(0, 3) as i64,
    };
    let upd1 = IceOp::UpdateAddVal {
        min_id: 4,
        max_id: next_id - 3,
        delta: 77,
    };
    let mut msrc: Vec<EventRow> = (1..next_id)
        .step_by(3)
        .map(|id| EventRow {
            id,
            part: Some(parts[(rng.next_u64() as usize) % 3].to_string()),
            val: Some(rng.gen_range(10, 200) as i64),
            flag: Some(rng_bool(&mut rng, 1, 2)),
        })
        .collect();
    msrc.extend(mk_batch(8, &mut rng, &mut next_id));
    let b3 = mk_batch(6, &mut rng, &mut next_id);
    let upd2 = IceOp::UpdateAddVal {
        min_id: 2,
        max_id: next_id / 2,
        delta: -33,
    };
    let del2 = IceOp::DeleteByPartAndMod {
        part: parts[((rng.next_u64() as usize) + 1) % 3],
        rem: 1,
    };
    AxisBCase {
        seed,
        ordinal,
        ops: vec![
            IceOp::Insert(b1),
            IceOp::Insert(b2),
            del1,
            upd1,
            IceOp::Merge(msrc),
            IceOp::Optimize,
            IceOp::Insert(b3),
            upd2,
            del2,
        ],
    }
}

fn run_axis_b_case(
    case: &AxisBCase,
    host: &Arc<GlobalContext>,
    hits: Option<&RefCell<TransitionHits>>,
) -> Result<(), String> {
    let ice_dir = tempfile::tempdir().map_err(|e| format!("ice_dir: {e}"))?;
    let tbl_dir = ice_dir.path().join(format!("events_{}", case.ordinal));
    let cfg = ExecutionConfig::for_host(host)
        .with_num_drivers(8)
        .with_memory_limit_bytes(Some(64 << 20));
    let mut session = SessionContext::with_config_for_host(cfg, Arc::clone(host));
    let ref_cfg = ExecutionConfig::for_host(host).with_memory_limit_bytes(Some(16 << 20));
    let mut ref_sess = SessionContext::with_config_for_host(ref_cfg, Arc::clone(host));

    let create_sql = format!(
        "CREATE TABLE events (id BIGINT, part VARCHAR, val BIGINT, flag BOOLEAN) \
         USING ICEBERG LOCATION '{}' WITH ('format-version' = '3')",
        tbl_dir.display()
    );
    session
        .execute_etl_sql(&create_sql)
        .map_err(|e| format!("CREATE ICEBERG failed: {e}"))?;
    if let Some(h) = hits {
        h.borrow_mut().iceberg_v3_create_hits += 1;
    }

    let mut shadow: BTreeMap<i64, EventRow> = BTreeMap::new();
    let mut snapshots: Vec<(i64, Vec<EventRow>)> = Vec::new();
    let mut trace = vec![create_sql];

    for (idx, op) in case.ops.iter().enumerate() {
        match op {
            IceOp::Insert(batch) => {
                let vals: Vec<String> = batch.iter().map(fmt_event_sql).collect();
                let sql = format!("INSERT INTO events VALUES {}", vals.join(","));
                session
                    .execute_etl_sql(&sql)
                    .map_err(|e| format!("INSERT {idx}: {e}"))?;
                for r in batch {
                    shadow.insert(r.id, r.clone());
                }
                trace.push(sql);
                if let Some(h) = hits {
                    h.borrow_mut().iceberg_insert_hits += 1;
                }
            }
            IceOp::DeleteByPartAndMod { part, rem } => {
                let sql = format!("DELETE FROM events WHERE part = '{part}' AND (id % 3) = {rem}");
                session
                    .execute_etl_sql(&sql)
                    .map_err(|e| format!("DELETE {idx}: {e}"))?;
                shadow.retain(|id, r| !(r.part.as_deref() == Some(*part) && (*id % 3) == *rem));
                trace.push(sql);
                if let Some(h) = hits {
                    h.borrow_mut().iceberg_delete_hits += 1;
                }
            }
            IceOp::UpdateAddVal {
                min_id,
                max_id,
                delta,
            } => {
                let sql = format!(
                    "UPDATE events SET val = COALESCE(val, 0) + ({delta}), flag = true WHERE id >= {min_id} AND id <= {max_id}"
                );
                session
                    .execute_etl_sql(&sql)
                    .map_err(|e| format!("UPDATE {idx}: {e}"))?;
                for (id, r) in &mut shadow {
                    if *id >= *min_id && *id <= *max_id {
                        r.val = Some(r.val.unwrap_or(0) + *delta);
                        r.flag = Some(true);
                    }
                }
                trace.push(sql);
                if let Some(h) = hits {
                    h.borrow_mut().iceberg_update_hits += 1;
                }
            }
            IceOp::Merge(src) => {
                let stg = format!("stg_{idx}");
                let c_sql = format!(
                    "CREATE TEMP TABLE {stg} (id BIGINT, part VARCHAR, val BIGINT, flag BOOLEAN)"
                );
                let vals: Vec<String> = src.iter().map(fmt_event_sql).collect();
                let i_sql = format!("INSERT INTO {stg} VALUES {}", vals.join(","));
                let m_sql = format!(
                    "MERGE INTO events t USING {stg} s ON t.id = s.id \
                     WHEN MATCHED AND s.flag = false THEN DELETE \
                     WHEN MATCHED THEN UPDATE SET val = COALESCE(t.val, 0) + COALESCE(s.val, 0), part = s.part, flag = s.flag \
                     WHEN NOT MATCHED THEN INSERT (id, part, val, flag) VALUES (s.id, s.part, s.val, s.flag)"
                );
                session
                    .execute_etl_sql(&c_sql)
                    .map_err(|e| format!("create stg: {e}"))?;
                session
                    .execute_etl_sql(&i_sql)
                    .map_err(|e| format!("insert stg: {e}"))?;
                session
                    .execute_etl_sql(&m_sql)
                    .map_err(|e| format!("MERGE {idx}: {e}"))?;
                for s in src {
                    if let Some(t) = shadow.get_mut(&s.id) {
                        if s.flag == Some(false) {
                            shadow.remove(&s.id);
                        } else {
                            t.val = Some(t.val.unwrap_or(0) + s.val.unwrap_or(0));
                            t.part.clone_from(&s.part);
                            t.flag = s.flag;
                        }
                    } else {
                        shadow.insert(s.id, s.clone());
                    }
                }
                trace.extend([c_sql, i_sql, m_sql]);
                if let Some(h) = hits {
                    h.borrow_mut().iceberg_merge_hits += 1;
                }
            }
            IceOp::Optimize => {
                session
                    .execute_etl_sql("OPTIMIZE events")
                    .map_err(|e| format!("OPTIMIZE {idx}: {e}"))?;
                trace.push("OPTIMIZE events".into());
                if let Some(h) = hits {
                    h.borrow_mut().iceberg_optimize_hits += 1;
                }
            }
        }

        let live_vec: Vec<EventRow> = shadow.values().cloned().collect();
        let exp = materialize_shadow(&mut ref_sess, &live_vec, false)?;
        let act = output_to_rows(
            session
                .execute_etl_sql("SELECT id, part, val, flag FROM events")
                .map_err(|e| format!("SELECT: {e}"))?,
        )
        .map_err(|e| format!("rows: {e}"))?;
        compare_rows(&exp, &act, &ResultPolicy::unordered()).map_err(|d| {
            format!(
                "live mismatch step {idx}!\nSQL:\n{}\nDiff: {d}",
                trace.join(";\n")
            )
        })?;

        if let Some(sid) = latest_snapshot_id(&tbl_dir)?
            && snapshots.last().is_none_or(|(prev, _)| *prev != sid)
        {
            snapshots.push((sid, live_vec));
        }
    }

    let pruned_vec: Vec<EventRow> = shadow
        .values()
        .filter(|r| r.flag == Some(true) && r.part.as_deref() == Some("us") && r.id >= 3)
        .cloned()
        .collect();
    let exp_p = materialize_shadow(&mut ref_sess, &pruned_vec, true)?;
    let act_p = output_to_rows(
        session
            .execute_etl_sql(
                "SELECT val, id FROM events WHERE flag = true AND part = 'us' AND id >= 3",
            )
            .map_err(|e| format!("pruned select: {e}"))?,
    )
    .map_err(|e| format!("pruned rows: {e}"))?;
    compare_rows(&exp_p, &act_p, &ResultPolicy::unordered())
        .map_err(|d| format!("pruned scan mismatch: {d}"))?;
    if let Some(h) = hits {
        h.borrow_mut().iceberg_pruned_scan_hits += 1;
    }

    if snapshots.is_empty() {
        return Err("no Iceberg snapshots found on local filesystem".into());
    }
    for (sid, hist_vec) in &snapshots {
        let exp = materialize_shadow(&mut ref_sess, hist_vec, false)?;
        let tt_sql = format!("SELECT id, part, val, flag FROM events AT (VERSION => {sid})");
        let act = output_to_rows(
            session
                .execute_etl_sql(&tt_sql)
                .map_err(|e| format!("`{tt_sql}`: {e}"))?,
        )
        .map_err(|e| format!("tt rows: {e}"))?;
        compare_rows(&exp, &act, &ResultPolicy::unordered()).map_err(|d| {
            format!(
                "time-travel mismatch version {sid}!\nSQL:\n{}\nDiff: {d}",
                trace.join(";\n")
            )
        })?;
        if let Some(h) = hits {
            h.borrow_mut().iceberg_time_travel_hits += 1;
        }
    }

    let tid = shadow.keys().next().copied().unwrap_or(1);
    let exp_out = session
        .execute_etl_sql(&format!(
            "EXPLAIN ANALYZE FORMAT JSON SELECT id, val FROM events WHERE flag = true AND id = {tid}"
        ))
        .map_err(|e| format!("EXPLAIN ANALYZE FORMAT JSON: {e}"))?;
    let SqlOutput::Explain(jtxt) = exp_out else {
        return Err(format!("expected SqlOutput::Explain, got {exp_out:?}"));
    };
    let jval: serde_json::Value = serde_json::from_str(jtxt.trim())
        .map_err(|e| format!("invalid EXPLAIN JSON ({e}): {jtxt}"))?;
    let (hm, hc) = has_metrics_and_children(&jval);
    if !hm || !hc {
        return Err(format!(
            "EXPLAIN JSON missing metrics={hm} or children={hc}: {jtxt}"
        ));
    }

    let pool = MemoryPool::for_host(64 << 20, Arc::clone(host));
    let mut exec = QueryExecution::default();
    exec.query_pool = Some(Arc::clone(&pool));
    let _ = run_stream_with_exec(&session, "SELECT id, val FROM events", exec)?;
    if pool.reserved_bytes() != 0 {
        return Err(format!("Axis B pool leak: {}", pool.reserved_bytes()));
    }
    if let Some(h) = hits {
        let mut m = h.borrow_mut();
        m.axis_b_seeds += 1;
        m.iceberg_explain_json_hits += 1;
        m.zero_leak_verifications += 1;
    }
    Ok(())
}

#[test]
fn multicore_spill_and_iceberg_occ_differential_fuzz() {
    let host = GlobalContext::isolated().build();
    let hits = RefCell::new(TransitionHits::default());

    run_fuzz_suite(
        "Axis-A-Multicore-Spill-Dist",
        0x5235_4100_0000_0001,
        80,
        |seed, ordinal| {
            let mut rng = SplitMixRng::new(seed);
            let fact_rows = match ordinal % 4 {
                0 => 500 + (rng.gen_range(0, 101) as usize),
                1 => 4120 + (rng.gen_range(0, 381) as usize),
                _ => 800 + (rng.gen_range(0, 2400) as usize),
            };
            let dim_a_rows = if ordinal.is_multiple_of(11) {
                0
            } else {
                12 + (rng.gen_range(0, 109) as usize)
            };
            let dim_b_rows = if ordinal.is_multiple_of(13) {
                0
            } else {
                10 + (rng.gen_range(0, 71) as usize)
            };
            AxisACase {
                seed,
                ordinal,
                fact_rows,
                dim_a_rows,
                dim_b_rows,
                equal_width_fact: (ordinal % 2 == 1) || ordinal.is_multiple_of(8),
                families: [ordinal % 8, (ordinal * 3 + 5) % 8],
            }
        },
        |case, record| run_axis_a_case(case, &host, record.then_some(&hits)),
        |case| {
            let mut out = Vec::new();
            if case.fact_rows > 16 {
                let mut c = case.clone();
                c.fact_rows /= 2;
                out.push(c);
            }
            if case.dim_a_rows > 0 {
                let mut c = case.clone();
                c.dim_a_rows /= 2;
                out.push(c);
            }
            if case.dim_b_rows > 0 {
                let mut c = case.clone();
                c.dim_b_rows /= 2;
                out.push(c);
            }
            out
        },
        &hits,
    );

    run_fuzz_suite(
        "Axis-B-Iceberg-V3-OCC",
        0x5235_4100_0000_00B2,
        20,
        gen_axis_b_case,
        |case, record| run_axis_b_case(case, &host, record.then_some(&hits)),
        |case| {
            if case.ops.len() > 1 {
                let mut c = case.clone();
                c.ops.pop();
                vec![c]
            } else {
                Vec::new()
            }
        },
        &hits,
    );

    let final_hits = hits.into_inner();
    final_hits.assert_all_regimes_covered();
}
