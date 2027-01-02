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

//! Order-2 stage-1/stage-2 exploratory SQL query generator.

use crate::snipers::FuzzCase;
use crate::snipers::Rng;

fn gen_stage1_pair(rng: &mut Rng, s1: usize) -> (String, String) {
    let filt = match rng.pick(5) {
        0 => "",
        1 => " WHERE id <= 11",
        2 => " WHERE dim_id IS NOT NULL OR amt > 20",
        3 => " WHERE qty IS NULL OR qty >= -3",
        _ => " WHERE FALSE",
    };
    match s1 {
        0 => {
            let q = "SELECT COALESCE(dim_id, -99) + 100 AS id, dim_id, 'AAPL' AS sym, 'gold' AS tier_tag, 10 AS ts, COALESCE(\"AAPL\", 0) + COALESCE(\"GOOG\", 0) AS qty, CAST(10.00 AS DECIMAL(12, 2)) AS amt FROM (SELECT dim_id, sym, qty FROM t_sales WHERE sym IS NOT NULL) PIVOT (SUM(qty) FOR sym IN ('AAPL', 'GOOG'))".to_string();
            (q.clone(), q)
        }
        1 => {
            let q = format!(
                "SELECT id * 10 + CASE WHEN field = 'qty' THEN 1 ELSE 2 END AS id, dim_id, sym, tier_tag, ts, metric AS qty, amt FROM (SELECT id, dim_id, sym, tier_tag, ts, qty, ts AS ts_dup, amt FROM t_sales{filt}) UNPIVOT INCLUDE NULLS (metric FOR field IN (qty, ts_dup))"
            );
            (q.clone(), q)
        }
        2 => {
            let q = format!("SELECT id, dim_id, sym, tier_tag, ts, qty, amt FROM t_sales{filt}");
            (q.clone(), q)
        }
        3 => {
            let q = format!(
                "SELECT DISTINCT ON (dim_id, sym) id, dim_id, sym, tier_tag, ts, qty, amt FROM t_sales{filt} ORDER BY dim_id NULLS FIRST, sym NULLS LAST, id ASC"
            );
            (q.clone(), q)
        }
        4 => {
            let q = format!(
                "SELECT * EXCLUDE (meta, score, dt, extreme_i) REPLACE (COALESCE(qty, 0) AS qty, amt + 0.50 AS amt) RENAME (tier_tag AS tier_tag) FROM t_sales{filt}"
            );
            (q.clone(), q)
        }
        5 => {
            if rng.coin() {
                let q = format!(
                    "SELECT l.id, l.dim_id, l.sym, l.tier_tag, l.ts, l.qty, COALESCE(r.ref_price, l.amt) AS amt FROM (SELECT * FROM t_sales{filt}) l LEFT ASOF JOIN t_dim r ON r.ts <= l.ts AND l.sym = r.sym"
                );
                (q.clone(), q)
            } else {
                let sql = format!(
                    "SELECT s.id, s.dim_id, s.sym, s.tier_tag, s.ts, s.qty, COALESCE(lat.p, s.amt) AS amt FROM (SELECT * FROM t_sales{filt}) s LEFT JOIN LATERAL (SELECT d.ref_price AS p FROM t_dim d WHERE d.id = s.dim_id ORDER BY d.ts DESC, d.ref_price DESC LIMIT 1) lat ON TRUE"
                );
                let rsql = format!(
                    "SELECT s.id, s.dim_id, s.sym, s.tier_tag, s.ts, s.qty, COALESCE(lat.p, s.amt) AS amt FROM (SELECT * FROM t_sales{filt}) s LEFT JOIN (SELECT id, ref_price AS p FROM (SELECT id, ref_price, ROW_NUMBER() OVER (PARTITION BY id ORDER BY ts DESC, ref_price DESC) AS rn FROM t_dim WHERE id IS NOT NULL) x WHERE rn = 1) lat ON lat.id = s.dim_id"
                );
                (sql, rsql)
            }
        }
        6 => {
            let q = format!(
                "SELECT s.id * 100 + COALESCE(d.ts, 50) AS id, s.dim_id, s.sym, s.tier_tag, s.ts, s.qty, s.amt FROM (SELECT * FROM t_sales{filt}) s LEFT JOIN t_dim d ON (s.dim_id = d.id AND (s.qty = 1 OR s.qty = 2 OR s.qty = 3) AND d.tier = 'A') OR (s.dim_id = d.id AND (s.qty = 4 OR s.qty = 5) AND d.tier = 'B')"
            );
            (q.clone(), q)
        }
        7 => {
            let q = format!(
                "SELECT COALESCE(dim_id, -777) AS id, dim_id, MAX(sym) AS sym, MAX(tier_tag) AS tier_tag, MAX(ts) AS ts, COUNT(*) AS qty, SUM(amt) AS amt FROM t_sales{filt} GROUP BY dim_id"
            );
            (q.clone(), q)
        }
        8 => {
            let sql = format!(
                "SELECT s1.id, s1.dim_id, s1.sym, s1.tier_tag, s1.ts, s1.qty, s1.amt FROM (SELECT * FROM t_sales{filt}) s1 WHERE s1.amt IS NULL OR s1.amt >= (SELECT MIN(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id AND s2.qty >= 0)"
            );
            let rsql = format!(
                "SELECT s1.id, s1.dim_id, s1.sym, s1.tier_tag, s1.ts, s1.qty, s1.amt FROM (SELECT * FROM t_sales{filt}) s1 LEFT JOIN (SELECT dim_id, MIN(amt) AS mn FROM t_sales WHERE dim_id IS NOT NULL AND qty >= 0 GROUP BY dim_id) g ON g.dim_id = s1.dim_id WHERE s1.amt IS NULL OR (g.mn IS NOT NULL AND s1.amt >= g.mn)"
            );
            (sql, rsql)
        }
        _ => {
            let sql = format!(
                "SELECT s.id, s.dim_id, s.sym, s.tier_tag, s.ts, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN s.qty WHEN FALSE THEN CAST(1 / 0 AS BIGINT) WHEN s.qty = 99999 THEN (SELECT CAST(MAX(100.0 / s2.qty) AS BIGINT) FROM t_sales s2) WHEN s.qty IN (1, 2) THEN (SELECT COUNT(*) FROM t_uniq u2 WHERE u2.u_id = u.u_id) WHEN s.qty = 3 THEN (SELECT SUM(s3.qty) FROM t_sales s3 WHERE s3.dim_id = s.dim_id AND s3.qty > 0) ELSE s.qty END AS qty, s.amt FROM (SELECT * FROM t_sales{filt}) s LEFT JOIN t_uniq u ON s.dim_id = u.u_id"
            );
            let rsql = format!(
                "SELECT s.id, s.dim_id, s.sym, s.tier_tag, s.ts, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN s.qty WHEN s.qty IN (1, 2) THEN CASE WHEN u.u_id IS NULL THEN 0 ELSE 1 END WHEN s.qty = 3 THEN gp.sq ELSE s.qty END AS qty, s.amt FROM (SELECT * FROM t_sales{filt}) s LEFT JOIN t_uniq u ON s.dim_id = u.u_id LEFT JOIN (SELECT dim_id, SUM(qty) AS sq FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) gp ON gp.dim_id = s.dim_id"
            );
            (sql, rsql)
        }
    }
}

pub(crate) fn gen_order2_case(rng: &mut Rng, s1: usize, s2: usize) -> FuzzCase {
    let (base, rbase) = gen_stage1_pair(rng, s1);
    let has_s1_subq = base != rbase;
    let ord = rng.coin();
    let wrap_ref = |need: bool, rq: String| if need || has_s1_subq { Some(rq) } else { None };

    match s2 {
        0 => {
            if rng.coin() {
                let agg = if rng.coin() { "SUM(qty)" } else { "COUNT(amt)" };
                let sql = format!(
                    "WITH b AS ({base}) SELECT * FROM (SELECT dim_id, sym, qty, amt FROM b) PIVOT ({agg} FOR sym IN ('AAPL', 'GOOG', 'NVDA_LONG_TICKER_SYMBOL_gt16B'))"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) SELECT * FROM (SELECT dim_id, sym, qty, amt FROM b) PIVOT ({agg} FOR sym IN ('AAPL', 'GOOG', 'NVDA_LONG_TICKER_SYMBOL_gt16B'))"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(false, rsql),
                    ordered: false,
                }
            } else {
                let sql = format!(
                    "WITH b AS ({base}) SELECT * FROM (SELECT dim_id, COALESCE(sym, 'UNK') AS sym, qty FROM b) PIVOT (SUM(qty) FOR sym IN (ANY))"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) SELECT * FROM (SELECT dim_id, COALESCE(sym, 'UNK') AS sym, qty FROM b) PIVOT (SUM(qty) FOR sym IN (ANY))"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(false, rsql),
                    ordered: false,
                }
            }
        }
        1 => {
            if rng.coin() {
                let sql = format!(
                    "WITH b AS ({base}) UNPIVOT (SELECT id, qty, ts FROM b) ON qty, ts INTO NAME field VALUE metric"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) UNPIVOT (SELECT id, qty, ts FROM b) ON qty, ts INTO NAME field VALUE metric"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(false, rsql),
                    ordered: false,
                }
            } else {
                let sql = format!(
                    "WITH b AS ({base}) SELECT * FROM (SELECT id, qty, ts FROM b) UNPIVOT INCLUDE NULLS (metric FOR field IN (qty, ts))"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) SELECT * FROM (SELECT id, qty, ts FROM b) UNPIVOT INCLUDE NULLS (metric FOR field IN (qty, ts))"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(false, rsql),
                    ordered: false,
                }
            }
        }
        2 => {
            let sql = format!("SUMMARIZE SELECT dim_id, sym, tier_tag, qty, amt FROM ({base}) sub");
            let rsql =
                format!("SUMMARIZE SELECT dim_id, sym, tier_tag, qty, amt FROM ({rbase}) sub");
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(false, rsql),
                ordered: false,
            }
        }
        3 => {
            let nf = if rng.coin() {
                "NULLS FIRST"
            } else {
                "NULLS LAST"
            };
            let sql = format!(
                "WITH b AS ({base}) SELECT DISTINCT ON (dim_id) id, dim_id, sym, tier_tag, amt FROM b ORDER BY dim_id ASC {nf}, amt DESC NULLS LAST, id ASC"
            );
            let rsql = format!(
                "WITH b AS ({rbase}) SELECT DISTINCT ON (dim_id) id, dim_id, sym, tier_tag, amt FROM b ORDER BY dim_id ASC {nf}, amt DESC NULLS LAST, id ASC"
            );
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(false, rsql),
                ordered: true,
            }
        }
        4 => {
            let tail = if ord { " ORDER BY new_id ASC" } else { "" };
            let sql = format!(
                "WITH b AS ({base}) SELECT * EXCLUDE (tier_tag) REPLACE (COALESCE(qty, -1) + 2 AS qty) RENAME (id AS new_id, sym AS ticker) FROM b{tail}"
            );
            let rsql = format!(
                "WITH b AS ({rbase}) SELECT * EXCLUDE (tier_tag) REPLACE (COALESCE(qty, -1) + 2 AS qty) RENAME (id AS new_id, sym AS ticker) FROM b{tail}"
            );
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(false, rsql),
                ordered: ord,
            }
        }
        5 => {
            if rng.coin() {
                let (join_kw, cond) = match rng.pick(3) {
                    0 => ("LEFT ASOF JOIN", "ON r.ts <= l.ts AND l.sym = r.sym"),
                    1 => ("ASOF JOIN", "ON r.ts <= l.ts AND l.sym = r.sym"),
                    _ => (
                        "LEFT ASOF JOIN",
                        "MATCH_CONDITION(l.ts >= r.ts) ON l.sym = r.sym",
                    ),
                };
                let sql = format!(
                    "WITH l AS ({base}) SELECT l.id, l.sym, l.ts, r.ts AS r_ts, r.ref_price FROM l {join_kw} t_dim r {cond} ORDER BY l.id ASC"
                );
                let rsql = format!(
                    "WITH l AS ({rbase}) SELECT l.id, l.sym, l.ts, r.ts AS r_ts, r.ref_price FROM l {join_kw} t_dim r {cond} ORDER BY l.id ASC"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(false, rsql),
                    ordered: true,
                }
            } else {
                let sql = format!(
                    "WITH l AS ({base}) SELECT l.id, l.dim_id, lat.c, lat.mx FROM l LEFT JOIN LATERAL (SELECT COUNT(*) AS c, MAX(d.ref_price) AS mx FROM t_dim d WHERE d.id = l.dim_id AND d.ref_price >= COALESCE(l.amt, -999.00)) lat ON TRUE ORDER BY l.id ASC"
                );
                let rsql = format!(
                    "WITH l AS ({rbase}), lr AS (SELECT id, dim_id, amt, ROW_NUMBER() OVER (ORDER BY id ASC, COALESCE(dim_id, -9999) ASC) AS rid FROM l) SELECT lr.id, lr.dim_id, COUNT(d.id) AS c, MAX(d.ref_price) AS mx FROM lr LEFT JOIN t_dim d ON d.id = lr.dim_id AND d.ref_price >= COALESCE(lr.amt, -999.00) GROUP BY lr.rid, lr.id, lr.dim_id ORDER BY lr.id ASC"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(true, rsql),
                    ordered: true,
                }
            }
        }
        6 => {
            let join_ty = if rng.coin() { "JOIN" } else { "LEFT JOIN" };
            let lo = (rng.pick(3) as i64) - 1;
            let sql = format!(
                "WITH s AS ({base}) SELECT s.id, s.dim_id, s.qty, d.tier FROM s {join_ty} t_dim d ON (s.dim_id = d.id AND (s.qty = {lo} OR s.qty = {} OR s.qty = {}) AND d.tier = 'A') OR (s.dim_id = d.id AND s.qty IN (4, 5) AND d.tier = 'B')",
                lo + 1,
                lo + 2
            );
            let rsql = format!(
                "WITH s AS ({rbase}) SELECT s.id, s.dim_id, s.qty, d.tier FROM s {join_ty} t_dim d ON (s.dim_id = d.id AND (s.qty = {lo} OR s.qty = {} OR s.qty = {}) AND d.tier = 'A') OR (s.dim_id = d.id AND s.qty IN (4, 5) AND d.tier = 'B')",
                lo + 1,
                lo + 2
            );
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(false, rsql),
                ordered: false,
            }
        }
        7 => {
            let inner_where = match rng.pick(4) {
                0 => "",
                1 => " WHERE FALSE",
                2 => " WHERE dim_id IS NULL",
                _ => " WHERE qty IS NOT NULL",
            };
            let sql = format!(
                "WITH b AS ({base}) SELECT COUNT(*), COUNT(dim_id), SUM(cnt), MIN(s_amt), MAX(s_amt) FROM (SELECT dim_id, COUNT(*) AS cnt, SUM(amt) AS s_amt FROM b{inner_where} GROUP BY dim_id) sub"
            );
            let rsql = format!(
                "WITH b AS ({rbase}) SELECT COUNT(*), COUNT(dim_id), SUM(cnt), MIN(s_amt), MAX(s_amt) FROM (SELECT dim_id, COUNT(*) AS cnt, SUM(amt) AS s_amt FROM b{inner_where} GROUP BY dim_id) sub"
            );
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(false, rsql),
                ordered: false,
            }
        }
        8 => {
            if rng.coin() {
                let outer_w = if rng.coin() { " WHERE qty > 0" } else { "" };
                let inner_w = if rng.coin() { " WHERE qty >= 0" } else { "" };
                let sql = format!(
                    "WITH b AS ({base}) SELECT dim_id, SUM(amt) AS s_amt FROM b{outer_w} GROUP BY dim_id HAVING SUM(amt) >= COALESCE((SELECT AVG(amt) FROM b{inner_w}), CAST(-999999 AS DOUBLE))"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) SELECT g.dim_id, g.s_amt FROM (SELECT dim_id, SUM(amt) AS s_amt FROM b{outer_w} GROUP BY dim_id) g CROSS JOIN (SELECT COALESCE(AVG(amt), CAST(-999999 AS DOUBLE)) AS a FROM b{inner_w}) ga WHERE g.s_amt >= ga.a"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(true, rsql),
                    ordered: false,
                }
            } else {
                let has_inner_q = rng.coin();
                let inner_extra = if has_inner_q { " AND s2.qty > 0" } else { "" };
                let ref_inner_extra = if has_inner_q { " AND qty > 0" } else { "" };
                let outer_extra = if rng.coin() {
                    "s1.ts IS NOT NULL AND "
                } else {
                    ""
                };
                let sql = format!(
                    "WITH b AS ({base}) SELECT s1.id, s1.dim_id, s1.amt FROM b s1 WHERE {outer_extra}s1.amt > (SELECT AVG(s2.amt) FROM b s2 WHERE s2.dim_id = s1.dim_id{inner_extra})"
                );
                let rsql = format!(
                    "WITH b AS ({rbase}) SELECT s1.id, s1.dim_id, s1.amt FROM b s1 JOIN (SELECT dim_id, AVG(amt) AS a FROM b WHERE dim_id IS NOT NULL{ref_inner_extra} GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE {outer_extra}s1.amt > g.a"
                );
                FuzzCase {
                    transition: (s1, s2),
                    sql,
                    unopt_ref_sql: wrap_ref(true, rsql),
                    ordered: false,
                }
            }
        }
        _ => {
            let use_uniq = rng.coin();
            let right_tbl = if use_uniq {
                "t_uniq u ON s.dim_id = u.u_id"
            } else {
                "t_dim u ON s.dim_id = u.id"
            };
            let use_u_ref = use_uniq && rng.coin();
            let ref_expr = if use_u_ref { "u.u_id" } else { "s.dim_id" };
            let sql = format!(
                "WITH s AS ({base}) SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN CAST(-10 AS DOUBLE) WHEN s.qty = -999999 THEN (SELECT MAX(100.0 / x.qty) FROM t_sales x) WHEN FALSE THEN CAST((SELECT CAST('bad' AS BIGINT)) AS DOUBLE) WHEN s.qty = 1 THEN CAST((SELECT COUNT(*) FROM t_sales x WHERE x.dim_id = {ref_expr} AND x.qty > 0) AS DOUBLE) WHEN s.qty IN (2, 3) THEN (SELECT COALESCE(SUM(100.0 / x.qty), CAST(0 AS DOUBLE)) FROM t_sales x WHERE x.dim_id = s.dim_id AND x.qty > 0) ELSE (SELECT MAX(120.0 / s.qty + COALESCE(x.qty, 0)) FROM t_sales x WHERE x.dim_id = s.dim_id) END AS res FROM s LEFT JOIN {right_tbl}"
            );
            let b1_ref = if use_u_ref {
                "CAST(CASE WHEN u.u_id IS NULL THEN 0 ELSE COALESCE(gp.cnt_pos, 0) END AS DOUBLE)"
            } else {
                "CAST(COALESCE(gp.cnt_pos, 0) AS DOUBLE)"
            };
            let rsql = format!(
                "WITH s AS ({rbase}) SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN CAST(-10 AS DOUBLE) WHEN s.qty = 1 THEN {b1_ref} WHEN s.qty IN (2, 3) THEN COALESCE(gp.sum_inv, CAST(0 AS DOUBLE)) ELSE CASE WHEN ga.cnt_all IS NULL THEN NULL ELSE 120.0 / s.qty + ga.max_q END END AS res FROM s LEFT JOIN {right_tbl} LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt_pos, SUM(100.0 / qty) AS sum_inv FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) gp ON gp.dim_id = s.dim_id LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt_all, MAX(COALESCE(qty, 0)) AS max_q FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) ga ON ga.dim_id = s.dim_id"
            );
            FuzzCase {
                transition: (s1, s2),
                sql,
                unopt_ref_sql: wrap_ref(true, rsql),
                ordered: false,
            }
        }
    }
}
