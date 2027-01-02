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

//! Order-2 exploratory SQL and relational optimizer query generator and curated edge-case matrix.

#[derive(Clone)]
pub(crate) struct Rng([u64; 4]);

impl Rng {
    pub(crate) fn from_seed(mut z: u64) -> Self {
        let mut s = [0u64; 4];
        for slot in &mut s {
            z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            *slot = x ^ (x >> 31);
        }
        Self(s)
    }

    pub(crate) fn next_u64(&mut self) -> u64 {
        let res = (self.0[0].wrapping_add(self.0[3]))
            .rotate_left(23)
            .wrapping_add(self.0[0]);
        let t = self.0[1] << 17;
        self.0[2] ^= self.0[0];
        self.0[3] ^= self.0[1];
        self.0[1] ^= self.0[2];
        self.0[0] ^= self.0[3];
        self.0[2] ^= t;
        self.0[3] = self.0[3].rotate_left(45);
        res
    }

    pub(crate) fn pick(&mut self, n: usize) -> usize {
        (self.next_u64() as usize) % n
    }

    pub(crate) fn coin(&mut self) -> bool {
        (self.next_u64() & 1) == 1
    }
}

pub(crate) const STATES: [&str; 10] = [
    "Pivot",
    "Unpivot",
    "Summarize",
    "DistinctOn",
    "StarModifiers",
    "AsofLateral",
    "OrJoinRangeFold",
    "UniqOuterAgg",
    "ScalarAggWin",
    "GuardedCasePrune",
];

#[derive(Clone)]
pub(crate) struct FuzzCase {
    pub(crate) transition: (usize, usize),
    pub(crate) sql: String,
    pub(crate) unopt_ref_sql: Option<String>,
    pub(crate) ordered: bool,
}

pub(crate) fn curated_sniper_queries() -> Vec<FuzzCase> {
    let c = |s1, s2, sql: &str, r: Option<&str>, ordered| FuzzCase {
        transition: (s1, s2),
        sql: sql.to_string(),
        unopt_ref_sql: r.map(str::to_string),
        ordered,
    };
    vec![
        // 0: PIVOT explicit, dynamic ANY, empty
        c(
            0,
            0,
            "SELECT * FROM (SELECT dim_id, sym, qty FROM t_sales WHERE sym IS NOT NULL) PIVOT (SUM(qty) FOR sym IN (ANY))",
            None,
            false,
        ),
        c(
            0,
            7,
            "SELECT * FROM (SELECT dim_id, sym, amt FROM t_sales) PIVOT (COUNT(amt) FOR sym IN ('AAPL', 'GOOG', 'NVDA_LONG_TICKER_SYMBOL_gt16B'))",
            None,
            false,
        ),
        c(
            0,
            6,
            "PIVOT t_sales ON sym IN ('AAPL', 'GOOG', 'NVDA_LONG_TICKER_SYMBOL_gt16B') USING SUM(qty) GROUP BY dim_id",
            None,
            false,
        ),
        c(
            0,
            4,
            "SELECT * FROM (SELECT sym, qty FROM t_empty) PIVOT (SUM(qty) FOR sym IN ('AAPL', 'GOOG'))",
            None,
            false,
        ),
        // 1: UNPIVOT both syntaxes & INCLUDE NULLS
        c(
            1,
            3,
            "UNPIVOT (SELECT id, qty, extreme_i FROM t_sales) ON qty, extreme_i INTO NAME field VALUE metric",
            None,
            false,
        ),
        c(
            1,
            1,
            "SELECT * FROM (SELECT id, qty, extreme_i FROM t_sales) UNPIVOT INCLUDE NULLS (metric FOR field IN (qty, extreme_i))",
            None,
            false,
        ),
        c(
            1,
            7,
            "SELECT field, COUNT(*), COUNT(metric), MIN(metric), MAX(metric) FROM (SELECT id, qty, ts FROM t_sales) UNPIVOT INCLUDE NULLS (metric FOR field IN (qty, ts)) GROUP BY field",
            None,
            false,
        ),
        // 2: SUMMARIZE table & SELECT
        c(2, 2, "SUMMARIZE t_uniq", None, false),
        c(2, 4, "SUMMARIZE t_empty", None, false),
        c(
            2,
            0,
            "SUMMARIZE SELECT id, dim_id, sym, tier_tag, amt, score, dt FROM t_sales WHERE id <= 8",
            None,
            false,
        ),
        c(2, 5, "SUMMARIZE t_sales", None, false),
        // 3: DISTINCT ON with tie-breakers & NULLS FIRST/LAST
        c(
            3,
            3,
            "SELECT DISTINCT ON (dim_id) id, dim_id, tier_tag, amt, dt FROM t_sales ORDER BY dim_id ASC NULLS FIRST, amt DESC NULLS LAST, id ASC",
            None,
            true,
        ),
        c(
            3,
            7,
            "SELECT COUNT(*), COUNT(dim_id), SUM(amt) FROM (SELECT DISTINCT ON (dim_id) id, dim_id, amt FROM t_sales ORDER BY dim_id DESC NULLS LAST, id ASC) sub",
            None,
            false,
        ),
        c(
            3,
            4,
            "SELECT DISTINCT ON (tier_tag) id, tier_tag, extreme_i FROM t_sales WHERE FALSE ORDER BY tier_tag, id",
            None,
            true,
        ),
        // 4: SELECT * EXCLUDE / REPLACE / RENAME
        c(
            4,
            4,
            "SELECT * EXCLUDE (meta) REPLACE (qty * 10 AS qty, COALESCE(dim_id, -99) AS dim_id) RENAME (tier_tag AS segment_label, extreme_i AS big_int_col) FROM t_sales ORDER BY id ASC",
            None,
            true,
        ),
        c(
            4,
            3,
            "SELECT DISTINCT ON (dim_id) * EXCLUDE (meta, score) REPLACE (amt + 1.50 AS amt) FROM t_sales ORDER BY dim_id NULLS FIRST, id ASC",
            None,
            true,
        ),
        // 5: ASOF JOIN / LEFT ASOF JOIN (ON & MATCH_CONDITION) & LEFT JOIN LATERAL
        c(
            5,
            5,
            "SELECT l.id, l.sym, l.ts, r.ts AS r_ts, r.ref_price, r.label FROM t_sales l ASOF JOIN t_dim r ON r.ts <= l.ts AND l.sym = r.sym ORDER BY l.id ASC",
            None,
            true,
        ),
        c(
            5,
            3,
            "SELECT l.id, l.sym, l.ts, r.ts AS r_ts, r.ref_price FROM t_sales l LEFT ASOF JOIN t_dim r ON r.ts < l.ts AND l.sym = r.sym ORDER BY l.id ASC",
            None,
            true,
        ),
        c(
            5,
            4,
            "SELECT l.id, l.sym, l.ts, r.ts AS r_ts, r.ref_price FROM t_sales l LEFT ASOF JOIN t_dim r MATCH_CONDITION(l.ts >= r.ts) ON l.sym = r.sym ORDER BY l.id ASC",
            None,
            true,
        ),
        c(
            5,
            7,
            "SELECT s.id, s.dim_id, lat.d_tier, lat.d_price FROM t_sales s LEFT JOIN LATERAL (SELECT d.tier AS d_tier, d.ref_price AS d_price FROM t_dim d WHERE d.id = s.dim_id AND d.ts <= COALESCE(s.ts, 0) ORDER BY d.ts DESC, d.ref_price DESC LIMIT 1) lat ON TRUE ORDER BY s.id ASC",
            Some(
                "SELECT id, dim_id, d_tier, d_price FROM (SELECT s.id, s.dim_id, d.tier AS d_tier, d.ref_price AS d_price, ROW_NUMBER() OVER (PARTITION BY s.id ORDER BY d.ts DESC, d.ref_price DESC) AS rn FROM t_sales s LEFT JOIN t_dim d ON d.id = s.dim_id AND d.ts <= COALESCE(s.ts, 0)) q WHERE rn = 1 ORDER BY id ASC",
            ),
            true,
        ),
        c(
            5,
            8,
            "SELECT s.id, s.dim_id, lat.cnt, lat.sum_p FROM t_sales s LEFT JOIN LATERAL (SELECT COUNT(*) AS cnt, SUM(d.ref_price) AS sum_p FROM t_dim d WHERE d.id = s.dim_id GROUP BY d.id) lat ON TRUE ORDER BY s.id ASC",
            Some(
                "SELECT s.id, s.dim_id, g.cnt, g.sum_p FROM t_sales s LEFT JOIN (SELECT id, COUNT(*) AS cnt, SUM(ref_price) AS sum_p FROM t_dim WHERE id IS NOT NULL GROUP BY id) g ON g.id = s.dim_id ORDER BY s.id ASC",
            ),
            true,
        ),
        // 6: OR Common-Conjunct Join Factoring & Integer Range Folding
        c(
            6,
            6,
            "SELECT s.id, s.dim_id, s.qty, d.tier, d.label FROM t_sales s JOIN t_dim d ON TRUE WHERE (s.dim_id = d.id AND s.qty IN (1, 2, 3) AND d.tier = 'A') OR (s.dim_id = d.id AND (s.qty = 4 OR s.qty = 5) AND d.tier = 'B')",
            None,
            false,
        ),
        c(
            6,
            3,
            "SELECT s.id, s.dim_id, d.tier FROM t_sales s LEFT JOIN t_dim d ON (s.dim_id = d.id AND (s.qty = 1 OR s.qty = 2 OR s.qty = 3) AND d.tier = 'A') OR (s.dim_id = d.id AND (s.qty = 4 OR s.qty = 5) AND d.tier = 'B') WHERE s.amt IS NULL OR s.amt >= -200",
            None,
            false,
        ),
        c(
            6,
            4,
            "SELECT id, extreme_i FROM t_sales WHERE extreme_i = 9223372036854775806 OR extreme_i = 9223372036854775807 OR extreme_i = -9223372036854775807",
            None,
            false,
        ),
        c(
            6,
            7,
            "SELECT s.id, d.id AS d_id, d.tier FROM t_sales s JOIN t_dim d ON (s.dim_id = d.id AND d.tier = 'A') OR (d.id = s.dim_id AND d.tier = 'B') OR (s.sym = d.sym AND s.qty = 1 AND d.ts = 0)",
            None,
            false,
        ),
        c(
            6,
            1,
            "SELECT id, qty FROM t_sales WHERE NOT (qty IN (1, 2, 3, NULL))",
            None,
            false,
        ),
        c(
            6,
            2,
            "SELECT id, qty FROM t_sales WHERE NOT (qty = 1 OR qty = 2 OR qty = 3) ORDER BY id ASC",
            None,
            true,
        ),
        c(
            6,
            5,
            "SELECT s.id, d.id AS d_id, d.tier FROM t_sales s LEFT JOIN t_dim d ON (s.dim_id = d.id AND s.qty IN (1, 2, 3)) OR (s.dim_id IS NULL AND d.id = 1) ORDER BY s.id ASC, d.id ASC NULLS FIRST, d.tier ASC NULLS FIRST",
            None,
            true,
        ),
        c(
            6,
            9,
            "SELECT id, CASE WHEN (qty = -3 OR qty = -2 OR qty = -1 OR qty = 0) THEN 'neg_zero' WHEN (qty = 1 OR qty = 2 OR qty = 3) THEN 'low' WHEN (qty = 4 OR qty = 5) THEN 'hi' ELSE 'null_or_other' END AS bucket FROM t_sales ORDER BY id ASC",
            None,
            true,
        ),
        // 7: Unique-Key Outer Aggregate Simplification
        c(
            7,
            7,
            "SELECT COUNT(*), SUM(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_sales GROUP BY dim_id) sub",
            None,
            false,
        ),
        c(
            7,
            2,
            "SELECT COUNT(*), SUM(cnt), MIN(cnt), MAX(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_sales WHERE FALSE GROUP BY dim_id) sub",
            None,
            false,
        ),
        c(
            7,
            5,
            "SELECT COUNT(*), SUM(cnt), MIN(cnt), MAX(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_empty GROUP BY dim_id) sub",
            None,
            false,
        ),
        c(
            7,
            0,
            "SELECT COUNT(*), SUM(u_weight), MIN(u_weight), MAX(u_weight) FROM (SELECT u_id, u_weight FROM t_uniq WHERE FALSE) sub",
            None,
            false,
        ),
        c(
            7,
            9,
            "SELECT COUNT(*), COUNT(u_tier), SUM(u_weight) FROM (SELECT DISTINCT u_id, u_tier, u_weight FROM t_uniq WHERE FALSE) sub",
            None,
            false,
        ),
        c(
            7,
            6,
            "SELECT COUNT(*), COUNT(dim_id), SUM(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_sales WHERE dim_id IS NULL GROUP BY dim_id) sub",
            None,
            false,
        ),
        c(
            7,
            1,
            "SELECT COUNT(*), COUNT(dim_id), SUM(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_sales GROUP BY dim_id) sub",
            None,
            false,
        ),
        c(
            7,
            8,
            "SELECT COUNT(*), COUNT(dim_id), SUM(cnt) FROM (SELECT dim_id, COUNT(*) AS cnt FROM t_sales GROUP BY dim_id HAVING COUNT(*) > 1) sub",
            None,
            false,
        ),
        c(
            7,
            3,
            "SELECT dim_id, COUNT(*), COUNT(s_amt), SUM(s_amt) FROM (SELECT dim_id, SUM(amt) AS s_amt FROM t_sales GROUP BY dim_id) sub GROUP BY dim_id",
            None,
            false,
        ),
        c(
            7,
            4,
            "SELECT u_id, COUNT(*), COUNT(s_amt), SUM(u_weight) FROM (SELECT u.u_id, u.u_weight, s.amt AS s_amt FROM t_uniq u LEFT JOIN t_sales s ON u.u_id = s.dim_id AND s.id = 999) sub GROUP BY u_id",
            None,
            false,
        ),
        // 8: ScalarAggToWindow (Global HAVING rollup & Correlated Self-Scan)
        c(
            8,
            8,
            "SELECT dim_id, SUM(amt) AS s_amt FROM t_sales GROUP BY dim_id HAVING SUM(amt) > (SELECT AVG(amt) FROM t_sales)",
            Some(
                "SELECT g.dim_id, g.s_amt FROM (SELECT dim_id, SUM(amt) AS s_amt FROM t_sales GROUP BY dim_id) g CROSS JOIN (SELECT AVG(amt) AS a FROM t_sales) ga WHERE g.s_amt > ga.a",
            ),
            false,
        ),
        c(
            8,
            0,
            "SELECT dim_id, AVG(amt) AS a_amt FROM t_sales GROUP BY dim_id HAVING AVG(amt) > (SELECT AVG(amt) FROM t_sales)",
            Some(
                "SELECT g.dim_id, g.a_amt FROM (SELECT dim_id, AVG(amt) AS a_amt FROM t_sales GROUP BY dim_id) g CROSS JOIN (SELECT AVG(amt) AS a FROM t_sales) ga WHERE g.a_amt > ga.a",
            ),
            false,
        ),
        c(
            8,
            6,
            "SELECT dim_id, SUM(amt) AS s_amt FROM t_sales WHERE qty > 0 GROUP BY dim_id HAVING SUM(amt) > (SELECT AVG(amt) FROM t_sales)",
            Some(
                "SELECT g.dim_id, g.s_amt FROM (SELECT dim_id, SUM(amt) AS s_amt FROM t_sales WHERE qty > 0 GROUP BY dim_id) g CROSS JOIN (SELECT AVG(amt) AS a FROM t_sales) ga WHERE g.s_amt > ga.a",
            ),
            false,
        ),
        c(
            8,
            1,
            "SELECT dim_id, SUM(amt) AS s_amt FROM t_sales WHERE qty > 0 GROUP BY dim_id HAVING SUM(amt) * 2 > (SELECT SUM(amt) FROM t_sales)",
            Some(
                "SELECT g.dim_id, g.s_amt FROM (SELECT dim_id, SUM(amt) AS s_amt FROM t_sales WHERE qty > 0 GROUP BY dim_id) g CROSS JOIN (SELECT SUM(amt) AS tot FROM t_sales) ga WHERE g.s_amt * 2 > ga.tot",
            ),
            false,
        ),
        c(
            8,
            7,
            "SELECT dim_id, SUM(amt) AS s_amt FROM t_sales GROUP BY dim_id HAVING SUM(amt) > (SELECT AVG(amt) FROM t_sales WHERE qty > 2)",
            Some(
                "SELECT g.dim_id, g.s_amt FROM (SELECT dim_id, SUM(amt) AS s_amt FROM t_sales GROUP BY dim_id) g CROSS JOIN (SELECT AVG(amt) AS a FROM t_sales WHERE qty > 2) ga WHERE g.s_amt > ga.a",
            ),
            false,
        ),
        c(
            8,
            3,
            "SELECT id, dim_id, amt FROM t_sales s1 WHERE s1.amt > (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, s1.amt FROM t_sales s1 JOIN (SELECT dim_id, AVG(amt) AS a FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE s1.amt > g.a ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            5,
            "SELECT id, dim_id, qty, amt FROM t_sales s1 WHERE s1.amt > (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id AND s2.qty > 0) ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, s1.qty, s1.amt FROM t_sales s1 JOIN (SELECT dim_id, AVG(amt) AS a FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE s1.amt > g.a ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            4,
            "SELECT id, dim_id, qty, amt FROM t_sales s1 WHERE s1.qty > 1 AND s1.amt > (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, s1.qty, s1.amt FROM t_sales s1 JOIN (SELECT dim_id, AVG(amt) AS a FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE s1.qty > 1 AND s1.amt > g.a ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            9,
            "SELECT id, dim_id, (SELECT COUNT(*) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) AS peer_cnt, (SELECT SUM(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) AS peer_sum FROM t_sales s1 ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, COALESCE(g.cnt, 0) AS peer_cnt, g.s_amt AS peer_sum FROM t_sales s1 LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt, SUM(amt) AS s_amt FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g ON s1.dim_id = g.dim_id ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            2,
            "SELECT s1.id, s1.dim_id FROM t_sales s1 WHERE (SELECT COUNT(*) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id AND s2.qty > 3) = 0 ORDER BY s1.id ASC",
            Some(
                "SELECT s1.id, s1.dim_id FROM t_sales s1 LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt FROM t_sales WHERE dim_id IS NOT NULL AND qty > 3 GROUP BY dim_id) g ON g.dim_id = s1.dim_id WHERE COALESCE(g.cnt, 0) = 0 ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            8,
            "SELECT s1.id, s1.dim_id, s1.amt FROM t_sales s1 WHERE s1.amt > (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id AND s2.ts <= s1.ts) ORDER BY s1.id ASC",
            Some(
                "SELECT id, dim_id, amt FROM (SELECT s1.id, s1.dim_id, s1.amt, AVG(s2.amt) AS a FROM t_sales s1 JOIN t_sales s2 ON s2.dim_id = s1.dim_id AND s2.ts <= s1.ts GROUP BY s1.id, s1.dim_id, s1.amt) q WHERE amt > a ORDER BY id ASC",
            ),
            true,
        ),
        c(
            8,
            6,
            "SELECT s1.id FROM t_sales s1 WHERE s1.amt >= (SELECT MIN(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) AND s1.qty >= (SELECT MIN(s3.qty) FROM t_sales s3 WHERE s3.sym = s1.sym AND s3.qty > 0) ORDER BY s1.id ASC",
            Some(
                "SELECT s1.id FROM t_sales s1 JOIN (SELECT dim_id, MIN(amt) AS mn_a FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g1 ON g1.dim_id = s1.dim_id JOIN (SELECT sym, MIN(qty) AS mn_q FROM t_sales WHERE sym IS NOT NULL AND qty > 0 GROUP BY sym) g2 ON g2.sym = s1.sym WHERE s1.amt >= g1.mn_a AND s1.qty >= g2.mn_q ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            3,
            "SELECT id, dim_id, amt FROM t_sales s1 WHERE (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) < s1.amt ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, s1.amt FROM t_sales s1 JOIN (SELECT dim_id, AVG(amt) AS a FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE g.a < s1.amt ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            6,
            "SELECT id, dim_id, amt FROM t_sales s1 WHERE s1.qty = 0 OR s1.amt > (SELECT AVG(s2.amt) FROM t_sales s2 WHERE s2.dim_id = s1.dim_id) ORDER BY id ASC",
            Some(
                "SELECT s1.id, s1.dim_id, s1.amt FROM t_sales s1 LEFT JOIN (SELECT dim_id, AVG(amt) AS a FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g ON s1.dim_id = g.dim_id WHERE s1.qty = 0 OR (g.a IS NOT NULL AND s1.amt > g.a) ORDER BY s1.id ASC",
            ),
            true,
        ),
        c(
            8,
            7,
            "SELECT dim_id, COUNT(*) AS c FROM t_sales GROUP BY dim_id HAVING COUNT(*) * 4 >= (SELECT COUNT(amt) FROM t_sales)",
            Some(
                "SELECT g.dim_id, g.c FROM (SELECT dim_id, COUNT(*) AS c FROM t_sales GROUP BY dim_id) g CROSS JOIN (SELECT COUNT(amt) AS ca FROM t_sales) x WHERE g.c * 4 >= x.ca",
            ),
            false,
        ),
        c(
            8,
            2,
            "SELECT dim_id, SUM(amt) AS s_amt FROM t_empty GROUP BY dim_id HAVING SUM(amt) > (SELECT AVG(amt) FROM t_empty)",
            Some(
                "SELECT dim_id, SUM(amt) AS s_amt FROM t_empty GROUP BY dim_id HAVING SUM(amt) > 0",
            ),
            false,
        ),
        // 9: Multi-Branch Guarded CASE Subqueries
        c(
            9,
            9,
            "SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN CAST(-1 AS DOUBLE) WHEN s.qty < -999999 THEN (SELECT MAX(100.0 / s2.qty) FROM t_sales s2) WHEN s.qty = 1 THEN (SELECT SUM(100.0 / s2.qty) FROM t_sales s2 WHERE s2.dim_id = s.dim_id AND s2.qty > 0) WHEN s.qty = 999999 THEN CAST((SELECT CAST('bad' AS BIGINT) FROM t_uniq WHERE u_id = 1) AS DOUBLE) WHEN s.qty IN (2, 3) THEN CAST((SELECT COUNT(*) FROM t_sales s3 WHERE s3.dim_id = u.u_id AND s3.qty > 0) AS DOUBLE) ELSE (SELECT MAX(120.0 / s.qty + COALESCE(s4.qty, 0)) FROM t_sales s4 WHERE s4.dim_id = s.dim_id) END AS v FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id ORDER BY s.id ASC",
            Some(
                "SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN CAST(-1 AS DOUBLE) WHEN s.qty = 1 THEN g_pos.sum_inv WHEN s.qty IN (2, 3) THEN CAST(CASE WHEN u.u_id IS NULL THEN 0 ELSE COALESCE(g_pos.cnt_pos, 0) END AS DOUBLE) ELSE CASE WHEN g_all.cnt_all IS NULL THEN NULL ELSE 120.0 / s.qty + g_all.max_q END END AS v FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt_pos, SUM(100.0 / qty) AS sum_inv FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) g_pos ON g_pos.dim_id = s.dim_id LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt_all, MAX(COALESCE(qty, 0)) AS max_q FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) g_all ON g_all.dim_id = s.dim_id ORDER BY s.id ASC",
            ),
            true,
        ),
        c(
            9,
            6,
            "SELECT s.id, CASE WHEN s.qty IS NULL THEN 0 WHEN FALSE THEN CAST(1 / 0 AS BIGINT) WHEN s.tier_tag = 'never_match' THEN (SELECT CAST('bad' AS BIGINT)) WHEN s.tier_tag = '42' THEN (SELECT COUNT(*) FROM t_uniq u2 WHERE u2.u_id <= CAST(s.tier_tag AS BIGINT)) WHEN s.qty > 0 THEN (SELECT COUNT(*) FROM t_uniq u3 WHERE u3.u_id = s.dim_id) ELSE -9 END AS v FROM t_sales s LEFT JOIN t_dim d ON s.dim_id = d.id",
            Some(
                "SELECT s.id, CASE WHEN s.qty IS NULL THEN 0 WHEN s.tier_tag = '42' THEN 6 WHEN s.qty > 0 THEN COALESCE(uc.cnt, 0) ELSE -9 END AS v FROM t_sales s LEFT JOIN t_dim d ON s.dim_id = d.id LEFT JOIN (SELECT u_id, COUNT(*) AS cnt FROM t_uniq GROUP BY u_id) uc ON uc.u_id = s.dim_id",
            ),
            false,
        ),
        c(
            9,
            7,
            "SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN 0 WHEN FALSE THEN (SELECT CAST('bad' AS BIGINT)) WHEN s.qty = -888888 THEN (SELECT CAST(MAX(100.0 / s2.qty) AS BIGINT) FROM t_sales s2) WHEN s.qty = 1 THEN (SELECT COUNT(*) FROM t_sales s2 WHERE s2.dim_id = s.dim_id AND s2.qty > 0) WHEN s.qty IN (2, 3) THEN (SELECT COUNT(*) FROM t_uniq u2 WHERE u2.u_id = s.dim_id) ELSE (SELECT MAX(COALESCE(s3.qty, 0)) FROM t_sales s3 WHERE s3.dim_id = s.dim_id) END AS v FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id ORDER BY s.id ASC",
            Some(
                "SELECT s.id, CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN 0 WHEN s.qty = 1 THEN COALESCE(gp.cnt, 0) WHEN s.qty IN (2, 3) THEN COALESCE(uc.cnt, 0) ELSE ga.mx END AS v FROM t_sales s LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) gp ON gp.dim_id = s.dim_id LEFT JOIN (SELECT u_id, COUNT(*) AS cnt FROM t_uniq GROUP BY u_id) uc ON uc.u_id = s.dim_id LEFT JOIN (SELECT dim_id, MAX(COALESCE(qty, 0)) AS mx FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) ga ON ga.dim_id = s.dim_id ORDER BY s.id ASC",
            ),
            true,
        ),
        c(
            9,
            3,
            "SELECT s.id FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id WHERE u.u_id IS NULL ORDER BY s.id ASC",
            None,
            true,
        ),
        c(
            9,
            8,
            "SELECT s.id FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id WHERE CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN FALSE WHEN FALSE THEN (1 / 0) > 0 WHEN s.qty = -99999 THEN (SELECT MAX(100.0 / s2.qty) FROM t_sales s2) > 0 WHEN s.qty = 1 THEN (SELECT COUNT(*) FROM t_sales s2 WHERE s2.dim_id = u.u_id AND s2.qty > 0) >= 1 WHEN s.qty IN (2, 3) THEN (SELECT SUM(s3.amt) FROM t_sales s3 WHERE s3.dim_id = s.dim_id) > 0 ELSE (SELECT MAX(120.0 / s.qty + COALESCE(s4.qty, 0)) FROM t_sales s4 WHERE s4.dim_id = s.dim_id) > 0 END ORDER BY s.id ASC",
            Some(
                "SELECT s.id FROM t_sales s LEFT JOIN t_uniq u ON s.dim_id = u.u_id LEFT JOIN (SELECT dim_id, COUNT(*) AS cnt_pos FROM t_sales WHERE dim_id IS NOT NULL AND qty > 0 GROUP BY dim_id) gp ON gp.dim_id = u.u_id LEFT JOIN (SELECT dim_id, SUM(amt) AS s_amt, COUNT(*) AS cnt_all, MAX(COALESCE(qty, 0)) AS max_q FROM t_sales WHERE dim_id IS NOT NULL GROUP BY dim_id) ga ON ga.dim_id = s.dim_id WHERE CASE WHEN s.qty IS NULL OR s.qty <= 0 THEN FALSE WHEN s.qty = 1 THEN COALESCE(gp.cnt_pos, 0) >= 1 WHEN s.qty IN (2, 3) THEN ga.s_amt > 0 ELSE (CASE WHEN ga.cnt_all IS NULL THEN NULL ELSE 120.0 / s.qty + ga.max_q END) > 0 END ORDER BY s.id ASC",
            ),
            true,
        ),
    ]
}
