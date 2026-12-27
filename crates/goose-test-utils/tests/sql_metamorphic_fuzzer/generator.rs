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

//! Deterministic seeded SQL generator covering high-risk SQL binder, logical optimizer, and
//! physical execution combinations over Parquet-backed `NOT NULL`, unique/primary key, wide
//! `Decimal`, `Date32`/`TimestampMicros`, and nested `Variant` schemas.

use goose_test_utils::fixtures::SplitMixRng;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QueryFamily {
    MultiJoin,
    ScalarAlgebra3VL,
    Subqueries,
    AggDistinctHaving,
    WindowQualify,
    SetOps,
    MultiRefCteAndFallible,
    OrderLimitOffset,
    CombinedPipeline,
    FromPipeline,
    PivotUnpivot,
    TypedVariantDecimalTemporal,
}

impl QueryFamily {
    pub const ALL: &'static [Self] = &[
        Self::MultiJoin,
        Self::ScalarAlgebra3VL,
        Self::Subqueries,
        Self::AggDistinctHaving,
        Self::WindowQualify,
        Self::SetOps,
        Self::MultiRefCteAndFallible,
        Self::OrderLimitOffset,
        Self::CombinedPipeline,
        Self::FromPipeline,
        Self::PivotUnpivot,
        Self::TypedVariantDecimalTemporal,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::MultiJoin => "multi_join",
            Self::ScalarAlgebra3VL => "scalar_3vl",
            Self::Subqueries => "subqueries",
            Self::AggDistinctHaving => "agg_distinct_having",
            Self::WindowQualify => "window_qualify",
            Self::SetOps => "set_ops",
            Self::MultiRefCteAndFallible => "cte_and_fallible",
            Self::OrderLimitOffset => "order_limit_offset",
            Self::CombinedPipeline => "combined_pipeline",
            Self::FromPipeline => "from_pipeline",
            Self::PivotUnpivot => "pivot_unpivot",
            Self::TypedVariantDecimalTemporal => "typed_variant_dec_temporal",
        }
    }
}

#[derive(Debug, Clone)]
pub struct GeneratedQuery {
    pub seed: u64,
    pub family: QueryFamily,
    pub sql: String,
    /// Optional semantically equivalent SQL rewrite for metamorphic comparison.
    pub metamorphic_sql: Option<String>,
    /// True when the query contains a guarded fallible expression (`100 / v`, `CAST(s AS BIGINT)`,
    /// or guarded fallible subquery) where short-circuiting matters.
    pub has_fallible_short_circuit: bool,
    /// True when the query is intentionally allowed to fail with a non-Internal error (e.g.,
    /// cardinality error on a live scalar subquery or unguarded division/cast), in which case all
    /// differential arms must agree on the exact [`goose_ir::ErrorCode`].
    pub may_error: bool,
}

fn pick<'a, T>(rng: &mut SplitMixRng, items: &'a [T]) -> &'a T {
    &items[rng.gen_range(0, items.len() as u64) as usize]
}

fn pick_table(rng: &mut SplitMixRng) -> &'static str {
    // Weight non-empty Parquet and Memory tables higher while still hitting `t_empty` regularly.
    match rng.gen_range(0, 12) {
        0 => "t_empty",
        1..=3 => "t0",
        4..=6 => "t1",
        7..=9 => "t2",
        _ => "t3",
    }
}

fn int_lit(rng: &mut SplitMixRng) -> String {
    match rng.gen_range(0, 9) {
        0 => "CAST(NULL AS BIGINT)".into(),
        1 => "0".into(),
        2 => "-1".into(),
        3 => "1".into(),
        4 => "2".into(),
        5 => "3".into(),
        6 => "5".into(),
        7 => "10".into(),
        _ => "-5".into(),
    }
}

fn nn_int_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(rng, &["-1", "0", "1", "2", "3", "5"])
}

fn float_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &["0.0", "-0.0", "1.5", "-1.5", "2.5", "CAST(NULL AS DOUBLE)"],
    )
}

fn str_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &["'a'", "'b'", "'0'", "'1'", "''", "CAST(NULL AS VARCHAR)"],
    )
}

fn nn_str_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(rng, &["'a'", "'b'", "'0'", "'1'", "''"])
}

fn dec10_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &[
            "CAST('0.00' AS DECIMAL(10, 2))",
            "CAST('12.50' AS DECIMAL(10, 2))",
            "CAST('-5.25' AS DECIMAL(10, 2))",
            "CAST('10.00' AS DECIMAL(10, 2))",
            "CAST(NULL AS DECIMAL(10, 2))",
        ],
    )
}

fn dec18_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &[
            "CAST('0.0000' AS DECIMAL(18, 4))",
            "CAST('100.0000' AS DECIMAL(18, 4))",
            "CAST('-50.1250' AS DECIMAL(18, 4))",
            "CAST('25.0000' AS DECIMAL(18, 4))",
        ],
    )
}

fn date_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &[
            "DATE '2024-01-01'",
            "DATE '2024-01-03'",
            "DATE '2024-01-05'",
            "DATE '2024-01-07'",
        ],
    )
}

fn ts_lit(rng: &mut SplitMixRng) -> &'static str {
    pick(
        rng,
        &[
            "TIMESTAMP '2024-01-01 00:00:10'",
            "TIMESTAMP '2024-01-03 00:00:00'",
            "TIMESTAMP '2024-01-05 00:00:00'",
            "CAST(NULL AS TIMESTAMP)",
        ],
    )
}

fn cmp_op(rng: &mut SplitMixRng) -> &'static str {
    pick(rng, &["=", "<>", "<", "<=", ">", ">="])
}

/// Generates a rich 3VL predicate over one or more table aliases (`a`, `b`, ...), covering
/// `NOT NULL` and nullable columns, Decimal, Date32/TimestampMicros, and Variant path extraction.
fn gen_predicate(rng: &mut SplitMixRng, aliases: &[&str], depth: usize) -> String {
    if depth > 0 {
        match rng.gen_range(0, 6) {
            0 => {
                let l = gen_predicate(rng, aliases, depth - 1);
                let r = gen_predicate(rng, aliases, depth - 1);
                return format!("({l} AND {r})");
            }
            1 => {
                let l = gen_predicate(rng, aliases, depth - 1);
                let r = gen_predicate(rng, aliases, depth - 1);
                return format!("({l} OR {r})");
            }
            2 => {
                let inner = gen_predicate(rng, aliases, depth - 1);
                return format!("(NOT ({inner}))");
            }
            3 => {
                // Common-factor disjunction `(p AND q) OR (p AND r)` to stress
                // equivalence/factoring.
                let p = gen_predicate(rng, aliases, 0);
                let q = gen_predicate(rng, aliases, 0);
                let r = gen_predicate(rng, aliases, 0);
                return format!("(({p} AND {q}) OR ({p} AND {r}))");
            }
            _ => {}
        }
    }

    let a = *pick(rng, aliases);
    let b = *pick(rng, aliases);
    match rng.gen_range(0, 48) {
        0 => format!("{a}.k {} {}", cmp_op(rng), int_lit(rng)),
        1 => format!("{} {} {a}.v", int_lit(rng), cmp_op(rng)),
        2 => format!("{a}.k = {b}.k"),
        3 => format!("{a}.v {} {b}.v", cmp_op(rng)),
        4 => format!("{a}.k IS NULL"),
        5 => format!("{a}.v IS NOT NULL"),
        6 => format!("{a}.k IS DISTINCT FROM {}", int_lit(rng)),
        7 => format!("{a}.k IS NOT DISTINCT FROM {b}.k"),
        8 => format!(
            "{a}.k IN ({}, {}, {})",
            int_lit(rng),
            int_lit(rng),
            int_lit(rng)
        ),
        9 => format!("{a}.k NOT IN ({}, {})", int_lit(rng), int_lit(rng)),
        10 => format!("{a}.v BETWEEN {} AND {}", int_lit(rng), int_lit(rng)),
        11 => format!("{a}.f {} {}", cmp_op(rng), float_lit(rng)),
        12 => format!("{a}.f = {a}.f"), // false on NaN, NULL on NULL
        13 => format!("{a}.f = -0.0"),
        14 => format!("{a}.s {} {}", cmp_op(rng), str_lit(rng)),
        15 => format!("COALESCE({a}.k, {a}.v, 0) {} {}", cmp_op(rng), int_lit(rng)),
        16 => format!(
            "(CASE WHEN {a}.b THEN {a}.k ELSE {a}.v END) {} {}",
            cmp_op(rng),
            int_lit(rng)
        ),
        17 => format!("({a}.v + 0) {} ({b}.v * 1)", cmp_op(rng)),
        18 => format!("({a}.v * 0) = 0"),
        19 => format!("{a}.b IS NOT DISTINCT FROM TRUE"),
        20 => format!("({a}.k IS NULL OR {a}.v > 0)"),
        21 => format!("(COALESCE({a}.k, 0) = 0)"),
        22 => format!("({a}.k + 1 = {b}.k)"),
        23 => format!("({a}.f = {b}.f)"),
        24 => format!("(NOT ({a}.v = {}))", int_lit(rng)),
        25 => format!("(CAST({a}.k AS DOUBLE) = {b}.f)"),
        26 => format!("({a}.b OR NOT {a}.b)"),
        27 => format!("(NULLIF({a}.k, 1) IS NULL)"),
        28 => format!("(CASE WHEN {a}.k = 1 THEN TRUE WHEN {a}.k = 2 THEN FALSE END)"),
        29 => format!("({a}.k NOT IN (1, CAST(NULL AS BIGINT)))"),
        30 => format!("({a}.k BETWEEN 3 AND 1)"),
        31 => format!("({a}.f IS NOT DISTINCT FROM {b}.f)"),
        32 => format!("({a}.f IS DISTINCT FROM {b}.f)"),
        33 => format!("({a}.s LIKE '{}')", *pick(rng, &["a%", "%0", "_", "%"])),
        // NOT NULL column predicates (2VL folding & non-nullable constraint propagation).
        34 => format!("{a}.nn_k {} {}", cmp_op(rng), nn_int_lit(rng)),
        35 => format!("{a}.nn_k = {b}.nn_k"),
        36 => format!("{a}.uk = {b}.uk"),
        37 => format!("({a}.nn_b OR NOT {a}.nn_b)"),
        38 => format!("{a}.nn_s {} {}", cmp_op(rng), nn_str_lit(rng)),
        39 => format!("{a}.nn_k IS NOT NULL AND {a}.nn_b = TRUE"),
        // Decimal(10,2) / Decimal(18,4) / Decimal(38,6) predicates.
        40 => format!("{a}.d10 {} {}", cmp_op(rng), dec10_lit(rng)),
        41 => format!("{a}.d18 {} {}", cmp_op(rng), dec18_lit(rng)),
        42 => format!("{a}.d38 IS DISTINCT FROM {b}.d38"),
        // Date32 & TimestampMicros predicates.
        43 => format!("{a}.dt {} {}", cmp_op(rng), date_lit(rng)),
        44 => format!("{a}.ts {} {}", cmp_op(rng), ts_lit(rng)),
        // Variant nested JSON path extraction predicates.
        45 => format!(
            "CAST({a}.j['k'] AS BIGINT) {} {}",
            cmp_op(rng),
            nn_int_lit(rng)
        ),
        46 => format!("{a}.j['k'] IS NULL"),
        _ => format!("CAST({a}.j['tag'] AS VARCHAR) = {}", nn_str_lit(rng)),
    }
}

fn gen_scalar_expr(rng: &mut SplitMixRng, alias: &str) -> String {
    match rng.gen_range(0, 15) {
        0 => format!("{alias}.id"),
        1 => format!("{alias}.nn_k"),
        2 => format!("{alias}.v + 0"),
        3 => format!("{alias}.v * 1"),
        4 => format!("{alias}.v - {alias}.v"),
        5 => format!("COALESCE({alias}.k, {alias}.v, -9)"),
        6 => format!("CASE WHEN {alias}.k IS NULL THEN -1 ELSE {alias}.k + 1 END"),
        7 => format!("CASE WHEN {alias}.f = 0.0 THEN 0.0 ELSE {alias}.f END"),
        8 => format!("COALESCE({alias}.s, 'null')"),
        9 => format!("{alias}.d10 + CAST('1.25' AS DECIMAL(10, 2))"),
        10 => format!("{alias}.d18 * CAST('2.0000' AS DECIMAL(18, 4))"),
        11 => format!("COALESCE({alias}.d38, CAST('0.000000' AS DECIMAL(38, 6)))"),
        12 => format!("EXTRACT(DAY FROM {alias}.dt)"),
        13 => format!("COALESCE(CAST({alias}.j['k'] AS BIGINT), {alias}.nn_k)"),
        _ => format!("({alias}.nn_k + COALESCE({alias}.v, 0))"),
    }
}

/// Generates a fallible uncorrelated or correlated `IN`, `EXISTS`, or scalar subquery predicate
/// over `alias` (optionally referencing `other_alias`) to test placement before/between/after
/// non-nullable equi-join predicates.
///
/// Returns `(predicate_sql, may_error)` where `may_error` is `true` if a surviving row can raise
/// a non-Internal error (e.g. scalar subquery returning >1 row or unguarded division).
fn gen_fallible_subquery_pred(
    rng: &mut SplitMixRng,
    alias: &str,
    other_alias: Option<&str>,
) -> (String, bool) {
    let sub_tbl = pick_table(rng);
    let inner_tbl = pick_table(rng);
    match rng.gen_range(0, 10) {
        0 => {
            // Uncorrelated IN with nested uncorrelated scalar subquery (classic multi-row risk).
            let target_s = nn_str_lit(rng);
            (
                format!(
                    "{alias}.nn_k IN (SELECT s.nn_k FROM {sub_tbl} AS s \
                     WHERE s.nn_k = (SELECT s2.nn_k FROM {inner_tbl} AS s2 WHERE s2.nn_s = {target_s}))"
                ),
                true,
            )
        }
        1 => {
            // Uncorrelated scalar subquery with potential >1 row error.
            let k_val = nn_int_lit(rng);
            (
                format!(
                    "{alias}.nn_k = (SELECT s.nn_k FROM {sub_tbl} AS s WHERE s.nn_k = {k_val})"
                ),
                true,
            )
        }
        2 => {
            // Uncorrelated EXISTS with guarded division inside.
            (
                format!("EXISTS (SELECT 1 FROM {sub_tbl} AS s WHERE s.v <> 0 AND 100 / s.v > -50)"),
                false,
            )
        }
        3 => {
            // Uncorrelated EXISTS with unguarded division that never matches a finite quotient, so
            // it deterministically throws DivisionByZero iff outer rows survive (regardless of scan
            // order or Limit(1)) and must return 0 rows when the outer relation is empty.
            (
                format!("EXISTS (SELECT 1 FROM {sub_tbl} AS s WHERE 100 / s.v = 999999)"),
                true,
            )
        }
        4 => {
            // Correlated EXISTS with guarded cast / division referencing outer alias.
            (
                format!(
                    "EXISTS (SELECT 1 FROM {sub_tbl} AS s \
                     WHERE s.nn_k = {alias}.nn_k AND s.v <> 0 AND 100 / s.v >= -100)"
                ),
                false,
            )
        }
        5 => {
            // Correlated IN with division on inner column (may divide by zero if matched).
            (
                format!(
                    "{alias}.nn_k IN (SELECT s.nn_k FROM {sub_tbl} AS s \
                     WHERE s.uk = {alias}.uk AND 100 / s.v > -100)"
                ),
                true,
            )
        }
        6 => {
            // Correlated scalar subquery that may return >1 row on duplicate `nn_k`.
            (
                format!(
                    "{alias}.uk = (SELECT s.uk FROM {sub_tbl} AS s WHERE s.nn_k = {alias}.nn_k)"
                ),
                true,
            )
        }
        7 => {
            // Correlated IN with safe aggregate subquery + Variant extraction.
            (
                format!(
                    "{alias}.nn_k IN (SELECT COALESCE(CAST(s.j['k'] AS BIGINT), s.nn_k) \
                     FROM {sub_tbl} AS s WHERE s.d18 >= CAST('0.0000' AS DECIMAL(18, 4)))"
                ),
                false,
            )
        }
        8 => {
            // Uncorrelated IN with guarded `CAST(s.nn_s AS BIGINT)`.
            (
                format!(
                    "{alias}.nn_k IN (SELECT CAST(s.nn_s AS BIGINT) FROM {sub_tbl} AS s \
                     WHERE s.nn_s IN ('0', '1'))"
                ),
                false,
            )
        }
        _ => {
            // Correlated scalar subquery referencing two join aliases when available.
            let rhs = other_alias.unwrap_or(alias);
            (
                format!(
                    "EXISTS (SELECT 1 FROM {sub_tbl} AS s \
                     WHERE s.nn_k = {alias}.nn_k AND s.dt <= {rhs}.dt AND s.v <> 0 AND 100 / s.v > -200)"
                ),
                false,
            )
        }
    }
}

fn gen_join_clause(
    rng: &mut SplitMixRng,
    left_aliases: &[&str],
    right_alias: &str,
    allow_semi_anti: bool,
) -> (String, bool) {
    let join_kind = if allow_semi_anti {
        match rng.gen_range(0, 9) {
            0 | 1 => "INNER JOIN",
            2 => "LEFT JOIN",
            3 => "RIGHT JOIN",
            4 => "FULL JOIN",
            5 => "LEFT SEMI JOIN",
            6 => "LEFT ANTI JOIN",
            7 => "LEFT ASOF JOIN",
            _ => "ASOF INNER JOIN",
        }
    } else {
        match rng.gen_range(0, 5) {
            0 | 1 => "INNER JOIN",
            2 => "LEFT JOIN",
            3 => "RIGHT JOIN",
            _ => "FULL JOIN",
        }
    };
    let is_semi_anti = join_kind.contains("SEMI") || join_kind.contains("ANTI");
    let is_asof = join_kind.contains("ASOF");
    let right_tbl = pick_table(rng);
    let left_a = *pick(rng, left_aliases);

    if is_asof {
        let ineq = *pick(rng, &[">=", ">", "<=", "<"]);
        let on_cond = match rng.gen_range(0, 3) {
            0 => format!(
                "{left_a}.nn_k = {right_alias}.nn_k AND {left_a}.dt {ineq} {right_alias}.dt"
            ),
            1 => format!(
                "{left_a}.nn_k = {right_alias}.nn_k AND {left_a}.ts {ineq} {right_alias}.ts"
            ),
            _ => format!("{left_a}.dt {ineq} {right_alias}.dt"),
        };
        return (
            format!("{join_kind} {right_tbl} AS {right_alias} ON {on_cond}"),
            false,
        );
    }

    let on_cond = match rng.gen_range(0, 16) {
        0 | 1 => format!("{left_a}.k = {right_alias}.k"),
        2 => format!("{left_a}.nn_k = {right_alias}.nn_k"),
        3 => format!(
            "{left_a}.nn_k = {right_alias}.nn_k AND {left_a}.v {} {right_alias}.v",
            *pick(rng, &["<", ">", "<>", "<="])
        ),
        4 => format!("{left_a}.uk = {right_alias}.uk"),
        5 => format!("({left_a}.k = {right_alias}.k OR {left_a}.nn_s = {right_alias}.nn_s)"),
        6 => format!("{left_a}.k IS NOT DISTINCT FROM {right_alias}.k"),
        7 => format!(
            "{left_a}.nn_k = {right_alias}.nn_k AND {}",
            gen_predicate(rng, &[left_a, right_alias], 0)
        ),
        8 => format!("{left_a}.nn_k + 1 = {right_alias}.nn_k"),
        9 => format!("{left_a}.f = {right_alias}.f"),
        10 => format!("{left_a}.k = {right_alias}.k AND {left_a}.v > 0"),
        11 => format!("{left_a}.k = {right_alias}.k AND {left_a}.v > 0 AND {right_alias}.v >= 0"),
        12 => format!("COALESCE({left_a}.k, -1) = COALESCE({right_alias}.k, -1)"),
        13 => format!("{left_a}.d18 = {right_alias}.d18"),
        14 => format!("{left_a}.dt = {right_alias}.dt"),
        _ => format!(
            "{left_a}.v {} {right_alias}.v",
            *pick(rng, &["<", ">", "<>"])
        ),
    };
    (
        format!("{join_kind} {right_tbl} AS {right_alias} ON {on_cond}"),
        is_semi_anti,
    )
}

fn gen_multi_join(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    match rng.gen_range(0, 12) {
        0..=2 => {
            // Comma joins (`FROM t0 AS a, t1 AS b, t2 AS c`) with fallible uncorrelated or
            // correlated `IN` / `EXISTS` / scalar subqueries BEFORE, BETWEEN, and AFTER
            // non-nullable equi-join predicates!
            let t0 = pick_table(rng);
            let t1 = pick_table(rng);
            let t2 = pick_table(rng);
            let (sub_pred, sub_may_err) = gen_fallible_subquery_pred(rng, "a", Some("c"));
            let leading_guard = rng.gen_range(0, 4) == 0;
            let eq1 = if rng.gen_range(0, 2) == 0 {
                "a.nn_k = b.nn_k"
            } else {
                "a.uk = b.uk"
            };
            let eq2 = if rng.gen_range(0, 2) == 0 {
                "b.nn_k = c.nn_k"
            } else {
                "b.dt = c.dt"
            };
            // Position 0: BEFORE, 1: BETWEEN, 2: AFTER non-nullable equi-join predicates.
            let where_clause = match rng.gen_range(0, 3) {
                0 => {
                    if leading_guard {
                        format!("a.nn_s = 'NO_SUCH_KEY' AND ({sub_pred}) AND {eq1} AND {eq2}")
                    } else {
                        format!("({sub_pred}) AND {eq1} AND {eq2}")
                    }
                }
                1 => {
                    if leading_guard {
                        format!("{eq1} AND a.nn_k = -999 AND ({sub_pred}) AND {eq2}")
                    } else {
                        format!("{eq1} AND ({sub_pred}) AND {eq2}")
                    }
                }
                _ => {
                    if leading_guard {
                        format!("{eq1} AND {eq2} AND b.nn_k = -999 AND ({sub_pred})")
                    } else {
                        format!("{eq1} AND {eq2} AND ({sub_pred})")
                    }
                }
            };
            let select_sql = if rng.gen_range(0, 3) == 0 {
                "a.nn_k, COUNT(*) AS cnt, SUM(a.d18) AS total_d18"
            } else {
                "a.id AS aid, b.id AS bid, c.id AS cid, a.nn_k"
            };
            let group_sql = if select_sql.contains("COUNT(*)") {
                " GROUP BY a.nn_k"
            } else {
                ""
            };
            let sql = format!(
                "SELECT {select_sql} FROM {t0} AS a, {t1} AS b, {t2} AS c WHERE {where_clause}{group_sql}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _cj WHERE 1 = 1");
            // If leading_guard eliminates all rows, a fallible subquery MUST short-circuit!
            return (sql, Some(meta), true, sub_may_err && !leading_guard);
        }
        3 => {
            // Self-join + DISTINCT / existential pattern.
            let tbl = pick_table(rng);
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "FULL JOIN"]);
            let p = gen_predicate(rng, &["a", "b"], 1);
            let select_list = match rng.gen_range(0, 3) {
                0 => "DISTINCT a.nn_k",
                1 => "COUNT(*) AS cnt",
                _ => "DISTINCT a.id, a.k, b.k AS bk",
            };
            let sql = format!(
                "SELECT {select_list} FROM {tbl} AS a {j} {tbl} AS b ON a.k = b.k WHERE {p}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _sj WHERE 1 = 1");
            return (sql, Some(meta), false, false);
        }
        4 => {
            // Float -0.0 / +0.0 / NaN equivalence projection trap.
            let t0 = pick_table(rng);
            let t1 = pick_table(rng);
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "FULL JOIN"]);
            let p = *pick(
                rng,
                &["a.f = 0.0", "b.f = -0.0", "a.f = b.f", "a.f IS NOT NULL"],
            );
            let sql = format!(
                "SELECT a.id AS aid, b.id AS bid, a.f AS af, b.f AS bf \
                 FROM {t0} AS a {j} {t1} AS b ON a.f = b.f WHERE {p}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _flt WHERE 1 = 1");
            return (sql, Some(meta), false, false);
        }
        5 => {
            // Chained outer join + COALESCE / IS NULL trap.
            let t0 = pick_table(rng);
            let t1 = pick_table(rng);
            let t2 = pick_table(rng);
            let sql = if rng.gen_range(0, 2) == 0 {
                format!(
                    "SELECT a.id, b.id AS bid, c.id AS cid \
                     FROM {t0} AS a \
                     LEFT JOIN {t1} AS b ON a.nn_k = b.nn_k AND a.v > 0 \
                     LEFT JOIN {t2} AS c ON b.nn_k = c.nn_k \
                     WHERE c.k IS NULL OR b.v > 0"
                )
            } else {
                format!(
                    "SELECT a.id, b.id AS bid, c.id AS cid \
                     FROM {t0} AS a \
                     FULL JOIN {t1} AS b ON a.k = b.k AND a.v >= 0 AND b.v >= 0 \
                     INNER JOIN {t2} AS c ON COALESCE(a.k, b.k) = c.k \
                     WHERE {}",
                    gen_predicate(rng, &["a", "b", "c"], 1)
                )
            };
            let meta = format!("SELECT * FROM ({sql}) AS _coj");
            return (sql, Some(meta), false, false);
        }
        _ => {}
    }

    let num_tables = rng.gen_range(2, 5) as usize; // 2, 3, or 4 tables
    let all_aliases = ["a", "b", "c", "d"];
    let mut from_sql = format!("{} AS a", pick_table(rng));
    let mut visible: Vec<&str> = vec!["a"];

    for &alias in &all_aliases[1..num_tables] {
        let (clause, is_semi_anti) = gen_join_clause(rng, &visible, alias, true);
        from_sql.push(' ');
        from_sql.push_str(&clause);
        if !is_semi_anti {
            visible.push(alias);
        }
    }

    let depth = rng.gen_range(1, 3) as usize;
    let where_pred = gen_predicate(rng, &visible, depth);
    if rng.gen_range(0, 6) == 0 {
        let sql = format!("SELECT COUNT(*) AS cnt FROM {from_sql} WHERE {where_pred}");
        let meta = format!("SELECT COUNT(*) AS cnt FROM {from_sql} WHERE NOT (NOT ({where_pred}))");
        return (sql, Some(meta), false, false);
    }
    let proj: Vec<String> = visible
        .iter()
        .enumerate()
        .map(|(i, a)| format!("{a}.id AS id_{i}, {a}.nn_k AS nnk_{i}, {a}.v AS v_{i}"))
        .collect();
    let distinct = if rng.gen_range(0, 4) == 0 {
        "DISTINCT "
    } else {
        ""
    };
    let sql = format!(
        "SELECT {distinct}{} FROM {from_sql} WHERE {where_pred}",
        proj.join(", ")
    );
    let meta = format!(
        "SELECT {distinct}{} FROM {from_sql} WHERE (NOT (NOT ({where_pred}))) AND (1 = 1)",
        proj.join(", ")
    );
    (sql, Some(meta), false, false)
}

fn gen_scalar_3vl(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let use_join = rng.gen_range(0, 2) == 0;
    let (from_sql, aliases): (String, Vec<&str>) = if use_join {
        let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
        let key = *pick(rng, &["k", "nn_k", "uk"]);
        (
            format!("{t0} AS a {j} {t1} AS b ON a.{key} = b.{key}"),
            vec!["a", "b"],
        )
    } else {
        (format!("{t0} AS a"), vec!["a"])
    };
    let e1 = gen_scalar_expr(rng, "a");
    let alias2 = *pick(rng, &aliases);
    let e2 = gen_scalar_expr(rng, alias2);
    let p = gen_predicate(rng, &aliases, 2);
    let sql = format!("SELECT a.id, {e1} AS e1, {e2} AS e2, a.f FROM {from_sql} WHERE {p}");
    let meta = format!("SELECT * FROM ({sql}) AS _wrap WHERE 1 = 1");
    (sql, Some(meta), false, false)
}

fn gen_subqueries(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let outer_tbl = pick_table(rng);
    let inner_tbl = pick_table(rng);
    let inner_tbl2 = pick_table(rng);

    match rng.gen_range(0, 14) {
        0 => {
            // Same-table scalar aggregate subqueries.
            let p1 = gen_predicate(rng, &["s1"], 0);
            let p2 = gen_predicate(rng, &["s2"], 0);
            let sql = format!(
                "SELECT \
                   (SELECT COUNT(*) FROM {outer_tbl} AS s1 WHERE {p1}) AS c1, \
                   (SELECT SUM(s2.d18) FROM {outer_tbl} AS s2 WHERE {p2}) AS s2"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _m_agg");
            return (sql, Some(meta), false, false);
        }
        1 => {
            // Correlated EXISTS inside CASE WHEN in SELECT list.
            let sql = format!(
                "SELECT a.id, a.nn_k, \
                        CASE WHEN EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k AND s.v IS NOT NULL) \
                             THEN 1 ELSE 0 END AS has_match \
                 FROM {outer_tbl} AS a \
                 WHERE {}",
                gen_predicate(rng, &["a"], 1)
            );
            let meta = format!("SELECT * FROM ({sql}) AS _ce");
            return (sql, Some(meta), false, false);
        }
        2 => {
            // Correlated scalar subquery inside HAVING.
            let sql = format!(
                "SELECT a.nn_k, COUNT(*) AS cnt \
                 FROM {outer_tbl} AS a \
                 GROUP BY a.nn_k \
                 HAVING COUNT(*) >= (SELECT COUNT(*) FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k)"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _sh");
            return (sql, Some(meta), false, false);
        }
        3 | 4 => {
            // Explicit JOIN (INNER/LEFT/RIGHT/FULL) with fallible subquery BEFORE, BETWEEN, or
            // AFTER non-nullable equi-join predicates in WHERE.
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]);
            let (sub_pred, sub_may_err) = gen_fallible_subquery_pred(rng, "a", Some("b"));
            let guard = rng.gen_range(0, 3) == 0;
            let where_sql = match rng.gen_range(0, 3) {
                0 => {
                    if guard {
                        format!("COALESCE(a.nn_k, -1) = -777 AND ({sub_pred}) AND a.nn_b = TRUE")
                    } else {
                        format!("({sub_pred}) AND a.nn_k >= 0")
                    }
                }
                1 => {
                    if guard {
                        format!("COALESCE(a.nn_k, -1) = -777 AND ({sub_pred}) AND b.nn_k >= 0")
                    } else {
                        format!("a.nn_k >= 0 AND ({sub_pred}) AND COALESCE(b.nn_k, 0) >= 0")
                    }
                }
                _ => {
                    if guard {
                        format!(
                            "COALESCE(a.nn_k, -1) >= 0 AND COALESCE(a.nn_s, '') = 'NONE' AND ({sub_pred})"
                        )
                    } else {
                        format!("a.nn_k >= 0 AND COALESCE(b.nn_k, 0) >= 0 AND ({sub_pred})")
                    }
                }
            };
            let sql = format!(
                "SELECT a.id, b.id AS bid, a.nn_k FROM {outer_tbl} AS a \
                 {j} {inner_tbl} AS b ON a.nn_k = b.nn_k \
                 WHERE {where_sql}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _fjs");
            return (sql, Some(meta), true, sub_may_err && !guard);
        }
        _ => {}
    }

    let sub_pred = match rng.gen_range(0, 14) {
        0 => format!(
            "EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k AND {})",
            gen_predicate(rng, &["s"], 1)
        ),
        1 => format!(
            "NOT EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k AND {})",
            gen_predicate(rng, &["s"], 0)
        ),
        2 => format!(
            "a.k IN (SELECT s.k FROM {inner_tbl} AS s WHERE {})",
            gen_predicate(rng, &["s"], 0)
        ),
        3 => format!(
            "a.k NOT IN (SELECT s.k FROM {inner_tbl} AS s WHERE {})",
            gen_predicate(rng, &["s"], 0)
        ),
        4 => {
            format!("a.v > (SELECT COALESCE(MIN(s.v), -100) FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k)")
        }
        5 => {
            format!(
                "(SELECT COUNT(*) FROM {inner_tbl} AS s WHERE s.k = a.k AND {}) {}",
                gen_predicate(rng, &["s"], 0),
                *pick(rng, &["= 0", ">= 1", "< 2"])
            )
        }
        6 => {
            format!(
                "a.v > 5 OR EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k AND s.v IS NOT NULL)"
            )
        }
        7 => {
            format!(
                "(SELECT COALESCE(SUM(s.v), 0) FROM {inner_tbl} AS s WHERE s.k = a.k AND s.v <= a.v) >= 0"
            )
        }
        8 => {
            format!("a.nn_k IN (SELECT s.nn_k FROM {inner_tbl} AS s GROUP BY s.nn_k HAVING COUNT(*) >= 1)")
        }
        9 => {
            // Variant-extracted key in subquery.
            format!(
                "CAST(a.j['k'] AS BIGINT) IN (SELECT s.nn_k FROM {inner_tbl} AS s WHERE s.dt >= DATE '2024-01-02')"
            )
        }
        10 => {
            format!(
                "NOT (a.k IN (SELECT s.k FROM {inner_tbl} AS s WHERE {}))",
                gen_predicate(rng, &["s"], 0)
            )
        }
        11 => {
            "a.v >= COALESCE((SELECT MAX(e.v) FROM t_empty AS e), -100) AND (SELECT COUNT(*) FROM t_empty AS e2) = 0".to_owned()
        }
        12 => {
            // Decimal scalar aggregate subquery.
            format!(
                "a.d18 >= (SELECT COALESCE(MIN(s.d18), CAST('-999.0000' AS DECIMAL(18, 4))) FROM {inner_tbl} AS s WHERE s.nn_k = a.nn_k)"
            )
        }
        _ => format!(
            "EXISTS (SELECT 1 FROM {inner_tbl} AS s WHERE s.k = a.k) AND \
             NOT EXISTS (SELECT 1 FROM {inner_tbl2} AS s2 WHERE s2.v = a.v)"
        ),
    };

    let scalar_sel = match rng.gen_range(0, 4) {
        0 => format!(", (SELECT MAX(s3.v) FROM {inner_tbl2} AS s3 WHERE s3.k = a.k) AS sub_max"),
        1 => {
            format!(", (SELECT COUNT(*) FROM {inner_tbl2} AS s3 WHERE s3.nn_k = a.nn_k) AS sub_cnt")
        }
        _ => String::new(),
    };
    let extra_pred = if rng.gen_range(0, 2) == 0 {
        format!(" AND {}", gen_predicate(rng, &["a"], 1))
    } else {
        String::new()
    };
    let sql = format!(
        "SELECT a.id, a.nn_k, a.v{scalar_sel} FROM {outer_tbl} AS a WHERE ({sub_pred}){extra_pred}"
    );
    let meta = format!("SELECT * FROM ({sql}) AS _sub_wrap");
    (sql, Some(meta), false, false)
}

fn gen_agg_distinct_having(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);

    match rng.gen_range(0, 8) {
        0 => {
            let j = *pick(rng, &["LEFT JOIN", "FULL JOIN", "INNER JOIN"]);
            let p1 = gen_predicate(rng, &["x"], 0);
            let p2 = gen_predicate(rng, &["y"], 0);
            let sql = format!(
                "WITH g1 AS (SELECT x.nn_k, COUNT(*) AS c1, SUM(x.d18) AS s1 FROM {t0} AS x WHERE {p1} GROUP BY x.nn_k), \
                      g2 AS (SELECT y.nn_k, COUNT(*) AS c2, MAX(y.v) AS m2 FROM {t0} AS y WHERE {p2} GROUP BY y.nn_k) \
                 SELECT COALESCE(g1.nn_k, g2.nn_k) AS nn_k, g1.c1, g1.s1, g2.c2, g2.m2 \
                 FROM g1 {j} g2 ON g1.nn_k = g2.nn_k \
                 WHERE g1.c1 IS NULL OR g2.c2 IS NULL OR g1.c1 >= 1"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _oa");
            return (sql, Some(meta), false, false);
        }
        1 => {
            let p = gen_predicate(rng, &["b"], 0);
            let sql = format!(
                "SELECT a.id, a.uk, g.cnt, COALESCE(g.cnt, 0) AS cnt0 \
                 FROM {t0} AS a \
                 LEFT JOIN (SELECT b.uk, COUNT(*) AS cnt FROM {t1} AS b WHERE {p} GROUP BY b.uk) AS g \
                   ON a.uk = g.uk \
                 WHERE g.cnt IS NULL OR g.cnt >= 1"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _lja");
            return (sql, Some(meta), false, false);
        }
        _ => {}
    }

    let (from_sql, aliases): (String, Vec<&str>) = match rng.gen_range(0, 3) {
        0 => (format!("{t0} AS a"), vec!["a"]),
        1 => (
            format!("{t0} AS a INNER JOIN {t1} AS b ON a.nn_k = b.nn_k"),
            vec!["a", "b"],
        ),
        _ => (
            format!("{t0} AS a LEFT JOIN {t1} AS b ON a.k = b.k"),
            vec!["a", "b"],
        ),
    };
    let where_sql = if rng.gen_range(0, 3) != 0 {
        format!(" WHERE {}", gen_predicate(rng, &aliases, 1))
    } else {
        String::new()
    };

    if rng.gen_range(0, 4) == 0 {
        let sql = format!("SELECT DISTINCT a.nn_k, a.nn_s, a.dt FROM {from_sql}{where_sql}");
        let meta = format!("SELECT DISTINCT nn_k, nn_s, dt FROM ({sql}) AS _d");
        return (sql, Some(meta), false, false);
    }

    let group_mode = rng.gen_range(0, 8);
    let (group_cols, group_clause, first_col) = match group_mode {
        0 => ("a.k", " GROUP BY a.k", "a.k"),
        1 => ("a.nn_k, a.nn_s", " GROUP BY a.nn_k, a.nn_s", "a.nn_k"),
        2 => ("a.uk", " GROUP BY a.uk", "a.uk"),
        3 => ("a.f", " GROUP BY a.f", "a.f"),
        4 => ("a.d10", " GROUP BY a.d10", "a.d10"),
        5 => ("a.dt", " GROUP BY a.dt", "a.dt"),
        6 => ("a.j['k'] AS jk", " GROUP BY a.j['k']", "a.j['k']"),
        _ => ("", "", ""),
    };
    let agg_exprs = match rng.gen_range(0, 4) {
        0 => "COUNT(*) AS cnt, SUM(a.v) AS sum_v, MIN(a.v) AS min_v",
        1 => "COUNT(a.v) AS cnt_v, COUNT(DISTINCT a.v) AS cnt_dv, MAX(a.k) AS max_k",
        2 => "COUNT(*) AS cnt, SUM(a.d10) AS sum_d10, SUM(a.d18) AS sum_d18, SUM(a.d38) AS sum_d38",
        _ => "COUNT(*) AS cnt, MIN(a.dt) AS min_dt, MAX(a.ts) AS max_ts",
    };
    let select_list = if group_cols.is_empty() {
        agg_exprs.to_owned()
    } else {
        format!("{group_cols}, {agg_exprs}")
    };
    let having_clause = if !group_clause.is_empty() && rng.gen_range(0, 2) == 0 {
        match rng.gen_range(0, 3) {
            0 => " HAVING COUNT(*) >= 1".to_owned(),
            1 => format!(
                " HAVING SUM(COALESCE(a.v, 0)) {}",
                *pick(rng, &[">= 0", "< 50", "<> -999"])
            ),
            _ => format!(" HAVING {first_col} IS NOT NULL OR COUNT(*) > 1"),
        }
    } else {
        String::new()
    };

    let sql =
        format!("SELECT {select_list} FROM {from_sql}{where_sql}{group_clause}{having_clause}");
    let meta = format!("SELECT * FROM ({sql}) AS _agg_wrap");
    (sql, Some(meta), false, false)
}

fn gen_window_qualify(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let from_sql = if rng.gen_range(0, 2) == 0 {
        format!("{t0} AS a")
    } else {
        format!("{t0} AS a LEFT JOIN {t1} AS b ON a.nn_k = b.nn_k")
    };
    let wf = *pick(
        rng,
        &[
            "ROW_NUMBER() OVER (PARTITION BY a.nn_k ORDER BY a.id ASC NULLS LAST)",
            "RANK() OVER (PARTITION BY a.k ORDER BY a.d18 DESC NULLS LAST, a.id ASC)",
            "DENSE_RANK() OVER (PARTITION BY a.nn_s ORDER BY a.dt ASC, a.id ASC)",
            "COUNT(*) OVER (PARTITION BY a.k)",
            "SUM(a.d10) OVER (PARTITION BY a.nn_k ORDER BY a.id ASC)",
            "SUM(a.v) OVER (PARTITION BY a.j['tag'] ORDER BY a.id ASC)",
        ],
    );
    let use_qualify = rng.gen_range(0, 2) == 0;
    let where_part = if rng.gen_range(0, 2) == 0 {
        format!(" WHERE {}", gen_predicate(rng, &["a"], 1))
    } else {
        String::new()
    };

    let sql = if use_qualify {
        let qual = match rng.gen_range(0, 3) {
            0 => format!("{wf} <= 2"),
            1 => format!("{wf} = 1 AND a.k IS NOT NULL"),
            _ => format!("{wf} >= 1"),
        };
        format!("SELECT a.id, a.nn_k, a.v, {wf} AS w FROM {from_sql}{where_part} QUALIFY {qual}")
    } else {
        let outer_pred = match rng.gen_range(0, 4) {
            0 => "w <= 2 AND k IS NOT NULL",
            1 => "nn_k IN (1, 2, 3) OR w = 1",
            2 => "nn_k >= 0 AND v > 0",
            _ => "w >= 1 AND (v IS NULL OR v >= -10)",
        };
        format!(
            "SELECT id, nn_k, k, v, w FROM (\
               SELECT a.id, a.nn_k, a.k, a.v, {wf} AS w FROM {from_sql}{where_part}\
             ) AS _win WHERE {outer_pred}"
        )
    };
    (sql, None, false, false)
}

fn gen_set_ops(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let t2 = pick_table(rng);
    let op1 = *pick(rng, &["UNION", "UNION ALL", "INTERSECT", "EXCEPT"]);
    let p0 = gen_predicate(rng, &["a"], 1);
    let p1 = gen_predicate(rng, &["b"], 1);
    let (cols_a, cols_b, cols_c, out_cols) = match rng.gen_range(0, 3) {
        0 => ("a.nn_k, a.v", "b.k, b.v", "c.nn_k, c.v", "u.nn_k, u.v"),
        1 => (
            "a.nn_k, a.d18, a.dt",
            "b.nn_k, b.d18, b.dt",
            "c.nn_k, c.d18, c.dt",
            "u.nn_k, u.d18, u.dt",
        ),
        _ => ("a.nn_k, a.d10", "b.k, b.d10", "c.k, c.d10", "u.nn_k, u.d10"),
    };
    let b0 = format!("SELECT {cols_a} FROM {t0} AS a WHERE {p0}");
    let b1 = format!("SELECT {cols_b} FROM {t1} AS b WHERE {p1}");

    if rng.gen_range(0, 4) == 0 {
        let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
        let p_outer = gen_predicate(rng, &["u", "c"], 1);
        let sql = format!(
            "SELECT u.id, u.nn_k, u.v, c.d18 AS cd18 FROM (\
               SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p0} \
               UNION ALL \
               SELECT b.id, b.nn_k, b.uk, b.k, b.v, b.f, b.s, b.nn_s, b.b, b.nn_b, b.d10, b.d18, b.d38, b.dt, b.ts, b.j FROM {t1} AS b WHERE {p1}\
             ) AS u {j} {t2} AS c ON u.nn_k = c.nn_k WHERE {p_outer}"
        );
        let meta = format!("SELECT * FROM ({sql}) AS _uj");
        return (sql, Some(meta), false, false);
    }

    let core = if rng.gen_range(0, 2) == 0 {
        let op2 = *pick(rng, &["UNION ALL", "UNION", "INTERSECT", "EXCEPT"]);
        let p2 = gen_predicate(rng, &["c"], 0);
        let b2 = format!("SELECT {cols_c} FROM {t2} AS c WHERE {p2}");
        format!("({b0} {op1} {b1}) {op2} ({b2})")
    } else {
        format!("{b0} {op1} {b1}")
    };

    let outer_pred = match rng.gen_range(0, 3) {
        0 => " WHERE u.nn_k IS NOT NULL",
        1 => " WHERE u.nn_k >= 0",
        _ => "",
    };
    let sql = format!("SELECT {out_cols} FROM ({core}) AS u{outer_pred}");
    let meta = format!("SELECT * FROM ({sql}) AS _su WHERE 1 = 1");
    (sql, Some(meta), false, false)
}

fn gen_cte_and_fallible(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);

    if rng.gen_range(0, 5) < 2 {
        let use_div = rng.gen_range(0, 2) == 0;
        if use_div {
            let mat = if rng.gen_range(0, 2) == 0 {
                "MATERIALIZED "
            } else {
                ""
            };
            let sql = match rng.gen_range(0, 3) {
                0 => format!(
                    "WITH c AS {mat}(SELECT a.id, a.nn_k, a.v FROM {t0} AS a WHERE a.v <> 0) \
                     SELECT c.id, 100 / c.v AS q FROM c WHERE c.nn_k >= 0 OR c.id > 0"
                ),
                1 => format!(
                    "SELECT a.id, CASE WHEN a.v <> 0 THEN 100 / a.v ELSE 0 END AS q \
                     FROM {t0} AS a LEFT JOIN {t1} AS b ON a.nn_k = b.nn_k \
                     WHERE a.v IS NULL OR (a.v <> 0 AND 100 / a.v > -50)"
                ),
                _ => format!(
                    "WITH c AS {mat}(SELECT a.id, a.nn_k, a.v FROM {t0} AS a WHERE a.v IS NOT NULL AND a.v <> 0) \
                     SELECT c1.id, 100 / c1.v AS q1, 100 / c2.v AS q2 \
                     FROM c AS c1 INNER JOIN c AS c2 ON c1.nn_k = c2.nn_k WHERE c1.id <= c2.id"
                ),
            };
            return (sql, None, true, false);
        } else {
            let sql = format!(
                "WITH c AS (SELECT a.id, a.nn_k, a.nn_s FROM {t0} AS a WHERE a.nn_s IN ('0', '1')) \
                 SELECT c.id, CAST(c.nn_s AS BIGINT) + c.nn_k AS n FROM c WHERE c.id > 0"
            );
            return (sql, None, true, false);
        }
    }

    if rng.gen_range(0, 7) == 0 {
        let p1 = gen_predicate(rng, &["a"], 1);
        let p2 = gen_predicate(rng, &["x", "y"], 0);
        let sql = format!(
            "WITH c1 AS (SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p1}), \
                  c2 AS (SELECT x.id, x.nn_k, x.v + COALESCE(y.v, 0) AS sv \
                         FROM c1 AS x LEFT JOIN {t1} AS y ON x.nn_k = y.nn_k WHERE {p2}) \
             SELECT c2.id, c2.nn_k, c2.sv, c1.v \
             FROM c2 LEFT JOIN c1 ON c2.id = c1.id \
             WHERE c2.sv IS NULL OR c1.k IS NOT NULL"
        );
        let meta = format!(
            "WITH c1 AS MATERIALIZED (SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p1}), \
                  c2 AS MATERIALIZED (SELECT x.id, x.nn_k, x.v + COALESCE(y.v, 0) AS sv \
                         FROM c1 AS x LEFT JOIN {t1} AS y ON x.nn_k = y.nn_k WHERE {p2}) \
             SELECT c2.id, c2.nn_k, c2.sv, c1.v \
             FROM c2 LEFT JOIN c1 ON c2.id = c1.id \
             WHERE c2.sv IS NULL OR c1.k IS NOT NULL"
        );
        return (sql, Some(meta), false, false);
    }

    let cte_body = format!(
        "SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {}",
        gen_predicate(rng, &["a"], 1)
    );
    let outer = match rng.gen_range(0, 5) {
        0 => format!(
            "SELECT c1.id AS id1, c2.id AS id2, c1.d18 + c2.d18 AS sd \
             FROM c AS c1 INNER JOIN c AS c2 ON c1.nn_k = c2.nn_k \
             WHERE {} AND {}",
            gen_predicate(rng, &["c1"], 0),
            gen_predicate(rng, &["c2"], 0)
        ),
        1 => format!(
            "SELECT c.id, c.nn_k, c.v FROM c WHERE {} \
             UNION ALL \
             SELECT c.id, c.nn_k, c.v FROM c WHERE {}",
            gen_predicate(rng, &["c"], 0),
            gen_predicate(rng, &["c"], 0)
        ),
        2 => "SELECT c1.id, c1.nn_k, c2.v \
             FROM c AS c1 LEFT JOIN c AS c2 ON c1.nn_k = c2.nn_k \
             WHERE c1.v > 0 OR c2.v IS NULL"
            .to_owned(),
        3 => "SELECT c.id, c.k, c.v FROM c WHERE c.k = 1 \
              UNION ALL \
              SELECT c.id, c.k, c.v FROM c WHERE c.k IS NULL \
              UNION ALL \
              SELECT c.id, c.k, c.v FROM c"
            .to_owned(),
        _ => format!(
            "SELECT c1.id, c1.nn_k, b.v \
             FROM c AS c1 LEFT JOIN {t1} AS b ON c1.nn_k = b.nn_k \
             WHERE c1.nn_k IN (SELECT c2.nn_k FROM c AS c2 WHERE c2.v IS NOT NULL)"
        ),
    };
    let sql = format!("WITH c AS ({cte_body}) {outer}");
    let meta = format!("WITH c AS MATERIALIZED ({cte_body}) {outer}");
    (sql, Some(meta), false, false)
}

fn gen_order_limit_offset(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let limit = rng.gen_range(0, 6);
    let offset = rng.gen_range(0, 4);
    let dir = *pick(
        rng,
        &["ASC NULLS FIRST", "DESC NULLS LAST", "ASC NULLS LAST"],
    );

    let sql = match rng.gen_range(0, 6) {
        0 => {
            let p = gen_predicate(rng, &["a", "b"], 1);
            format!(
                "SELECT a.id, b.id AS bid, a.nn_k, a.d18 \
                 FROM {t0} AS a LEFT JOIN {t1} AS b ON a.nn_k = b.nn_k \
                 WHERE {p} \
                 ORDER BY a.d18 {dir}, a.id ASC NULLS LAST, b.id ASC NULLS LAST \
                 LIMIT {limit} OFFSET {offset}"
            )
        }
        1 => format!(
            "SELECT a.nn_k, COUNT(*) AS cnt, SUM(a.d38) AS sd38 \
             FROM {t0} AS a \
             GROUP BY a.nn_k \
             ORDER BY cnt DESC, a.nn_k ASC \
             LIMIT {limit} OFFSET {offset}"
        ),
        2 => format!(
            "SELECT id, dt, ts FROM (\
               SELECT a.id, a.dt, a.ts FROM {t0} AS a \
               UNION ALL \
               SELECT b.id + 1000 AS id, b.dt, b.ts FROM {t1} AS b\
             ) AS u \
             ORDER BY u.ts {dir}, u.id ASC \
             LIMIT {limit} OFFSET {offset}"
        ),
        3 => {
            let p = gen_predicate(rng, &["sub"], 0);
            format!(
                "SELECT sub.id, sub.nn_k, sub.v FROM (\
                   SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a \
                   ORDER BY a.id ASC LIMIT {} OFFSET {offset}\
                 ) AS sub \
                 WHERE {p} \
                 ORDER BY sub.id ASC",
                limit + 2
            )
        }
        4 => format!(
            "SELECT a.id, CAST(a.j['k'] AS BIGINT) AS jk, a.d38 \
             FROM {t0} AS a \
             ORDER BY jk {dir}, a.d38 {dir}, a.id ASC \
             LIMIT {limit} OFFSET {offset}"
        ),
        _ => format!(
            "WITH top_a AS (\
               SELECT a.id, a.nn_k, a.v FROM {t0} AS a \
               ORDER BY a.id ASC LIMIT {}\
             ) \
             SELECT top_a.id, top_a.nn_k, b.id AS bid \
             FROM top_a LEFT JOIN {t1} AS b ON top_a.nn_k = b.nn_k \
             ORDER BY top_a.id ASC, b.id ASC NULLS LAST \
             LIMIT {limit} OFFSET {offset}",
            limit + 3
        ),
    };
    (sql, None, false, false)
}

fn gen_combined_pipeline(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let t2 = pick_table(rng);
    let p_cte = gen_predicate(rng, &["a"], 1);
    let p_outer = gen_predicate(rng, &["base", "b"], 1);
    let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);

    let sql = match rng.gen_range(0, 4) {
        0 => format!(
            "WITH base AS (SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p_cte}) \
             SELECT base.nn_k, COUNT(*) AS cnt, SUM(COALESCE(b.d18, base.d18)) AS total \
             FROM base {j} {t1} AS b ON base.nn_k = b.nn_k \
             WHERE {p_outer} AND EXISTS (SELECT 1 FROM {t2} AS c WHERE c.nn_k = base.nn_k OR c.v IS NULL) \
             GROUP BY base.nn_k \
             HAVING COUNT(*) >= 1 \
             ORDER BY base.nn_k ASC, cnt DESC \
             LIMIT 5"
        ),
        1 => format!(
            "WITH base AS (SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p_cte}) \
             SELECT id, nn_k, v, rn FROM (\
               SELECT base.id, base.nn_k, base.v, \
                      ROW_NUMBER() OVER (PARTITION BY base.nn_k ORDER BY base.id ASC) AS rn \
               FROM base {j} {t1} AS b ON base.nn_k = b.nn_k \
               WHERE {p_outer}\
             ) AS ranked \
             WHERE rn <= 2 \
             ORDER BY nn_k ASC, id ASC, rn ASC"
        ),
        2 => {
            let j2 = *pick(rng, &["LEFT JOIN", "FULL JOIN", "RIGHT JOIN"]);
            format!(
                "SELECT d1.id, d1.nn_k AS k1, d2.nn_k AS k2, d2.cnt, d2.mv \
                 FROM (SELECT a.id, a.nn_k, a.v FROM {t0} AS a {j} {t1} AS b ON a.nn_k = b.nn_k WHERE {p_cte}) AS d1 \
                 {j2} (SELECT c.nn_k, COUNT(*) AS cnt, MAX(c.d18) AS mv FROM {t2} AS c GROUP BY c.nn_k) AS d2 \
                   ON d1.nn_k = d2.nn_k \
                 WHERE (d1.nn_k = 1 AND d2.cnt >= 1) OR (d1.nn_k = 2 AND d2.cnt >= 1) OR (d1.nn_k IS NULL AND d2.nn_k IS NULL)"
            )
        }
        _ => format!(
            "WITH base AS (SELECT a.id, a.nn_k, a.uk, a.k, a.v, a.f, a.s, a.nn_s, a.b, a.nn_b, a.d10, a.d18, a.d38, a.dt, a.ts, a.j FROM {t0} AS a WHERE {p_cte}) \
             SELECT DISTINCT base.id, base.nn_k \
             FROM base {j} {t1} AS b ON base.nn_k = b.nn_k \
             WHERE base.k NOT IN (SELECT c.k FROM {t2} AS c WHERE c.v < 0) AND ({p_outer})"
        ),
    };
    (sql, None, false, false)
}

/// Composable `FROM`-first relational pipelines (`FROM ... WHERE ... SELECT * EXCLUDE/RENAME ...
/// GROUP BY ... AGGREGATE ... WINDOW ... ORDER BY ... LIMIT ...`).
fn gen_from_pipeline(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let limit = rng.gen_range(1, 6);

    match rng.gen_range(0, 6) {
        0 => {
            // FROM -> WHERE -> SELECT * EXCLUDE / RENAME -> post-SELECT WHERE -> ORDER BY -> LIMIT.
            let p = gen_predicate(rng, &["a"], 1);
            let sql = format!(
                "FROM {t0} AS a \
                 WHERE {p} \
                 SELECT * EXCLUDE (f, s, b, ts, j) RENAME (nn_k AS nk, d18 AS amt) \
                 WHERE nk >= -1 \
                 ORDER BY nk ASC, id ASC \
                 LIMIT {limit}"
            );
            let meta = format!(
                "SELECT id, nn_k AS nk, uk, k, v, nn_s, nn_b, d10, d18 AS amt, d38, dt \
                 FROM {t0} AS a \
                 WHERE ({p}) AND a.nn_k >= -1 \
                 ORDER BY nk ASC, id ASC \
                 LIMIT {limit}"
            );
            (sql, Some(meta), false, false)
        }
        1 => {
            // FROM -> WHERE -> SELECT * EXCLUDE -> GROUP BY -> AGGREGATE -> post-agg WHERE -> ORDER
            // BY.
            let p = gen_predicate(rng, &["a"], 1);
            let sql = format!(
                "FROM {t0} AS a \
                 WHERE {p} \
                 SELECT * EXCLUDE (f, j, ts) \
                 GROUP BY nn_k \
                 AGGREGATE COUNT(*) AS cnt, SUM(d18) AS sum_d18, MAX(dt) AS max_dt \
                 WHERE cnt >= 1 \
                 ORDER BY nn_k ASC \
                 LIMIT {limit}"
            );
            let meta = format!(
                "SELECT a.nn_k, COUNT(*) AS cnt, SUM(a.d18) AS sum_d18, MAX(a.dt) AS max_dt \
                 FROM {t0} AS a \
                 WHERE {p} \
                 GROUP BY a.nn_k \
                 HAVING COUNT(*) >= 1 \
                 ORDER BY a.nn_k ASC \
                 LIMIT {limit}"
            );
            (sql, Some(meta), false, false)
        }
        2 => {
            // FROM -> JOIN -> WHERE -> GROUP BY ... WITHIN GROUP ORDER BY -> WINDOW -> WHERE ->
            // ORDER BY -> LIMIT.
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
            let p = gen_predicate(rng, &["a"], 0);
            let sql = format!(
                "FROM {t0} AS a \
                 {j} {t1} AS b ON a.nn_k = b.nn_k \
                 WHERE {p} \
                 SELECT a.id, a.nn_k, a.v, b.id AS bid, b.d10 \
                 GROUP BY nn_k WITHIN GROUP ORDER BY id ASC, bid ASC NULLS LAST \
                 WINDOW ROW_NUMBER() AS rn \
                 WHERE rn <= 2 \
                 ORDER BY nn_k ASC, id ASC, bid ASC NULLS LAST \
                 LIMIT {limit}"
            );
            (sql, None, false, false)
        }
        3 => {
            // Ungrouped pipeline AGGREGATE over filtered table with Decimal & Variant.
            let p = gen_predicate(rng, &["a"], 1);
            let sql = format!(
                "FROM {t0} AS a \
                 WHERE {p} \
                 AGGREGATE COUNT(*) AS cnt, SUM(a.d10) AS sd10, SUM(a.d38) AS sd38, COUNT(a.j['k']) AS jk_cnt"
            );
            let meta = format!(
                "SELECT COUNT(*) AS cnt, SUM(a.d10) AS sd10, SUM(a.d38) AS sd38, COUNT(a.j['k']) AS jk_cnt \
                 FROM {t0} AS a WHERE {p}"
            );
            (sql, Some(meta), false, false)
        }
        4 => {
            // CTE defined with FROM-first pipeline composed with FROM-first outer query +
            // EXCLUDE/RENAME.
            let p1 = gen_predicate(rng, &["a"], 0);
            let p2 = gen_predicate(rng, &["b"], 0);
            let sql = format!(
                "WITH base AS (FROM {t0} AS a WHERE {p1} SELECT * EXCLUDE (f, s) RENAME (nn_k AS bk)) \
                 FROM base \
                 LEFT JOIN {t1} AS b ON base.bk = b.nn_k \
                 WHERE {p2} OR b.id IS NULL \
                 SELECT base.id, base.bk, b.id AS bid, base.d18, CAST(base.j['k'] AS BIGINT) AS jk \
                 ORDER BY id ASC, bid ASC NULLS LAST \
                 LIMIT {limit}"
            );
            (sql, None, false, false)
        }
        _ => {
            // Multi-stage pipeline: WHERE -> SELECT RENAME -> GROUP BY -> AGGREGATE -> SELECT ->
            // ORDER BY.
            let p = gen_predicate(rng, &["a"], 0);
            let sql = format!(
                "FROM {t0} AS a \
                 WHERE {p} \
                 SELECT a.id, a.nn_k AS grp, a.v, a.d18 \
                 GROUP BY grp \
                 AGGREGATE COUNT(*) AS n, SUM(COALESCE(v, 0)) AS sv, MAX(d18) AS md \
                 WHERE n >= 1 \
                 SELECT grp, n, sv, md \
                 ORDER BY grp ASC"
            );
            (sql, None, false, false)
        }
    }
}

/// `PIVOT` and `UNPIVOT` composed with CTEs, subqueries, joins, and predicates.
fn gen_pivot_unpivot(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);

    match rng.gen_range(0, 6) {
        0 => {
            // CTE -> PIVOT on non-nullable string domain with SUM over Decimal/Int64.
            let p = gen_predicate(rng, &["a"], 1);
            let agg = *pick(rng, &["SUM(v)", "COUNT(*)", "SUM(d18)"]);
            let sql = format!(
                "WITH src AS (SELECT a.nn_k, a.nn_s, a.v, a.d18 FROM {t0} AS a WHERE {p}) \
                 PIVOT src ON nn_s IN ('a', 'b', '0', '1') USING {agg} GROUP BY nn_k ORDER BY nn_k ASC"
            );
            (sql, None, false, false)
        }
        1 => {
            // Subquery PIVOT joined with another table + outer filter.
            let p = gen_predicate(rng, &["a"], 0);
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
            let sql = format!(
                "SELECT p.nn_k, p.\"a\" AS col_a, p.\"1\" AS col_1, b.id AS bid, b.d18 \
                 FROM (SELECT a.nn_k, a.nn_s, a.v FROM {t0} AS a WHERE {p}) AS src \
                 PIVOT(SUM(v) FOR nn_s IN ('a', 'b', '1')) AS p \
                 {j} {t1} AS b ON p.nn_k = b.nn_k \
                 WHERE p.nn_k >= -1"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _pj WHERE 1 = 1");
            (sql, Some(meta), false, false)
        }
        2 => {
            // PIVOT over JOIN input wrapped with distinct aliases.
            let sql = format!(
                "PIVOT (SELECT l.nn_k AS lk, l.nn_s AS ls, r.v AS rv \
                        FROM {t0} AS l INNER JOIN {t1} AS r ON l.nn_k = r.nn_k) \
                 ON ls IN ('a', 'b', '0') USING SUM(rv) GROUP BY lk ORDER BY lk ASC"
            );
            (sql, None, false, false)
        }
        3 => {
            // CTE -> UNPIVOT (default exclude nulls vs INCLUDE NULLS) + ORDER BY.
            let p = gen_predicate(rng, &["a"], 1);
            let inc = if rng.gen_range(0, 2) == 0 {
                " INCLUDE NULLS"
            } else {
                ""
            };
            let sql = format!(
                "WITH src AS (SELECT a.id, a.nn_k, a.k, a.v FROM {t0} AS a WHERE {p}) \
                 UNPIVOT src ON nn_k, k, v{inc} INTO NAME col_name VALUE col_val \
                 ORDER BY id ASC, col_name ASC"
            );
            (sql, None, false, false)
        }
        4 => {
            // Subquery UNPIVOT composed with subquery IN predicate and GROUP BY.
            let p = gen_predicate(rng, &["a"], 0);
            let sql = format!(
                "SELECT u.col_name, COUNT(*) AS cnt, SUM(u.col_val) AS total_val \
                 FROM (SELECT a.id, a.nn_k, a.k, a.v FROM {t0} AS a WHERE {p}) AS src \
                 UNPIVOT (col_val FOR col_name IN (nn_k, k, v)) AS u \
                 WHERE u.col_val IN (SELECT b.nn_k FROM {t1} AS b WHERE b.nn_b = TRUE) \
                 GROUP BY u.col_name"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _ug");
            (sql, Some(meta), false, false)
        }
        _ => {
            // CTE -> UNPIVOT INCLUDE NULLS -> outer filter & EXISTS subquery.
            let p = gen_predicate(rng, &["a"], 0);
            let sql = format!(
                "WITH src AS (SELECT a.id, a.nn_k, a.uk, a.v FROM {t0} AS a WHERE {p}) \
                 SELECT u.id, u.col_name, u.col_val \
                 FROM src UNPIVOT INCLUDE NULLS (col_val FOR col_name IN (nn_k, uk, v)) AS u \
                 WHERE u.col_val IS NULL OR EXISTS (SELECT 1 FROM {t1} AS b WHERE b.nn_k = u.col_val)"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _wrap");
            (sql, Some(meta), false, false)
        }
    }
}

/// Dedicated family for Parquet `NOT NULL` + `Decimal(10,2)`/`Decimal(18,4)`/`Decimal(38,6)` +
/// `Date32`/`TimestampMicros` + nested JSON `Variant` (`j['k']`, `j['nested']['x']`, `j['arr'][1]`)
/// + `ASOF` joins.
fn gen_typed_variant_dec_temporal(rng: &mut SplitMixRng) -> (String, Option<String>, bool, bool) {
    let t0 = pick_table(rng);
    let t1 = pick_table(rng);
    let t2 = pick_table(rng);

    match rng.gen_range(0, 6) {
        0 => {
            // Variant path extraction + GROUP BY normalizing JSON null and SQL NULL into one
            // bucket.
            let p = gen_predicate(rng, &["a"], 1);
            let sql = format!(
                "SELECT CAST(a.j['k'] AS BIGINT) AS jk, CAST(a.j['tag'] AS VARCHAR) AS jtag, \
                        COUNT(*) AS cnt, SUM(a.d18) AS sum_d18 \
                 FROM {t0} AS a \
                 WHERE {p} \
                 GROUP BY a.j['k'], a.j['tag']"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _vg");
            (sql, Some(meta), false, false)
        }
        1 => {
            // Nested object & 1-based array subscript extraction across a join.
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN", "FULL JOIN"]);
            let sql = format!(
                "SELECT a.id, b.id AS bid, \
                        CAST(a.j['nested']['x'] AS BIGINT) AS nx, \
                        CAST(a.j['arr'][1] AS BIGINT) AS a1, \
                        CAST(b.j['tag'] AS VARCHAR) AS btag \
                 FROM {t0} AS a \
                 {j} {t1} AS b ON COALESCE(CAST(a.j['k'] AS BIGINT), a.nn_k) = b.nn_k \
                 WHERE a.j['nested']['x'] IS NULL OR CAST(a.j['nested']['x'] AS BIGINT) >= -5"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _vn");
            (sql, Some(meta), false, false)
        }
        2 => {
            // Wide Decimal(10,2) / Decimal(18,4) / Decimal(38,6) join, arithmetic, and aggregation.
            let j = *pick(rng, &["INNER JOIN", "LEFT JOIN"]);
            let p = gen_predicate(rng, &["a", "b"], 1);
            let sql = format!(
                "SELECT a.nn_k, \
                        SUM(a.d10 + COALESCE(b.d10, CAST('0.00' AS DECIMAL(10, 2)))) AS s10, \
                        SUM(a.d18 - COALESCE(b.d18, CAST('0.0000' AS DECIMAL(18, 4)))) AS s18, \
                        SUM(a.d38) AS s38 \
                 FROM {t0} AS a {j} {t1} AS b ON a.nn_k = b.nn_k \
                 WHERE {p} \
                 GROUP BY a.nn_k"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _dec");
            (sql, Some(meta), false, false)
        }
        3 => {
            // ASOF join on Date32 / TimestampMicros with equi-key `nn_k`, outer filter & aggregate.
            let asof = *pick(rng, &["LEFT ASOF JOIN", "ASOF INNER JOIN"]);
            let ineq = *pick(rng, &[">=", ">", "<=", "<"]);
            let use_ts = rng.gen_range(0, 2) == 0;
            let on_cond = if use_ts {
                format!("a.nn_k = b.nn_k AND a.ts {ineq} b.ts")
            } else {
                format!("a.nn_k = b.nn_k AND a.dt {ineq} b.dt")
            };
            let p = gen_predicate(rng, &["a"], 0);
            let sql = format!(
                "SELECT a.id, a.nn_k, a.dt, b.id AS bid, b.dt AS bdt, b.d18 \
                 FROM {t0} AS a {asof} {t1} AS b ON {on_cond} \
                 WHERE {p}"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _asof WHERE 1 = 1");
            (sql, Some(meta), false, false)
        }
        4 => {
            // ASOF join composed with a third table + CTE + Variant projection.
            let asof = *pick(rng, &["LEFT ASOF JOIN", "ASOF INNER JOIN"]);
            let sql = format!(
                "WITH matched AS (\
                   SELECT a.id, a.nn_k, a.dt, a.j, b.d18 AS bd18 \
                   FROM {t0} AS a {asof} {t1} AS b ON a.nn_k = b.nn_k AND a.dt >= b.dt\
                 ) \
                 SELECT m.id, m.nn_k, m.bd18, c.d38, CAST(m.j['k'] AS BIGINT) AS jk \
                 FROM matched AS m LEFT JOIN {t2} AS c ON m.nn_k = c.nn_k \
                 WHERE m.dt >= DATE '2024-01-02' OR m.bd18 IS NULL"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _asof3");
            (sql, Some(meta), false, false)
        }
        _ => {
            // Date/Timestamp EXTRACT + Decimal comparisons + NOT NULL key subquery.
            let sql = format!(
                "SELECT a.id, EXTRACT(YEAR FROM a.dt) AS yr, EXTRACT(DAY FROM a.dt) AS dy, \
                        a.d18, CAST(a.j['tag'] AS VARCHAR) AS tag \
                 FROM {t0} AS a \
                 WHERE a.dt BETWEEN DATE '2024-01-01' AND DATE '2024-01-07' \
                   AND a.d18 >= CAST('-100.0000' AS DECIMAL(18, 4)) \
                   AND EXISTS (SELECT 1 FROM {t1} AS b WHERE b.nn_k = a.nn_k AND b.dt <= a.dt)"
            );
            let meta = format!("SELECT * FROM ({sql}) AS _dtv");
            (sql, Some(meta), false, false)
        }
    }
}

pub fn generate_query(seed: u64) -> GeneratedQuery {
    let mut rng = SplitMixRng::new(seed ^ 0x9E37_79B9_7F4A_7C15);
    let family = QueryFamily::ALL[(seed as usize) % QueryFamily::ALL.len()];
    let (sql, metamorphic_sql, has_fallible_short_circuit, may_error) = match family {
        QueryFamily::MultiJoin => gen_multi_join(&mut rng),
        QueryFamily::ScalarAlgebra3VL => gen_scalar_3vl(&mut rng),
        QueryFamily::Subqueries => gen_subqueries(&mut rng),
        QueryFamily::AggDistinctHaving => gen_agg_distinct_having(&mut rng),
        QueryFamily::WindowQualify => gen_window_qualify(&mut rng),
        QueryFamily::SetOps => gen_set_ops(&mut rng),
        QueryFamily::MultiRefCteAndFallible => gen_cte_and_fallible(&mut rng),
        QueryFamily::OrderLimitOffset => gen_order_limit_offset(&mut rng),
        QueryFamily::CombinedPipeline => gen_combined_pipeline(&mut rng),
        QueryFamily::FromPipeline => gen_from_pipeline(&mut rng),
        QueryFamily::PivotUnpivot => gen_pivot_unpivot(&mut rng),
        QueryFamily::TypedVariantDecimalTemporal => gen_typed_variant_dec_temporal(&mut rng),
    };
    GeneratedQuery {
        seed,
        family,
        sql,
        metamorphic_sql,
        has_fallible_short_circuit,
        may_error,
    }
}
