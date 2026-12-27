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

use goose_test_utils::fixtures::SplitMixRng;

pub const DIRECTIONS: [&str; 6] = [
    "joins",
    "subqueries",
    "aggregate_window",
    "sets_ctes",
    "predicates",
    "fallible",
];

pub fn thresholds(direction: &str) -> &[(&str, u64)] {
    match direction {
        "joins" => &[
            ("PredicatePushdown", 50),
            ("JoinReorder", 25),
            ("JoinReductions", 25),
            ("Canonicalize", 25),
            ("RedundantElimination", 25),
            ("EquivalencePropagation", 25),
        ],
        "subqueries" => &[
            ("SubqueryDecorrelation", 50),
            ("ExistentialSelfJoin", 25),
            ("GroupedMembership", 25),
        ],
        "aggregate_window" => &[
            ("MergeSameTableAggregates", 25),
            ("WindowTopNPushdown", 25),
            ("LimitPushdown", 25),
        ],
        "sets_ctes" => &[
            ("InlineCte", 50),
            ("PredicatePushdown", 25),
            ("CommonSubplans", 25),
            ("LimitPushdown", 25),
        ],
        "predicates" => &[("ConstantFolding", 50), ("PredicatePushdown", 25)],
        "fallible" => &[("SubqueryDecorrelation", 50), ("PredicatePushdown", 25)],
        _ => unreachable!(),
    }
}

pub fn stream(direction: &str, seed: u64) -> SplitMixRng {
    let salt = match direction {
        "joins" => 0xa90b_00e1,
        "subqueries" => 0x923c_11b7,
        "aggregate_window" => 0x358b_c041,
        "sets_ctes" => 0xdb21_44af,
        "predicates" => 0x8172_ef3a,
        "fallible" => 0x4f1d_b26c,
        _ => unreachable!(),
    };
    SplitMixRng::new(salt ^ seed)
}

/// The `(name, query)` pairs that define the tables of one seed.
pub fn tables(direction: &str, rng: &mut SplitMixRng) -> Vec<(String, String)> {
    let count = if direction == "joins" { 6 } else { 2 };
    let mut tables: Vec<_> = (0..count)
        .map(|i| {
            let values = rows(rng, i);
            (
                format!("t{i}"),
                format!("SELECT * FROM (VALUES {values}) t(id,k,v)"),
            )
        })
        .collect();
    if direction == "fallible" {
        tables.extend(fallible_tables(rng));
    }
    tables
}

// `tf` has one row for each key in 0..6, the keys of the `t*` tables. Only its
// unmatched keys 50 and 51 hold a zero divisor, a non-numeric string and a
// duplicate, so a correct plan never raises an error. `te` is empty.
pub fn fallible_tables(rng: &mut SplitMixRng) -> Vec<(String, String)> {
    const FLOATS: [&str; 6] = ["'-0'", "'NaN'", "'inf'", "'-inf'", "'1.5'", "'-2'"];
    let mut values: Vec<_> = (0..6)
        .map(|k| {
            let d = rng.gen_range(1, 4);
            let s = rng.gen_range(0, 9);
            let f = FLOATS[rng.gen_range(0, 6) as usize];
            format!("({k},{d},'{s}',CAST({f} AS DOUBLE))")
        })
        .collect();
    values.extend([
        "(50,0,'x',CAST('NaN' AS DOUBLE))".to_owned(),
        "(50,0,'1e',CAST('-inf' AS DOUBLE))".to_owned(),
        "(51,0,'',CAST('-0' AS DOUBLE))".to_owned(),
    ]);
    vec![
        (
            "tf".to_owned(),
            format!("SELECT * FROM (VALUES {}) t(k,d,s,f)", values.join(",")),
        ),
        (
            "te".to_owned(),
            "SELECT * FROM (VALUES (0,0)) t(k,v) WHERE k<0".to_owned(),
        ),
    ]
}

// Stable ids provide a total order for window and TopN queries. The leading
// rows preserve overlap, duplicates and an unmatched key across table sizes.
pub fn rows(rng: &mut SplitMixRng, table: u64) -> String {
    let mut values = vec![
        "(0,1,3)".to_owned(),
        "(1,1,5)".to_owned(),
        "(2,2,4)".to_owned(),
        "(3,NULL,-2)".to_owned(),
        format!("(4,{},1)", 10 + table),
    ];
    for id in 5..rng.gen_range(8, 15) {
        let k = rng.gen_range(0, 6);
        let v = rng.gen_range(0, 12) as i64 - 4;
        values.push(format!("({id},{k},{v})"));
    }
    values.join(",")
}

pub fn queries(direction: &str, rng: &mut SplitMixRng) -> Vec<String> {
    let k = rng.gen_range(1, 3);
    let n = rng.gen_range(2, 5);
    let op = ["UNION", "INTERSECT", "EXCEPT"][rng.gen_range(0, 3) as usize];
    let mut cases = match direction {
        "joins" => {
            let mut chain = "t0 a".to_owned();
            let tables = rng.gen_range(3,7);
            for i in 1..tables {
                let parent = if i==1 || rng.gen_range(0,2)==0 { "a".into() } else { format!("j{}",i-1) };
                chain.push_str(&format!(" JOIN t{i} j{i} ON {parent}.id=j{i}.id"));
            }
            let outer = ["LEFT", "RIGHT", "FULL"][rng.gen_range(0, 3) as usize];
            vec![
                format!("SELECT a.id FROM t0 a JOIN t1 b ON a.k=b.k WHERE a.k BETWEEN {k} AND {n}"),
                format!("SELECT a.id FROM t0 a LEFT JOIN t1 b ON a.k=b.k WHERE b.k IS NULL AND a.id>={k}"),
                format!("SELECT a.id FROM t0 a JOIN t1 b ON a.k=b.k WHERE {k}={k}"),
                format!("SELECT a.id FROM {chain} WHERE a.k=j{}.k AND a.v>{k}", tables-1),
                format!("SELECT a.id,b.id FROM t0 a {outer} JOIN t1 b ON a.k=b.k AND a.v+b.v>{n}"),
                format!("SELECT a.id FROM {chain} WHERE a.k={k} AND j1.v>0"),
                format!("SELECT a.id FROM t0 a LEFT JOIN t1 b ON a.k=b.k WHERE b.k={k}"),
                format!("SELECT id FROM (SELECT id,v FROM t0 WHERE v>0) q WHERE v<{n}+5"),
                format!("SELECT DISTINCT id FROM (SELECT DISTINCT id FROM t0) q WHERE id<{n}"),
            ]
        }
        "subqueries" => vec![
            format!("SELECT a.id FROM t0 a WHERE EXISTS (SELECT 1 FROM t0 b WHERE a.k=b.k AND a.id<>b.id) AND NOT EXISTS (SELECT 1 FROM t0 c WHERE c.k=a.k AND c.v>a.v+{n})"),
            format!("SELECT d.k,SUM(f.v) FROM t0 f JOIN t1 d ON f.k=d.k WHERE d.k IN (SELECT k FROM t0 GROUP BY k HAVING SUM(v)>{k}) GROUP BY d.k"),
            format!("SELECT a.id,(SELECT MAX(v) FROM t1 b WHERE b.k=a.k) FROM t0 a WHERE a.id<{n}"),
            format!("SELECT DISTINCT a.k FROM t0 a JOIN t0 b ON a.k=b.k AND a.id<>b.id WHERE a.k>={k}"),
        ],
        "aggregate_window" => vec![
            format!("SELECT * FROM (SELECT SUM(v) AS s FROM t0 WHERE k={k}) a CROSS JOIN (SELECT COUNT(*) AS c FROM t0 WHERE v>{n}) b"),
            format!("SELECT k,id FROM (SELECT k,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY id) AS rn FROM t0) w WHERE rn<={n}"),
            format!("SELECT k FROM (SELECT k,COUNT(DISTINCT v) AS c FROM t0 GROUP BY k HAVING COUNT(*)>0 ORDER BY c DESC,k NULLS LAST) s LIMIT {n}"),
        ],
        "sets_ctes" => vec![
            format!("WITH x AS (SELECT k,v FROM t0 WHERE v>0) SELECT k FROM x {op} SELECT k FROM t1 WHERE v<{n}"),
            format!("WITH x AS MATERIALIZED (SELECT k,v FROM t0) SELECT k FROM x WHERE v={k} UNION ALL SELECT k FROM x WHERE v={n}"),
            format!("SELECT k FROM (SELECT k FROM t0 UNION ALL SELECT k FROM t1) s ORDER BY k NULLS LAST LIMIT {n}"),
            format!("SELECT k,COUNT(*) FROM t0 WHERE v>{k} GROUP BY k UNION ALL SELECT k,COUNT(*) FROM t0 WHERE v>{k} GROUP BY k"),
        ],
        "predicates" => vec![
            format!("SELECT a.id,b.id FROM t0 a JOIN t1 b ON a.k=b.k WHERE (a.v>0 AND b.v={k}) OR (a.v>0 AND b.id={n})"),
            format!("SELECT id FROM (SELECT id,v FROM t0 WHERE k IS NOT NULL) q WHERE (v={k}+2 OR v={n}) AND TRUE"),
        ],
        // Each query reads the failing `tf` rows only if a rewrite evaluates them
        // before the correlation or join that excludes them. A conjunction may run
        // its terms in any order, so a fallible term sits above the excluding one.
        "fallible" => vec![
            format!("SELECT a.id,(SELECT {n}/f.d FROM tf f WHERE f.k=a.k) FROM t0 a"),
            format!("SELECT a.id FROM t0 a WHERE a.v>(SELECT CAST(f.s AS BIGINT) FROM tf f WHERE f.k=a.k)-{k}"),
            format!("SELECT a.id FROM t0 a WHERE EXISTS (SELECT 1 FROM (SELECT d FROM tf f WHERE f.k=a.k) q WHERE {n}/q.d>0)"),
            "SELECT a.id,(SELECT (SELECT f.s FROM tf f WHERE f.k=CASE WHEN b.k>9 THEN 50 ELSE b.k END) FROM t1 b WHERE b.id=a.id AND b.k=a.k) FROM t0 a".to_owned(),
            format!("SELECT a.id,f.f FROM t0 a LEFT JOIN tf f ON a.k=f.k WHERE CAST(f.s AS BIGINT)>={k} OR f.s IS NULL"),
            format!("SELECT a.id,f.d FROM t0 a LEFT ASOF JOIN tf f ON a.k=f.k AND a.v>=f.d WHERE {n}/f.d>=0 OR f.d IS NULL"),
            format!("SELECT a.id,(SELECT COUNT(*) FROM te WHERE te.k=a.k),(SELECT MAX({n}/te.v) FROM te WHERE te.k=a.k) FROM t0 a"),
            "SELECT k,COUNT(*),SUM(v) FROM te GROUP BY ROLLUP(k)".to_owned(),
        ],
        _ => unreachable!(),
    };
    // Keep the targeted coverage witnesses and independently compose one query.
    // Every layer exposes a single integer key so any next operator can consume it.
    let mut source = match direction {
        "subqueries" => format!("SELECT k FROM t0 WHERE k IN (SELECT k FROM t1 WHERE v>{k})"),
        "aggregate_window" => "SELECT k FROM t0 GROUP BY k HAVING COUNT(*)>0".to_owned(),
        "sets_ctes" => format!("SELECT k FROM t0 {op} SELECT k FROM t1"),
        "predicates" => format!("SELECT k FROM t0 WHERE v>{n} OR k IS NULL"),
        _ => "SELECT a.k FROM t0 a JOIN t1 b ON a.id=b.id".to_owned(),
    };
    for _ in 0..rng.gen_range(1, 4) {
        source = match rng.gen_range(0, 6) {
            0 => format!("SELECT DISTINCT k FROM ({source}) s"),
            1 => format!("SELECT s.k FROM ({source}) s JOIN t1 b ON s.k=b.k WHERE b.id<{n}"),
            2 => format!(
                "SELECT k FROM ({source}) s WHERE k IN (SELECT k FROM t0 GROUP BY k HAVING SUM(v)>{k})"
            ),
            3 => format!(
                "SELECT k FROM (SELECT k,ROW_NUMBER() OVER (PARTITION BY k ORDER BY k) AS rn FROM ({source}) s) w WHERE rn<={n}"
            ),
            4 => format!("SELECT k FROM ({source}) s {op} SELECT k FROM t1"),
            _ => format!("SELECT k FROM ({source}) s ORDER BY k NULLS LAST LIMIT {n}"),
        };
    }
    cases.push(source);
    cases
}
