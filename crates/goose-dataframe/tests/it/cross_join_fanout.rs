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

//! Keyless cross joins whose source has fewer morsels than drivers fan out
//! across idle drivers. Results must match the single-driver probe they
//! replace.

use goose_dataframe::Database;
use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_exec::FastPathSet;
use goose_ir::ScalarValue;

fn rows(config: &ExecutionConfig, sql: &str) -> Vec<String> {
    let db = Database::from_context(SessionContext::with_config(config.clone()));
    let (batches, _) = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("SQL failed ({sql}): {e}"))
        .collect_with_profile()
        .unwrap_or_else(|e| panic!("collect failed ({sql}): {e}"));
    let mut out: Vec<String> = batches
        .iter()
        .flat_map(|batch| {
            let dense = batch.compact();
            (0..dense.num_rows)
                .map(|r| {
                    let row: Vec<ScalarValue> =
                        dense.columns.iter().map(|c| c.get_scalar(r)).collect();
                    format!("{row:?}")
                })
                .collect::<Vec<_>>()
        })
        .collect();
    out.sort_unstable();
    out
}

#[test]
fn cross_join_fanout_matches_single_driver() {
    let t = "WITH t AS (SELECT value AS i FROM generate_series(2, 40) g(value))";
    let queries = [
        // Force a Cartesian product large enough to tile even when all eligible
        // inequalities in the other queries use an index.
        "SELECT SUM(a.i % b.j) FROM generate_series(1,512) a(i) CROSS JOIN generate_series(1,512) b(j)".to_owned(),
        // Cascading cross joins with residuals, the shape of #683 at a smaller scale.
        format!(
            "{t}, t4 AS (
                SELECT a.i ai, b.i bi, c.i ci, d.i di, a.i * b.i * c.i * d.i abcd,
                       b.i * c.i * d.i bcd, a.i * c.i * d.i acd, a.i * b.i * c.i abc,
                       a.i * b.i * d.i a_b_d
                FROM t a, t b, t c, t d
                WHERE a.i < b.i AND b.i < c.i AND c.i < d.i)
             SELECT ai, bi, ci, di, e.i FROM t4, t e
             WHERE di < e.i AND e.i * (abcd - bcd - acd - a_b_d - abc) = abcd"
        ),
        // Terminal cross join into an aggregate and into the result.
        format!("{t} SELECT COUNT(*), SUM(a.i * b.i) FROM t a, t b, t c WHERE a.i <> c.i"),
        format!(
            "{t} SELECT a.i, b.i, c.i FROM t a CROSS JOIN t b CROSS JOIN t c WHERE a.i + b.i = c.i"
        ),
        format!("{t} SELECT a.i, COUNT(*) FROM t a, t b, t c GROUP BY a.i"),
        // A limit stops every fanned-out driver.
        format!("{t} SELECT COUNT(*) FROM (SELECT a.i FROM t a, t b, t c LIMIT 1000)"),
    ];
    let single = ExecutionConfig::default().with_num_drivers(1);
    for drivers in [4, 8] {
        let fanout = ExecutionConfig::default()
            .with_num_drivers(drivers)
            .with_batch_size(256);
        let generic = fanout
            .clone()
            .with_disabled_fast_paths(FastPathSet::default().with(FastPath::JoinCrossFanout));
        for sql in &queries {
            let expected = rows(&single, sql);
            assert_eq!(rows(&fanout, sql), expected, "drivers={drivers}: {sql}");
            assert_eq!(
                rows(&generic, sql),
                expected,
                "generic drivers={drivers}: {sql}"
            );
        }
        assert!(
            fanout
                .fast_paths
                .selections()
                .count(FastPath::JoinCrossFanout)
                > 0,
            "no cross join fanned out with {drivers} drivers"
        );
    }
}
