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

//! Seeded differential and three-valued partition tests for SQL results.
use std::fmt::Debug;
use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_ir::GlobalContext;
use goose_ir::ScalarValue;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::concat_batches_to_rows;
use goose_test_utils::sql_fixture::SqlFixture;

struct Case {
    seed: u64,
    drivers: usize,
    sql: String,
}

impl Case {
    fn checked<T, E: Debug>(&self, result: Result<T, E>) -> T {
        result.unwrap_or_else(|error| {
            panic!(
                "seed {}, {} drivers: {error:?}\n{}",
                self.seed, self.drivers, self.sql
            )
        })
    }

    fn compare(&self, ctx: &SessionContext) -> Vec<Vec<ScalarValue>> {
        let query = self.checked(ctx.fixture_query(&self.sql));
        let mut expected = self.checked(eval_oracle(query.logical_plan(), ctx));
        let schema = Arc::new(query.schema());
        let batches = self.checked(query.collect());
        let mut actual = self.checked(concat_batches_to_rows(schema, &batches));
        // Sorting typed rows preserves duplicate counts; generated queries have no ORDER BY.
        actual.sort();
        expected.sort();
        assert_eq!(
            actual, expected,
            "seed {}, {} drivers\n{}",
            self.seed, self.drivers, self.sql
        );
        actual
    }
}

fn number(rng: &mut SplitMixRng) -> String {
    match rng.gen_range(0, 11) {
        0..=2 => "CAST(NULL AS BIGINT)".into(),
        n => (n as i64 - 6).to_string(),
    }
}

fn relation(rng: &mut SplitMixRng, alias: &str, extra: &str) -> String {
    let size = rng.gen_range(1, 13);
    let mut rows = Vec::new();
    for _ in 0..size {
        let key = number(rng);
        let value = number(rng);
        rows.push(format!("({key},{value})"));
    }
    if rng.gen_range(0, 2) == 0 {
        rows.push(rows[0].clone());
    }
    format!("(VALUES {},{extra}) {alias}(k,v)", rows.join(","))
}

fn predicate(rng: &mut SplitMixRng, depth: usize) -> String {
    if depth > 0 {
        match rng.gen_range(0, 5) {
            op @ (0 | 1) => {
                let left = predicate(rng, depth - 1);
                let right = predicate(rng, depth - 1);
                let op = if op == 0 { "AND" } else { "OR" };
                return format!("({left} {op} {right})");
            }
            2 => return format!("NOT ({})", predicate(rng, depth - 1)),
            _ => {}
        }
    }
    let limit = number(rng);
    match rng.gen_range(0, 7) {
        0 => format!("a.k = {limit}"),
        1 => format!("(a.v + a.k) < {limit}"),
        2 => format!("a.k IN (a.v, {limit})"),
        3 => format!("COALESCE(a.v, {limit}) >= a.k"),
        4 => format!("a.v IS DISTINCT FROM {limit}"),
        5 => format!("b.v < {limit}"),
        _ => "a.k IS NULL".into(),
    }
}

#[derive(Default)]
struct Coverage {
    joined: u64,
    filtered: u64,
    grouped: u64,
    left_joins: u64,
    padded: u64,
    predicates: u64,
    fallbacks: u64,
}

fn check_seed(seed: u64, ctx: &SessionContext, coverage: &mut Coverage) {
    let drivers = ctx.config().num_drivers;
    let case = |sql| Case { seed, drivers, sql };
    let mut rng = SplitMixRng::new(seed);
    // Random keys are -3 through 4 or NULL. Reserve two matching keys with opposite
    // right-side signs, a duplicate left row, and one key absent from the right.
    let a = relation(&mut rng, "a", "(31,1),(31,1),(-31,-1),(32,2)");
    let b = relation(&mut rng, "b", "(31,2),(-31,-2)");
    let left = rng.gen_range(0, 2) == 0;
    let join = if left { "LEFT" } else { "INNER" };
    let key = if rng.gen_range(0, 2) == 0 {
        "="
    } else {
        "IS NOT DISTINCT FROM"
    };
    let source = format!("FROM {a} {join} JOIN {b} ON a.k {key} b.k");
    let select = format!("SELECT a.k,a.v,b.v {source}");
    let baseline = case(select.clone()).compare(ctx);
    assert!(
        baseline.len() >= 3,
        "seed {seed}, {drivers} drivers\n{select}"
    );
    coverage.joined += 1;
    if left {
        coverage.left_joins += 1;
        let padded = vec![
            ScalarValue::Int64(32),
            ScalarValue::Int64(2),
            ScalarValue::Null(goose_ir::DataType::Int64),
        ];
        assert!(
            baseline.contains(&padded),
            "missing unmatched row: seed {seed}, {drivers} drivers\n{select}"
        );
        coverage.padded += 1;
    }

    for attempt in 0..=8 {
        let condition = if attempt == 8 {
            coverage.fallbacks += 1;
            "b.v > 0".into()
        } else {
            predicate(&mut rng, 3)
        };
        coverage.predicates += 1;
        let partitions = case(format!(
            "{select} WHERE {condition} UNION ALL {select} WHERE NOT ({condition}) UNION ALL {select} WHERE ({condition}) IS NULL"
        ));
        let combined = partitions.compare(ctx);
        assert_eq!(
            baseline, combined,
            "seed {seed}, {drivers} drivers\n{}",
            partitions.sql
        );
        let grouped = case(format!(
            "SELECT a.k,COUNT(*),COUNT(b.v),SUM(b.v) {source} WHERE {condition} GROUP BY a.k"
        ));
        let groups = grouped.compare(ctx);
        let mut kept = 0;
        let mut largest = 0;
        for row in &groups {
            let ScalarValue::Int64(size) = row[1] else {
                panic!(
                    "unexpected COUNT type: seed {seed}, {drivers} drivers\n{}",
                    grouped.sql
                );
            };
            kept += size;
            largest = largest.max(size);
        }
        if largest >= 2 && kept < baseline.len() as i64 {
            coverage.filtered += 1;
            coverage.grouped += 1;
            return;
        }
    }
    panic!(
        "no predicate retained a multi-row group and rejected a row: seed {seed}, {drivers} drivers\n{source}"
    );
}

fn run_seeds(start: u64, count: u64) {
    for drivers in [1, 4] {
        let ctx = SessionContext::with_config(
            ExecutionConfig::default()
                .with_num_drivers(drivers)
                .with_batch_size(3),
        );
        let mut coverage = Coverage::default();
        for offset in 0..count {
            check_seed(start.wrapping_add(offset), &ctx, &mut coverage);
        }
        eprintln!(
            "{drivers} drivers: nonempty joins {}/{count}, partial filters {}/{count}, multi-row groups {}/{count}, padded left joins {}/{}, predicates {}, fallbacks {}",
            coverage.joined,
            coverage.filtered,
            coverage.grouped,
            coverage.padded,
            coverage.left_joins,
            coverage.predicates,
            coverage.fallbacks
        );
    }
}

fn setting(key: &str, default: u64) -> u64 {
    GlobalContext::global().env_var(key).map_or(default, |s| {
        s.parse()
            .unwrap_or_else(|_| panic!("{key} must be an unsigned integer"))
    })
}

#[test]
fn seeded_joins_feed_filters_and_multi_row_groups() {
    let count = setting("GOOSE_SQL_TEST_CASES", 12);
    assert!(count > 0, "GOOSE_SQL_TEST_CASES must be positive");
    run_seeds(setting("GOOSE_SQL_TEST_SEED", 0), count);
}

mod correlated;
