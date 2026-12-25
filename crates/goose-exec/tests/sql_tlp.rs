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

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::FastPath;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_utils::ResultPolicy;
use goose_test_utils::comparison::compare_rows;
use goose_test_utils::eval_oracle;
use goose_test_utils::fixtures::SplitMixRng;
use goose_test_utils::fixtures::collect_rows;
use goose_test_utils::fixtures::row_batch;

fn populate(contexts: &mut [&mut SessionContext], rng: &mut SplitMixRng) {
    use ScalarValue::*;
    for (name, n) in [("l", 24), ("r", 12)] {
        let schema = Schema::new(vec![
            Field::new("k", DataType::Int64, true),
            Field::new("f", DataType::Float64, true),
            Field::new("d", DataType::Decimal(10, 2), true),
            Field::new("s", DataType::Utf8, true),
            Field::new("dt", DataType::Date32, true),
            Field::new("ts", DataType::TimestampMicros, true),
        ]);
        let mut cols = vec![Vec::new(); schema.len()];
        for i in 0..n {
            let x = rng.gen_range(0, 101) as i64 - 50;
            let row = [
                Int64(match i {
                    11 => i64::MIN,
                    12 => i64::MAX,
                    _ => i % 7 - 3,
                }),
                Float64([-0.0, 0.0, f64::MIN, f64::MAX, x as f64][i as usize % 5]),
                Decimal128(i128::from(x), 10, 2),
                Utf8(["", "λ", "a"][rng.gen_range(0, 3) as usize].into()),
                Date32(x as i32),
                TimestampMicros(x * 1_000_000),
            ];
            for (j, value) in row.into_iter().enumerate() {
                cols[j].push(if i == 0 || i == j as i64 + 5 {
                    Null(schema.field(j).data_type.clone())
                } else {
                    value
                });
            }
        }
        for col in &mut cols {
            col.push(col[1].clone());
        }
        let batch = row_batch(&schema, &cols);
        for ctx in &mut *contexts {
            ctx.register_memory(name, schema.clone(), vec![batch.clone()]);
        }
    }
}

#[test]
fn seeded_ternary_partitions_and_plan_equivalence() {
    let config = ExecutionConfig::default().with_batch_size(7);
    let mut fast = SessionContext::with_config(config.clone().with_num_drivers(4));
    let mut slow = SessionContext::with_config(
        config
            .with_num_drivers(1)
            .with_disabled_fast_paths(FastPath::ALL.iter().copied().collect()),
    );
    let before = fast.config().fast_paths.selections();
    for seed in 0..32 {
        let mut rng = SplitMixRng::new(0x71_5000 + seed);
        populate(&mut [&mut fast, &mut slow], &mut rng);
        let x = format!("{}.{seed:02}", rng.gen_range(0, 81) as i64 - 40);
        let key = rng.gen_range(0, 7) as i64 - 3;
        let eq = if seed % 2 == 0 {
            "="
        } else {
            "IS NOT DISTINCT FROM"
        };
        let corr = format!("r.k {eq} l.k AND r.s = l.s AND r.f < {x}");
        for (base, p) in [
            ("SELECT * FROM l", format!("f < {x} OR d >= 0 AND s = 'λ'")),
            (
                "SELECT l.*, r.f AS rf FROM l LEFT JOIN r ON l.k = r.k AND r.s <> ''",
                format!("r.f > {x} OR l.ts < TIMESTAMP '1970-01-01 00:00:00'"),
            ),
            (
                "SELECT l.k, r.s FROM l JOIN r ON l.s = r.s",
                format!("l.k = {key} AND (r.d < 0 OR l.f < {x})"),
            ),
            (
                "SELECT k, COUNT(*), MIN(d) FROM l GROUP BY k",
                format!("MIN(d) < 0.{seed:02} OR k > {key}"),
            ),
            (
                "SELECT * FROM (SELECT k, f, COUNT(*) OVER (PARTITION BY k) AS n FROM l) w",
                format!("k <= {key} AND n > 1 OR f > {x}"),
            ),
            (
                "SELECT k, dt FROM l",
                format!("k IN (SELECT r.k FROM r WHERE r.f > {x})"),
            ),
            (
                "SELECT k, ts FROM l",
                format!("NOT EXISTS (SELECT 1 FROM r WHERE {corr})"),
            ),
            (
                "SELECT k, s, d FROM l",
                format!("d NOT IN (SELECT r.d FROM r WHERE {corr})"),
            ),
            (
                "SELECT k, s FROM l",
                format!(
                    "EXISTS (SELECT 1 FROM r WHERE r.k = l.k) AND k > (SELECT MAX(r.k) FROM r WHERE {corr})"
                ),
            ),
        ] {
            // Split the whole relation, or whole groups after aggregation.
            let clause = if base.contains("GROUP BY") {
                "HAVING"
            } else {
                "WHERE"
            };
            let sql = format!("{base} {clause} ({p})");
            let union = format!(
                "{sql} UNION ALL {base} {clause} NOT ({p}) UNION ALL {base} {clause} ({p}) IS NULL"
            );
            let compare = |a: &[Vec<ScalarValue>], b: &[Vec<ScalarValue>], check: &str| {
                compare_rows(a, b, &ResultPolicy::unordered())
                    .unwrap_or_else(|e| panic!("seed {seed}, {check}, {sql}: {e}"));
            };
            compare(
                &collect_rows(&fast, base).rows,
                &collect_rows(&fast, &union).rows,
                "partition",
            );
            let actual = collect_rows(&fast, &sql).rows;
            compare(&actual, &collect_rows(&slow, &sql).rows, "fast paths");
            let plan = slow.query_logical_plan(&sql).unwrap();
            let expected =
                eval_oracle(&plan, &slow).unwrap_or_else(|e| panic!("seed {seed}, {sql}: {e}"));
            compare(&expected, &actual, "bound plan");
        }
    }
    assert!(
        !fast
            .config()
            .fast_paths
            .selections()
            .since(&before)
            .is_empty()
    );
}

#[test]
fn volatile_predicates_stay_at_the_join_boundary() {
    let mut ctx = SessionContext::new();
    populate(&mut [&mut ctx], &mut SplitMixRng::new(7));
    for clause in ["AND", "WHERE"] {
        let sql = format!("SELECT l.k FROM l JOIN r ON l.k = r.k {clause} RANDOM() < l.f");
        let bound = ctx.query_logical_plan(&sql).unwrap();
        let plan = ctx.optimize_logical(&bound).unwrap();
        let mut found = false;
        plan.try_visit(&mut |node| {
            if let LogicalPlan::Join { left, right, .. } = node {
                found = true;
                for side in [left, right] {
                    assert!(
                        !side.any_expr(&mut |e| !e.is_deterministic_scalar()),
                        "{sql}"
                    );
                }
            }
            Ok::<_, ()>(())
        })
        .unwrap();
        assert!(
            found && plan.any_expr(&mut |e| !e.is_deterministic_scalar()),
            "{sql}"
        );
    }
    let rows = collect_rows(
        &ctx,
        "SELECT v FROM (SELECT RANDOM() AS v FROM l) q WHERE v = v",
    );
    assert_eq!(rows.rows.len(), 25);
}

#[test]
fn volatile_equality_is_a_join_residual() {
    let mut ctx = SessionContext::new();
    populate(&mut [&mut ctx], &mut SplitMixRng::new(7));
    let sql = "SELECT l.k FROM l JOIN r ON l.k = r.k AND l.f + RANDOM() = r.f";
    let plan = ctx
        .physical_query_plan(&ctx.query_logical_plan(sql).unwrap())
        .unwrap();
    let mut found = false;
    plan.visit(&mut |node| {
        if let goose_exec::PhysicalPlan::HashJoin { on, filter, .. } = node {
            found = true;
            assert_eq!(on.len(), 1, "{}", plan.display_tree());
            assert!(
                filter
                    .as_ref()
                    .is_some_and(|e| !e.is_deterministic_scalar())
            );
        }
    });
    assert!(found, "{}", plan.display_tree());
}
