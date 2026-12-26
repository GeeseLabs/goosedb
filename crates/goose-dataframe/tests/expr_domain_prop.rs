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

//! Compare the bound plan with the complete logical optimizer on the same memory tables.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_vector::RowVector;
use goose_vector::Vector;
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

fn register(ctx: &mut SessionContext, name: &str, columns: &[(&str, &[V])]) {
    let (fields, vectors) = columns
        .iter()
        .map(|(name, values)| {
            let ty = values[0].data_type();
            let vector = Vector::from_scalars(&ty, values).unwrap();
            (Field::new(*name, ty, true), vector)
        })
        .unzip();
    let schema = Schema::new(fields);
    let batch = RowVector::new(Arc::new(schema.clone()), vectors).unwrap();
    ctx.register_memory(name, schema, vec![batch]);
}

fn table(columns: &[(&str, &[V])]) -> SessionContext {
    let mut ctx = SessionContext::with_config(ExecutionConfig::default().with_num_drivers(1));
    register(&mut ctx, "t", columns);
    ctx
}

// Scalar ordering handles NULL and NaN, but SQL equality merges the two zeros.
type Row = Vec<(V, bool)>;

fn cell(value: V) -> (V, bool) {
    let negative_zero = matches!(value, V::Float64(f) if f == 0.0 && f.is_sign_negative());
    (value, negative_zero)
}

fn execute(ctx: &SessionContext, plan: &LogicalPlan) -> Result<Vec<Row>, ErrorCode> {
    let physical = PhysicalPlanner::new(ctx.config(), ctx.catalog())
        .plan(plan)
        .unwrap();
    let local = ExecutionContext::local(ctx.config(), ctx.catalog());
    let (batches, _) = execute_physical_plan(&physical, &local).map_err(|err| err.code)?;
    let mut rows = Vec::new();
    for batch in batches {
        for i in batch.active_indices() {
            rows.push(batch.get_row(i).into_iter().map(cell).collect());
        }
    }
    rows.sort_unstable();
    Ok(rows)
}

fn compare(ctx: &SessionContext, sql: &str, error: Option<ErrorCode>) {
    let bound = ctx
        .query_logical_plan(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let expected = execute(ctx, &bound);
    assert_eq!(expected.as_ref().err().copied(), error, "{sql}");
    let optimized = ctx.optimize_logical(&bound).unwrap();
    assert_eq!(execute(ctx, &optimized), expected, "{sql}");
}

fn int(value: Option<i64>) -> V {
    value.map_or(V::Null(DataType::Int64), V::Int64)
}

proptest! {
    #![proptest_config(ProptestConfig {
        cases: 200,
        rng_seed: RngSeed::Fixed(0x0600_5e0a),
        failure_persistence: None,
        ..ProptestConfig::default()
    })]

    #[test]
    fn three_valued_logic(
        a in prop::option::of(-4i64..5), b in -4i64..5, k in -3..4, choice in 0..5usize,
    ) {
        let x = [None, None, Some(b), Some(b), a, Some(0)].map(int);
        let y = [None, Some(b), None, a, Some(0), Some(b)].map(int);
        let ctx = table(&[("x", &x), ("y", &y)]);
        let predicates = [
            format!("NOT (x = {k} AND y > 0) OR x IS NULL"),
            format!("(x IS NOT NULL AND y = {k}) OR NOT (x > y)"),
            format!("COALESCE(x = {k}, y < 0, NULL)"),
            format!("NULLIF(x, {k}) IS NULL AND y IS NOT NULL"),
            format!("CASE WHEN y IS NULL THEN x = {k} ELSE y <> x END"),
        ];
        let sql = format!("SELECT x, y, {} FROM t WHERE {}", predicates.join(", "), predicates[choice]);
        compare(&ctx, &sql, None);
    }

    #[test]
    fn float_domains(bits in any::<u64>(), k in -8i32..9, choice in 0..5usize) {
        let mut f = [
            -0.0, 0.0, f64::NAN, f64::NEG_INFINITY, f64::INFINITY,
            -1.0, 1.0, f64::from_bits(bits), f64::from(k) / 8.0,
        ].map(V::Float64).to_vec();
        f.push(V::Null(DataType::Float64));
        let ctx = table(&[("f", &f)]);
        let predicate = [
            "f = 0.0", "f > -1.0 AND f < 1.0", "f != f", "f > 1.0 OR f IS NULL", "f = f",
        ][choice];
        let sql = format!("SELECT f, f = 0.0, f != f, CASE WHEN f = 0.0 THEN 1.0 / f ELSE f END
                           FROM t WHERE {predicate}");
        compare(&ctx, &sql, None);
    }

    #[test]
    fn affine_boundaries(kind in 0..3, add in any::<bool>(), c in 1..10, k in -12..13, mode in 0..4) {
        let limit = 10i128.pow(38) - 1;
        let (values, ty) = match kind {
            0 => ([i32::MIN, k, 0, i32::MAX].map(V::Int32), "INTEGER"),
            1 => ([i64::MIN, i64::from(k), 0, i64::MAX].map(V::Int64), "BIGINT"),
            _ => ([-limit, i128::from(k), 0, limit].map(|v| V::Decimal128(v, 38, 2)), "DECIMAL(38,2)"),
        };
        let ctx = table(&[("x", &values)]);
        let (op, cmp, guard) = if add { ("+", ">", "x <= 0") } else { ("-", "<=", "x >= 0") };
        let expr = format!("x {op} CAST({c} AS {ty})");
        let sql = match mode {
            0 => format!("SELECT x, {expr} FROM t WHERE {guard}"),
            1 => format!("SELECT x FROM t WHERE {guard} AND {expr} {cmp} {k}"),
            2 => format!("SELECT x, {expr} FROM t"),
            _ => format!("SELECT x FROM t WHERE {expr} {cmp} {k}"),
        };
        compare(&ctx, &sql, (mode >= 2).then_some(ErrorCode::Overflow));
    }

    #[test]
    fn affine_inverse_bound_overflow(c in 1i64..10, add in any::<bool>()) {
        // Safe inputs, but pushing `x + c > i64::MAX` / `x - c <= i64::MIN` naively
        // would overflow `k - c` or `k + c`.
        let i64_vals = [V::Int64(-100), V::Int64(0), V::Int64(100), V::Null(DataType::Int64)];
        let ctx64 = table(&[("x", &i64_vals)]);
        let sql64 = if add {
            format!("SELECT x FROM t WHERE x + {c} > {} OR x + {c} <= {}", i64::MAX - 1, i64::MIN + 1)
        } else {
            format!("SELECT x FROM t WHERE x - {c} < {} OR x - {c} >= {}", i64::MIN + 1, i64::MAX - 1)
        };
        compare(&ctx64, &sql64, None);

        let i32_vals = [V::Int32(-100), V::Int32(0), V::Int32(100), V::Null(DataType::Int32)];
        let ctx32 = table(&[("x", &i32_vals)]);
        let sql32 = if add {
            format!(
                "SELECT x FROM t WHERE x + CAST({c} AS INTEGER) > {} OR x + CAST({c} AS INTEGER) <= {}",
                i32::MAX - 1,
                i32::MIN + 1
            )
        } else {
            format!(
                "SELECT x FROM t WHERE x - CAST({c} AS INTEGER) < {} OR x - CAST({c} AS INTEGER) >= {}",
                i32::MIN + 1,
                i32::MAX - 1
            )
        };
        compare(&ctx32, &sql32, None);
    }

    #[test]
    fn relational_domains(
        keys in prop::collection::vec(prop::option::of(-5i64..6), 1..9),
        lo in -5..2, width in 1..7, shape in 0..9usize, choice in 0..5usize,
    ) {
        let hi = lo + width;
        let mut x = vec![int(None), V::Int64(0), V::Int64(0), V::Int64(2)];
        x.extend(keys.into_iter().map(int));
        let mut ctx = table(&[("x", &x)]);
        let y = [None, Some(0), Some(0), Some(1)].map(int);
        register(&mut ctx, "u", &[("y", &y)]);
        let p = match choice {
            0 => format!("x < {lo} AND x >= {hi}"),
            1 => format!("x >= {lo} AND x >= 0 AND x < {hi}"),
            2 => format!("x < {lo} OR x > {hi} OR x IS NULL"),
            3 => format!("x IN ({lo}, 0, {hi}, NULL)"),
            _ => format!("x BETWEEN {lo} AND {hi}"),
        };
        let sql = match shape {
            0 => format!("SELECT x FROM (SELECT x + 1 AS x FROM t WHERE x <= {hi}) q WHERE {p}"),
            1 => format!("SELECT x, COUNT(*) FROM t WHERE {p} GROUP BY x HAVING COUNT(*) > 1 AND x >= {lo}"),
            2 => format!("SELECT x FROM (SELECT x FROM t UNION ALL SELECT y FROM u) q WHERE {p}"),
            3 => format!("SELECT x, x NOT IN ({lo}, 0, {hi}, NULL) FROM t WHERE {p}"),
            4 => format!("SELECT x, y FROM t LEFT JOIN u ON x = y AND y <= {hi} WHERE y IS NULL AND ({p})"),
            _ => {
                let join = ["INNER", "LEFT", "SEMI", "ANTI"][shape - 5];
                let cols = if shape <= 6 { "x, y" } else { "x" };
                format!("SELECT {cols} FROM t {join} JOIN u ON x = y AND y <= {hi} WHERE {p}")
            }
        };
        compare(&ctx, &sql, None);
    }

    #[test]
    fn guarded_errors(n in -1000i64..1001, d in -12i64..13, choice in 0..5usize) {
        let x = [Some(n), Some(100), None, Some(n), Some(1)].map(int);
        let y = [Some(0), Some(d), Some(1), Some(-2), None].map(int);
        let ctx = table(&[("x", &x), ("y", &y)]);
        let sql = [
            "SELECT x, y FROM t WHERE y != 0 AND x / y > 1",
            "SELECT x, y FROM t WHERE y > 0 AND 100 DIV y > 5",
            "SELECT CASE WHEN y = 0 THEN 0 ELSE x DIV y END FROM t",
            "SELECT x DIV y FROM t WHERE y >= 0",
            "SELECT x FROM t WHERE x DIV y > 1 AND y != 0",
        ][choice];
        compare(&ctx, sql, (choice >= 3).then_some(ErrorCode::DivisionByZero));
    }
}
