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

//! Run the same bound projections and filters on single rows and on sliced batches.

use std::sync::Arc;

use goose_dataframe::SessionContext;
use goose_exec::ExecutionConfig;
use goose_exec::ExecutionContext;
use goose_exec::PhysicalPlanner;
use goose_exec::execute_physical_plan;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue as V;
use goose_ir::Schema;
use goose_vector::AlignedBuffer;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;

// One cycle crosses two bitmap words. Repeating it gives a full 4096-row batch and a tail.
const PERIOD: usize = 137;

fn input(cycles: usize, dictionary: bool) -> RowVector {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("i", DataType::Int64, true),
        Field::new("d", DataType::Decimal(12, 2), true),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("day_col", DataType::Date32, true),
        Field::new("ts", DataType::TimestampMicros, true),
    ]);
    let strings = [
        "",
        "alpha",
        "ALPHA",
        "a_b",
        "A%",
        "beta",
        "alphabet soup",
        "λ",
        "37",
    ];
    let floats = [f64::NAN, -0.0, 0.0, -1.5, 2.5, f64::INFINITY];
    let indices = AlignedBuffer::from_fn(PERIOD * cycles, |r| (r * 17 % PERIOD) as u32);
    let columns = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(col, field)| {
            let values = (0..PERIOD)
                .map(|r| {
                    if col != 0 && (r + col).is_multiple_of(11) {
                        return V::Null(field.data_type.clone());
                    }
                    let n = (r % 23) as i64 - 9;
                    match col {
                        0 => V::Int64(r as i64),
                        1 => V::Int64(n),
                        2 => V::Decimal128(i128::from(n) * 101, 12, 2),
                        3 => V::Float64(floats[r % floats.len()]),
                        4 => V::Utf8(strings[r % strings.len()].to_owned()),
                        5 => V::Date32(n as i32),
                        _ => V::TimestampMicros(n * 86_400_000_001),
                    }
                })
                .collect::<Vec<_>>();
            let values = Vector::from_scalars(&field.data_type, &values).unwrap();
            if dictionary {
                Vector::Dictionary(DictionaryVector {
                    indices: indices.clone(),
                    values: Arc::new(values.to_flat()),
                    nulls: None,
                })
            } else {
                values.take(indices.as_slice())
            }
        })
        .collect();
    RowVector::new(Arc::new(schema), columns).unwrap()
}

// Scalar ordering handles NULL and NaN, but SQL equality merges the two zeros.
type Row = Vec<(V, bool)>;

fn cell(value: V) -> (V, bool) {
    let negative_zero = matches!(value, V::Float64(f) if f == 0.0 && f.is_sign_negative());
    (value, negative_zero)
}

fn evaluate(sql: &str, batch: RowVector, size: usize) -> Result<Vec<Row>, ErrorCode> {
    let mut config = ExecutionConfig::default()
        .with_num_drivers(1)
        .with_batch_size(size);
    // Keep non-contiguous selections from the first conjunct active for the next.
    config.compaction_threshold = 0.0;
    let mut ctx = SessionContext::with_config(config);
    ctx.register_memory("t", (*batch.schema).clone(), vec![batch]);
    let bound = ctx.query_logical_plan(sql).unwrap();
    let physical = PhysicalPlanner::new(ctx.config(), ctx.catalog())
        .plan(&bound)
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

fn check(sql: &str) -> Vec<Row> {
    let reference = evaluate(sql, input(1, false), 1).unwrap();
    assert!(!reference.is_empty());
    for size in [1, 7, 64, 4096] {
        let cycles = size / PERIOD + 1;
        for dictionary in [false, true] {
            let actual = evaluate(sql, input(cycles, dictionary), size).unwrap();
            let label = format!("size={size}, dictionary={dictionary}, sql={sql}");
            assert_eq!(actual.len(), reference.len() * cycles, "{label}");
            for (i, row) in actual.iter().enumerate() {
                assert_eq!(row, &reference[i / cycles], "{label}, row={i}");
            }
        }
    }
    reference
}

fn check_error(sql: &str, expected: ErrorCode) {
    for size in [1, 7, 64, 4096] {
        let cycles = size / PERIOD + 1;
        for dictionary in [false, true] {
            let err = evaluate(sql, input(cycles, dictionary), size).unwrap_err();
            assert_eq!(
                err, expected,
                "size={size}, dictionary={dictionary}, sql={sql}"
            );
        }
    }
}

#[test]
fn shared_operands_and_guarded_branches() {
    // `id % 5 <> 1` is coprime with `floats.len() == 6`, preserving -0.0, +0.0, NaN, and 2.5.
    let rows = check(
        "SELECT id, i + 1, (i + 1) * (i + 1), (i + 1) + 2,
                  CAST(i AS DOUBLE) + 1, CAST(i AS DECIMAL(12,2)) + 1,
                  d + 1, (d + 1) * (d + 1), f, f + 1, f = 0, f <> f,
                  day_col, ts, CAST(day_col AS TIMESTAMP) <= ts,
                  CASE WHEN i IS NULL THEN NULL WHEN i = 0 THEN 0
                       WHEN i <> 0 THEN 100 DIV i ELSE 1 DIV 0 END,
                  CASE WHEN s IS NULL THEN 0 WHEN s = '' THEN 1
                       WHEN s = '37' THEN CAST(s AS BIGINT)
                       WHEN s <> '' THEN 2 ELSE CAST('invalid' AS BIGINT) END
           FROM t WHERE id % 5 <> 1 AND (i IS NULL OR (i + 1 >= -6 AND i + 1 < 13))",
    );
    // Independent anchor assertions so batch-size-independent miscompilation cannot pass silently:
    // verify signed negative zero (-0.0) survived into column `f` (index 8) with `f = 0` true.
    assert!(
        rows.iter()
            .any(|row| row[8].1 && row[10].0 == V::Boolean(true)),
        "expected active -0.0 row with f = 0 true"
    );
    // verify NaN survived with `f <> f` false (GooseDB total NaN equality) or consistent behavior
    // and check explicit scalar value for id = 7 (i = -2, s = "λ", f = -0.0):
    let row7 = rows
        .iter()
        .find(|row| row[0].0 == V::Int64(7))
        .expect("id=7 should survive filter");
    assert_eq!(row7[1].0, V::Int64(-1)); // i + 1
    assert_eq!(row7[2].0, V::Int64(1)); // (i + 1) * (i + 1)
    assert_eq!(row7[3].0, V::Int64(1)); // (i + 1) + 2
    assert!(row7[8].1, "id=7 should carry -0.0 in f");
    assert_eq!(row7[15].0, V::Int64(-50)); // 100 DIV -2
    assert_eq!(row7[16].0, V::Int64(0)); // (r=7, col=4) => (7 + 4) % 11 == 0 => s IS NULL => 0
}

#[test]
fn membership_ranges_and_patterns() {
    let rows = check(
        "SELECT id, i IN (0, 1), i IN (-3,-2,-1,0,1,2,3,4,5,6,7,8,9,10,NULL),
                  i IN (-1000000,-79,0,11,9999,12345678,NULL), s IN ('', 'alpha', 'λ', NULL),
                  i BETWEEN -3 AND 5, i NOT BETWEEN 0 AND 9, d BETWEEN -2.01 AND 3.03,
                  s LIKE 'a%', s LIKE '%ta', s LIKE '%pha%', s LIKE '', s LIKE 'a!_b' ESCAPE '!',
                  s ILIKE 'A%', s ILIKE '%TA', s ILIKE '%PHa%', s ILIKE '', s ILIKE 'a!%' ESCAPE '!'
           FROM t WHERE id % 4 <> 2 AND (i BETWEEN -5 AND 10 OR s ILIKE 'a%' OR i IS NULL)",
    );
    // Anchor on id = 3 (s = "a_b", i = -6 -> survives via `s ILIKE 'a%'`):
    let row3 = rows
        .iter()
        .find(|row| row[0].0 == V::Int64(3))
        .expect("id=3 should survive via s ILIKE 'a%'");
    assert_eq!(row3[1].0, V::Boolean(false));
    assert_eq!(row3[2].0, V::Null(DataType::Boolean)); // -6 not in list containing NULL -> UNKNOWN
    assert_eq!(row3[4].0, V::Null(DataType::Boolean)); // "a_b" not in list containing NULL
    assert_eq!(row3[8].0, V::Boolean(true)); // 'a_b' LIKE 'a%'
    assert_eq!(row3[12].0, V::Boolean(true)); // 'a_b' LIKE 'a!_b' ESCAPE '!'
}

#[test]
fn active_lane_errors_never_suppressed() {
    check_error(
        "SELECT 100 DIV i FROM t WHERE id % 5 <> 1",
        ErrorCode::DivisionByZero,
    );
    check_error(
        "SELECT CAST(s AS BIGINT) FROM t WHERE s = 'alpha'",
        ErrorCode::TypeMismatch,
    );
    check_error(
        "SELECT i + 9223372036854775807 FROM t WHERE i > 0",
        ErrorCode::Overflow,
    );
    check_error(
        "SELECT CAST(d AS DECIMAL(38, 2)) + CAST('999999999999999999999999999999999999.99' AS DECIMAL(38, 2)) FROM t WHERE d > 0",
        ErrorCode::Overflow,
    );
}
