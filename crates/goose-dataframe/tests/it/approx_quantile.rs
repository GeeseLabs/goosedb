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

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::parquet_fixture::collect_rows;
use crate::parquet_fixture::rows_from_columns;
use crate::prelude::*;
use crate::sql_fixture::SqlFixture;

const GROUPS: usize = 5;
/// The last group spans more magnitudes than the sketch can hold at its initial accuracy.
const WIDEST_GROUP: usize = GROUPS - 1;

/// Five groups of 10,000 rows: skewed, negative, log-uniform, small-integer and extreme values.
fn context(partitions: usize) -> SessionContext {
    let schema = Schema::new(vec![
        Field::new("grp", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
    ]);
    let rows: Vec<_> = (0..50_000_u64)
        .map(|i| {
            let hash = i.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> 11;
            let unit = hash as f64 / (1_u64 << 53) as f64;
            let group = i as usize % GROUPS;
            let value = match group {
                _ if i % 97 < 4 => ScalarValue::Null(DataType::Float64),
                0 => ScalarValue::Float64(unit.powi(8) * 1e6),
                1 => ScalarValue::Float64(-1.0 - unit * 1000.0),
                2 => ScalarValue::Float64((unit * 30.0 - 15.0).exp()),
                3 => ScalarValue::Float64((hash % 500) as f64),
                _ => ScalarValue::Float64((unit * 1400.0 - 700.0).exp()),
            };
            (ScalarValue::Int64(group as i64), value)
        })
        .collect();
    let batches = rows
        .chunks(500)
        .map(|chunk| {
            let (groups, values): (Vec<_>, Vec<_>) = chunk.iter().cloned().unzip();
            rows_from_columns(&schema, &[&groups, &values])
        })
        .collect();
    let mut ctx = SessionContext::with_config(ExecutionConfig {
        num_drivers: partitions,
        batch_size: 256,
        morsel_size: 512,
        ..ExecutionConfig::default()
    });
    ctx.register_memory("t", schema, batches);
    ctx
}

fn query(ctx: &SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    collect_rows(&ctx.fixture_query(sql).unwrap().collect().unwrap())
}

fn float(value: &ScalarValue) -> f64 {
    match value {
        ScalarValue::Float64(value) => *value,
        other => panic!("expected a double, got {other}"),
    }
}

#[test]
fn approx_quantile_is_bit_identical_for_one_and_four_partitions() {
    let sql = "SELECT grp, APPROX_QUANTILE(val, 0.99) FROM t GROUP BY grp ORDER BY grp";
    let one = query(&context(1), sql);
    let exact = query(
        &context(1),
        "SELECT grp, PERCENTILE_CONT(0.99) WITHIN GROUP (ORDER BY val) FROM t \
         GROUP BY grp ORDER BY grp",
    );
    assert_eq!(one.len(), GROUPS);
    let four = context(4);
    for _ in 0..5 {
        for (left, right) in one.iter().zip(query(&four, sql)) {
            assert_eq!(left[0], right[0]);
            assert_eq!(float(&left[1]).to_bits(), float(&right[1]).to_bits());
        }
    }
    for (row, exact) in one.iter().zip(&exact).take(WIDEST_GROUP) {
        let (estimate, exact) = (float(&row[1]), float(&exact[1]));
        let error = ((estimate - exact) / exact).abs();
        assert!(
            error <= 0.02,
            "{estimate} vs {exact}: relative error {error}"
        );
    }
}

#[test]
fn json_arrayagg_merges_partitions_in_the_requested_order() {
    let sql = "SELECT grp, TO_JSON(JSON_ARRAYAGG(val ORDER BY val, grp)), \
               ARRAY_LENGTH(JSON_ARRAYAGG(val IGNORE NULLS)) = COUNT(val) \
               FROM t GROUP BY grp ORDER BY grp";
    let one = query(&context(1), sql);
    assert_eq!(one, query(&context(4), sql));
    assert!(one.iter().all(|row| row[2] == ScalarValue::Boolean(true)));
}
