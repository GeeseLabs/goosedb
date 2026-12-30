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
use goose_dataframe::internal::SqlOutput;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::ScalarValue;
use goose_ir::ScalarValue::Decimal128;
use goose_ir::ScalarValue::Int64;
use goose_ir::ScalarValue::Null;
use goose_test_kit::fixtures::batches_to_rows;

fn rows(ctx: &mut SessionContext, sql: &str) -> Vec<Vec<ScalarValue>> {
    let SqlOutput::Rows { batches, .. } = ctx.execute_etl_sql(sql).unwrap() else {
        panic!("expected rows for {sql}");
    };
    batches_to_rows(&batches)
}

#[test]
fn pivot_compares_fractional_values_without_rounding() {
    let mut ctx = SessionContext::new();
    let sql = "SELECT * FROM (SELECT 1 AS k, 7 AS v) t PIVOT (SUM(v) FOR k IN (1, 1.4))";
    assert_eq!(rows(&mut ctx, sql), [[Int64(7), Null(DataType::Int64)]]);
}

#[test]
fn unpivot_preserves_large_integers_and_rejects_lossy_float_mixes() {
    let mut ctx = SessionContext::new();
    for columns in ["a,b,c", "a,c,b", "b,a,c", "b,c,a", "c,a,b", "c,b,a"] {
        let sql = |ty: &str| {
            format!(
                "SELECT v FROM (SELECT 9007199254740993 a, 1.4 b, 3::{ty} c) t \
                 UNPIVOT (v FOR k IN ({columns})) ORDER BY k"
            )
        };
        assert_eq!(
            rows(&mut ctx, &sql("BIGINT")),
            [
                [Decimal128(90071992547409930, 20, 1)],
                [Decimal128(14, 20, 1)],
                [Decimal128(30, 20, 1)],
            ]
        );
        let error = ctx.query_logical_plan(&sql("DOUBLE")).unwrap_err();
        assert_eq!(error.code, ErrorCode::TypeMismatch, "{error}");
    }
}

#[test]
fn drop_temp_view_respects_identifier_quoting() {
    let mut ctx = SessionContext::new();
    for sql in [
        "CREATE TEMP VIEW Foo AS SELECT 1",
        r#"CREATE TEMP VIEW "Foo" AS SELECT 2"#,
        "DROP TEMP VIEW Foo",
        r#"DROP TEMP VIEW "Foo""#,
    ] {
        ctx.execute_etl_sql(sql).unwrap();
    }
}

#[test]
fn volatile_group_keys_are_evaluated_per_matching_fact_row() {
    let mut ctx = SessionContext::new();
    for sql in [
        "CREATE TEMP TABLE fact(k INT)",
        "INSERT INTO fact VALUES (1), (1)",
        "CREATE TEMP TABLE dim(id INT, region VARCHAR)",
        "INSERT INTO dim VALUES (1, 'west')",
    ] {
        ctx.execute_etl_sql(sql).unwrap();
    }
    for key in ["UUID()", "RANDOM()"] {
        let sql = format!(
            "SELECT COUNT(*) FROM fact f JOIN dim d ON f.k = d.id \
             WHERE d.id IN (SELECT k FROM fact GROUP BY k HAVING COUNT(*) > 1) \
             GROUP BY d.region, {key}"
        );
        assert_eq!(rows(&mut ctx, &sql), [[Int64(1)], [Int64(1)]], "{sql}");
    }
}
