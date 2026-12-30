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
use goose_ir::DataType;
use goose_ir::ScalarValue;

use crate::rows::collect_rows;
use crate::sql_fixture::SqlFixture;

fn assert_scalar(sql: &str, expected: ScalarValue) {
    let batches = SessionContext::new()
        .fixture_query(sql)
        .unwrap()
        .collect()
        .unwrap();
    assert_eq!(collect_rows(&batches), vec![vec![expected]], "{sql}");
}

fn join_count(join: &str, predicate: &str) {
    assert_scalar(
        &format!(
            "SELECT COUNT(*) FROM (VALUES (CAST(9007199254740993 AS BIGINT))) l(k)
             {join} (VALUES (CAST(9007199254740992 AS DOUBLE))) r(k) {predicate}"
        ),
        ScalarValue::Int64(0),
    );
}

#[test]
fn moment_aggregates_and_sliding_frames() {
    let mut config = goose_exec::ExecutionConfig::default()
        .with_num_drivers(4)
        .with_batch_size(2);
    config.plan_overrides.aggregate_phases = goose_exec::config::AggregatePhases::Split;
    let ctx = SessionContext::with_config(config);
    let query = |sql| collect_rows(&ctx.fixture_query(sql).unwrap().collect().unwrap());
    let actual = query(
        "SELECT skewness(x), skewness_pop(x), kurtosis(x), kurtosis_pop(x)
                        FROM (VALUES (5), (11), (0), (0), (NULL)) t(x)",
    );
    let reference = query(
        "WITH t AS (SELECT x, count(*) OVER () n, avg(x) OVER () m, stddev(x) OVER () s
                    FROM (VALUES (5), (11), (0), (0)) v(x)),
         r AS (SELECT n, n*(sum(power(x-m,3))/((n-1)*(n-2)*power(s,3))) skew,
                n*(n+1)*sum(power(x-m,4))/((n-1)*(n-2)*(n-3)*power(s,4))
                - 3*power(n-1,2)/((n-2)*(n-3)) kurt FROM t GROUP BY n,s)
         SELECT skew, skew*(n-2)/sqrt(n*(n-1)), kurt,
                (kurt*(n-2)*(n-3)/(n-1)-6)/(n+1) FROM r",
    );
    assert_eq!(actual, reference);
    assert_scalar(
        "SELECT count(*) FROM (
            SELECT skewness(x) OVER (ORDER BY i ROWS 2 PRECEDING) s,
                   kurtosis_samp(x) OVER (ORDER BY i ROWS 3 PRECEDING) k
            FROM (VALUES (1,1), (2,1), (3,1), (4,3), (5,3)) t(i,x)
         ) WHERE s IS NOT NULL AND k IS NOT NULL",
        ScalarValue::Int64(2),
    );
    assert_scalar(
        "SELECT skewness(x) IS NULL AND kurtosis(x) IS NULL AND skewness_pop(1) IS NULL
            AND kurtosis_pop(NULL) IS NULL FROM (VALUES (1), (2)) t(x)",
        ScalarValue::Boolean(true),
    );
}

#[test]
fn numeric_range_keeps_fractional_boundaries_exact() {
    let batches = SessionContext::new()
        .fixture_query(
            "SELECT COUNT(*) OVER (ORDER BY k DESC RANGE BETWEEN 0.125 PRECEDING AND 0.01 FOLLOWING)
             FROM (VALUES (9007199254740993.00), (9007199254740993.01),
                          (9007199254740993.13), (NULL), (NULL)) t(k)
             ORDER BY k NULLS LAST",
        )
        .unwrap()
        .collect()
        .unwrap();
    let expected = [2, 3, 1, 2, 2].map(|n| vec![ScalarValue::Int64(n)]);
    assert_eq!(collect_rows(&batches), expected);
}

#[test]
fn exact_join_comparison() {
    join_count("JOIN", "ON l.k = r.k");
}

#[test]
fn exact_natural_join_comparison() {
    join_count("NATURAL JOIN", "");
    assert_scalar(
        "SELECT COUNT(*) FROM (VALUES (CAST(9007199254740993 AS BIGINT))) l(k)
         NATURAL JOIN (VALUES (CAST(9007199254740992.00 AS DECIMAL(20, 2)))) r(k)",
        ScalarValue::Int64(0),
    );
}

#[test]
fn exact_using_join_comparison() {
    join_count("JOIN", "USING (k)");
    assert_scalar(
        "SELECT COUNT(*) FROM (VALUES (CAST(9007199254740993 AS BIGINT))) l(k)
         JOIN (VALUES (CAST(9007199254740992.00 AS DECIMAL(20, 2)))) r(k) USING (k)",
        ScalarValue::Int64(0),
    );
}

#[test]
fn exact_between_comparison() {
    assert_scalar(
        "SELECT u BETWEEN d AND d FROM (VALUES
         (CAST(9007199254740993 AS UBIGINT), CAST(9007199254740992 AS DOUBLE))) t(u,d)",
        ScalarValue::Boolean(false),
    );
}

#[test]
fn exact_nullif_comparison() {
    assert_scalar(
        "SELECT NULLIF(d,u) FROM (VALUES
         (CAST(9007199254740993 AS UBIGINT), CAST(9007199254740992 AS DOUBLE))) t(u,d)",
        ScalarValue::Float64(9007199254740992.0),
    );
}

#[test]
fn nullif_decimal_comparison() {
    assert_scalar(
        "SELECT NULLIF(CAST(0.5 AS DECIMAL(38,38)), CAST(1 AS UBIGINT))",
        ScalarValue::Decimal128(5 * 10_i128.pow(37), 38, 38),
    );
}

#[test]
fn grouped_decimal_scale() {
    assert_scalar(
        "SELECT CAST(1.00 AS VARCHAR) FROM (VALUES (1)) t(x) GROUP BY 1.0",
        ScalarValue::Utf8("1.00".into()),
    );
}

#[test]
fn filtered_count_if() {
    assert_scalar(
        "SELECT COUNT_IF(10 DIV x > 1) FILTER (WHERE x <> 0) FROM (VALUES (0),(2)) t(x)",
        ScalarValue::Int64(1),
    );
}

#[test]
fn guarded_outer_join() {
    assert_scalar(
        "SELECT r.k FROM (VALUES (0)) l(d) LEFT JOIN (VALUES (1::BIGINT)) r(k)
         ON l.d <> 0 AND 10 DIV l.d = r.k",
        ScalarValue::Null(DataType::Int64),
    );
}
