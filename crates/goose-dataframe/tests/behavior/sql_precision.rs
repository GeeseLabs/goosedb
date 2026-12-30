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
use goose_ir::ErrorCode;

fn column(sql: &str) -> Vec<String> {
    let output = SessionContext::new()
        .execute_etl_sql(sql)
        .unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    let SqlOutput::Rows { batches, .. } = output else {
        panic!("expected rows for {sql}");
    };
    let mut values: Vec<_> = batches
        .iter()
        .flat_map(|b| b.active_indices().map(|i| b.get_row(i)[0].to_string()))
        .collect();
    values.sort();
    values
}

#[test]
fn union_coerces_grouping_keys_without_replacing_subtotals() {
    for op in ["UNION ALL", "UNION ALL BY NAME"] {
        let sql = format!(
            "SELECT 1 AS k GROUP BY GROUPING SETS ((1), ()) {op} SELECT CAST(2 AS INTEGER) AS k"
        );
        assert_eq!(column(&sql), ["1", "2", "NULL"]);
    }
    assert_eq!(column("SELECT 1 UNION ALL SELECT 2.5"), ["1.0", "2.5"]);
}

#[test]
fn lateral_qualify_uses_local_alias_unless_qualified() {
    let sql = "SELECT q.rn FROM (VALUES (2)) o(rn) CROSS JOIN LATERAL \
               (SELECT ROW_NUMBER() OVER () AS rn QUALIFY rn = 1 AND o.rn = 2) q";
    assert_eq!(column(sql), ["1"]);
    // Pre-projection WHERE still resolves outer correlated columns ahead of local SELECT aliases.
    let correlated_where = "SELECT (SELECT k + 1 AS z FROM (VALUES (2)) inner_t(k) WHERE z = 10) \
                            FROM (VALUES (10)) outer_t(z)";
    assert_eq!(column(correlated_where), ["3"]);
}

#[test]
fn fractional_intervals_scale_before_rounding() {
    for (unit, micros) in [
        ("WEEK", 302_400_000_000_i64),
        ("DAY", 43_200_000_000),
        ("HOUR", 1_800_000_000),
        ("MINUTE", 30_000_000),
        ("SECOND", 500_000),
        ("MILLISECOND", 500),
        ("MICROSECOND", 1),
    ] {
        let sql = format!(
            "SELECT CAST(TIMESTAMP '1970-01-01 00:00:00' + INTERVAL (x + 0.0) {unit} AS BIGINT) \
             FROM (VALUES (0.5), (-0.5)) t(x)"
        );
        assert_eq!(column(&sql), [(-micros).to_string(), micros.to_string()]);
    }
}

#[test]
fn floating_intervals_check_the_scaled_microseconds() {
    assert_eq!(
        column(
            "SELECT CAST(TIMESTAMP '1970-01-01 00:00:00' + INTERVAL (x) SECOND AS BIGINT) \
                FROM (VALUES (0.25e0), (NULL)) t(x)"
        ),
        ["250000", "NULL"]
    );
    for x in ["NaN", "Infinity", "-Infinity", "1e13"] {
        let sql = format!(
            "SELECT TIMESTAMP '1970-01-01 00:00:00' + INTERVAL (CAST('{x}' AS DOUBLE)) SECOND"
        );
        let error = SessionContext::new().execute_etl_sql(&sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::Overflow, "{sql}");
    }
}

#[test]
fn large_json_integers_remain_distinct() {
    let sql = "SELECT COUNT(DISTINCT PARSE_JSON(x)) FROM \
               (VALUES ('18446744073709551616'), ('18446744073709551617')) t(x)";
    assert_eq!(column(sql), ["2"]);
}
