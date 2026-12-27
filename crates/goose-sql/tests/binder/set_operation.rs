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

//! Set operation alignment by position and by name.

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;

use super::support::bind;
use super::support::bind_error;
use super::support::find_plan;

fn output(sql: &str) -> Vec<(String, DataType, bool)> {
    bind(sql)
        .schema()
        .fields
        .iter()
        .map(|f: &Field| (f.name.clone(), f.data_type.clone(), f.nullable))
        .collect()
}

fn column(name: &str, data_type: DataType, nullable: bool) -> (String, DataType, bool) {
    (name.to_owned(), data_type, nullable)
}

#[test]
fn union_by_name_keeps_first_seen_order_and_pads_missing_columns() {
    assert_eq!(
        output("SELECT a, b FROM t UNION ALL BY NAME SELECT d AS z, k AS A FROM u"),
        [
            column("a", DataType::Int64, false),
            column("b", DataType::Utf8, true),
            column("z", DataType::Float64, true),
        ]
    );
}

#[test]
fn by_name_set_operations_follow_the_left_column_order() {
    for (op, join_type) in [
        ("INTERSECT", JoinType::LeftSemi),
        ("EXCEPT", JoinType::LeftAnti),
    ] {
        let sql = format!("SELECT a, c FROM t {op} BY NAME SELECT c AS C, a AS A FROM t");
        assert_eq!(
            output(&sql),
            [
                column("a", DataType::Int64, false),
                column("c", DataType::Int32, true),
            ],
            "{sql}"
        );
        let plan = bind(&sql);
        let join = find_plan(&plan, &|p| matches!(p, LogicalPlan::Join { .. }));
        assert!(
            matches!(join, Some(LogicalPlan::Join { kind: JoinKind::Regular(kind), .. }) if *kind == join_type),
            "{sql}: {plan:?}"
        );
    }
}

#[test]
fn by_name_diagnostics_name_the_operator_and_column() {
    for (sql, message) in [
        (
            "SELECT a FROM t INTERSECT BY NAME SELECT k FROM u",
            "INTERSECT BY NAME column 'a' is missing from the right input",
        ),
        (
            "SELECT a FROM t EXCEPT BY NAME SELECT a, b FROM t",
            "EXCEPT BY NAME column 'b' is missing from the left input",
        ),
        (
            "SELECT a, a AS A FROM t UNION BY NAME SELECT a FROM t",
            "Duplicate column name 'a' in UNION BY NAME",
        ),
        (
            "SELECT a FROM t EXCEPT BY NAME SELECT a, a FROM t",
            "Duplicate column name 'a' in EXCEPT BY NAME",
        ),
    ] {
        assert_eq!(bind_error(sql).message, message, "{sql}");
    }
}

#[test]
fn column_count_mismatch_names_the_operator() {
    for (sql, operator) in [
        ("SELECT a FROM t UNION SELECT a, b FROM t", "UNION"),
        ("SELECT a FROM t INTERSECT SELECT a, b FROM t", "INTERSECT"),
        (
            "SELECT a FROM t INTERSECT ALL SELECT a, b FROM t",
            "INTERSECT",
        ),
        ("SELECT a FROM t EXCEPT SELECT a, b FROM t", "EXCEPT"),
        ("FROM t SELECT a EXCEPT SELECT a, b FROM t", "EXCEPT"),
        ("FROM t SELECT a INTERSECT SELECT a, b FROM t", "INTERSECT"),
    ] {
        let error = bind_error(sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}");
        assert_eq!(
            error.message,
            format!("{operator} column count mismatch: 1 vs 2"),
            "{sql}"
        );
    }
}
