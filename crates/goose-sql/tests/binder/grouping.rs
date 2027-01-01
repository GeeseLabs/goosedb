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
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::lit;

use super::support::bind;
use super::support::bind_error;
use super::support::find_plan;

/// For each grouping set, which of the first `keys` grouping expressions it keeps.
/// Also returns the default rows the aggregate emits for empty grouping sets.
fn grouping_sets(sql: &str, keys: usize) -> (Vec<Vec<bool>>, Vec<Vec<ScalarValue>>) {
    let plan = bind(sql);
    let Some(LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets,
        default_groups,
        ..
    }) = find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
    else {
        panic!("{sql}: no Aggregate in {plan:?}");
    };
    assert_eq!(group_exprs.len(), keys, "{sql}");
    assert!(!grouping_sets.is_empty(), "{sql}: no grouping sets");
    let sets = grouping_sets
        .iter()
        .enumerate()
        .map(|(index, set)| {
            assert_eq!(set.id, index as i64, "{sql}");
            (0..keys).map(|k| set.keys.contains(&k)).collect()
        })
        .collect();
    (sets, default_groups.clone())
}

#[test]
fn product_concatenates_sets_without_repeating_keys() {
    let (t, f) = (true, false);
    let (sets, _) = grouping_sets(
        "SELECT a, b, c, COUNT(*) FROM t \
         GROUP BY GROUPING SETS ((a), (b)), GROUPING SETS ((b), (c), ())",
        3,
    );
    assert_eq!(
        sets,
        [
            vec![t, t, f],
            vec![t, f, t],
            vec![t, f, f],
            vec![f, t, f],
            vec![f, t, t],
            vec![f, t, f],
        ]
    );
}

#[test]
fn rollup_cube_and_grouping_sets_expand_in_declaration_order() {
    let (t, f) = (true, false);
    for (sql, keys, expected, defaults) in [
        (
            "SELECT a, b, COUNT(*) FROM t GROUP BY ROLLUP(a, b)",
            2,
            vec![vec![t, t], vec![t, f], vec![f, f]],
            1,
        ),
        (
            "SELECT a, b, COUNT(*) FROM t GROUP BY CUBE(a, b)",
            2,
            vec![vec![t, t], vec![f, t], vec![t, f], vec![f, f]],
            1,
        ),
        (
            "SELECT a, b, COUNT(*) FROM t GROUP BY GROUPING SETS ((a, b), (a), ())",
            2,
            vec![vec![t, t], vec![t, f], vec![f, f]],
            1,
        ),
        (
            "SELECT a, b, COUNT(*) FROM t GROUP BY a, ROLLUP(b)",
            2,
            vec![vec![t, t], vec![t, f]],
            0,
        ),
        (
            "SELECT a, b, COUNT(*) FROM t GROUP BY ROLLUP(a), ROLLUP(b)",
            2,
            vec![vec![t, t], vec![t, f], vec![f, t], vec![f, f]],
            1,
        ),
        // Repeated expressions share one key and repeated sets are kept.
        (
            "SELECT a, COUNT(*) FROM t GROUP BY GROUPING SETS ((a), (a, a), (A))",
            1,
            vec![vec![t], vec![t], vec![t]],
            0,
        ),
        // A ROLLUP written inside GROUPING SETS contributes all of its levels.
        (
            "SELECT a, b, c, COUNT(*) FROM t GROUP BY GROUPING SETS (ROLLUP(a, b), (c))",
            3,
            vec![vec![t, t, f], vec![t, f, f], vec![f, f, f], vec![f, f, t]],
            1,
        ),
        ("SELECT COUNT(*) FROM t GROUP BY ()", 0, vec![vec![]], 1),
    ] {
        let (sets, default_groups) = grouping_sets(sql, keys);
        assert_eq!(sets, expected, "{sql}");
        assert_eq!(default_groups.len(), defaults, "{sql}");
        for row in &default_groups {
            // Keys of an empty set are typed NULLs followed by the set number.
            assert_eq!(row.len(), keys + 1, "{sql}");
            assert!(row[..keys].iter().all(ScalarValue::is_null), "{sql}");
        }
    }
    let (_, defaults) = grouping_sets("SELECT a, b FROM t GROUP BY ROLLUP(a, b)", 2);
    assert_eq!(
        defaults,
        [vec![
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Null(DataType::Utf8),
            ScalarValue::Int64(2),
        ]]
    );
}

#[test]
fn plain_group_by_and_ordinals_need_no_expansion() {
    let plan = bind("SELECT b, a + 1 AS n, COUNT(*) FROM t GROUP BY 2, b");
    let Some(LogicalPlan::Aggregate {
        group_exprs,
        grouping_sets: agg_sets,
        ..
    }) = find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
    else {
        panic!("{plan:?}");
    };
    assert!(agg_sets.is_empty());
    assert_eq!(group_exprs.len(), 2);
    assert_eq!(group_exprs[0].get_type(), DataType::Int64);
    assert_eq!(group_exprs[1].get_type(), DataType::Utf8);
    let (sets, _) = grouping_sets("SELECT b, COUNT(*) FROM t GROUP BY ROLLUP(1)", 1);
    assert_eq!(sets, [vec![true], vec![false]]);
}

/// Output names of the grouping keys of the query's aggregate.
fn group_keys(sql: &str) -> Vec<String> {
    let plan = bind(sql);
    let Some(LogicalPlan::Aggregate { group_exprs, .. }) =
        find_plan(&plan, &|p| matches!(p, LogicalPlan::Aggregate { .. }))
    else {
        panic!("{sql}: no Aggregate in {plan:?}");
    };
    group_exprs.iter().map(Expr::output_name).collect()
}

#[test]
fn group_by_all_groups_by_every_plain_select_expression() {
    for (sql, keys) in [
        // Wildcards expand first; EXCLUDE removes the aggregated column.
        (
            "SELECT * EXCLUDE (c), SUM(c) FROM t GROUP BY ALL",
            vec!["a", "b"],
        ),
        (
            "SELECT * REPLACE (a + 1 AS a), COUNT(*) FROM t GROUP BY all",
            vec!["(a + 1)", "b", "c"],
        ),
        // Repeated expressions share one key, whatever their aliases.
        (
            "SELECT a + 1 AS k, a + 1 AS j, b, COUNT(*) FROM t GROUP BY ALL",
            vec!["(a + 1)", "b"],
        ),
        // Aggregates and window functions are not keys.
        (
            "SELECT a, SUM(c) AS s, ROW_NUMBER() OVER (ORDER BY a) FROM t GROUP BY ALL",
            vec!["a"],
        ),
        // Without a plain expression the query is a global aggregate.
        ("SELECT COUNT(*), SUM(a) FROM t GROUP BY ALL", vec![]),
    ] {
        assert_eq!(group_keys(sql), keys, "{sql}");
    }
    // HAVING, QUALIFY and ORDER BY reach the grouped expressions through their aliases.
    let plan = bind(
        "SELECT a + 1 AS k, COUNT(*) AS n FROM t GROUP BY ALL
         HAVING k > 1 AND n > 0 QUALIFY ROW_NUMBER() OVER (ORDER BY k) = 1 ORDER BY ALL DESC",
    );
    assert_eq!(plan.schema().len(), 2);
    let error = bind_error("SELECT a, COUNT(*) FROM t GROUP BY ALL HAVING c > 0");
    assert_eq!(error.code, ErrorCode::InvalidSql, "{error:?}");
    let error = bind_error("SELECT a + SUM(c) FROM t GROUP BY ALL");
    assert_eq!(error.code, ErrorCode::InvalidSql, "{error:?}");
}

#[test]
fn a_full_twelve_column_cube_is_the_largest_accepted() {
    let cube = |n: usize| {
        (0..n)
            .map(|i| format!("a + {i}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    let (sets, defaults) = grouping_sets(
        &format!("SELECT COUNT(*) FROM t GROUP BY CUBE({})", cube(12)),
        12,
    );
    assert_eq!((sets.len(), defaults.len()), (4096, 1));
    let error = bind_error(&format!(
        "SELECT COUNT(*) FROM t GROUP BY CUBE({})",
        cube(13)
    ));
    assert_eq!(
        (error.code, error.message.as_str()),
        (
            ErrorCode::InvalidSql,
            "CUBE exceeds the limit of 4096 grouping sets"
        )
    );
}

#[test]
fn grouping_masks_flag_the_keys_each_set_rolls_up() {
    let plan = bind("SELECT a, b, GROUPING(a, b) AS g FROM t GROUP BY ROLLUP(a, b)");
    let mut masks = None;
    plan.any_expr(&mut |e| {
        if let Expr::Case {
            when_then,
            else_expr: Some(default),
            ..
        } = e
        {
            masks = Some((when_then.clone(), (**default).clone()));
            return true;
        }
        false
    });
    let (when_then, default) = masks.expect("GROUPING over ROLLUP maps set numbers to masks");
    // Sets (a, b), (a) and () give masks 0b00, 0b01 and 0b11; the last is the default.
    assert_eq!(
        when_then,
        [(lit(0_i64), lit(0_i64)), (lit(1_i64), lit(1_i64))]
    );
    assert_eq!(default, lit(3_i64));
    // Without grouping sets GROUPING is constant zero.
    let schema = bind("SELECT a, GROUPING(a) AS g FROM t GROUP BY a").schema();
    assert_eq!(schema.field(1).data_type, DataType::Int64);
}

#[test]
fn invalid_group_by_clauses_report_stable_errors() {
    let wide = |n: usize| {
        (0..n)
            .map(|i| format!("a + {i}"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    for (sql, message) in [
        (
            format!(
                "SELECT COUNT(*) FROM t GROUP BY CUBE({}), CUBE({})",
                wide(7),
                wide(6)
            ),
            "GROUP BY exceeds the limit of 4096 grouping sets",
        ),
        (
            "SELECT a, b FROM t GROUP BY 3".to_owned(),
            "GROUP BY ordinal is outside the SELECT list",
        ),
        (
            "SELECT a FROM t GROUP BY 0".to_owned(),
            "GROUP BY ordinal is outside the SELECT list",
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY COUNT(*)".to_owned(),
            "Aggregate functions are not allowed in GROUP BY",
        ),
        (
            "SELECT COUNT(*) FROM t GROUP BY ROLLUP(CUBE(a))".to_owned(),
            "Nested alternatives inside a ROLLUP or CUBE element are not supported",
        ),
    ] {
        let error = bind_error(&sql);
        assert_eq!(error.code, ErrorCode::InvalidSql, "{sql}: {error:?}");
        assert_eq!(error.message, message, "{sql}");
    }
    let error = bind_error("SELECT GROUPING(a) FROM t");
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert!(error.message.contains("GROUPING"), "{error:?}");
    let error = bind_error("SELECT a, GROUPING(c) FROM t GROUP BY ROLLUP(a)");
    assert_eq!(error.code, ErrorCode::InvalidSql);
    assert!(error.message.contains("GROUPING"), "{error:?}");
}
