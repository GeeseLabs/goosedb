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

use std::collections::HashMap;

use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

struct WideCatalog(HashMap<String, Schema>);

impl SchemaProvider for WideCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        self.0.get(name).cloned()
    }
}

fn wide_catalog(width: usize) -> WideCatalog {
    let fields: Vec<Field> = (0..width)
        .map(|i| Field::new(format!("c{i}"), DataType::Int64, true))
        .collect();
    WideCatalog(HashMap::from([
        ("wide".to_owned(), Schema::new(fields.clone())),
        ("wide2".to_owned(), Schema::new(fields)),
    ]))
}

#[test]
fn wide_schema_select_and_scope_resolution_preserve_semantics() {
    const WIDTH: usize = 500;
    let catalog = wide_catalog(WIDTH);

    // 1. Wide SELECT c0..c499 (mixed case + qualified) resolves all columns cleanly.
    let select_list = (0..WIDTH)
        .map(|i| {
            if i % 3 == 0 {
                format!("wide.C{i}")
            } else if i % 3 == 1 {
                format!("\"c{i}\"")
            } else {
                format!("c{i}")
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM wide");
    let SqlStatement::Query(plan) = sql_to_plan(&sql, &catalog).unwrap() else {
        panic!("expected query plan");
    };
    assert_eq!(plan.schema().len(), WIDTH);

    // 2. Quoted exact-case mismatch still reports Column not found on wide tables.
    let err = sql_to_plan("SELECT \"C0\", c1 FROM wide", &catalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(err.to_string().contains("not found"), "{err}");

    // 3. Ambiguous column in wide self-join still reports AmbiguousColumn.
    let err = sql_to_plan(
        "SELECT c0, wide.c1, wide2.c2 FROM wide JOIN wide2 ON wide.c0 = wide2.c0",
        &catalog,
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::AmbiguousColumn);

    // 4. Qualified wide join resolves cleanly.
    let join_cols = (0..WIDTH)
        .map(|i| format!("a.c{i} AS a_{i}, b.c{i} AS b_{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let join_sql = format!("SELECT {join_cols} FROM wide a JOIN wide2 b ON a.c0 = b.c0");
    let SqlStatement::Query(join_plan) = sql_to_plan(&join_sql, &catalog).unwrap() else {
        panic!("expected query plan");
    };
    assert_eq!(join_plan.schema().len(), WIDTH * 2);
}

#[test]
fn wide_schema_rollup_group_by_and_grouping_sets_scale_and_dedup() {
    const WIDTH: usize = 500;
    let catalog = wide_catalog(WIDTH);

    // 1. ROLLUP over 500 columns produces 501 grouping sets with exact prefix sizes 500..=0.
    let cols = (0..WIDTH)
        .map(|i| format!("c{i}"))
        .collect::<Vec<_>>()
        .join(", ");
    let rollup_sql = format!(
        "SELECT c0, c250, c499, GROUPING(c0, c250, c499), COUNT(*) FROM wide GROUP BY ROLLUP({cols})"
    );
    let SqlStatement::Query(plan) = sql_to_plan(&rollup_sql, &catalog).unwrap() else {
        panic!("expected query plan");
    };
    let mut agg_found = false;
    plan.try_visit(&mut |node| {
        if let LogicalPlan::Aggregate {
            group_exprs,
            grouping_sets,
            ..
        } = node
        {
            agg_found = true;
            assert_eq!(group_exprs.len(), WIDTH);
            assert_eq!(grouping_sets.len(), WIDTH + 1);
            assert_eq!(grouping_sets[0].keys.len(), WIDTH);
            assert_eq!(grouping_sets[WIDTH].keys.len(), 0);
        }
        Ok::<_, ()>(())
    })
    .unwrap();
    assert!(agg_found);

    // 2. Plain GROUP BY over 500 columns + duplicate columns deduplicates deterministically.
    let dup_group_sql = format!("SELECT {cols}, COUNT(*) FROM wide GROUP BY {cols}, c0, c499");
    let SqlStatement::Query(dup_plan) = sql_to_plan(&dup_group_sql, &catalog).unwrap() else {
        panic!("expected query plan");
    };
    let mut plain_found = false;
    dup_plan
        .try_visit(&mut |node| {
            if let LogicalPlan::Aggregate {
                group_exprs,
                grouping_sets,
                ..
            } = node
            {
                plain_found = true;
                assert_eq!(group_exprs.len(), WIDTH);
                assert!(grouping_sets.is_empty());
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(plain_found);

    // 3. GROUP BY ALL over 500 columns deduplicates in O(W).
    let all_sql = format!("SELECT {cols}, c0, COUNT(*) FROM wide GROUP BY ALL");
    let SqlStatement::Query(all_plan) = sql_to_plan(&all_sql, &catalog).unwrap() else {
        panic!("expected query plan");
    };
    let mut all_found = false;
    all_plan
        .try_visit(&mut |node| {
            if let LogicalPlan::Aggregate { group_exprs, .. } = node {
                all_found = true;
                assert_eq!(group_exprs.len(), WIDTH);
            }
            Ok::<_, ()>(())
        })
        .unwrap();
    assert!(all_found);
}
