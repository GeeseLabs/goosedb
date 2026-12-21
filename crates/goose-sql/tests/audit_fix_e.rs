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

use goose_function::FuncRegistry;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_sql::SchemaProvider;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

struct EmptyCatalog;

impl SchemaProvider for EmptyCatalog {
    fn table_schema(&self, _: &str) -> Option<Schema> {
        None
    }
}

#[test]
fn ilike_prefix_preserves_scan_predicate() {
    let sql = "SELECT s ILIKE 'É%', LOWER(s) LIKE LOWER('É%') FROM (VALUES ('Éclair')) t(s)";
    let SqlStatement::Query(LogicalPlan::Project { exprs, .. }) =
        &sql_to_plan(sql, &EmptyCatalog).unwrap()
    else {
        panic!("expected projection");
    };
    assert_eq!(exprs[0], exprs[1]);
}

#[test]
fn ilike_counts_characters_after_lowercasing() {
    let sql = "SELECT 'İ' ILIKE '__', 'İ' ILIKE '_', 'İ' ILIKE 'i', 'Σ' ILIKE 'σ', 'ΟΣ' ILIKE '%Σ',
                      'Σ_' ILIKE 'σ!_' ESCAPE '!', 'σa' ILIKE 'Σ!_' ESCAPE '!'";
    let SqlStatement::Query(LogicalPlan::Project { exprs, .. }) =
        &sql_to_plan(sql, &EmptyCatalog).unwrap()
    else {
        panic!("expected projection");
    };
    let results: Vec<_> = exprs
        .iter()
        .map(|expr| FuncRegistry::get().eval_constant_expr(expr))
        .collect();
    assert_eq!(
        results,
        [true, false, false, true, true, true, false].map(|v| Some(ScalarValue::Boolean(v)))
    );
}

#[test]
fn aggregate_reuse_requires_deterministic_inputs() {
    for (call, slots) in [
        ("MAX(UUID())", 2),
        ("MAX(CASE WHEN TRUE THEN RANDOM() ELSE 0 END)", 2),
        ("COUNT(*) FILTER (WHERE RANDOM() < 0.5)", 2),
        ("COUNT(*) FILTER (WHERE TRUE)", 1),
    ] {
        let sql = format!("SELECT {call}, {call}");
        let SqlStatement::Query(plan) = sql_to_plan(&sql, &EmptyCatalog).unwrap() else {
            panic!("expected query");
        };
        let children = plan.children();
        let [LogicalPlan::Aggregate { aggr_exprs, .. }] = children.as_slice() else {
            panic!("expected aggregate under projection: {plan:?}");
        };
        assert_eq!(aggr_exprs.len(), slots, "{sql}");
    }
}
