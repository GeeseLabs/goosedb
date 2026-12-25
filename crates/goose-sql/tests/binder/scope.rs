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

use std::collections::HashSet;

use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_parser::suggest_similar;
use goose_sql::SchemaProvider;
use goose_sql::SqlError;
use goose_sql::SqlStatement;
use goose_sql::sql_to_plan;

use super::support::bind;
use super::support::bind_error;

struct ScopeCatalog;

impl SchemaProvider for ScopeCatalog {
    fn table_schema(&self, name: &str) -> Option<Schema> {
        match name {
            "t" => Some(Schema::new(vec![
                Field::new("a", DataType::Int64, true),
                Field::new("b", DataType::Utf8, true),
            ])),
            "u" => Some(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("c", DataType::Float64, true),
            ])),
            "hidden_tbl" => Some(Schema::new(vec![Field::new(
                "shown",
                DataType::Int64,
                false,
            )])),
            "cat.sch.tbl" => Some(Schema::new(vec![Field::new("x", DataType::Int64, true)])),
            "mixed" => Some(Schema::new(vec![
                Field::new("Total", DataType::Int64, true),
                Field::new("total", DataType::Int32, true),
            ])),
            _ => None,
        }
    }

    fn table_scan_schema_checked(&self, name: &str) -> exn::Result<Option<Schema>, SqlError> {
        if name == "hidden_tbl" {
            return Ok(Some(Schema::new(vec![
                Field::new("shown", DataType::Int64, false),
                Field::new("secret", DataType::Int64, false),
            ])));
        }
        Ok(self.table_schema(name))
    }
}

#[test]
fn identifiers_fold_case_only_when_unquoted() {
    let err = sql_to_plan("SELECT total FROM mixed", &ScopeCatalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::AmbiguousColumn);

    let SqlStatement::Query(plan) =
        sql_to_plan(r#"SELECT "Total", "total" FROM mixed"#, &ScopeCatalog).unwrap()
    else {
        panic!("expected query")
    };
    assert_eq!(plan.schema().field(0).data_type, DataType::Int64);
    assert_eq!(plan.schema().field(1).data_type, DataType::Int32);
}

#[test]
fn resolve_distinguishes_ambiguous_qualified_and_unique_names() {
    let err = sql_to_plan("SELECT A FROM t JOIN u ON t.a = u.a", &ScopeCatalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::AmbiguousColumn);
    assert!(err.message.contains("'A'"), "{err}");

    let SqlStatement::Query(plan) =
        sql_to_plan("SELECT U.a, C FROM t JOIN u ON t.a = u.a", &ScopeCatalog).unwrap()
    else {
        panic!("expected query")
    };
    assert_eq!(plan.schema().field(0).data_type, DataType::Int32);
    assert_eq!(plan.schema().field(1).name, "c");

    // A quoted qualifier keeps its case.
    let err = sql_to_plan(r#"SELECT "U".a FROM t JOIN u ON t.a = u.a"#, &ScopeCatalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
}

#[test]
fn missing_columns_list_visible_names_and_suggest_close_matches() {
    let err = sql_to_plan("SELECT bb FROM t JOIN u ON t.a = u.a", &ScopeCatalog).unwrap_err();
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert_eq!(
        err.message,
        "Column 'bb' not found in scope [t.a, t.b, u.a, u.c]. Did you mean 't.b'?"
    );

    // Suggestions only consider columns under the supplied qualifier.
    let err = sql_to_plan("SELECT u.bb FROM t JOIN u ON t.a = u.a", &ScopeCatalog).unwrap_err();
    assert!(
        err.message.starts_with("Column 'u.bb' not found"),
        "{}",
        err.message
    );
    assert!(!err.message.contains("Did you mean"), "{}", err.message);

    // Hidden scan columns resolve when addressed explicitly, but are omitted from error scopes.
    let SqlStatement::Query(plan) =
        sql_to_plan("SELECT secret FROM hidden_tbl", &ScopeCatalog).unwrap()
    else {
        panic!("expected query")
    };
    assert_eq!(plan.schema().field(0).name, "secret");

    let err = sql_to_plan("SELECT nope FROM hidden_tbl", &ScopeCatalog).unwrap_err();
    assert_eq!(
        err.message,
        "Column 'nope' not found in scope [hidden_tbl.shown]"
    );
}

#[test]
fn qualifier_suffixes_match_trailing_parts_on_multiparts() {
    for sql in [
        "SELECT cat.sch.tbl.x FROM cat.sch.tbl",
        "SELECT sch.tbl.x FROM cat.sch.tbl",
        "SELECT tbl.X FROM cat.sch.tbl",
    ] {
        let SqlStatement::Query(plan) = sql_to_plan(sql, &ScopeCatalog).unwrap() else {
            panic!("{sql}")
        };
        assert_eq!(plan.schema().field(0).data_type, DataType::Int64, "{sql}");
    }
    for sql in [
        "SELECT other.tbl.x FROM cat.sch.tbl",
        "SELECT db.cat.sch.tbl.x FROM cat.sch.tbl",
    ] {
        assert!(sql_to_plan(sql, &ScopeCatalog).is_err(), "{sql}");
    }
}

#[test]
fn suggest_similar_handles_distance_limits_and_direct_preference() {
    assert_eq!(suggest_similar("abc", ["abe"]), Some("abe"));
    assert_eq!(suggest_similar("abc", ["ab"]), Some("ab"));
    // Identical names, ignoring case, are not suggestions.
    assert_eq!(suggest_similar("Price", ["PRICE"]), None);
    assert_eq!(suggest_similar("abc", ["axy"]), None);
    // An adjacent transposition costs one edit.
    assert_eq!(suggest_similar("vwxyz", ["vwyxz"]), Some("vwyxz"));
    assert_eq!(suggest_similar("vwxyzab", ["vxyzb"]), Some("vxyzb"));
    assert_eq!(suggest_similar("vwxyzab", ["vwab"]), None);
    let long = "a".repeat(129);
    assert_eq!(suggest_similar(&long, [&long[1..]]), None);

    assert_eq!(
        suggest_similar("kvstor", ["kvstore", "orders"]),
        Some("kvstore")
    );
    assert_eq!(suggest_similar("orders", ["orders"]), None);
    assert_eq!(
        suggest_similar("data", ["s3://data", "dat/a", "C:\\data"]),
        None
    );
    assert_eq!(suggest_similar("Orders", ["db.orders"]), Some("db.orders"));
    assert_eq!(
        suggest_similar("vwyxz", ["sales.vwxyz"]),
        Some("sales.vwxyz")
    );
    assert_eq!(
        suggest_similar("vwyxz", ["sales.vwxyz", "vwxz"]),
        Some("vwxz")
    );
    assert_eq!(suggest_similar("zzz", ["sales.orders"]), None);
}

#[test]
fn project_ids_reuse_bound_inputs_once_and_stamp_fresh_ids_otherwise() {
    let plan = bind("SELECT a, a AS a2, 1 AS one FROM t");
    let LogicalPlan::Project {
        input,
        schema: out_schema,
        ..
    } = &plan
    else {
        panic!("expected project")
    };
    let input_a_id = input.schema().field(0).column_id();
    let ids: Vec<ColumnId> = out_schema.fields.iter().map(Field::column_id).collect();
    assert_eq!(ids[0], input_a_id);
    assert!(ids.iter().all(|id| id.is_bound()));
    let unique: HashSet<_> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len(), "{ids:?}");
}

#[test]
fn output_scope_keeps_qualifiers_of_passthrough_columns() {
    // ORDER BY / QUALIFY after a projection can still reference passthrough columns by qualifier.
    let plan = bind("SELECT t.b, u.d, 1 AS one FROM t JOIN u ON t.a = u.k ORDER BY t.b, u.d");
    assert_eq!(plan.schema().len(), 3);
    assert_eq!(plan.schema().field(2).name, "one");

    let err = bind_error("SELECT t.b, 1 AS one FROM t ORDER BY t.one");
    assert_eq!(err.code, ErrorCode::InvalidSql);
}

#[test]
fn aliased_and_swapped_projections_get_fresh_ids_and_drop_qualifiers() {
    // Duplicate aliases get distinct fresh ColumnIds.
    let dup = bind("SELECT a AS x, b AS x FROM t");
    let dup_schema = dup.schema();
    assert_eq!(dup_schema.field(0).name, "x");
    assert_eq!(dup_schema.field(1).name, "x");
    assert_ne!(
        dup_schema.field(0).column_id(),
        dup_schema.field(1).column_id()
    );

    // Swapped aliases get fresh ColumnIds (never reusing scan IDs) and drop table qualifiers.
    let swapped = bind("SELECT t.a AS b, t.b AS a FROM t");
    let LogicalPlan::Project {
        input,
        exprs,
        schema: swapped_schema,
    } = &swapped
    else {
        panic!("expected Project, got {swapped:?}");
    };
    let scan_schema = input.schema();
    assert_eq!(swapped_schema.field(0).name, "b");
    assert_eq!(swapped_schema.field(1).name, "a");
    assert_ne!(
        swapped_schema.field(0).column_id(),
        scan_schema.field(0).column_id()
    );
    assert_ne!(
        swapped_schema.field(1).column_id(),
        scan_schema.field(1).column_id()
    );
    assert_eq!(exprs[0], goose_ir::col_ref(scan_schema.field(0)));
    assert_eq!(exprs[1], goose_ir::col_ref(scan_schema.field(1)));

    // GROUP BY / HAVING / ORDER BY alias resolution stays lossless without Expr::Alias.
    let grouped =
        bind("SELECT a AS k, COUNT(*) AS cnt FROM t GROUP BY k HAVING cnt > 1 ORDER BY k");
    assert_eq!(grouped.schema().field(0).name, "k");
    assert_eq!(grouped.schema().field(1).name, "cnt");

    // Generic TRY(...) is rejected in public SQL.
    let err = bind_error("SELECT TRY(*)");
    assert_eq!(err.code, ErrorCode::InvalidSql);
    assert!(
        err.message.contains("Unsupported SQL function: TRY"),
        "{}",
        err.message
    );
}
