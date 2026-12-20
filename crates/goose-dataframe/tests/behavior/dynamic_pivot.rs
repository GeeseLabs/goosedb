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

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;

use crate::rows::rows_from_columns;
use crate::sql_fixture::SqlFixture;
#[path = "../../../goose-control/tests/it/common/counting_source.rs"]
mod counting_source;

#[test]
fn dynamic_pivot_explain_does_not_read_data() {
    let schema = Schema::new(vec![Field::new("n", DataType::Int64, false)]);
    let batch = rows_from_columns(&schema, &[&[ScalarValue::Int64(7)]]);
    let source = Arc::new(counting_source::PacedCountingSource {
        before_read: Box::new(|| {}),
        estimated_bytes: None,
        table: goose_io::MemoryTableSource::new("counted", schema, vec![batch]),
        reads: 0.into(),
    });
    let mut ctx = goose_dataframe::SessionContext::new();
    ctx.register_table("counted", source.clone());
    for sql in [
        "EXPLAIN PIVOT counted ON n USING COUNT(*)",
        "EXPLAIN SELECT * FROM counted PIVOT(COUNT(*) FOR n IN (ANY))",
    ] {
        let goose_dataframe::internal::SqlOutput::Explain(explain) =
            ctx.fixture_output(sql).unwrap()
        else {
            panic!("expected an explain plan")
        };
        assert!(explain.contains("pivot_value"), "{explain}");
    }
    assert_eq!(source.reads.load(std::sync::atomic::Ordering::Relaxed), 0);
}

#[test]
fn parameterized_pivot_uses_bound_label_as_column_name() {
    let db = goose_dataframe::Database::from_context(goose_dataframe::SessionContext::new());
    let mut stream = db
        .query(
            "WITH t AS MATERIALIZED (SELECT $label AS k) PIVOT t ON k USING COUNT(*) LIMIT 1",
            &[("label", ScalarValue::Utf8("O'Reilly".into()))],
        )
        .unwrap();
    let batch = stream.next().unwrap().unwrap();
    assert_eq!(batch.schema.field(0).name, "O'Reilly");
}
