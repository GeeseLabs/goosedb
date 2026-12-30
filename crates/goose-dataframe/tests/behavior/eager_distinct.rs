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

//! End-to-end SQL + logical/physical plan snapshots and execution parity tests
//! for optimizer-level `EagerDistinctPushdown`.

use std::fmt::Write as _;
use std::sync::Arc;

use goose_io::write_parquet_file;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_vector::RowVector;
use goose_vector::Vector;
use tempfile::TempDir;

use crate::rows::collect_rows;
use crate::sql_fixture::SqlFixture;

fn make_fact_and_dim() -> ((Schema, RowVector), (Schema, RowVector)) {
    let fact_schema = Schema::new(vec![
        Field::new("fk", DataType::Int64, false),
        Field::new("tag", DataType::Int32, false),
        Field::new("val", DataType::Int64, false),
    ]);
    let n = 2_000usize;
    let fks: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i == n - 1 {
                ScalarValue::Int64(999)
            } else {
                ScalarValue::Int64((i % 5) as i64)
            }
        })
        .collect();
    let tags: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int32((i % 2) as i32)).collect();
    let vals: Vec<ScalarValue> = (0..n)
        .map(|i| ScalarValue::Int64((i % 50) as i64))
        .collect();
    let fact_batch = RowVector::new(
        Arc::new(fact_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &fks).unwrap(),
            Vector::from_scalars(&DataType::Int32, &tags).unwrap(),
            Vector::from_scalars(&DataType::Int64, &vals).unwrap(),
        ],
    )
    .unwrap();

    let dim_schema = Schema::new(vec![
        Field::new("pk", DataType::Int64, false),
        Field::new("thresh", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]);
    let pks: Vec<ScalarValue> = (0..20i64).map(ScalarValue::Int64).collect();
    let threshs: Vec<ScalarValue> = (0..20i64).map(|i| ScalarValue::Int64(i * 5)).collect();
    let labels: Vec<ScalarValue> = (0..20i64)
        .map(|i| ScalarValue::Utf8(format!("group_{}", i % 5)))
        .collect();
    let dim_batch = RowVector::new(
        Arc::new(dim_schema.clone()),
        vec![
            Vector::from_scalars(&DataType::Int64, &pks).unwrap(),
            Vector::from_scalars(&DataType::Int64, &threshs).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &labels).unwrap(),
        ],
    )
    .unwrap();

    ((fact_schema, fact_batch), (dim_schema, dim_batch))
}

#[test]
fn eager_distinct_pushdown_sql_plan_snapshots_and_execution_parity() {
    let dir = TempDir::new().unwrap();
    let ((fact_schema, fact_batch), (dim_schema, dim_batch)) = make_fact_and_dim();
    let fact_path = dir.path().join("fact.parquet");
    let dim_path = dir.path().join("dim.parquet");
    write_parquet_file(
        &fact_path,
        &fact_schema,
        std::slice::from_ref(&fact_batch),
        512,
    )
    .unwrap();
    write_parquet_file(&dim_path, &dim_schema, std::slice::from_ref(&dim_batch), 64).unwrap();

    let mut ctx = SessionContext::new();
    ctx.register_parquet("fact", vec![fact_path]).unwrap();
    ctx.register_parquet("dim", vec![dim_path]).unwrap();

    let mut expected_inner: Vec<Vec<ScalarValue>> = Vec::new();
    for g in 0..5 {
        for t in 0..2 {
            expected_inner.push(vec![
                ScalarValue::Utf8(format!("group_{g}")),
                ScalarValue::Int32(t),
            ]);
        }
    }
    let mut expected_left = expected_inner.clone();
    // Row i = 1999 has fk = 999 (unmatched) and tag = 1999 % 2 = 1.
    expected_left.push(vec![
        ScalarValue::Null(DataType::Utf8),
        ScalarValue::Int32(1),
    ]);
    let expected_non_equi = expected_inner.clone();

    let cases = [
        (
            "positive_inner_equi_join_distinct_pushes_dedup_below_join",
            "SELECT DISTINCT d.label, f.tag FROM fact f JOIN dim d ON f.fk = d.pk ORDER BY d.label, f.tag",
            expected_inner,
            true,
        ),
        (
            "negative_left_join_distinct_does_not_push_dedup_below_join",
            "SELECT DISTINCT d.label, f.tag FROM fact f LEFT JOIN dim d ON f.fk = d.pk ORDER BY d.label NULLS LAST, f.tag",
            expected_left,
            false,
        ),
        (
            "negative_non_equi_inner_join_distinct_does_not_push_dedup_below_join",
            "SELECT DISTINCT d.label, f.tag FROM fact f JOIN dim d ON f.fk = d.pk AND f.val > d.thresh ORDER BY d.label, f.tag",
            expected_non_equi,
            false,
        ),
    ];

    let mut out = String::new();
    for (name, sql, expected, expect_pre_join_agg) in cases {
        let query = ctx.fixture_query(sql).unwrap();
        let phys = query.physical_plan().unwrap();
        let tree = phys.display_tree();
        let agg_count = tree.matches("HashAggExec").count();
        assert_eq!(
            agg_count >= 2,
            expect_pre_join_agg,
            "{name}: unexpected HashAggExec count ({agg_count}) in:\n{tree}"
        );
        writeln!(out, "== {name}\n{sql}\n---- physical plan\n{tree}\n").unwrap();
        let batches = query.collect().unwrap();
        assert_eq!(collect_rows(&batches), expected, "{name}");
    }

    insta::with_settings!({
        snapshot_path => "../snapshots",
        prepend_module_to_snapshot => false,
        omit_expression => true,
    }, {
        insta::assert_snapshot!("eager_distinct", out);
    });
}
