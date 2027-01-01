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

use goose_exec::test_utils::expr_compile::eval_expr;
use goose_exec::test_utils::operators::expand::*;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::RowVector;
use goose_vector::Vector;

#[test]
fn compiled_grouping_sets_match_interpreted_alternatives() {
    let schema = Schema::new(vec![Field::new("k", DataType::Int64, true)]);
    let batch = RowVector::new(
        Arc::new(schema.clone()),
        vec![Vector::new_constant(7i64.into(), 2)],
    )
    .unwrap();
    let sets = vec![
        vec![col("k")],
        vec![lit(ScalarValue::Null(DataType::Int64))],
    ];
    let op = ExpandOp::new_compiled(sets.clone(), &schema, schema.clone());
    assert_eq!(
        op.compiled.get().unwrap().as_ref().unwrap().len(),
        sets.len()
    );
    let mut expected = sets.iter();
    op.process(batch.clone(), |out| {
        let column = eval_expr(&expected.next().unwrap()[0], &batch)?;
        assert_eq!(out.num_rows, batch.num_rows);
        for row in 0..out.num_rows {
            assert_eq!(out.column(0).get_scalar(row), column.get_scalar(row));
        }
        Ok(())
    })
    .unwrap();
    assert!(expected.next().is_none());
}

#[test]
fn zero_column_expansion_retains_each_input_row() {
    let schema = Schema::empty();
    let input = RowVector::new_with_rows(Arc::new(schema.clone()), vec![], 3).unwrap();
    let expand = ExpandOp::new(vec![vec![], vec![]], schema);
    let mut counts = vec![];
    expand
        .process(input, |out| {
            assert!(out.columns.is_empty());
            counts.push(out.active_rows());
            Ok(())
        })
        .unwrap();
    assert_eq!(counts, [3, 3]);
}
