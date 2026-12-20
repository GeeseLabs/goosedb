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

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::UnaryOp;
use goose_ir::WindowExpr;
use goose_ir::WindowFunc;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::col_with_id;
use goose_ir::lit;
use goose_ir::unary;
use goose_optimizer::OptimizerRule;
use goose_optimizer::test_utils::window_topn::*;

#[test]
fn disjunctions_require_every_arm_and_negation_flips_strictness() {
    use goose_ir::BinaryOp::*;
    let rank = ColumnId(1);
    let other = ColumnId(2);
    let col_r = || col_with_id(rank, None, "r", DataType::Int64);
    let limit = |expr| rank_limit(&expr, rank);
    let a = binary(col_r(), Eq, lit(1_i64));
    let b = binary(col_r(), LtEq, lit(3_i64));
    assert_eq!(limit(binary(a.clone(), Or, b)), Some(3));
    assert_eq!(
        limit(binary(
            a,
            Or,
            col_with_id(other, None, "other", DataType::Int64)
        )),
        None
    );
    for (op, k, expected) in [(Lt, 2, 2), (LtEq, 3, 2), (LtEq, 1, 0), (LtEq, 0, 0)] {
        assert_eq!(
            limit(unary(UnaryOp::Not, binary(lit(k as i64), op, col_r()))),
            Some(expected)
        );
    }
}

#[test]
fn narrowing_rank_cast_needs_a_proven_bound() {
    let schema = Schema::new(vec![
        Field::new("v", DataType::Int64, false).with_id(ColumnId(1)),
    ]);
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
    for bounded in [false, true] {
        let input = if bounded {
            LogicalPlan::Limit {
                input: Box::new(scan.clone()),
                skip: 0,
                fetch: Some(5),
            }
        } else {
            scan.clone()
        };
        let window_exprs = vec![WindowExpr {
            func: WindowFunc::RowNumber,
            args: vec![],
            partition_by: vec![],
            order_by: vec![],
            frame: None,
            filter: None,
            data_type: DataType::Int64,
            ignore_nulls: false,
        }];
        let schema = WindowExpr::stage_schema(&window_exprs, &["r"], None, &input.schema())
            .unwrap()
            .with_global_ids();
        let rank_col = col_ref(schema.field(1));
        let window = LogicalPlan::Window {
            input: Box::new(input),
            window_exprs,
            partition_limit: None,
            schema,
        };
        for ty in [DataType::Int64, DataType::Int32] {
            let plan = LogicalPlan::Filter {
                input: Box::new(window.clone()),
                predicate: binary(cast(rank_col.clone(), ty.clone()), BinaryOp::Eq, lit(1_i64)),
            };
            assert_eq!(
                WindowTopNPushdown.optimize(plan).unwrap().1,
                bounded || ty == DataType::Int64
            );
        }
    }
}
