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

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::binary;
use goose_ir::cast;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_optimizer::Optimizer;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::subquery::SubqueryDecorrelation;
use goose_optimizer::test_utils::bound_field;
use goose_optimizer::test_utils::bound_scan;
use goose_optimizer::test_utils::count_nodes;
use goose_optimizer::test_utils::inner_join;

const FIRST_DAY: &str = "2000-04-26";
const LAST_DAY: &str = "2000-07-25";
/// Days since the epoch of [`FIRST_DAY`] and [`LAST_DAY`].
const FIRST_DATE: i32 = 11_073;
const LAST_DATE: i32 = 11_163;

fn date_cast(text: &str) -> Expr {
    cast(lit(text), DataType::Date32)
}

fn date(days: i32) -> Expr {
    Expr::Literal(goose_ir::ScalarValue::Date32(days))
}

/// `sales JOIN day_dim` restricted to days in `[low, high]`, with the item and discount columns.
fn sales_in_window(low: &Expr, high: &Expr) -> (LogicalPlan, Field, Field) {
    let [item, day] = ["s_item", "s_day"].map(|name| bound_field(name, DataType::Int64));
    let discount = bound_field("s_discount", DataType::Decimal(7, 2));
    let day_key = bound_field("d_day", DataType::Int64);
    let day_date = bound_field("d_date", DataType::Date32);
    let joined = inner_join(
        bound_scan("sales", &[&item, &day, &discount], vec![]),
        bound_scan("day_dim", &[&day_key, &day_date], vec![]),
        vec![(col_ref(&day), col_ref(&day_key))],
    );
    let in_window = binary(
        binary(col_ref(&day_date), BinaryOp::GtEq, low.clone()),
        BinaryOp::And,
        binary(col_ref(&day_date), BinaryOp::LtEq, high.clone()),
    );
    let plan = LogicalPlan::Filter {
        input: Box::new(joined),
        predicate: in_window,
    };
    (plan, item, discount)
}

/// Discounts of one maker's items above the item's average within the same days. `inner` and
/// `outer` bound the days of the subquery and of the enclosing query.
fn excess_discount(outer: [Expr; 2], inner: [Expr; 2]) -> LogicalPlan {
    let (sales, item, discount) = sales_in_window(&outer[0], &outer[1]);
    let item_key = bound_field("i_item", DataType::Int64);
    let maker = bound_field("i_maker", DataType::Int64);
    let joined = inner_join(
        sales,
        LogicalPlan::Filter {
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "item",
                Schema::new(vec![item_key.clone(), maker.clone()]),
            ))),
            predicate: col_ref(&maker).eq(lit(7i64)),
        },
        vec![(col_ref(&item), col_ref(&item_key))],
    );

    let (sales, inner_item, inner_discount) = sales_in_window(&inner[0], &inner[1]);
    let average_type = DataType::Decimal(11, 6);
    let average = Field::new("average", average_type.clone(), true).with_id(next_column_id());
    let subquery = LogicalPlan::Aggregate {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(sales),
            predicate: col_ref(&inner_item).eq(Expr::OuterColumn {
                id: item_key.column_id(),
                qualifier: None,
                name: item_key.name.clone(),
                data_type: DataType::Int64,
                nullable: false,
                depth: 1,
            }),
        }),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Avg,
            args: vec![col_ref(&inner_discount)],
            distinct: false,
            filter: None,
            order_by: vec![],
            data_type: average_type,
            ignore_nulls: false,
            limit: None,
        }],
        default_groups: vec![],
        schema: Schema::new(vec![average]),
    };
    LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(joined),
            predicate: binary(
                col_ref(&discount),
                BinaryOp::Gt,
                Expr::ScalarSubquery(Box::new(subquery)),
            ),
        }),
        exprs: vec![col_ref(&discount)],
        schema: Schema::new(vec![discount]),
    }
}

fn sales_scans(plan: &LogicalPlan) -> usize {
    count_nodes(
        plan,
        |node| matches!(node, LogicalPlan::TableScan(scan) if scan.table_name == "sales"),
    )
}

fn aggregates(plan: &LogicalPlan) -> usize {
    count_nodes(plan, |node| matches!(node, LogicalPlan::Aggregate { .. }))
}

#[test]
fn literal_date_casts_share_the_scan_like_date_literals() {
    let literals = || [date(FIRST_DATE), date(LAST_DATE)];
    let casts = || [date_cast(FIRST_DAY), date_cast(LAST_DAY)];
    let expected = Optimizer::new()
        .optimize(excess_discount(literals(), literals()))
        .unwrap()
        .display_tree();
    assert!(expected.contains("Window: [AVG("), "{expected}");
    // Either side may spell the date as a cast; both must fold for the predicates to match.
    for (outer, inner) in [
        (casts(), casts()),
        (casts(), literals()),
        (literals(), casts()),
    ] {
        let plan = excess_discount(outer, inner);
        let (rewritten, _) = SubqueryDecorrelation.optimize(plan.clone()).unwrap();
        assert_eq!(sales_scans(&rewritten), 1, "{}", rewritten.display_tree());
        assert_eq!(aggregates(&rewritten), 0, "{}", rewritten.display_tree());
        let optimized = Optimizer::new().optimize(plan).unwrap();
        assert_eq!(optimized.display_tree(), expected);
    }
}

#[test]
fn invalid_date_casts_keep_the_failing_expression_and_both_scans() {
    let invalid = || [date_cast("invalid-date"), date_cast(LAST_DAY)];
    let valid = || [date_cast(FIRST_DAY), date_cast(LAST_DAY)];
    for (outer, inner) in [
        (invalid(), invalid()),
        (invalid(), valid()),
        (valid(), invalid()),
    ] {
        let plan = excess_discount(outer, inner);
        let (rewritten, _) = SubqueryDecorrelation.optimize(plan.clone()).unwrap();
        assert_eq!(sales_scans(&rewritten), 2, "{}", rewritten.display_tree());
        let optimized = Optimizer::new().optimize(plan).unwrap().display_tree();
        assert!(optimized.contains("invalid-date"), "{optimized}");
    }
}
