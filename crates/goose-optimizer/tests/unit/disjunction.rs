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
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::stats::disjunction_arms;
use goose_ir::stats::scan_bounds;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::PredicatePushdown;
use goose_optimizer::test_utils::bindings::slot;
use goose_optimizer::test_utils::disjunction::*;

#[test]
fn projected_or_is_idempotent_and_respects_outer_joins() {
    let a = col("a");
    let b = col("b");
    let pred = a
        .clone()
        .eq(lit(2i64))
        .and(b.clone().eq(lit(3i64)))
        .or(a.eq(lit(5i64)).and(b.eq(lit(7i64))));
    let scan = |key: &str| {
        LogicalPlan::TableScan(TableScanSpec::new(
            key,
            Schema::new(vec![Field::new(key, DataType::Int32, true)]),
        ))
    };
    for (jt, expected) in [
        (JoinType::Inner, [true, true]),
        (JoinType::Cross, [true, true]),
        (JoinType::Left, [true, false]),
        (JoinType::Right, [false, true]),
        (JoinType::Full, [false, false]),
    ] {
        let l = scan("a");
        let r = scan("b");
        let schema = l.schema().merge(&r.schema());
        let join = LogicalPlan::Join {
            left: Box::new(l),
            right: Box::new(r),
            kind: goose_ir::JoinKind::Regular(jt),
            condition: None,
            schema,
        };
        let filtered = goose_ir::test_support::bind_test_plan(LogicalPlan::Filter {
            input: Box::new(join),
            predicate: pred.clone(),
        });
        let (plan, _) = PredicatePushdown.optimize(filtered).unwrap();
        let (again, changed) = PredicatePushdown.optimize(plan.clone()).unwrap();
        assert!(!changed && again == plan, "{jt:?} {}", plan.display_tree());
        let LogicalPlan::Filter { input, predicate } = &plan else {
            panic!()
        };
        assert_eq!(predicate.to_string(), pred.to_string());
        let LogicalPlan::Join { left, right, .. } = input.as_ref() else {
            panic!()
        };
        for (child, want) in [left.as_ref(), right.as_ref()].into_iter().zip(expected) {
            if !want {
                assert!(matches!(child, LogicalPlan::TableScan(s) if s.filters.is_empty()));
                continue;
            }
            let LogicalPlan::Filter {
                input,
                predicate: Expr::InList { .. },
            } = child
            else {
                panic!()
            };
            let LogicalPlan::TableScan(spec) = input.as_ref() else {
                panic!()
            };
            assert_eq!(spec.filters.len(), 3);
            assert!(
                matches!(spec.filters[1], Expr::BinaryExpr{op:BinaryOp::GtEq,ref right,..} if matches!(**right,Expr::Literal(ScalarValue::Int32(_))))
            );
        }
    }
}

#[test]
fn bounding_boxes_require_every_arm_and_lossless_coercions() {
    let vf = Field::new("v", DataType::Decimal(7, 2), true).with_id(goose_ir::next_column_id());
    let ifield = Field::new("i", DataType::Int32, true).with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![vf.clone(), ifield.clone()]);
    let cv = col_ref(&vf);
    let ci = col_ref(&ifield);
    let dec = |v, p, s| Expr::Literal(ScalarValue::Decimal128(v, p, s));
    let in_list = |values| Expr::InList {
        expr: Box::new(cv.clone()),
        list: values,
        negated: false,
    };
    let pred = in_list(vec![
        dec(10000, 5, 2),
        lit(150i64),
        Expr::Literal(ScalarValue::Null(DataType::Null)),
    ]);
    let bounds = scan_bounds(&pred, &schema);
    assert_eq!(
        bounds,
        vec![
            cv.clone().gte(dec(10000, 7, 2)),
            cv.clone().lte(dec(15000, 7, 2))
        ]
    );
    assert!(scan_bounds(&in_list(vec![dec(10001, 6, 3), lit(8i64)]), &schema).is_empty());
    assert!(scan_bounds(&ci.clone().lt(lit(4i64)).or(cv.gt(lit(3i64))), &schema).is_empty());
    assert!(
        scan_bounds(
            &ci.clone().lt(lit(i64::MAX)).or(ci.clone().lt(lit(3i64))),
            &schema
        )
        .is_empty()
    );
    assert_eq!(
        scan_bounds(
            &ci.clone().lt(lit(4i64)).or(lit(7i64).gt(ci.clone())),
            &schema
        ),
        vec![ci.lte(lit(7i32))]
    );
}

fn fold_chain(left: &Expr, right: &Expr, schema: &Schema) -> Option<Expr> {
    let result = fold_equalities(left.clone().or(right.clone()), schema);
    result.transformed.then_some(result.data)
}

#[test]
fn equality_folding_visits_each_qualified_arm_once() {
    let left = Field::new("x", DataType::Int64, false)
        .with_qualifier("l")
        .with_id(goose_ir::next_column_id());
    let right = Field::new("x", DataType::Int64, false)
        .with_qualifier("r")
        .with_id(goose_ir::next_column_id());
    let schema = Schema::new(vec![left.clone(), right.clone()]);
    let term = |field: &Field, v: i64| col_ref(field).eq(lit(v));
    let pred = term(&left, 1)
        .or(term(&right, 2))
        .or(term(&left, 3))
        .or(term(&right, 4));
    TEST_EQUALITY_KEYS.with(|c| c.set(0));
    let folded = fold_equalities(pred, &schema);
    assert!(folded.transformed);
    assert_eq!(TEST_EQUALITY_KEYS.with(std::cell::Cell::get), 4);
    let arms = disjunction_arms(&folded.data);
    assert_eq!(arms.len(), 2);
    for (i, arm) in arms.iter().enumerate() {
        let Expr::InList { expr, list, .. } = arm else {
            panic!()
        };
        assert_eq!(slot(expr, &schema), Some(i));
        assert_eq!(list, &[lit(i as i64 + 1), lit(i as i64 + 3)]);
    }
    let ambiguous = Schema::new(vec![left.clone(); 2]);
    assert!(fold_chain(&term(&left, 1), &term(&left, 2), &ambiguous).is_none());
}

#[test]
fn unrelated_or_chain_stays_intact() {
    let schema = Schema::new(
        (0..1024)
            .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
            .collect(),
    );
    let chain = schema
        .fields
        .iter()
        .map(|f| goose_ir::col_ref(f).eq(lit(1i64)))
        .reduce(Expr::or)
        .unwrap();
    let result = fold_equalities(chain, &schema);
    assert!(!result.transformed);
    assert_eq!(disjunction_arms(&result.data).len(), schema.len());
}

#[test]
fn fold_separated_equalities_once_without_crossing_errors() {
    let schema = Schema::new(vec![
        Field::new("a", DataType::Int64, true),
        Field::new("b", DataType::Int64, true),
    ])
    .with_global_ids();
    let a_col = goose_ir::col_ref(schema.field(0));
    let b_col = goose_ir::col_ref(schema.field(1));
    let first = a_col.clone().eq(lit(1i64));
    let last = lit(2i64).eq(a_col.clone());
    let other = b_col.clone().eq(lit(3i64));
    let result = fold_chain(&first.clone().or(other.clone()), &last, &schema).unwrap();
    let list = Expr::InList {
        expr: Box::new(a_col),
        list: vec![lit(1i64), lit(2i64)],
        negated: false,
    };
    assert_eq!(result, list.clone().or(other.clone()));
    assert!(fold_chain(&list, &other, &schema).is_none());
    let fallible = goose_ir::cast(b_col, DataType::Int8).eq(lit(1i64));
    assert!(fold_chain(&first.clone().or(fallible.clone()), &last, &schema).is_none());
    assert!(
        fold_chain(
            &fallible,
            &first.clone().or(other).or(last.clone()),
            &schema
        )
        .is_none()
    );
    assert!(fold_chain(&first.clone().or(last.clone()), &fallible, &schema).is_none());
    assert_eq!(
        fold_chain(&first, &last.or(first.clone()), &schema),
        Some(list)
    );
}

#[test]
fn contiguous_and_overlapping_integer_intervals_fold_into_single_between() {
    let schema = Schema::new(vec![Field::new("qty", DataType::Int64, true)]).with_global_ids();
    let q = goose_ir::col_ref(schema.field(0));
    let between = |lo: i64, hi: i64| Expr::Between {
        expr: Box::new(q.clone()),
        negated: false,
        low: Box::new(lit(lo)),
        high: Box::new(lit(hi)),
    };

    let buckets = between(1, 20)
        .or(between(21, 40))
        .or(between(41, 60))
        .or(between(61, 80))
        .or(between(81, 100));
    let folded = fold_equalities(buckets, &schema);
    assert!(folded.transformed);
    assert_eq!(folded.data, between(1, 100));

    // Comparison conjunctions with strict/non-strict bounds and an adjacent equality.
    let cmp_range = goose_ir::binary(q.clone(), BinaryOp::GtEq, lit(1i64))
        .and(goose_ir::binary(q.clone(), BinaryOp::LtEq, lit(10i64)))
        .or(
            goose_ir::binary(q.clone(), BinaryOp::Gt, lit(5i64)).and(goose_ir::binary(
                q.clone(),
                BinaryOp::Lt,
                lit(21i64),
            )),
        )
        .or(q.clone().eq(lit(21i64)));
    let folded_cmp = fold_equalities(cmp_range, &schema);
    assert!(folded_cmp.transformed);
    assert_eq!(folded_cmp.data, between(1, 21));

    // Disjoint intervals must not be spuriously merged.
    let disjoint = between(1, 10).or(between(20, 30));
    let folded_disjoint = fold_equalities(disjoint, &schema);
    assert!(!folded_disjoint.transformed);
}
