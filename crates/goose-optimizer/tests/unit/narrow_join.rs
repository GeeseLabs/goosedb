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
use goose_ir::col_ref;
use goose_ir::next_column_id;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::ProjectionPruning;
use goose_optimizer::test_utils::projection_pruning::PostLayoutPruning;

/// Whether the settled-layout pass moves an expression, beyond removing unused columns.
fn narrows(plan: LogicalPlan) -> bool {
    let (pruned, _) = ProjectionPruning.optimize(plan.clone()).unwrap();
    PostLayoutPruning.optimize(plan).unwrap().0 != pruned
}

fn dec_field(name: &str, p: u8, s: i8) -> Field {
    Field::new(name, DataType::Decimal(p, s), false).with_id(next_column_id())
}

fn i64_field(name: &str) -> Field {
    Field::new(name, DataType::Int64, false).with_id(next_column_id())
}

#[test]
fn pushes_infallible_narrowing_expr_and_skips_fallible_or_widening() {
    let lk = i64_field("lk");
    let rk = i64_field("rk");
    let a = dec_field("a", 15, 2);
    let b = dec_field("b", 15, 2);
    let c = dec_field("c", 15, 2);
    let d = dec_field("d", 15, 2);

    let left_schema = Schema::new(vec![lk.clone()]);
    let right_schema = Schema::new(vec![rk.clone(), a.clone(), b.clone(), c.clone(), d.clone()]);
    let mut join_fields = left_schema.fields.clone();
    join_fields.extend(right_schema.fields.clone());
    let join_schema = Schema::new(join_fields.into_vec());

    let ab = Expr::BinaryExpr {
        left: Box::new(col_ref(&a)),
        op: BinaryOp::Mul,
        right: Box::new(col_ref(&b)),
        data_type: DataType::Decimal(31, 4),
    };
    let cd = Expr::BinaryExpr {
        left: Box::new(col_ref(&c)),
        op: BinaryOp::Mul,
        right: Box::new(col_ref(&d)),
        data_type: DataType::Decimal(31, 4),
    };
    let amount = Expr::BinaryExpr {
        left: Box::new(ab),
        op: BinaryOp::Sub,
        right: Box::new(cd),
        data_type: DataType::Decimal(32, 4),
    };
    let out_schema = Schema::new(vec![
        lk.clone(),
        Field::new("amount", DataType::Decimal(32, 4), false).with_id(next_column_id()),
    ]);

    // 1. Inner join with 4 Decimal128 cols (64B) collapsed to 1 Decimal128 (16B) on right.
    let plan = LogicalPlan::Project {
        exprs: vec![col_ref(&lk), amount.clone()],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "l",
                left_schema.clone(),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r",
                right_schema.clone(),
            ))),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&lk).eq(col_ref(&rk))),
            schema: join_schema.clone(),
        }),
        schema: out_schema.clone(),
    };
    let (opt, changed) = PostLayoutPruning.optimize(plan).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &opt else {
        panic!("expected outer Project");
    };
    let LogicalPlan::Join { right, .. } = input.as_ref() else {
        panic!("expected Inner Join");
    };
    // Right side narrowed from 5 cols (rk + a,b,c,d) to 2 cols (rk + __narrow_*).
    assert_eq!(right.schema().len(), 2);

    // 2. Fallible expression (division by column) must NOT be pushed.
    let div = Expr::BinaryExpr {
        left: Box::new(col_ref(&a)),
        op: BinaryOp::Div,
        right: Box::new(col_ref(&b)),
        data_type: DataType::Float64,
    };
    let fallible_plan = LogicalPlan::Project {
        exprs: vec![col_ref(&lk), div],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "l",
                left_schema.clone(),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r",
                right_schema.clone(),
            ))),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&lk).eq(col_ref(&rk))),
            schema: join_schema.clone(),
        }),
        schema: Schema::new(vec![
            lk.clone(),
            Field::new("q", DataType::Float64, true).with_id(next_column_id()),
        ]),
    };
    assert!(!narrows(fallible_plan));

    // 3. Outer join must NOT push.
    let outer_plan = LogicalPlan::Project {
        exprs: vec![col_ref(&lk), amount.clone()],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "l",
                left_schema.clone(),
            ))),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "r",
                right_schema.clone(),
            ))),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: Some(col_ref(&lk).eq(col_ref(&rk))),
            schema: join_schema.clone(),
        }),
        schema: out_schema.clone(),
    };
    assert!(!narrows(outer_plan));

    // 4. Joined left subtree narrows against unfiltered right scan, but NOT when right is filtered.
    let inner_join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "r1",
            Schema::new(vec![rk.clone(), a.clone(), b.clone()]),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "r2",
            Schema::new(vec![c.clone(), d.clone()]),
        ))),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: None,
        schema: right_schema.clone(),
    };
    let mut flipped_join_fields = right_schema.fields.clone();
    flipped_join_fields.extend(left_schema.fields.clone());
    let flipped_join_schema = Schema::new(flipped_join_fields.into_vec());
    let mut filtered_right = TableScanSpec::new("l", left_schema.clone());
    filtered_right.filters.push(Expr::BinaryExpr {
        left: Box::new(col_ref(&lk)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
        data_type: DataType::Boolean,
    });
    let filtered_plan = LogicalPlan::Project {
        exprs: vec![col_ref(&lk), amount.clone()],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(inner_join.clone()),
            right: Box::new(LogicalPlan::TableScan(filtered_right)),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&rk).eq(col_ref(&lk))),
            schema: flipped_join_schema.clone(),
        }),
        schema: out_schema.clone(),
    };
    assert!(!narrows(filtered_plan));

    let unfiltered_plan = LogicalPlan::Project {
        exprs: vec![col_ref(&lk), amount],
        input: Box::new(LogicalPlan::Join {
            left: Box::new(inner_join),
            right: Box::new(LogicalPlan::TableScan(TableScanSpec::new("l", left_schema))),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&rk).eq(col_ref(&lk))),
            schema: flipped_join_schema,
        }),
        schema: out_schema,
    };
    let (opt_left, changed) = PostLayoutPruning.optimize(unfiltered_plan).unwrap();
    assert!(changed);
    let LogicalPlan::Project { input, .. } = &opt_left else {
        panic!("expected outer Project");
    };
    let LogicalPlan::Join { left, .. } = input.as_ref() else {
        panic!("expected Inner Join");
    };
    assert_eq!(left.schema().len(), 2);
}

#[test]
fn pushes_infallible_disjuncts_through_inner_joins_and_guards_fallible_outer_and_renames() {
    use goose_ir::ScalarFunc;

    let f_cs_k = Field::new("cs_k", DataType::Int32, true).with_id(next_column_id());
    let f_cs_p = Field::new("cs_price", DataType::Int64, true).with_id(next_column_id());
    let f_c_k = Field::new("c_k", DataType::Int32, true).with_id(next_column_id());
    let f_c_a = Field::new("c_addr", DataType::Int32, true).with_id(next_column_id());
    let f_ca_k = Field::new("ca_k", DataType::Int32, true).with_id(next_column_id());
    let f_ca_zip = Field::new("ca_zip", DataType::Utf8, true).with_id(next_column_id());
    let f_ca_state = Field::new("ca_state", DataType::Utf8, true).with_id(next_column_id());

    let cs = LogicalPlan::TableScan(TableScanSpec::new(
        "cs",
        Schema::new(vec![f_cs_k.clone(), f_cs_p.clone()]),
    ));
    let c = LogicalPlan::TableScan(TableScanSpec::new(
        "c",
        Schema::new(vec![f_c_k.clone(), f_c_a.clone()]),
    ));
    let ca = LogicalPlan::TableScan(TableScanSpec::new(
        "ca",
        Schema::new(vec![f_ca_k.clone(), f_ca_zip.clone(), f_ca_state.clone()]),
    ));
    let c_ca = LogicalPlan::Join {
        left: Box::new(c),
        right: Box::new(ca),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&f_c_a).eq(col_ref(&f_ca_k))),
        schema: Schema::new(vec![
            f_c_k.clone(),
            f_c_a.clone(),
            f_ca_k.clone(),
            f_ca_zip.clone(),
            f_ca_state.clone(),
        ]),
    };
    let join_schema = Schema::new(vec![
        f_cs_k.clone(),
        f_cs_p.clone(),
        f_c_k.clone(),
        f_c_a.clone(),
        f_ca_k.clone(),
        f_ca_zip.clone(),
        f_ca_state.clone(),
    ]);
    let outer_join = LogicalPlan::Join {
        left: Box::new(cs),
        right: Box::new(c_ca),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&f_cs_k).eq(col_ref(&f_c_k))),
        schema: join_schema.clone(),
    };

    let substr_in = Expr::InList {
        expr: Box::new(Expr::ScalarFunction {
            func: ScalarFunc::Substring,
            args: vec![
                col_ref(&f_ca_zip),
                Expr::Literal(ScalarValue::Int64(1)),
                Expr::Literal(ScalarValue::Int64(5)),
            ],
            data_type: DataType::Utf8,
        }),
        list: vec![
            Expr::Literal(ScalarValue::Utf8("85669".into())),
            Expr::Literal(ScalarValue::Utf8("86197".into())),
        ],
        negated: false,
    };
    let state_in = Expr::InList {
        expr: Box::new(col_ref(&f_ca_state)),
        list: vec![
            Expr::Literal(ScalarValue::Utf8("CA".into())),
            Expr::Literal(ScalarValue::Utf8("WA".into())),
        ],
        negated: false,
    };
    let price_gt = Expr::BinaryExpr {
        left: Box::new(col_ref(&f_cs_p)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(500))),
        data_type: DataType::Boolean,
    };
    let pred = substr_in.clone().or(state_in.clone()).or(price_gt.clone());

    // 1) Infallible right-side disjuncts push to right, preserve schema, and are idempotent.
    let plan = LogicalPlan::Filter {
        input: Box::new(outer_join.clone()),
        predicate: pred.clone(),
    };
    let (opt1, changed1) = PostLayoutPruning.optimize(plan).unwrap();
    assert!(changed1);
    assert_eq!(opt1.schema(), join_schema);
    assert_eq!(
        PostLayoutPruning.optimize(opt1.clone()).unwrap(),
        (opt1, false)
    );

    // 2) Full post-layout cascade prunes `ca_state` from both joins and evaluates the flag on `ca`.
    let top_proj = LogicalPlan::Project {
        exprs: vec![col_ref(&f_ca_zip), col_ref(&f_cs_p)],
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(outer_join.clone()),
            predicate: pred.clone(),
        }),
        schema: Schema::new(vec![f_ca_zip.clone(), f_cs_p.clone()]),
    };
    let full_opt = goose_optimizer::Optimizer::new()
        .optimize(top_proj)
        .unwrap();
    let tree = full_opt.display_tree();
    assert!(
        tree.contains("__narrow_or_"),
        "expected disjunction flag in plan:\n{tree}"
    );
    // `ca_state` must not survive above the `ca` scan projection.
    let LogicalPlan::Project { input: flt, .. } = &full_opt else {
        panic!("expected outer Project:\n{tree}");
    };
    let LogicalPlan::Filter {
        input: top_join, ..
    } = flt.as_ref()
    else {
        panic!("expected Filter:\n{tree}");
    };
    assert!(
        top_join
            .schema()
            .fields
            .iter()
            .all(|f| f.name != "ca_state"),
        "ca_state should be pruned from outer join:\n{tree}"
    );

    // 3) Outer join must NOT be rewritten.
    let LogicalPlan::Join {
        ref left,
        ref right,
        ref condition,
        ref schema,
        ..
    } = outer_join
    else {
        unreachable!()
    };
    let left_join_plan = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Join {
            left: left.clone(),
            right: right.clone(),
            kind: goose_ir::JoinKind::Regular(JoinType::Left),
            condition: condition.clone(),
            schema: schema.clone(),
        }),
        predicate: pred.clone(),
    };
    assert!(!narrows(left_join_plan));

    // 4) Fallible right-side arm (e.g. CAST(ca_zip AS INT)) must NOT be pushed.
    let fallible_arm = Expr::BinaryExpr {
        left: Box::new(Expr::Cast {
            expr: Box::new(col_ref(&f_ca_zip)),
            data_type: DataType::Int64,
        }),
        op: BinaryOp::Eq,
        right: Box::new(Expr::Literal(ScalarValue::Int64(1))),
        data_type: DataType::Boolean,
    };
    let fallible_plan = LogicalPlan::Filter {
        input: Box::new(outer_join.clone()),
        predicate: fallible_arm.or(price_gt),
    };
    assert!(!narrows(fallible_plan));

    // 5) Renamed pass-through Project between Filter and Join must NOT be unwrapped blindly.
    let renamed_field = Field::new("renamed_zip", DataType::Utf8, true).with_id(next_column_id());
    let renamed_plan = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Project {
            exprs: vec![col_ref(&f_cs_p), col_ref(&f_ca_zip), col_ref(&f_ca_state)],
            input: Box::new(outer_join),
            schema: Schema::new(vec![f_cs_p, renamed_field, f_ca_state]),
        }),
        predicate: pred,
    };
    assert!(!narrows(renamed_plan));
}

#[test]
fn guards_duplicate_unbound_columns_and_selective_right_left_pushdown() {
    use goose_ir::BinaryOp;
    use goose_ir::ScalarFunc;
    use goose_ir::ScalarValue;

    let scan_fields = |name: &str, fields: Vec<Field>| {
        LogicalPlan::TableScan(goose_ir::TableScanSpec {
            table_name: name.into(),
            schema: Schema::new(fields),
            projection: None,
            scan_fields: Vec::new(),
            filter_scan_fields: Vec::new(),
            filters: Vec::new(),
            limit: None,
            key_sets: Vec::new(),
        })
    };

    // 1) Duplicate unbound (qualifier, name) columns in the filter schema or pushed side must NOT
    //    be rewritten, since rebuilding via `col_ref` would alias the second slot to the first.
    let dup_k1 = Field::new("k", DataType::Int64, false);
    let dup_k2 = Field::new("k", DataType::Int64, false);
    let dup_a = Field::new("a", DataType::Utf8, true);
    let dup_b = Field::new("b", DataType::Int64, true);
    let dup_left = scan_fields("l", vec![dup_k1.clone(), dup_b.clone()]);
    let dup_right = scan_fields("r", vec![dup_k2.clone(), dup_a.clone()]);
    let dup_join = LogicalPlan::Join {
        left: Box::new(dup_left),
        right: Box::new(dup_right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&dup_k1).eq(col_ref(&dup_k2))),
        schema: Schema::new(vec![dup_k1, dup_b.clone(), dup_k2, dup_a.clone()]),
    };
    let dup_pred = Expr::InList {
        expr: Box::new(col_ref(&dup_a)),
        list: vec![Expr::Literal(ScalarValue::Utf8("CA".into()))],
        negated: false,
    }
    .or(Expr::BinaryExpr {
        left: Box::new(col_ref(&dup_b)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(10))),
        data_type: DataType::Boolean,
    });
    let dup_plan = LogicalPlan::Filter {
        input: Box::new(dup_join),
        predicate: dup_pred,
    };
    assert!(!narrows(dup_plan));

    // 2) Expensive disjunct on `left` must NOT be pushed when `right` is a filtered scan (selective
    //    partner), whereas the same disjunct DOES push onto `left` when `right` is an unfiltered
    //    scan.
    let f_lk = Field::new("lk", DataType::Int64, false).with_id(next_column_id());
    let f_lzip = Field::new("lzip", DataType::Utf8, true).with_id(next_column_id());
    let f_rk = Field::new("rk", DataType::Int64, false).with_id(next_column_id());
    let f_rval = Field::new("rval", DataType::Int64, true).with_id(next_column_id());

    let left_scan = scan_fields("fact", vec![f_lk.clone(), f_lzip.clone()]);
    let right_unfiltered = scan_fields("dim", vec![f_rk.clone(), f_rval.clone()]);
    let right_filtered = LogicalPlan::TableScan(goose_ir::TableScanSpec {
        table_name: "dim".into(),
        schema: Schema::new(vec![f_rk.clone(), f_rval.clone()]),
        projection: None,
        scan_fields: Vec::new(),
        filter_scan_fields: Vec::new(),
        filters: vec![Expr::BinaryExpr {
            left: Box::new(col_ref(&f_rval)),
            op: BinaryOp::Eq,
            right: Box::new(Expr::Literal(ScalarValue::Int64(42))),
            data_type: DataType::Boolean,
        }],
        limit: None,
        key_sets: Vec::new(),
    });
    let left_expensive = Expr::InList {
        expr: Box::new(Expr::ScalarFunction {
            func: ScalarFunc::Substring,
            args: vec![
                col_ref(&f_lzip),
                Expr::Literal(ScalarValue::Int64(1)),
                Expr::Literal(ScalarValue::Int64(5)),
            ],
            data_type: DataType::Utf8,
        }),
        list: vec![Expr::Literal(ScalarValue::Utf8("85669".into()))],
        negated: false,
    };
    let right_simple = Expr::BinaryExpr {
        left: Box::new(col_ref(&f_rval)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(100))),
        data_type: DataType::Boolean,
    };
    let cross_pred = left_expensive.or(right_simple);
    let make_plan = |right_plan: LogicalPlan| LogicalPlan::Filter {
        input: Box::new(LogicalPlan::Join {
            left: Box::new(left_scan.clone()),
            right: Box::new(right_plan),
            kind: goose_ir::JoinKind::Regular(JoinType::Inner),
            condition: Some(col_ref(&f_lk).eq(col_ref(&f_rk))),
            schema: Schema::new(vec![
                f_lk.clone(),
                f_lzip.clone(),
                f_rk.clone(),
                f_rval.clone(),
            ]),
        }),
        predicate: cross_pred.clone(),
    };

    assert!(
        !narrows(make_plan(right_filtered)),
        "must not push expensive left disjunct when right side is filtered"
    );
    assert!(
        narrows(make_plan(right_unfiltered)),
        "should still push expensive left disjunct when right side is an unfiltered scan"
    );
}

#[test]
fn narrowing_triggers_join_reorder_reorientation_in_one_pass() {
    use goose_ir::ScalarFunc;
    use goose_optimizer::Optimizer;

    // Shrunk reproducer (sql_metamorphic_fuzzer seed=4429): narrowing pushes `LIKE(s,
    // '%0')` below the left join input, shrinking its projected width so JoinReorder prefers it as
    // the build side. A single `Optimizer::new().optimize(...)` pass must converge to a strict
    // fixpoint (`opt2 == opt1`).
    let f_a_id = Field::new("id", DataType::Int64, false).with_id(next_column_id());
    let f_a_uk = Field::new("uk", DataType::Int64, false).with_id(next_column_id());
    let f_a_s = Field::new("s", DataType::Utf8, true).with_id(next_column_id());
    let f_b_uk = Field::new("uk", DataType::Int64, false).with_id(next_column_id());
    let f_b_v = Field::new("v", DataType::Int64, true).with_id(next_column_id());
    let f_b_d = Field::new("d", DataType::Decimal(38, 6), true).with_id(next_column_id());

    let left = LogicalPlan::TableScan(TableScanSpec::new(
        "t1",
        Schema::new(vec![f_a_id.clone(), f_a_uk.clone(), f_a_s.clone()]),
    ));
    let right = LogicalPlan::TableScan(TableScanSpec::new(
        "t1",
        Schema::new(vec![f_b_uk.clone(), f_b_v.clone(), f_b_d.clone()]),
    ));
    let join = LogicalPlan::Join {
        left: Box::new(left),
        right: Box::new(right),
        kind: goose_ir::JoinKind::Regular(JoinType::Inner),
        condition: Some(col_ref(&f_a_uk).eq(col_ref(&f_b_uk))),
        schema: Schema::new(vec![
            f_a_id.clone(),
            f_a_uk.clone(),
            f_a_s.clone(),
            f_b_uk.clone(),
            f_b_v.clone(),
            f_b_d.clone(),
        ]),
    };
    let like_pred = Expr::ScalarFunction {
        func: ScalarFunc::Like,
        args: vec![
            col_ref(&f_a_s),
            Expr::Literal(ScalarValue::Utf8("%0".into())),
        ],
        data_type: DataType::Boolean,
    };
    let right_pred = Expr::BinaryExpr {
        left: Box::new(col_ref(&f_b_v)),
        op: BinaryOp::Gt,
        right: Box::new(Expr::Literal(ScalarValue::Int64(0))),
        data_type: DataType::Boolean,
    };
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::Filter {
            input: Box::new(join),
            predicate: like_pred.or(right_pred),
        }),
        exprs: vec![col_ref(&f_a_id), col_ref(&f_b_d)],
        schema: Schema::new(vec![f_a_id, f_b_d]),
    };

    let opt1 = Optimizer::new()
        .with_verify_each(true)
        .optimize(plan)
        .unwrap();
    let opt2 = Optimizer::new()
        .with_verify_each(true)
        .optimize(opt1.clone())
        .unwrap();
    assert_eq!(
        opt1,
        opt2,
        "optimizer must reach strict 1-pass fixpoint after narrowing a join:\nOPT1:\n{}\nOPT2:\n{}",
        opt1.display_tree(),
        opt2.display_tree()
    );
}

#[test]
fn narrowing_respects_short_circuit_order() {
    use goose_ir::ScalarFunc;
    use goose_ir::cast;
    use goose_ir::col;
    use goose_ir::lit;
    use goose_ir::scalar_fn;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::join;
    use goose_optimizer::test_utils::scan;

    let bad = Field::new("bad", DataType::Utf8, true).with_id(next_column_id());
    let left = LogicalPlan::TableScan(TableScanSpec::new(
        "l",
        Schema::new(vec![
            bad.clone(),
            Field::new("lk", DataType::Int64, false).with_id(next_column_id()),
        ]),
    ));
    let input = join(
        left,
        scan("r", &["rk", "n", "m"]),
        JoinType::Inner,
        vec![(col("lk"), col("rk"))],
        None,
    );
    for (first, should_narrow) in [
        (col("lk").eq(col("n")), true),
        (cast(col_ref(&bad), DataType::Int64).eq(col("n")), false),
        (scalar_fn(ScalarFunc::Random, vec![]).lt(lit(0.5)), false),
    ] {
        let predicate = first
            .or(col("n").eq(lit(1_i64)))
            .or(col("m").eq(lit(2_i64)));
        let plan = filter(input.clone(), predicate);
        let (out, changed) = PostLayoutPruning.optimize(plan.clone()).unwrap();
        assert_eq!(changed, should_narrow, "{}", out.display_tree());
        if !should_narrow {
            assert_eq!(out, plan);
        }
    }
}

#[test]
fn single_total_or_arms_narrow_once() {
    use goose_ir::col;
    use goose_ir::is_not_null;
    use goose_ir::is_null;
    use goose_ir::lit;
    use goose_optimizer::test_utils::filter;
    use goose_optimizer::test_utils::inner_join;
    use goose_optimizer::test_utils::scan;

    let join = inner_join(
        scan("l", &["lk", "a"]),
        scan("r", &["rk", "b"]),
        vec![(col("lk"), col("rk"))],
    );
    for arm in [
        is_null(col("b")),
        is_not_null(col("b")),
        Expr::Between {
            expr: Box::new(col("b")),
            low: Box::new(lit(1i64)),
            high: Box::new(lit(3i64)),
            negated: false,
        },
    ] {
        let plan = filter(join.clone(), col("a").gt(lit(0i64)).or(arm));
        let (out, changed) = PostLayoutPruning.optimize(plan).unwrap();
        assert!(changed && out.display_tree().contains("__narrow_or_"));
        assert_eq!(out.schema(), join.schema());
        assert_eq!(
            PostLayoutPruning.optimize(out.clone()).unwrap(),
            (out, false)
        );
    }
}
