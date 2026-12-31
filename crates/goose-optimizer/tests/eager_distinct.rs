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

use goose_ir::AsofJoinType;
use goose_ir::AsofMatchOp;
use goose_ir::BinaryOp;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::GroupingSet;
use goose_ir::JoinKind;
use goose_ir::JoinType;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::join_condition;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::EagerDistinctPushdown;
use goose_optimizer::verify::Phase;
use goose_optimizer::verify::verify_plan;

#[derive(Default)]
struct DistinctStats {
    rows: Vec<(&'static str, u64)>,
    ndvs: Vec<(&'static str, &'static str, u64)>,
    eq_rows: Vec<(&'static str, &'static str, f64)>,
}

impl StatisticsProvider for DistinctStats {
    fn table_stats(&self, table: &str) -> Option<TableStatistics> {
        let (_, rows) = self.rows.iter().find(|(name, _)| *name == table)?;
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: *rows,
                source: Provenance::Catalog,
            }),
            ..TableStatistics::default()
        })
    }

    fn column_stats(&self, table: &str, column: &str) -> Option<ColumnStatistics> {
        let (_, _, ndv) = self
            .ndvs
            .iter()
            .find(|(t, c, _)| *t == table && *c == column)?;
        Some(ColumnStatistics {
            distinct_count: Some(Estimate::Point {
                value: *ndv,
                source: Provenance::Catalog,
            }),
            ..ColumnStatistics::default()
        })
    }

    fn equality_rows(&self, table: &str, column: &str, _value: &ScalarValue) -> Option<f64> {
        self.eq_rows
            .iter()
            .find(|(t, c, _)| *t == table && *c == column)
            .map(|(_, _, rows)| *rows)
    }
}

fn bind(name: &str, dt: DataType, nullable: bool) -> Field {
    Field::new(name, dt, nullable).with_id(next_column_id())
}

fn count_aggregates(plan: &LogicalPlan) -> usize {
    match plan {
        LogicalPlan::Aggregate { input, .. } => 1 + count_aggregates(input),
        LogicalPlan::Project { input, .. }
        | LogicalPlan::Filter { input, .. }
        | LogicalPlan::Sort { input, .. }
        | LogicalPlan::Limit { input, .. }
        | LogicalPlan::Window { input, .. }
        | LogicalPlan::Unnest { input, .. } => count_aggregates(input),
        LogicalPlan::Join { left, right, .. } => count_aggregates(left) + count_aggregates(right),
        LogicalPlan::Union { inputs, .. } => inputs.iter().map(count_aggregates).sum(),
        LogicalPlan::WithCtes { ctes, body } => {
            ctes.iter()
                .map(|c| count_aggregates(&c.plan))
                .sum::<usize>()
                + count_aggregates(body)
        }
        LogicalPlan::TableScan(_) | LogicalPlan::Values { .. } | LogicalPlan::CteRef { .. } => 0,
    }
}

#[test]
fn composite_distinct_pushes_below_customer_across_sf1000_sales_scales_and_is_idempotent() {
    let s_date_sk = bind("s_date_sk", DataType::Int32, false);
    let s_cust_sk = bind("s_cust_sk", DataType::Int32, false);
    let sales_schema = Schema::new(vec![s_date_sk.clone(), s_cust_sk.clone()]);

    let d_date_sk = bind("d_date_sk", DataType::Int32, false);
    let d_date = bind("d_date", DataType::Date32, false);
    let d_month_seq = bind("d_month_seq", DataType::Int32, false);
    let date_schema = Schema::new(vec![d_date_sk.clone(), d_date.clone(), d_month_seq.clone()]);

    let c_cust_sk = bind("c_cust_sk", DataType::Int32, false);
    let c_first_name = bind("c_first_name", DataType::Utf8, true);
    let c_last_name = bind("c_last_name", DataType::Utf8, true);
    let cust_schema = Schema::new(vec![
        c_cust_sk.clone(),
        c_first_name.clone(),
        c_last_name.clone(),
    ]);

    let mut date_spec = TableScanSpec::new("date_dim", date_schema.clone());
    date_spec
        .filters
        .push(col_ref(&d_month_seq).eq(lit(1200i32)));

    let sales_date = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "sales",
            sales_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(date_spec)),
        schema: sales_schema.merge(&date_schema),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&s_date_sk), col_ref(&d_date_sk))], None),
    };
    let joined = LogicalPlan::Join {
        left: Box::new(sales_date.clone()),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "customer",
            cust_schema.clone(),
        ))),
        schema: sales_date.schema().merge(&cust_schema),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&s_cust_sk), col_ref(&c_cust_sk))], None),
    };
    let projected_schema = Schema::new(vec![
        c_last_name.clone(),
        c_first_name.clone(),
        d_date.clone(),
    ]);
    let projected = LogicalPlan::Project {
        input: Box::new(joined),
        exprs: vec![
            col_ref(&c_last_name),
            col_ref(&c_first_name),
            col_ref(&d_date),
        ],
        schema: projected_schema.clone(),
    };
    let outer_groups = projected_schema.fields.iter().map(col_ref).collect();
    let distinct = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(projected),
        group_exprs: outer_groups,
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: projected_schema,
    };

    verify_plan(&distinct, Phase::Bound).unwrap();

    // SF1000 store_sales (2.88B), catalog_sales (1.44B), and web_sales (720M) all push
    // deduplication below the 12M-row `customer` join once `d_date` is clamped to 366.
    for sales_rows in [2_879_987_999u64, 1_439_980_416, 720_000_376] {
        let stats = DistinctStats {
            rows: vec![
                ("sales", sales_rows),
                ("date_dim", 73_049),
                ("customer", 12_000_000),
            ],
            ndvs: vec![
                ("sales", "s_date_sk", 1_805),
                ("sales", "s_cust_sk", 12_000_000),
                ("date_dim", "d_date_sk", 73_049),
                ("date_dim", "d_date", 73_049),
                ("date_dim", "d_month_seq", 2_400),
                ("customer", "c_cust_sk", 12_000_000),
            ],
            eq_rows: vec![("date_dim", "d_month_seq", 366.0)],
        };
        let (out, changed) = EagerDistinctPushdown
            .optimize_with_stats(distinct.clone(), Some(&stats))
            .unwrap();
        assert!(
            changed,
            "expected pre-join deduplication below customer for sales_rows={sales_rows}"
        );
        assert_eq!(count_aggregates(&out), 2);
        verify_plan(&out, Phase::Bound).unwrap();

        // Running the rule a second time must be a strict no-op.
        let (second, changed_again) = EagerDistinctPushdown
            .optimize_with_stats(out.clone(), Some(&stats))
            .unwrap();
        assert!(!changed_again, "rule must be idempotent");
        assert_eq!(second, out);
    }

    // A near-unique composite key (`100K` rows, `100K` customer NDV, `366` date NDV)
    // must decline pre-join deduplication.
    let unique_stats = DistinctStats {
        rows: vec![("sales", 100_000), ("date_dim", 366), ("customer", 100_000)],
        ndvs: vec![
            ("sales", "s_date_sk", 366),
            ("sales", "s_cust_sk", 100_000),
            ("date_dim", "d_date_sk", 366),
            ("date_dim", "d_date", 366),
            ("customer", "c_cust_sk", 100_000),
        ],
        eq_rows: vec![("date_dim", "d_month_seq", 366.0)],
    };
    let (unchanged, changed) = EagerDistinctPushdown
        .optimize_with_stats(distinct, Some(&unique_stats))
        .unwrap();
    assert!(!changed);
    assert_eq!(count_aggregates(&unchanged), 1);
}

#[test]
fn filtered_fact_unique_key_declines_composite_distinct() {
    let k = bind("k", DataType::Int32, false);
    let k2 = bind("k2", DataType::Int32, false);
    let flag = bind("flag", DataType::Int32, false);
    let fact_schema = Schema::new(vec![k.clone(), k2.clone(), flag.clone()]);

    let id = bind("id", DataType::Int32, false);
    let label = bind("label", DataType::Utf8, true);
    let dim_schema = Schema::new(vec![id.clone(), label.clone()]);

    let mut fact_spec = TableScanSpec::new("fact", fact_schema.clone());
    fact_spec.filters.push(col_ref(&flag).eq(lit(1i32)));
    let joined = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(fact_spec)),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        schema: fact_schema.merge(&dim_schema),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&k), col_ref(&id))], None),
    };
    let distinct_schema = Schema::new(vec![label.clone(), k2.clone()]);
    let distinct = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(joined),
        group_exprs: vec![col_ref(&label), col_ref(&k2)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: distinct_schema,
    };

    let stats = DistinctStats {
        rows: vec![("fact", 1_000_000), ("dim", 100_000)],
        ndvs: vec![
            ("fact", "k", 1_000_000),
            ("fact", "k2", 10),
            ("dim", "id", 100_000),
        ],
        eq_rows: vec![("fact", "flag", 100_000.0)],
    };
    let (out, changed) = EagerDistinctPushdown
        .optimize_with_stats(distinct.clone(), Some(&stats))
        .unwrap();
    assert!(!changed);
    assert_eq!(out, distinct);
}

#[test]
fn non_inner_joins_non_equi_filters_aggregates_and_fallible_exprs_stay_unchanged() {
    let fk = bind("fk", DataType::Int32, false);
    let val = bind("val", DataType::Int32, false);
    let text = bind("text", DataType::Utf8, true);
    let fact_schema = Schema::new(vec![fk.clone(), val.clone(), text.clone()]);

    let pk = bind("pk", DataType::Int32, false);
    let thresh = bind("thresh", DataType::Int32, false);
    let label = bind("label", DataType::Utf8, true);
    let dim_schema = Schema::new(vec![pk.clone(), thresh.clone(), label.clone()]);

    let stats = DistinctStats {
        rows: vec![("fact", 1_000_000), ("dim", 1_000)],
        ndvs: vec![
            ("fact", "fk", 50),
            ("dim", "pk", 1_000),
            ("dim", "label", 20),
        ],
        eq_rows: vec![],
    };

    let make_join = |kind: JoinKind, filter: Option<Expr>| LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        schema: fact_schema.merge(&dim_schema),
        kind,
        condition: join_condition(vec![(col_ref(&fk), col_ref(&pk))], filter),
    };

    // Baseline inner equi-join DOES push down, confirming the cost model favors pushdown here.
    let inner = make_join(JoinKind::Regular(JoinType::Inner), None);
    let baseline = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner.clone()),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![label.clone()]),
    };
    let (pushed, changed) = EagerDistinctPushdown
        .optimize_with_stats(baseline, Some(&stats))
        .unwrap();
    assert!(changed);
    assert_eq!(count_aggregates(&pushed), 2);
    verify_plan(&pushed, Phase::Bound).unwrap();

    // 1. Non-inner join types (Left/Right/Full/LeftSemi/LeftAnti/Asof) must never rewrite.
    for kind in [
        JoinKind::Regular(JoinType::Left),
        JoinKind::Regular(JoinType::Right),
        JoinKind::Regular(JoinType::Full),
        JoinKind::Regular(JoinType::LeftSemi),
        JoinKind::Regular(JoinType::LeftAnti),
        JoinKind::asof(
            AsofJoinType::Inner,
            col_ref(&val),
            col_ref(&thresh),
            AsofMatchOp::GtEq,
        ),
    ] {
        let group_field = if matches!(
            &kind,
            JoinKind::Regular(JoinType::LeftSemi | JoinType::LeftAnti)
        ) {
            fk.clone()
        } else {
            label.clone()
        };
        let kind_label = format!("{kind:?}");
        let join = make_join(kind, None);
        let plan = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(join),
            group_exprs: vec![col_ref(&group_field)],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            schema: Schema::new(vec![group_field]),
        };
        let (_, changed) = EagerDistinctPushdown
            .optimize_with_stats(plan, Some(&stats))
            .unwrap();
        assert!(!changed, "must not rewrite join kind {kind_label}");
    }

    // 2. Inner join with a non-equi filter (`val > thresh`) must never rewrite.
    let non_equi = make_join(
        JoinKind::Regular(JoinType::Inner),
        Some(binary(col_ref(&val), BinaryOp::Gt, col_ref(&thresh))),
    );
    let non_equi_plan = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(non_equi),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![label.clone()]),
    };
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(non_equi_plan, Some(&stats))
            .unwrap()
            .1
    );

    // 3. Non-empty aggr_exprs (`COUNT(*)`) must never rewrite.
    let with_agg = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner.clone()),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![],
        aggr_exprs: vec![goose_ir::count(lit(1i64))],
        schema: Schema::new(vec![label.clone(), bind("cnt", DataType::Int64, false)]),
    };
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(with_agg, Some(&stats))
            .unwrap()
            .1
    );

    // 4. Non-empty grouping_sets must never rewrite.
    let with_grouping_sets = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner.clone()),
        group_exprs: vec![col_ref(&label)],
        grouping_sets: vec![
            GroupingSet {
                id: 0,
                keys: vec![0],
            },
            GroupingSet {
                id: 1,
                keys: vec![],
            },
        ],
        aggr_exprs: vec![],
        schema: Schema::new(vec![label.clone()]),
    };
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(with_grouping_sets, Some(&stats))
            .unwrap()
            .1
    );

    // 5. Fallible fact-side group expression (`CAST(text AS Int64)`) must never rewrite.
    let fallible_group = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner.clone()),
        group_exprs: vec![
            col_ref(&label),
            goose_ir::cast(col_ref(&text), DataType::Int64),
        ],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![label.clone(), bind("parsed", DataType::Int64, true)]),
    };
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(fallible_group, Some(&stats))
            .unwrap()
            .1
    );

    // 6. Mixed fact + dimension group expression (`val + thresh`) must never rewrite.
    let mixed_group = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(inner),
        group_exprs: vec![
            col_ref(&label),
            binary(col_ref(&val), BinaryOp::Add, col_ref(&thresh)),
        ],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![label, bind("sum_v", DataType::Int32, false)]),
    };
    assert!(
        !EagerDistinctPushdown
            .optimize_with_stats(mixed_group, Some(&stats))
            .unwrap()
            .1
    );
}

#[test]
fn semi_and_anti_right_omits_outer_distinct_only_when_safe() {
    let make_distinct_branch = || {
        let fk = bind("fk", DataType::Int64, false);
        let tag = bind("tag", DataType::Int32, false);
        let pk = bind("pk", DataType::Int64, false);
        let label = bind("label", DataType::Utf8, false);
        let fact = LogicalPlan::TableScan(TableScanSpec {
            table_name: "fact".into(),
            schema: Schema::new(vec![fk.clone(), tag.clone()]),
            projection: None,
            scan_fields: vec![],
            filter_scan_fields: vec![],
            filters: vec![],
            limit: None,
            key_sets: vec![],
        });
        let dim = LogicalPlan::TableScan(TableScanSpec {
            table_name: "dim".into(),
            schema: Schema::new(vec![pk.clone(), label.clone()]),
            projection: None,
            scan_fields: vec![],
            filter_scan_fields: vec![],
            filters: vec![],
            limit: None,
            key_sets: vec![],
        });
        let join_schema = Schema::new(vec![fk.clone(), tag.clone(), pk.clone(), label.clone()]);
        let join = LogicalPlan::Join {
            left: Box::new(fact),
            right: Box::new(dim),
            kind: JoinKind::Regular(JoinType::Inner),
            condition: join_condition(vec![(col_ref(&fk), col_ref(&pk))], None),
            schema: join_schema,
        };
        let out_label = bind("label", DataType::Utf8, false);
        let out_tag = bind("tag", DataType::Int32, false);
        let agg = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(join),
            group_exprs: vec![col_ref(&label), col_ref(&tag)],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            schema: Schema::new(vec![out_label.clone(), out_tag.clone()]),
        };
        (agg, out_label, out_tag)
    };

    let stats_unique_dim = DistinctStats {
        rows: vec![("fact", 1_000_000), ("dim", 10_000)],
        ndvs: vec![
            ("fact", "fk", 10_000),
            ("fact", "tag", 4),
            ("dim", "pk", 10_000),
            ("dim", "label", 1_000),
        ],
        eq_rows: vec![],
    };

    // 1. LeftSemi and LeftAnti: right side omits outer Aggregate (1 agg left: inner fact dedup),
    //    while left side retains both inner + outer Aggregate (2 aggs).
    for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
        let (left_agg, l_label, l_tag) = make_distinct_branch();
        let (right_agg, r_label, r_tag) = make_distinct_branch();
        let left_schema = left_agg.schema();
        let join = LogicalPlan::Join {
            left: Box::new(left_agg),
            right: Box::new(right_agg),
            kind: JoinKind::Regular(join_type),
            condition: join_condition(
                vec![
                    (col_ref(&l_label), col_ref(&r_label)),
                    (col_ref(&l_tag), col_ref(&r_tag)),
                ],
                None,
            ),
            schema: left_schema,
        };
        let (opt, changed) = EagerDistinctPushdown
            .optimize_with_stats(join, Some(&stats_unique_dim))
            .unwrap();
        assert!(changed);
        verify_plan(&opt, Phase::Bound).unwrap();
        let LogicalPlan::Join { left, right, .. } = &opt else {
            panic!("expected join");
        };
        assert_eq!(count_aggregates(left), 2, "{join_type:?} left keeps outer");
        assert_eq!(
            count_aggregates(right),
            1,
            "{join_type:?} right omits outer"
        );
    }

    // 2. Expanding (many-to-many) dimension keeps outer Aggregate even on LeftAnti right side.
    let stats_expanding_dim = DistinctStats {
        rows: vec![("fact", 1_000_000), ("dim", 50_000)],
        ndvs: vec![
            ("fact", "fk", 1_000),
            ("fact", "tag", 4),
            ("dim", "pk", 1_000),
            ("dim", "label", 500),
        ],
        eq_rows: vec![],
    };
    let (left_agg, l_label, l_tag) = make_distinct_branch();
    let (right_agg, r_label, r_tag) = make_distinct_branch();
    let left_schema = left_agg.schema();
    let expanding_join = LogicalPlan::Join {
        left: Box::new(left_agg),
        right: Box::new(right_agg),
        kind: JoinKind::Regular(JoinType::LeftAnti),
        condition: join_condition(
            vec![
                (col_ref(&l_label), col_ref(&r_label)),
                (col_ref(&l_tag), col_ref(&r_tag)),
            ],
            None,
        ),
        schema: left_schema,
    };
    let (opt, changed) = EagerDistinctPushdown
        .optimize_with_stats(expanding_join, Some(&stats_expanding_dim))
        .unwrap();
    assert!(changed);
    verify_plan(&opt, Phase::Bound).unwrap();
    let LogicalPlan::Join { right, .. } = &opt else {
        panic!("expected join");
    };
    assert_eq!(
        count_aggregates(right),
        2,
        "expanding dimension must retain outer distinct"
    );

    // 3. Volatile Project above right-hand DISTINCT blocks duplicate-insensitive elision.
    let (left_agg, l_label, l_tag) = make_distinct_branch();
    let (right_agg, r_label, r_tag) = make_distinct_branch();
    let rand_field = bind("rnd", DataType::Float64, false);
    let volatile_right = LogicalPlan::Project {
        input: Box::new(right_agg),
        exprs: vec![
            col_ref(&r_label),
            col_ref(&r_tag),
            Expr::ScalarFunction {
                func: goose_ir::ScalarFunc::Random,
                args: vec![],
                data_type: DataType::Float64,
            },
        ],
        schema: Schema::new(vec![r_label.clone(), r_tag.clone(), rand_field]),
    };
    let left_schema = left_agg.schema();
    let volatile_join = LogicalPlan::Join {
        left: Box::new(left_agg),
        right: Box::new(volatile_right),
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: join_condition(
            vec![
                (col_ref(&l_label), col_ref(&r_label)),
                (col_ref(&l_tag), col_ref(&r_tag)),
            ],
            None,
        ),
        schema: left_schema,
    };
    let (opt, changed) = EagerDistinctPushdown
        .optimize_with_stats(volatile_join, Some(&stats_unique_dim))
        .unwrap();
    assert!(changed);
    verify_plan(&opt, Phase::Bound).unwrap();
    let LogicalPlan::Join { right, .. } = &opt else {
        panic!("expected join");
    };
    assert_eq!(
        count_aggregates(right),
        2,
        "volatile projection must retain outer distinct"
    );

    // 4. Non-deterministic residual join condition blocks duplicate-insensitive elision on right.
    let (left_agg, l_label, l_tag) = make_distinct_branch();
    let (right_agg, r_label, r_tag) = make_distinct_branch();
    let left_schema = left_agg.schema();
    let volatile_residual = binary(
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Random,
            args: vec![],
            data_type: DataType::Float64,
        },
        BinaryOp::Lt,
        lit(0.01_f64),
    );
    let volatile_cond_join = LogicalPlan::Join {
        left: Box::new(left_agg),
        right: Box::new(right_agg),
        kind: JoinKind::Regular(JoinType::LeftSemi),
        condition: join_condition(
            vec![
                (col_ref(&l_label), col_ref(&r_label)),
                (col_ref(&l_tag), col_ref(&r_tag)),
            ],
            Some(volatile_residual),
        ),
        schema: left_schema,
    };
    let (opt, changed) = EagerDistinctPushdown
        .optimize_with_stats(volatile_cond_join, Some(&stats_unique_dim))
        .unwrap();
    assert!(changed);
    verify_plan(&opt, Phase::Bound).unwrap();
    let LogicalPlan::Join { right, .. } = &opt else {
        panic!("expected join");
    };
    assert_eq!(
        count_aggregates(right),
        2,
        "volatile join condition must retain outer distinct"
    );
}

#[test]
fn volatile_project_and_group_exprs_block_eager_distinct_pushdown() {
    let f_k = bind("k", DataType::Int32, false);
    let fact_schema = Schema::new(vec![f_k.clone()]);
    let d_id = bind("id", DataType::Int32, false);
    let d_val = bind("v", DataType::Float64, false);
    let d_label = bind("label", DataType::Utf8, false);
    let dim_schema = Schema::new(vec![d_id.clone(), d_val.clone(), d_label.clone()]);

    let join = LogicalPlan::Join {
        left: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "fact",
            fact_schema.clone(),
        ))),
        right: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
            "dim",
            dim_schema.clone(),
        ))),
        schema: fact_schema.merge(&dim_schema),
        kind: JoinKind::Regular(JoinType::Inner),
        condition: join_condition(vec![(col_ref(&f_k), col_ref(&d_id))], None),
    };

    let stats = DistinctStats {
        rows: vec![("fact", 100_000), ("dim", 10)],
        ndvs: vec![("fact", "k", 10), ("dim", "id", 10)],
        eq_rows: vec![],
    };

    // 1. `SELECT DISTINCT r, r + 1.0, label FROM (SELECT RANDOM() AS r, d.label FROM fact JOIN dim
    //    ...)` and `UUID()` / `UUID_V7()` projections must never inline volatile calls into
    //    duplicate independent expressions.
    for (func, dt) in [
        (goose_ir::ScalarFunc::Random, DataType::Float64),
        (goose_ir::ScalarFunc::Uuid, DataType::Utf8),
        (goose_ir::ScalarFunc::UuidV7, DataType::Utf8),
    ] {
        let v_col = bind("vol", dt.clone(), false);
        let proj = LogicalPlan::Project {
            input: Box::new(join.clone()),
            exprs: vec![
                Expr::ScalarFunction {
                    func,
                    args: vec![],
                    data_type: dt.clone(),
                },
                col_ref(&d_label),
            ],
            schema: Schema::new(vec![v_col.clone(), d_label.clone()]),
        };
        let second_expr = if dt == DataType::Float64 {
            binary(col_ref(&v_col), BinaryOp::Add, lit(1.0_f64))
        } else {
            col_ref(&v_col)
        };
        let second_col = bind("vol_derived", dt, false);
        let out_schema = Schema::new(vec![v_col.clone(), second_col, d_label.clone()]);
        let distinct = LogicalPlan::Aggregate {
            default_groups: vec![],
            input: Box::new(proj),
            group_exprs: vec![col_ref(&v_col), second_expr, col_ref(&d_label)],
            grouping_sets: vec![],
            aggr_exprs: vec![],
            schema: out_schema,
        };
        verify_plan(&distinct, Phase::Bound).unwrap();
        let (out, changed) = EagerDistinctPushdown
            .optimize_with_stats(distinct.clone(), Some(&stats))
            .unwrap();
        assert!(
            !changed,
            "volatile Project ({func:?}) must not be inlined by EagerDistinctPushdown"
        );
        assert_eq!(out, distinct);
    }

    // 2. Direct volatile dimension group expression `d.v + RANDOM()` must not deduplicate `fact`
    //    ahead of per-row random draws.
    let dim_vol_expr = binary(
        col_ref(&d_val),
        BinaryOp::Add,
        Expr::ScalarFunction {
            func: goose_ir::ScalarFunc::Random,
            args: vec![],
            data_type: DataType::Float64,
        },
    );
    let out_col = bind("dv_rand", DataType::Float64, false);
    let direct_vol_distinct = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(join),
        group_exprs: vec![col_ref(&f_k), dim_vol_expr],
        grouping_sets: vec![],
        aggr_exprs: vec![],
        schema: Schema::new(vec![f_k, out_col]),
    };
    verify_plan(&direct_vol_distinct, Phase::Bound).unwrap();
    let (out, changed) = EagerDistinctPushdown
        .optimize_with_stats(direct_vol_distinct.clone(), Some(&stats))
        .unwrap();
    assert!(
        !changed,
        "direct volatile group expression must block EagerDistinctPushdown"
    );
    assert_eq!(out, direct_vol_distinct);
}
