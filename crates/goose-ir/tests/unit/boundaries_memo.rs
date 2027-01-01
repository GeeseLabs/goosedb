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

//! Interning identity for every operator, recursive CTE detachment, row
//! estimates and profile layout.

use std::sync::Arc;

use goose_ir::display::ExplainFormat;
use goose_ir::display::ExplainNode;
use goose_ir::memo::PlanFeatures;
use goose_ir::memo::PlanMemo;
use goose_ir::memo::ScopeId;
use goose_ir::properties::LogicalProperties;
use goose_ir::recursion;
use goose_ir::stats::cardinality::estimate_cardinality;
use goose_ir::stats::cardinality::limited_rows;
use goose_ir::*;

fn int(name: &str) -> Field {
    Field::new(name, DataType::Int64, false)
}

fn values(rows: i64) -> LogicalPlan {
    LogicalPlan::Values {
        schema: Schema::new(vec![int("a")]),
        rows: (0..rows).map(|v| vec![ScalarValue::Int64(v)]).collect(),
    }
}

fn filter(predicate: Expr) -> LogicalPlan {
    LogicalPlan::Filter {
        input: Box::new(values(1)),
        predicate,
    }
}

/// Predicates that differ from each other in exactly one field.
fn distinct_expressions() -> Vec<Expr> {
    let a = || col_typed(None, "a", DataType::Int64);
    let sub = |rows| Box::new(values(rows));
    let outer = |depth, nullable| Expr::OuterColumn {
        id: ColumnId::UNBOUND,
        qualifier: None,
        name: "a".into(),
        data_type: DataType::Int64,
        nullable,
        depth,
    };
    let aggregate = |distinct, ignore_nulls, limit, filtered: bool, asc| Expr::Aggregate {
        func: AggFunc::ArrayAgg,
        args: vec![a()],
        order_by: vec![SortExpr::new(a(), asc, false)],
        distinct,
        ignore_nulls,
        limit,
        filter: filtered.then(|| Box::new(lit(true))),
        data_type: DataType::Variant,
    };
    let case = |operand: bool, else_expr: bool| Expr::Case {
        operand: operand.then(|| Box::new(a())),
        when_then: vec![(a(), a())],
        else_expr: else_expr.then(|| Box::new(a())),
        data_type: DataType::Int64,
    };
    let mut out = vec![
        a(),
        col_typed(Some("t".into()), "a", DataType::Int64),
        col_typed(None, "a", DataType::Int32),
        col_with_id(ColumnId(3), None, "a", DataType::Int64),
        outer(1, false),
        outer(1, true),
        outer(2, false),
        a().eq(a()),
        a().neq(a()),
        unary(UnaryOp::Neg, a()),
        unary(UnaryOp::BitNot, a()),
        cast(a(), DataType::Utf8),
        try_cast(a(), DataType::Utf8),
        cast(a(), DataType::Float64),
        Expr::Try(Box::new(a())),
        is_null(a()),
        is_not_null(a()),
        aggregate(false, false, None, false, true),
        aggregate(true, false, None, false, true),
        aggregate(false, true, None, false, true),
        aggregate(false, false, Some(1), false, true),
        aggregate(false, false, None, true, true),
        aggregate(false, false, None, false, false),
        scalar_fn(ScalarFunc::Abs, vec![a()]),
        scalar_fn(ScalarFunc::Sign, vec![a()]),
        case(false, false),
        case(true, false),
        case(false, true),
        Expr::ScalarSubquery(sub(1)),
        Expr::ScalarSubquery(sub(2)),
    ];
    for negated in [false, true] {
        out.push(Expr::Between {
            expr: Box::new(a()),
            negated,
            low: Box::new(a()),
            high: Box::new(a()),
        });
        out.push(Expr::InList {
            expr: Box::new(a()),
            list: vec![a()],
            negated,
        });
        out.push(Expr::Exists {
            subquery: sub(1),
            negated,
        });
        out.push(Expr::InSubquery {
            comparison: BinaryOp::Eq,
            expr: Box::new(a()),
            subquery: sub(1),
            negated,
        });
    }
    out.extend(
        [
            ScalarValue::Boolean(true),
            ScalarValue::Int8(1),
            ScalarValue::Int16(1),
            ScalarValue::Int32(1),
            ScalarValue::Int64(1),
            ScalarValue::UInt8(1),
            ScalarValue::UInt16(1),
            ScalarValue::UInt32(1),
            ScalarValue::UInt64(1),
            ScalarValue::Float32(1.0),
            ScalarValue::Float64(1.0),
            ScalarValue::Decimal128(1, 5, 0),
            ScalarValue::Utf8("1".into()),
            ScalarValue::Binary(vec![1]),
            ScalarValue::Date32(1),
            ScalarValue::TimestampMicros(1),
            ScalarValue::Null(DataType::Int64),
        ]
        .map(Expr::Literal),
    );
    out
}

fn distinct_operators() -> Vec<LogicalPlan> {
    let base = || Box::new(values(1));
    let schema = |name| Schema::new(vec![int(name)]);
    let window = |partition_limit| LogicalPlan::Window {
        input: base(),
        window_exprs: vec![WindowExpr {
            func: WindowFunc::Sum,
            args: vec![col("a")],
            partition_by: vec![col("a")],
            order_by: vec![SortExpr::new(col("a"), true, true)],
            frame: Some(WindowFrame::Range {
                start: FrameBound::Preceding(RangeOffset::Exact(1, 0)),
                end: FrameBound::CurrentRow,
            }),
            filter: Some(Box::new(lit(true))),
            ignore_nulls: false,
            data_type: DataType::Int64,
        }],
        partition_limit,
        schema: schema("w"),
    };
    let join = |kind, condition| LogicalPlan::Join {
        left: base(),
        right: base(),
        kind,
        condition,
        schema: schema("a"),
    };
    let aggregate = |id| LogicalPlan::Aggregate {
        default_groups: vec![vec![ScalarValue::Int64(1)]],
        input: base(),
        group_exprs: vec![col("a")],
        grouping_sets: vec![GroupingSet { id, keys: vec![0] }],
        aggr_exprs: vec![count_star()],
        schema: schema("g"),
    };
    let unnest = |outer_on| LogicalPlan::Unnest {
        mode: UnnestMode::Unnest,
        outer_on,
        input: base(),
        exprs: vec![col("a")],
        fields: vec![Field::new("e", DataType::Variant, true)],
    };
    let project = |name| LogicalPlan::Project {
        input: base(),
        exprs: vec![col("a")],
        schema: schema(name),
    };
    let union = |name, width| LogicalPlan::Union {
        inputs: vec![values(1); width],
        schema: schema(name),
    };
    let scan = |limit, filtered: bool| {
        let mut spec = TableScanSpec::new("t", schema("a"));
        spec.limit = limit;
        if filtered {
            spec.filters.push(col("a").gt(lit(0_i64)));
        }
        LogicalPlan::TableScan(spec)
    };
    let cte = |materialized| LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized,
            id: 1,
            plan: values(1),
        }],
        body: Box::new(LogicalPlan::CteRef {
            id: 1,
            schema: schema("a"),
        }),
    };
    let asof = |op| JoinKind::asof(AsofJoinType::Left, col("a"), col("a"), op);
    vec![
        scan(None, false),
        scan(Some(1), false),
        scan(None, true),
        values(2),
        LogicalPlan::CteRef {
            id: 2,
            schema: schema("a"),
        },
        cte(false),
        cte(true),
        filter(lit(false)),
        project("p"),
        project("q"),
        aggregate(0),
        aggregate(1),
        join(JoinType::Inner.into(), None),
        join(JoinType::Cross.into(), None),
        join(JoinType::LeftSemi.into(), Some(lit(true))),
        join(asof(AsofMatchOp::Gt), None),
        join(asof(AsofMatchOp::Lt), None),
        join(JoinKind::mark_in(col("a"), col("a")), None),
        LogicalPlan::Sort {
            input: base(),
            exprs: vec![SortExpr::new(col("a"), true, false)],
        },
        LogicalPlan::Sort {
            input: base(),
            exprs: vec![SortExpr::new(col("a"), true, true)],
        },
        LogicalPlan::Limit {
            input: base(),
            skip: 0,
            fetch: Some(1),
        },
        LogicalPlan::Limit {
            input: base(),
            skip: 1,
            fetch: Some(1),
        },
        union("u", 3),
        union("v", 3),
        window(None),
        window(Some(1)),
        unnest(None),
        unnest(Some(lit(true))),
    ]
}

#[test]
fn memoized_children_preserve_direct_properties() {
    let mut memo = PlanMemo::new();
    let child = memo.properties(&values(1), ScopeId::EMPTY);
    for plan in distinct_operators() {
        let expected = LogicalProperties::derive(&plan);
        let actual = memo.properties(&plan, ScopeId::EMPTY);
        assert_eq!(actual.schema, expected.schema, "{plan:?}");
        assert_eq!(actual.infallible, expected.infallible);
        assert_eq!(actual.min_rows, expected.min_rows);
        assert_eq!(actual.max_rows, expected.max_rows);
        assert_eq!(actual.constants, expected.constants);
        assert_eq!(actual.domains, expected.domains);
        assert_eq!(actual.non_null, expected.non_null);
        assert_eq!(actual.ordering, expected.ordering);
        assert_eq!(actual.unique_keys, expected.unique_keys);
        assert_eq!(actual.equivalences, expected.equivalences);
        assert_eq!(actual.functional_deps, expected.functional_deps);
        assert!(Arc::ptr_eq(
            &actual,
            &memo.properties(&plan, ScopeId::EMPTY)
        ));
    }
    assert!(Arc::ptr_eq(
        &child,
        &memo.properties(&values(1), ScopeId::EMPTY)
    ));
    assert_eq!(child.min_rows, 1);
    assert!(child.ordering.is_empty());
}

#[test]
fn every_expression_and_operator_interns_to_its_own_id() {
    let mut memo = PlanMemo::new();
    let plans: Vec<_> = distinct_expressions()
        .into_iter()
        .map(filter)
        .chain(distinct_operators())
        .collect();
    let ids: Vec<_> = plans.iter().map(|p| memo.intern(p)).collect();
    for (i, id) in ids.iter().enumerate() {
        assert_eq!(memo.intern(&plans[i].clone()), *id, "plan {i}");
        assert!(!ids[..i].contains(id), "plan {i} reused an id");
    }
}

#[test]
fn features_report_each_operator() {
    let mut memo = PlanMemo::new();
    let seen = distinct_operators()
        .iter()
        .map(|plan| {
            let id = memo.intern(plan);
            memo.features_of(id)
        })
        .fold(PlanFeatures::EMPTY, PlanFeatures::union);
    for feature in [
        PlanFeatures::HAS_CTE,
        PlanFeatures::HAS_WINDOW,
        PlanFeatures::HAS_NON_INNER_JOIN,
        PlanFeatures::HAS_CROSS_JOIN,
        PlanFeatures::HAS_AGGREGATE,
        PlanFeatures::HAS_SORT,
        PlanFeatures::HAS_UNION,
        PlanFeatures::HAS_JOIN_CONDITION,
        PlanFeatures::HAS_TABLE_SCAN_FILTER,
        PlanFeatures::HAS_UNNEST,
    ] {
        assert!(seen.intersects(feature));
    }
}

#[test]
fn recursive_definitions_detach_and_reattach_unchanged() {
    let schema = || Schema::new(vec![int("a").with_qualifier("r").with_id(ColumnId(1))]);
    let reference = |id| LogicalPlan::CteRef {
        id,
        schema: schema(),
    };
    let union = LogicalPlan::Union {
        inputs: vec![
            values(1),
            LogicalPlan::Filter {
                input: Box::new(reference(2)),
                predicate: Expr::ScalarSubquery(Box::new(reference(1))).eq(lit(0_i64)),
            },
        ],
        schema: schema(),
    };
    let ordinary = CteDef {
        materialized: false,
        id: 1,
        plan: values(1),
    };
    for distinct in [false, true] {
        let definition = CteDef {
            materialized: true,
            id: 2,
            plan: if distinct {
                LogicalPlan::distinct(union.clone())
            } else {
                union.clone()
            },
        };
        assert!(definition.is_recursive());
        assert!(!ordinary.is_recursive());
        let plan = LogicalPlan::WithCtes {
            ctes: vec![ordinary.clone(), definition],
            body: Box::new(reference(2)),
        };
        assert!(recursion::has_recursive_cte(&plan));
        assert_eq!(recursion::count_references(&plan, 2), 2);
        assert!(recursion::reads_relationally(&plan, 2));
        let (body, recursive) = recursion::detach(plan);
        assert_eq!(recursive.len(), 1);
        assert_eq!(recursive[0].distinct, distinct);
        assert_eq!(recursion::count_references(&recursive[0].step, 2), 0);
        // The step carries its own copy of the ordinary definition it reads.
        let LogicalPlan::WithCtes { ctes, .. } = &recursive[0].step else {
            panic!("step must close over definition 1");
        };
        assert!(ctes.iter().all(|def| def.id == 1 && def.materialized));
        let attached = recursion::attach(body, recursive);
        assert!(recursion::has_recursive_cte(&attached));
        assert_eq!(recursion::count_references(&attached, 2), 2);
    }
    let (same, none) = recursion::detach(values(1));
    assert_eq!(same, values(1));
    assert!(none.is_empty());
    assert_eq!(recursion::attach(same, none), values(1));
    assert_eq!(recursion::working_table_id("t"), None);
    assert_eq!(recursion::working_table_id("\u{1}recursive:x"), None);
    assert_eq!(recursion::working_table_id("\u{1}recursive:7"), Some(7));
    assert_eq!(recursion::recursive_cte_id(1), (1 << 61) + (1 << 20));

    // Nested recursive CTE inside an outer recursive step stays scoped inside the outer step
    // when the outer level is detached, and inner attach leaves outer working scans intact.
    let inner_def = CteDef {
        materialized: true,
        id: 20,
        plan: LogicalPlan::Union {
            inputs: vec![reference(10), reference(20)],
            schema: schema(),
        },
    };
    let outer_step = LogicalPlan::WithCtes {
        ctes: vec![inner_def],
        body: Box::new(LogicalPlan::Union {
            inputs: vec![reference(20), reference(10)],
            schema: schema(),
        }),
    };
    let outer_def = CteDef {
        materialized: true,
        id: 10,
        plan: LogicalPlan::Union {
            inputs: vec![values(1), outer_step],
            schema: schema(),
        },
    };
    let nested = LogicalPlan::WithCtes {
        ctes: vec![outer_def],
        body: Box::new(reference(10)),
    };
    let (outer_body, mut outer_rec) = recursion::detach(nested);
    assert_eq!(outer_rec.len(), 1);
    assert_eq!(outer_rec[0].id, 10);
    assert!(recursion::has_recursive_cte(&outer_rec[0].step));
    assert_eq!(recursion::count_references(&outer_rec[0].step, 10), 0);
    let (inner_body, inner_rec) = recursion::detach(outer_rec[0].step.take());
    assert_eq!(inner_rec.len(), 1);
    assert_eq!(inner_rec[0].id, 20);
    assert!(!recursion::has_recursive_cte(&inner_body));
    let reattached_step = recursion::attach(inner_body, inner_rec);
    // Inner attach restores CteRef(20) while leaving outer "\u{1}recursive:10" scans untouched.
    assert_eq!(recursion::count_references(&reattached_step, 20), 2);
    assert_eq!(recursion::count_references(&reattached_step, 10), 0);
    outer_rec[0].step = reattached_step;
    let restored = recursion::attach(outer_body, outer_rec);
    assert_eq!(recursion::count_references(&restored, 10), 3);
    assert_eq!(recursion::count_references(&restored, 20), 2);
}

#[test]
fn row_estimates_honor_limits_and_expansion() {
    assert_eq!(limited_rows(10.0, 3, None), 7.0);
    assert_eq!(limited_rows(10.0, 20, None), 0.0);
    assert_eq!(limited_rows(10.0, 0, Some(3)), 3.0);
    assert_eq!(limited_rows(10.0, 8, Some(5)), 2.0);
    assert_eq!(limited_rows(10.0, usize::MAX, Some(usize::MAX)), 0.0);

    let rows = |plan: &LogicalPlan| estimate_cardinality(plan, None).est_rows;
    assert_eq!(rows(&values(3)), 3.0);
    let limit = LogicalPlan::Limit {
        input: Box::new(values(5)),
        skip: 4,
        fetch: Some(3),
    };
    assert_eq!(rows(&limit), 1.0);
    let union = LogicalPlan::Union {
        inputs: vec![values(3), values(2)],
        schema: values(1).schema(),
    };
    assert_eq!(rows(&union), 5.0);
    let unnest = LogicalPlan::Unnest {
        mode: UnnestMode::Unnest,
        outer_on: None,
        input: Box::new(values(3)),
        exprs: vec![col("a")],
        fields: vec![],
    };
    assert_eq!(rows(&unnest), 12.0);
    let global = LogicalPlan::Aggregate {
        default_groups: vec![],
        input: Box::new(values(3)),
        group_exprs: vec![],
        grouping_sets: vec![],
        aggr_exprs: vec![count_star()],
        schema: Schema::new(vec![int("n")]),
    };
    assert_eq!(rows(&global), 1.0);
    let dangling = LogicalPlan::CteRef {
        id: 9,
        schema: values(1).schema(),
    };
    assert_eq!(rows(&dangling), 10_000.0);
    let shared = LogicalPlan::WithCtes {
        ctes: vec![CteDef {
            materialized: true,
            id: 9,
            plan: values(4),
        }],
        body: Box::new(dangling),
    };
    assert_eq!(rows(&shared), 4.0);
}

#[test]
fn explain_json_escapes_and_profile_text_formats_counts() {
    let node = ExplainNode::new("Scan \"q\"").attr("path", "a\\b\nc");
    assert_eq!(
        node.render(ExplainFormat::Json),
        r#"{"operator":"Scan \"q\"","attributes":{"path":"a\\b\nc"},"children":[]}"#
    );

    let mut operator = ExplainNode::new("Filter")
        .attr("id", 1)
        .attr("detail", "x".repeat(130));
    for (key, value) in [
        ("rows_in", "1234567"),
        ("rows_out", "999"),
        ("wall_ms", "2"),
        ("wait_io_ms", "3"),
        ("planned_bytes", "1048576"),
        ("morsels", "1000"),
        ("spilled_bytes", "1023"),
        ("spill_files", "0"),
        ("estimated", "2500000000000"),
        ("actual", "1000000"),
        ("q_error", "1500"),
        ("basis", "stats"),
        ("bound", "1000000000"),
        ("within_bound", "false"),
        ("exchange 0 rows", "4"),
        ("exchange 0 bytes", "5"),
        ("exchange 1 rows", "6"),
    ] {
        operator.metric(key, value);
    }
    let exchange = ExplainNode::new("Exchange").attr("exchange", 7);
    let mut root = ExplainNode::new("Execution Profile").child(operator.child(exchange));
    for (key, value) in [
        ("elapsed_ms", "5"),
        ("peak_reserved_bytes", "1024"),
        ("spilled_bytes", "0"),
        ("output_rows", "999"),
    ] {
        root.metric(key, value);
    }
    let text = root.render(ExplainFormat::Text);
    for expected in [
        "elapsed 5 ms   peak reserved 1.0 KiB   spilled 0 B",
        "rows in 1,234,567   out 999   operator wall 2 ms",
        "self CPU —   CPU/row —",
        "wait io 3 ms",
        "planned_bytes 1.0 MiB   morsels 1,000   spilled=1023 B files=0",
        "estimated=2.50T actual=1,000,000 q_error=1.50K (stats)",
        "upper bound 1.00B (violated)",
        "exchange 0 rows=4 bytes=5",
        "exchange 1 rows=6",
        "ShuffleExchange (exchange 7)",
        "Output rows: 999",
    ] {
        assert!(text.contains(expected), "missing {expected:?} in\n{text}");
    }
}
