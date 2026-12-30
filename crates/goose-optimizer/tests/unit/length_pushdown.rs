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
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::avg;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::scalar_fn;
use goose_optimizer::OptimizerRule;
use goose_optimizer::rules::LengthPushdown;

struct LengthStats;

impl StatisticsProvider for LengthStats {
    fn table_stats(&self, _table: &str) -> Option<TableStatistics> {
        None
    }

    fn supports_length_projections(&self, table: &str) -> bool {
        table == "hits"
    }
}

fn hits_schema() -> Schema {
    Schema::new(vec![
        Field::new("CounterID", DataType::Int64, false),
        Field::new("URL", DataType::Utf8, true),
    ])
    .with_global_ids()
}

fn hits_scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new("hits", hits_schema()))
}

fn url_field(scan: &LogicalPlan) -> Field {
    scan.schema().fields[1].clone()
}

fn length(expr: Expr) -> Expr {
    scalar_fn(ScalarFunc::Length, vec![expr])
}

fn octet_length(expr: Expr) -> Expr {
    scalar_fn(ScalarFunc::OctetLength, vec![expr])
}

fn agg_plan(input: LogicalPlan, group: Option<Expr>, aggr: Vec<Expr>) -> LogicalPlan {
    let mut fields = Vec::new();
    let mut group_exprs = Vec::new();
    if let Some(g) = group {
        fields.push(Field::new("g", g.get_type(), true).with_id(goose_ir::next_column_id()));
        group_exprs.push(g);
    }
    for a in &aggr {
        fields.push(
            Field::new(a.output_name(), a.get_type(), true).with_id(goose_ir::next_column_id()),
        );
    }
    LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(input),
        group_exprs,
        grouping_sets: Vec::new(),
        aggr_exprs: aggr,
        schema: Schema::new(fields),
    }
}

fn project_identity(input: LogicalPlan) -> LogicalPlan {
    let schema = input.schema();
    let exprs = schema.fields.iter().map(col_ref).collect();
    LogicalPlan::Project {
        input: Box::new(input),
        exprs,
        schema,
    }
}

fn find_scan(plan: &LogicalPlan) -> Option<&TableScanSpec> {
    match plan {
        LogicalPlan::TableScan(spec) => Some(spec),
        _ => plan.children().into_iter().find_map(find_scan),
    }
}

#[test]
fn q27_shape_pushes_length_and_empty_predicate() {
    let schema = hits_schema();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("hits", schema.clone()));
    let url = col_ref(&schema.fields[1]);
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(url.clone(), BinaryOp::NotEq, lit("")),
    };
    let agg = agg_plan(
        filter,
        Some(col_ref(&schema.fields[0])),
        vec![avg(length(url))],
    );
    let plan = project_identity(agg);
    let (out, changed) = LengthPushdown
        .optimize_with_stats(plan, Some(&LengthStats))
        .unwrap();
    assert!(changed);
    out.verify(goose_ir::verify::Phase::Bound).unwrap();

    let scan = find_scan(&out).unwrap();
    assert_eq!(scan.length_projections.len(), 1);
    assert_eq!(scan.length_projections[0].column, 1);
    assert_eq!(scan.length_projections[0].kind, goose_ir::LengthKind::Char);
    assert!(scan.filters.is_empty());

    let LogicalPlan::Project { input, .. } = &out else {
        panic!()
    };
    let LogicalPlan::Aggregate {
        input, aggr_exprs, ..
    } = input.as_ref()
    else {
        panic!()
    };
    let Expr::Aggregate { args, .. } = &aggr_exprs[0] else {
        panic!()
    };
    let Expr::Column { name, .. } = &args[0] else {
        panic!("expected virtual length column, got {:?}", args[0])
    };
    assert_eq!(name, "__goose_len_0");
    let LogicalPlan::Filter { predicate, .. } = input.as_ref() else {
        panic!()
    };
    let Expr::BinaryExpr {
        left, op, right, ..
    } = predicate
    else {
        panic!()
    };
    assert_eq!(*op, BinaryOp::Gt);
    assert!(matches!(left.as_ref(), Expr::Column { name, .. } if name == "__goose_len_0"));
    assert!(matches!(
        right.as_ref(),
        Expr::Literal(goose_ir::ScalarValue::Int32(0))
    ));

    let (_, changed_again) = LengthPushdown
        .optimize_with_stats(out, Some(&LengthStats))
        .unwrap();
    assert!(!changed_again);
}

#[test]
fn octet_length_and_binary_length_use_byte_projection() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("b", DataType::Binary, true),
        Field::new("s", DataType::Utf8, true),
    ])
    .with_global_ids();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("hits", schema.clone()));
    let b = col_ref(&schema.fields[1]);
    let s = col_ref(&schema.fields[2]);
    let project = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![
            length(b.clone()),
            octet_length(b),
            length(s.clone()),
            octet_length(s),
        ],
        schema: Schema::new(vec![
            Field::new("l1", DataType::Int32, true),
            Field::new("l2", DataType::Int32, true),
            Field::new("l3", DataType::Int32, true),
            Field::new("l4", DataType::Int32, true),
        ]),
    };
    let (out, changed) = LengthPushdown
        .optimize_with_stats(project, Some(&LengthStats))
        .unwrap();
    assert!(changed);
    let scan = find_scan(&out).unwrap();
    assert_eq!(scan.length_projections.len(), 3);
    assert_eq!(scan.length_projections[0].column, 1);
    assert_eq!(scan.length_projections[0].kind, goose_ir::LengthKind::Byte);
    let s_kinds: Vec<_> = scan
        .length_projections
        .iter()
        .filter(|lp| lp.column == 2)
        .map(|lp| lp.kind)
        .collect();
    assert_eq!(
        s_kinds,
        vec![goose_ir::LengthKind::Char, goose_ir::LengthKind::Byte]
    );
    let LogicalPlan::Project { exprs, .. } = &out else {
        panic!()
    };
    let names: Vec<_> = exprs
        .iter()
        .map(|e| match e {
            Expr::Column { name, .. } => name.clone(),
            other => panic!("expected virtual column, got {other:?}"),
        })
        .collect();
    assert_eq!(names.len(), 4);
    assert_eq!(names[0], names[1]);
    assert_eq!(names[0], "__goose_len_0");
    assert_eq!(names[2], "__goose_len_1");
    assert_eq!(names[3], "__goose_len_2");
}

#[test]
fn outputting_raw_column_blocks_rewrite() {
    let scan = hits_scan();
    let url = col_ref(&url_field(&scan));
    let project = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![url.clone(), length(url)],
        schema: Schema::new(vec![
            Field::new("url", DataType::Utf8, true),
            Field::new("l", DataType::Int32, true),
        ]),
    };
    let (out, changed) = LengthPushdown
        .optimize_with_stats(project, Some(&LengthStats))
        .unwrap();
    assert!(!changed);
    let scan = find_scan(&out).unwrap();
    assert!(scan.length_projections.is_empty());
}

#[test]
fn non_length_uses_and_joins_are_not_rewritten() {
    let scan = hits_scan();
    let url = col_ref(&url_field(&scan));
    let upper = scalar_fn(ScalarFunc::Upper, vec![url.clone()]);
    let project = LogicalPlan::Project {
        input: Box::new(scan.clone()),
        exprs: vec![length(url.clone()), upper],
        schema: Schema::new(vec![
            Field::new("l", DataType::Int32, true),
            Field::new("u", DataType::Utf8, true),
        ]),
    };
    let (out, changed) = LengthPushdown
        .optimize_with_stats(project, Some(&LengthStats))
        .unwrap();
    assert!(!changed);
    assert!(find_scan(&out).unwrap().length_projections.is_empty());

    // A join ancestor is conservatively left alone.
    let join_schema = scan.schema().merge(&hits_schema());
    let join = LogicalPlan::Join {
        left: Box::new(scan),
        right: Box::new(hits_scan()),
        kind: goose_ir::JoinKind::Regular(goose_ir::JoinType::Inner),
        condition: None,
        schema: join_schema,
    };
    let project = LogicalPlan::Project {
        input: Box::new(join),
        exprs: vec![length(url)],
        schema: Schema::new(vec![Field::new("l", DataType::Int32, true)]),
    };
    let (_out, changed) = LengthPushdown
        .optimize_with_stats(project, Some(&LengthStats))
        .unwrap();
    assert!(!changed);
}

#[test]
fn unsupported_table_and_group_key_are_not_rewritten() {
    let schema = hits_schema();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("other", schema.clone()));
    let url = col_ref(&schema.fields[1]);
    let plan = LogicalPlan::Project {
        input: Box::new(scan),
        exprs: vec![length(url.clone())],
        schema: Schema::new(vec![Field::new("l", DataType::Int32, true)]),
    };
    let (_, changed) = LengthPushdown
        .optimize_with_stats(plan, Some(&LengthStats))
        .unwrap();
    assert!(!changed);

    let scan = hits_scan();
    let url = col_ref(&url_field(&scan));
    let agg = agg_plan(scan, Some(url.clone()), vec![avg(length(url))]);
    let (_out, changed) = LengthPushdown
        .optimize_with_stats(agg, Some(&LengthStats))
        .unwrap();
    assert!(!changed);
    assert!(find_scan(&_out).unwrap().length_projections.is_empty());
}

#[test]
fn empty_string_equality_and_nested_expressions_rewrite() {
    let scan = hits_scan();
    let url = col_ref(&url_field(&scan));
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(lit(""), BinaryOp::Eq, url.clone()),
    };
    let project = LogicalPlan::Project {
        input: Box::new(filter),
        exprs: vec![length(url.clone())],
        schema: Schema::new(vec![Field::new("l", DataType::Int32, true)]),
    };
    let (out, changed) = LengthPushdown
        .optimize_with_stats(project, Some(&LengthStats))
        .unwrap();
    assert!(changed);
    out.verify(goose_ir::verify::Phase::Bound).unwrap();
    let LogicalPlan::Project { input, .. } = &out else {
        panic!()
    };
    let LogicalPlan::Filter { predicate, .. } = input.as_ref() else {
        panic!()
    };
    let Expr::BinaryExpr { op, right, .. } = predicate else {
        panic!()
    };
    assert_eq!(*op, BinaryOp::Eq);
    assert!(matches!(
        right.as_ref(),
        Expr::Literal(goose_ir::ScalarValue::Int32(0))
    ));
}

#[test]
fn full_optimizer_prunes_the_raw_column_after_length_pushdown() {
    let schema = hits_schema();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("hits", schema.clone()));
    let url = col_ref(&schema.fields[1]);
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(url.clone(), BinaryOp::NotEq, lit("")),
    };
    let agg = agg_plan(
        filter,
        Some(col_ref(&schema.fields[0])),
        vec![avg(length(url))],
    );
    let plan = project_identity(agg);
    let out = goose_optimizer::Optimizer::new()
        .optimize_with_stats(plan, Some(&LengthStats))
        .unwrap();
    out.verify(goose_ir::verify::Phase::Bound).unwrap();
    let scan = find_scan(&out).unwrap();
    assert_eq!(scan.projection, Some(vec![0]));
    assert_eq!(scan.length_projections.len(), 1);
    assert_eq!(scan.length_projections[0].column, 1);
    assert_eq!(scan.length_projections[0].kind, goose_ir::LengthKind::Char);
    assert!(scan.filters.is_empty());
}

#[test]
fn scan_filter_without_enclosing_filter_blocks_rewrite() {
    let schema = hits_schema();
    let mut scan = TableScanSpec::new("hits", schema.clone());
    let url = col_ref(&schema.fields[1]);
    scan.filters
        .push(binary(url.clone(), BinaryOp::NotEq, lit("")));
    let plan = LogicalPlan::Project {
        input: Box::new(LogicalPlan::TableScan(scan)),
        exprs: vec![length(url)],
        schema: Schema::new(vec![Field::new("l", DataType::Int32, true)]),
    };
    let (out, changed) = LengthPushdown
        .optimize_with_stats(plan, Some(&LengthStats))
        .unwrap();
    assert!(!changed);
    let scan = find_scan(&out).unwrap();
    assert_eq!(scan.filters.len(), 1);
    assert!(scan.length_projections.is_empty());
}

#[test]
fn q27_with_pushed_scan_filter_still_rewrites_when_filter_is_covered() {
    let schema = hits_schema();
    let mut scan = TableScanSpec::new("hits", schema.clone());
    let url = col_ref(&schema.fields[1]);
    let predicate = binary(url.clone(), BinaryOp::NotEq, lit(""));
    scan.filters.push(predicate.clone());
    let filter = LogicalPlan::Filter {
        input: Box::new(LogicalPlan::TableScan(scan)),
        predicate,
    };
    let agg = agg_plan(
        filter,
        Some(col_ref(&schema.fields[0])),
        vec![avg(length(url))],
    );
    let plan = project_identity(agg);
    let (out, changed) = LengthPushdown
        .optimize_with_stats(plan, Some(&LengthStats))
        .unwrap();
    assert!(changed);
    let scan = find_scan(&out).unwrap();
    assert_eq!(scan.length_projections.len(), 1);
    assert!(scan.filters.is_empty());
}
