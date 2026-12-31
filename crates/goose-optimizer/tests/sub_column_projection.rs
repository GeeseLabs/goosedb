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

//! Positive and negative transform-trace tests and `why-not` diagnostics for
//! [`SubColumnProjection`].

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::ColumnProjection;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SortExpr;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::SubColumnProjection;

struct SubColumnStats {
    allow_byte_len: bool,
    allow_char_len: bool,
    allow_is_valid: bool,
}

impl SubColumnStats {
    fn all() -> Self {
        Self {
            allow_byte_len: true,
            allow_char_len: true,
            allow_is_valid: true,
        }
    }

    fn none() -> Self {
        Self {
            allow_byte_len: false,
            allow_char_len: false,
            allow_is_valid: false,
        }
    }
}

impl StatisticsProvider for SubColumnStats {
    fn table_stats(&self, _table: &str) -> Option<TableStatistics> {
        None
    }

    fn supports_sub_column_projection(
        &self,
        _table: &str,
        _column_idx: usize,
        projection: ColumnProjection,
    ) -> bool {
        match projection {
            ColumnProjection::Full => true,
            ColumnProjection::ByteLen => self.allow_byte_len,
            ColumnProjection::CharLen => self.allow_char_len,
            ColumnProjection::IsValid => self.allow_is_valid,
        }
    }
}

fn hits_scan() -> LogicalPlan {
    LogicalPlan::TableScan(TableScanSpec::new(
        "hits",
        Schema::new(vec![
            Field::new("UserID", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("URL", DataType::Utf8, true).with_id(ColumnId(2)),
            Field::new("SearchPhrase", DataType::Utf8, true).with_id(ColumnId(3)),
            Field::new("Referer", DataType::Utf8, true).with_id(ColumnId(4)),
            Field::new("Payload", DataType::Binary, true).with_id(ColumnId(5)),
        ]),
    ))
}

fn col_by_name(scan: &LogicalPlan, name: &str) -> Expr {
    let schema = scan.schema();
    let idx = schema.index_of(name).expect("column exists");
    col_ref(schema.field(idx))
}

fn length_expr(arg: Expr) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunc::Length,
        args: vec![arg],
        data_type: DataType::Int32,
    }
}

fn octet_length_expr(arg: Expr) -> Expr {
    Expr::ScalarFunction {
        func: ScalarFunc::OctetLength,
        args: vec![arg],
        data_type: DataType::Int32,
    }
}

#[test]
fn q27_avg_length_and_non_empty_shares_single_char_len_sub_column() {
    let scan = hits_scan();
    let url = col_by_name(&scan, "URL");
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(url.clone(), BinaryOp::NotEq, lit("")),
    };
    let plan = LogicalPlan::Aggregate {
        input: Box::new(filter),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        default_groups: Vec::new(),
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Avg,
            args: vec![length_expr(url)],
            order_by: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        }],
        schema: Schema::new(vec![
            Field::new("avg_len", DataType::Float64, true).with_id(ColumnId(10)),
        ]),
    };

    let options = TraceOptions::default()
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not(SubColumnProjection::NAME);
    let stats = SubColumnStats::all();
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&stats), &options)
        .expect("optimize");
    assert!(
        !result.has_verify_errors(),
        "verify error: {:?}",
        result.first_verify_error()
    );
    assert!(
        result
            .trace
            .iter()
            .any(|e| e.rule_name == SubColumnProjection::NAME && e.changed),
        "expected SubColumnProjection to fire:\n{}",
        result.render_trace(&options)
    );

    let tree = result.plan.display_tree();
    assert!(
        tree.contains("URL:CharLen"),
        "expected URL:CharLen in plan:\n{tree}"
    );
    assert!(
        !tree.contains("URL:ByteLen"),
        "expected empty test to share URL:CharLen without extra ByteLen:\n{tree}"
    );
    assert!(
        !tree.contains("LENGTH("),
        "expected LENGTH(URL) rewritten to derived column:\n{tree}"
    );
    assert!(
        tree.contains("URL:CharLen > 0"),
        "expected URL <> '' rewritten to URL:CharLen > 0:\n{tree}"
    );
    let snap_opts = TraceOptions::default()
        .with_verify(true)
        .with_why_not(SubColumnProjection::NAME);
    insta::assert_snapshot!("sub_column_q27_positive", result.render_trace(&snap_opts));
}

#[test]
fn q30_empty_test_only_lowers_to_byte_len() {
    let scan = hits_scan();
    let user_id = col_by_name(&scan, "UserID");
    let phrase = col_by_name(&scan, "SearchPhrase");
    let filter = LogicalPlan::Filter {
        input: Box::new(scan),
        predicate: binary(phrase, BinaryOp::NotEq, lit("")),
    };
    let plan = LogicalPlan::Aggregate {
        input: Box::new(filter),
        group_exprs: vec![user_id],
        grouping_sets: Vec::new(),
        default_groups: Vec::new(),
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Count,
            args: Vec::new(),
            order_by: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Int64,
        }],
        schema: Schema::new(vec![
            Field::new("UserID", DataType::Int64, false).with_id(ColumnId(1)),
            Field::new("cnt", DataType::Int64, false).with_id(ColumnId(11)),
        ]),
    };

    let options = TraceOptions::default().with_verify(true);
    let stats = SubColumnStats::all();
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&stats), &options)
        .expect("optimize");
    assert!(
        !result.has_verify_errors(),
        "verify error: {:?}",
        result.first_verify_error()
    );
    let tree = result.plan.display_tree();
    assert!(
        tree.contains("SearchPhrase:ByteLen"),
        "expected SearchPhrase:ByteLen in plan:\n{tree}"
    );
    assert!(
        !tree.contains("SearchPhrase:CharLen"),
        "expected ByteLen (not CharLen) for pure empty test:\n{tree}"
    );
    assert!(
        tree.contains("SearchPhrase:ByteLen > 0"),
        "expected SearchPhrase <> '' rewritten to SearchPhrase:ByteLen > 0:\n{tree}"
    );
}

#[test]
fn q28_negative_full_join_char_len_keeps_full_with_why_not() {
    let scan = hits_scan();
    let referer = col_by_name(&scan, "Referer");
    let stripped = Expr::ScalarFunction {
        func: ScalarFunc::Lower,
        args: vec![referer.clone()],
        data_type: DataType::Utf8,
    };
    let plan = LogicalPlan::Aggregate {
        input: Box::new(scan),
        group_exprs: vec![stripped],
        grouping_sets: Vec::new(),
        default_groups: Vec::new(),
        aggr_exprs: vec![Expr::Aggregate {
            func: AggFunc::Avg,
            args: vec![length_expr(referer)],
            order_by: Vec::new(),
            distinct: false,
            ignore_nulls: false,
            limit: None,
            filter: None,
            data_type: DataType::Float64,
        }],
        schema: Schema::new(vec![
            Field::new("ref_low", DataType::Utf8, true).with_id(ColumnId(12)),
            Field::new("avg_len", DataType::Float64, true).with_id(ColumnId(13)),
        ]),
    };

    let options = TraceOptions::default()
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not(SubColumnProjection::NAME);
    let stats = SubColumnStats::all();
    let result = Optimizer::new()
        .optimize_with_trace_options(plan, Some(&stats), &options)
        .expect("optimize");
    assert!(
        !result.has_verify_errors(),
        "verify error: {:?}",
        result.first_verify_error()
    );
    let entry = result
        .trace
        .iter()
        .find(|e| e.rule_name == SubColumnProjection::NAME)
        .expect("SubColumnProjection trace entry");
    assert!(!entry.changed, "Full join CharLen must not lower");
    assert!(
        entry
            .why_not
            .as_deref()
            .is_some_and(|w| w.contains("full payload required")),
        "unexpected why-not diagnostic: {:?}",
        entry.why_not
    );
    let tree = result.plan.display_tree();
    assert!(!tree.contains("Referer:CharLen"));
    assert!(tree.contains("LENGTH("));
    let snap_opts = TraceOptions::default()
        .with_verify(true)
        .with_why_not(SubColumnProjection::NAME);
    insta::assert_snapshot!("sub_column_q28_negative", result.render_trace(&snap_opts));
}

#[test]
fn negative_storage_opt_out_and_missing_stats_do_not_lower() {
    let make_plan = || {
        let scan = hits_scan();
        let url = col_by_name(&scan, "URL");
        LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![length_expr(url)],
            schema: Schema::new(vec![
                Field::new("len", DataType::Int32, true).with_id(ColumnId(20)),
            ]),
        }
    };

    let options = TraceOptions::default()
        .with_verify(true)
        .with_all_passes(true)
        .with_why_not(SubColumnProjection::NAME);

    // 1. Storage opts out (supports_sub_column_projection == false).
    let opt_out = SubColumnStats::none();
    let res_opt_out = Optimizer::new()
        .optimize_with_trace_options(make_plan(), Some(&opt_out), &options)
        .expect("optimize");
    assert!(!res_opt_out.has_verify_errors());
    assert!(
        !res_opt_out
            .trace
            .iter()
            .any(|e| e.rule_name == SubColumnProjection::NAME && e.changed)
    );
    assert!(!res_opt_out.plan.display_tree().contains("URL:CharLen"));

    // 2. No statistics provider at all.
    let res_none = Optimizer::new()
        .optimize_with_trace_options(make_plan(), None, &options)
        .expect("optimize");
    assert!(!res_none.has_verify_errors());
    let entry = res_none
        .trace
        .iter()
        .find(|e| e.rule_name == SubColumnProjection::NAME)
        .expect("trace entry");
    assert!(!entry.changed);
    assert!(
        entry
            .why_not
            .as_deref()
            .is_some_and(|w| w.contains("no catalog statistics provided")),
        "unexpected why-not: {:?}",
        entry.why_not
    );
}

#[test]
fn composite_expressions_filter_aggs_case_dual_len_binary_and_is_valid() {
    let stats = SubColumnStats::all();
    let options = TraceOptions::default().with_verify(true);

    // 1. Composite filter + projection: LENGTH(URL) + LENGTH(SearchPhrase) > 10
    {
        let scan = hits_scan();
        let url = col_by_name(&scan, "URL");
        let phrase = col_by_name(&scan, "SearchPhrase");
        let sum_len = binary(length_expr(url), BinaryOp::Add, length_expr(phrase));
        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: binary(sum_len.clone(), BinaryOp::Gt, lit(10i32)),
        };
        let plan = LogicalPlan::Project {
            input: Box::new(filter),
            exprs: vec![sum_len],
            schema: Schema::new(vec![
                Field::new("total", DataType::Int32, true).with_id(ColumnId(30)),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(plan, Some(&stats), &options)
            .expect("optimize");
        assert!(!res.has_verify_errors(), "{:?}", res.first_verify_error());
        let tree = res.plan.display_tree();
        assert!(tree.contains("URL:CharLen"), "{tree}");
        assert!(tree.contains("SearchPhrase:CharLen"), "{tree}");
        assert!(
            tree.contains("SearchPhrase:CharLen + URL:CharLen"),
            "{tree}"
        );
    }

    // 2. CASE + dual ByteLen & CharLen + Binary LENGTH -> ByteLen + IsValid
    {
        let scan = hits_scan();
        let url = col_by_name(&scan, "URL");
        let phrase = col_by_name(&scan, "SearchPhrase");
        let referer = col_by_name(&scan, "Referer");
        let payload = col_by_name(&scan, "Payload");
        let case_expr = Expr::Case {
            operand: None,
            when_then: vec![(
                binary(url.clone(), BinaryOp::NotEq, lit("")),
                length_expr(url.clone()),
            )],
            else_expr: Some(Box::new(lit(0i32))),
            data_type: DataType::Int32,
        };
        let plan = LogicalPlan::Project {
            input: Box::new(scan),
            exprs: vec![
                case_expr,
                octet_length_expr(url),
                Expr::IsNotNull(Box::new(phrase)),
                Expr::IsNull(Box::new(referer)),
                binary(
                    length_expr(payload.clone()),
                    BinaryOp::Add,
                    octet_length_expr(payload),
                ),
            ],
            schema: Schema::new(vec![
                Field::new("c1", DataType::Int32, true).with_id(ColumnId(40)),
                Field::new("c2", DataType::Int32, true).with_id(ColumnId(41)),
                Field::new("c3", DataType::Boolean, false).with_id(ColumnId(42)),
                Field::new("c4", DataType::Boolean, false).with_id(ColumnId(43)),
                Field::new("c5", DataType::Int32, true).with_id(ColumnId(44)),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(plan, Some(&stats), &options)
            .expect("optimize");
        assert!(!res.has_verify_errors(), "{:?}", res.first_verify_error());
        let tree = res.plan.display_tree();
        assert!(tree.contains("URL:ByteLen"), "{tree}");
        assert!(tree.contains("URL:CharLen"), "{tree}");
        assert!(tree.contains("SearchPhrase:IsValid"), "{tree}");
        assert!(tree.contains("Referer:IsValid"), "{tree}");
        assert!(tree.contains("Payload:ByteLen"), "{tree}");
        assert!(!tree.contains("Payload:CharLen"), "{tree}");
    }

    // 3. COUNT(*) FILTER (WHERE URL <> '') + ORDER BY LENGTH(SearchPhrase) LIMIT 5
    {
        let scan = hits_scan();
        let url = col_by_name(&scan, "URL");
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan),
            group_exprs: Vec::new(),
            grouping_sets: Vec::new(),
            default_groups: Vec::new(),
            aggr_exprs: vec![Expr::Aggregate {
                func: AggFunc::Count,
                args: Vec::new(),
                order_by: Vec::new(),
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: Some(Box::new(binary(url, BinaryOp::NotEq, lit("")))),
                data_type: DataType::Int64,
            }],
            schema: Schema::new(vec![
                Field::new("non_empty_cnt", DataType::Int64, false).with_id(ColumnId(50)),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(plan, Some(&stats), &options)
            .expect("optimize");
        assert!(!res.has_verify_errors(), "{:?}", res.first_verify_error());
        let tree = res.plan.display_tree();
        assert!(tree.contains("URL:ByteLen"), "{tree}");
        assert!(tree.contains("URL:ByteLen > 0"), "{tree}");
    }

    // 4. Transparent Limit + Sort above TableScan: SELECT UserID FROM hits ORDER BY LENGTH(URL)
    //    LIMIT 5
    {
        let scan = hits_scan();
        let user_id = col_by_name(&scan, "UserID");
        let url = col_by_name(&scan, "URL");
        let sort = LogicalPlan::Sort {
            input: Box::new(scan),
            exprs: vec![SortExpr {
                expr: length_expr(url),
                asc: false,
                nulls_first: false,
            }],
        };
        let limit = LogicalPlan::Limit {
            input: Box::new(sort),
            skip: 0,
            fetch: Some(5),
        };
        let plan = LogicalPlan::Project {
            input: Box::new(limit),
            exprs: vec![user_id],
            schema: Schema::new(vec![
                Field::new("UserID", DataType::Int64, false).with_id(ColumnId(1)),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(plan, Some(&stats), &options)
            .expect("optimize");
        assert!(!res.has_verify_errors(), "{:?}", res.first_verify_error());
        let tree = res.plan.display_tree();
        assert!(tree.contains("URL:CharLen"), "{tree}");
        assert!(!tree.contains("LENGTH("), "{tree}");
    }

    // 5. Binary empty test: Payload <> X'' -> Payload:ByteLen > 0
    {
        let scan = hits_scan();
        let payload = col_by_name(&scan, "Payload");
        let filter = LogicalPlan::Filter {
            input: Box::new(scan),
            predicate: binary(
                payload,
                BinaryOp::NotEq,
                Expr::Literal(ScalarValue::Binary(Vec::new())),
            ),
        };
        let plan = LogicalPlan::Aggregate {
            input: Box::new(filter),
            group_exprs: Vec::new(),
            grouping_sets: Vec::new(),
            default_groups: Vec::new(),
            aggr_exprs: vec![Expr::Aggregate {
                func: AggFunc::Count,
                args: Vec::new(),
                order_by: Vec::new(),
                distinct: false,
                ignore_nulls: false,
                limit: None,
                filter: None,
                data_type: DataType::Int64,
            }],
            schema: Schema::new(vec![
                Field::new("cnt", DataType::Int64, false).with_id(ColumnId(60)),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(plan, Some(&stats), &options)
            .expect("optimize");
        assert!(!res.has_verify_errors(), "{:?}", res.first_verify_error());
        let tree = res.plan.display_tree();
        assert!(tree.contains("Payload:ByteLen"), "{tree}");
        assert!(tree.contains("Payload:ByteLen > 0"), "{tree}");
    }
}
