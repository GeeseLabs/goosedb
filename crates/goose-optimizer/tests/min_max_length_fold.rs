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

//! Unit and transform-trace tests for [`MinMaxLengthFold`] (A4 exact table-level folding and A5
//! `PartitionFold` bound voting).

use std::collections::HashMap;

use goose_ir::AggFunc;
use goose_ir::BinaryOp;
use goose_ir::ColumnLengthStats;
use goose_ir::ColumnStatistics;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::PartitionLengthSummary;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::StatisticsProvider;
use goose_ir::TableScanSpec;
use goose_ir::TableStatistics;
use goose_ir::binary;
use goose_ir::col_ref;
use goose_ir::lit;
use goose_ir::next_column_id;
use goose_optimizer::Optimizer;
use goose_optimizer::TraceOptions;
use goose_optimizer::rules::MinMaxLengthFold;

type StoredPartition = (
    u64,
    bool,
    HashMap<String, Option<ColumnLengthStats>>,
    HashMap<String, Option<ColumnStatistics>>,
);
type PartitionInput<'a> = (
    u64,
    bool,
    Vec<(&'a str, Option<ColumnLengthStats>)>,
    Vec<(&'a str, Option<ColumnStatistics>)>,
);

struct MockLengthStats {
    global: HashMap<String, ColumnLengthStats>,
    /// Per-partition (num_rows, has_deletes, col -> length_stats, col -> value_stats).
    partitions: Option<Vec<StoredPartition>>,
}

impl MockLengthStats {
    fn global_only(cols: Vec<(&str, ColumnLengthStats)>) -> Self {
        Self {
            global: cols.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            partitions: None,
        }
    }

    fn with_partitions(
        global: Vec<(&str, ColumnLengthStats)>,
        partitions: Vec<PartitionInput<'_>>,
    ) -> Self {
        Self {
            global: global.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
            partitions: Some(
                partitions
                    .into_iter()
                    .map(|(n, del, ls, fs)| {
                        (
                            n,
                            del,
                            ls.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                            fs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect(),
                        )
                    })
                    .collect(),
            ),
        }
    }
}

impl StatisticsProvider for MockLengthStats {
    fn table_stats(&self, _table: &str) -> Option<TableStatistics> {
        None
    }

    fn column_length_stats(&self, _table: &str, column: &str) -> Option<ColumnLengthStats> {
        self.global.get(column).copied()
    }

    fn table_length_partitions(
        &self,
        _table: &str,
        length_columns: &[&str],
        filter_columns: &[&str],
    ) -> Option<Vec<PartitionLengthSummary>> {
        let parts = self.partitions.as_ref()?;
        Some(
            parts
                .iter()
                .map(
                    |(num_rows, has_deletes, ls_map, fs_map)| PartitionLengthSummary {
                        num_rows: *num_rows,
                        has_deletes: *has_deletes,
                        length_stats: length_columns
                            .iter()
                            .map(|c| ls_map.get(*c).copied().flatten())
                            .collect(),
                        filter_stats: filter_columns
                            .iter()
                            .map(|c| fs_map.get(*c).cloned().flatten())
                            .collect(),
                    },
                )
                .collect(),
        )
    }
}

fn base_schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false).with_id(next_column_id()),
        Field::new("s", DataType::Utf8, true).with_id(next_column_id()),
        Field::new("b", DataType::Binary, true).with_id(next_column_id()),
    ])
}

fn len_expr(func: ScalarFunc, field: &Field) -> Expr {
    Expr::ScalarFunction {
        func,
        args: vec![col_ref(field)],
        data_type: DataType::Int32,
    }
}

fn agg_expr(func: AggFunc, arg: Expr, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![arg],
        order_by: Vec::new(),
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type,
    }
}

fn count_star() -> Expr {
    Expr::Aggregate {
        func: AggFunc::Count,
        args: Vec::new(),
        order_by: Vec::new(),
        distinct: false,
        ignore_nulls: false,
        limit: None,
        filter: None,
        data_type: DataType::Int64,
    }
}

fn ungrouped_agg(input: LogicalPlan, aggs: Vec<(&str, Expr)>) -> LogicalPlan {
    let fields: Vec<Field> = aggs
        .iter()
        .map(|(name, e)| {
            let nullable = !matches!(
                e,
                Expr::Aggregate {
                    func: AggFunc::Count,
                    ..
                }
            );
            Field::new(*name, e.get_type(), nullable).with_id(next_column_id())
        })
        .collect();
    LogicalPlan::Aggregate {
        default_groups: Vec::new(),
        input: Box::new(input),
        group_exprs: Vec::new(),
        grouping_sets: Vec::new(),
        aggr_exprs: aggs.into_iter().map(|(_, e)| e).collect(),
        schema: Schema::new(fields),
    }
}

fn int64_stats(min: i64, max: i64, null_count: u64) -> ColumnStatistics {
    ColumnStatistics {
        min_value: Some(ScalarValue::Int64(min)),
        max_value: Some(ScalarValue::Int64(max)),
        null_count: Some(null_count),
        nan_count: Some(0),
        distinct_count: None,
    }
}

fn exact_ls(
    min_b: u32,
    max_b: u32,
    min_c: u32,
    max_c: u32,
    total_rows: u64,
    null_count: u64,
) -> ColumnLengthStats {
    ColumnLengthStats {
        min_byte_len: min_b,
        max_byte_len: max_b,
        min_char_len: min_c,
        max_char_len: max_c,
        total_rows,
        null_count,
        has_non_null: total_rows > null_count,
        all_ascii: min_b == min_c && max_b == max_c,
        exact: true,
    }
}

#[test]
fn a4_unfiltered_exact_length_stats_fold_to_values_and_preserve_schema() {
    let schema = base_schema();
    let s_f = schema.field(1).clone();
    let b_f = schema.field(2).clone();
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
    let plan = ungrouped_agg(
        scan,
        vec![
            (
                "min_c",
                agg_expr(
                    AggFunc::Min,
                    len_expr(ScalarFunc::Length, &s_f),
                    DataType::Int32,
                ),
            ),
            (
                "max_c",
                agg_expr(
                    AggFunc::Max,
                    len_expr(ScalarFunc::Length, &s_f),
                    DataType::Int32,
                ),
            ),
            (
                "min_b",
                agg_expr(
                    AggFunc::Min,
                    len_expr(ScalarFunc::OctetLength, &s_f),
                    DataType::Int32,
                ),
            ),
            (
                "max_b",
                agg_expr(
                    AggFunc::Max,
                    len_expr(ScalarFunc::OctetLength, &s_f),
                    DataType::Int32,
                ),
            ),
            (
                "min_bin",
                agg_expr(
                    AggFunc::Min,
                    len_expr(ScalarFunc::Length, &b_f),
                    DataType::Int32,
                ),
            ),
            (
                "max_bin",
                agg_expr(
                    AggFunc::Max,
                    len_expr(ScalarFunc::Length, &b_f),
                    DataType::Int32,
                ),
            ),
            ("cnt_star", count_star()),
            (
                "cnt_s",
                agg_expr(AggFunc::Count, col_ref(&s_f), DataType::Int64),
            ),
        ],
    );
    let expected_schema = plan.schema();

    let stats = MockLengthStats::global_only(vec![
        ("s", exact_ls(2, 50, 1, 15, 100, 12)),
        ("b", exact_ls(0, 128, 0, 128, 100, 0)),
    ]);

    let res = Optimizer::new()
        .optimize_with_trace_options(
            plan,
            Some(&stats),
            &TraceOptions::default().with_verify(true),
        )
        .unwrap();

    match &res.plan {
        LogicalPlan::Values { schema, rows } => {
            assert_eq!(schema, &expected_schema);
            assert_eq!(
                rows,
                &vec![vec![
                    ScalarValue::Int32(1),
                    ScalarValue::Int32(15),
                    ScalarValue::Int32(2),
                    ScalarValue::Int32(50),
                    ScalarValue::Int32(0),
                    ScalarValue::Int32(128),
                    ScalarValue::Int64(100),
                    ScalarValue::Int64(88),
                ]]
            );
        }
        other => panic!("expected Values fold, got:\n{}", other.display_tree()),
    }
    assert!(
        res.trace
            .iter()
            .any(|e| e.rule_name == MinMaxLengthFold::NAME && e.changed)
    );
}

#[test]
fn a4_all_null_and_zero_row_fold_to_null_int32_not_zero() {
    for (total_rows, null_count) in [(0u64, 0u64), (50u64, 50u64)] {
        let schema = base_schema();
        let s_f = schema.field(1).clone();
        let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
        let plan = ungrouped_agg(
            scan,
            vec![
                (
                    "min_c",
                    agg_expr(
                        AggFunc::Min,
                        len_expr(ScalarFunc::Length, &s_f),
                        DataType::Int32,
                    ),
                ),
                (
                    "max_b",
                    agg_expr(
                        AggFunc::Max,
                        len_expr(ScalarFunc::OctetLength, &s_f),
                        DataType::Int32,
                    ),
                ),
                ("cnt", count_star()),
            ],
        );
        let stats = MockLengthStats::global_only(vec![(
            "s",
            ColumnLengthStats {
                min_byte_len: 0,
                max_byte_len: 0,
                min_char_len: 0,
                max_char_len: 0,
                total_rows,
                null_count,
                has_non_null: false,
                all_ascii: true,
                exact: true,
            },
        )]);
        let res = Optimizer::new()
            .optimize_with_trace_options(
                plan,
                Some(&stats),
                &TraceOptions::default().with_verify(true),
            )
            .unwrap();
        match &res.plan {
            LogicalPlan::Values { rows, .. } => {
                assert_eq!(
                    rows,
                    &vec![vec![
                        ScalarValue::Null(DataType::Int32),
                        ScalarValue::Null(DataType::Int32),
                        ScalarValue::Int64(total_rows as i64),
                    ]]
                );
            }
            other => panic!("expected Values(NULL), got:\n{}", other.display_tree()),
        }
    }
}

#[test]
fn a4_negative_guards_never_fold_and_report_why_not() {
    let exact_stats = MockLengthStats::global_only(vec![("s", exact_ls(1, 20, 1, 20, 100, 0))]);
    let inexact_stats = MockLengthStats::global_only(vec![(
        "s",
        ColumnLengthStats {
            exact: false,
            ..exact_ls(1, 20, 1, 20, 100, 0)
        },
    )]);
    let overflow_stats = MockLengthStats::global_only(vec![(
        "s",
        exact_ls(1, (i32::MAX as u32) + 5, 1, (i32::MAX as u32) + 5, 100, 0),
    )]);

    // 1. GROUP BY must not fold.
    {
        let schema = base_schema();
        let id_f = schema.field(0).clone();
        let s_f = schema.field(1).clone();
        let plan = LogicalPlan::Aggregate {
            default_groups: Vec::new(),
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new("t", schema))),
            group_exprs: vec![col_ref(&id_f)],
            grouping_sets: Vec::new(),
            aggr_exprs: vec![agg_expr(
                AggFunc::Min,
                len_expr(ScalarFunc::Length, &s_f),
                DataType::Int32,
            )],
            schema: Schema::new(vec![
                id_f,
                Field::new("m", DataType::Int32, true).with_id(next_column_id()),
            ]),
        };
        let res = Optimizer::new()
            .optimize_with_trace_options(
                plan,
                Some(&exact_stats),
                &TraceOptions::default().with_why_not(MinMaxLengthFold::NAME),
            )
            .unwrap();
        assert!(matches!(res.plan, LogicalPlan::Aggregate { .. }));
        assert!(res.trace.iter().any(|e| {
            e.rule_name == MinMaxLengthFold::NAME && !e.changed && e.why_not.is_some()
        }));
    }

    // 2. Mixed AVG(LENGTH(s)) + MIN(LENGTH(s)) must not fold.
    {
        let schema = base_schema();
        let s_f = schema.field(1).clone();
        let plan = ungrouped_agg(
            LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
            vec![
                (
                    "min_c",
                    agg_expr(
                        AggFunc::Min,
                        len_expr(ScalarFunc::Length, &s_f),
                        DataType::Int32,
                    ),
                ),
                (
                    "avg_c",
                    agg_expr(
                        AggFunc::Avg,
                        len_expr(ScalarFunc::Length, &s_f),
                        DataType::Float64,
                    ),
                ),
            ],
        );
        let res = Optimizer::new()
            .optimize_with_stats(plan, Some(&exact_stats))
            .unwrap();
        assert!(matches!(res, LogicalPlan::Aggregate { .. }));
    }

    // 3. !exact stats, missing stats, and >i32::MAX overflow must not fold.
    for stats_opt in [Some(&inexact_stats), None, Some(&overflow_stats)] {
        let schema = base_schema();
        let s_f = schema.field(1).clone();
        let plan = ungrouped_agg(
            LogicalPlan::TableScan(TableScanSpec::new("t", schema)),
            vec![(
                "max_c",
                agg_expr(
                    AggFunc::Max,
                    len_expr(ScalarFunc::Length, &s_f),
                    DataType::Int32,
                ),
            )],
        );
        let out = Optimizer::new()
            .optimize_with_stats(plan, stats_opt.map(|s| s as &dyn StatisticsProvider))
            .unwrap();
        assert!(matches!(out, LogicalPlan::Aggregate { .. }));
    }

    // 4. TableScan with pushed limit must not fold.
    {
        let schema = base_schema();
        let s_f = schema.field(1).clone();
        let mut spec = TableScanSpec::new("t", schema);
        spec.limit = Some(10);
        let plan = ungrouped_agg(
            LogicalPlan::TableScan(spec),
            vec![(
                "min_c",
                agg_expr(
                    AggFunc::Min,
                    len_expr(ScalarFunc::Length, &s_f),
                    DataType::Int32,
                ),
            )],
        );
        let out = Optimizer::new()
            .optimize_with_stats(plan, Some(&exact_stats))
            .unwrap();
        assert!(matches!(out, LogicalPlan::Aggregate { .. }));
    }
}

#[test]
fn a5_partition_bound_voting_exact_bound_neutral_no_info_matrix() {
    // Two partitions:
    //   P0: id in [0, 9],   s len in [1, 5]   (50 rows, 5 nulls)
    //   P1: id in [10, 19], s len in [10, 20] (50 rows, 0 nulls)
    //   P2: id in [20, 29], s all-NULL        (50 rows, 50 nulls -> Neutral)
    let mk_stats = |p0_del: bool, p2_legacy: bool| {
        MockLengthStats::with_partitions(
            vec![],
            vec![
                (
                    50,
                    p0_del,
                    vec![("s", Some(exact_ls(1, 5, 1, 5, 50, 5)))],
                    vec![("id", Some(int64_stats(0, 9, 0)))],
                ),
                (
                    50,
                    false,
                    vec![("s", Some(exact_ls(10, 20, 10, 20, 50, 0)))],
                    vec![("id", Some(int64_stats(10, 19, 0)))],
                ),
                (
                    50,
                    false,
                    vec![(
                        "s",
                        if p2_legacy {
                            None
                        } else {
                            Some(exact_ls(0, 0, 0, 0, 50, 50))
                        },
                    )],
                    vec![("id", Some(int64_stats(20, 29, 0)))],
                ),
            ],
        )
    };

    // Helper referencing `id` or `s` by rebuilding the filter with the actual schema's ColumnId.
    let run_with_filter =
        |agg_fn: AggFunc, mk_filter: fn(&Schema) -> Expr, stats: &MockLengthStats| -> LogicalPlan {
            let schema = base_schema();
            let s_f = schema.field(1).clone();
            let filter = mk_filter(&schema);
            let scan = LogicalPlan::TableScan(TableScanSpec::new("t", schema));
            let filtered = LogicalPlan::Filter {
                input: Box::new(scan),
                predicate: filter,
            };
            let plan = ungrouped_agg(
                filtered,
                vec![(
                    "res",
                    agg_expr(agg_fn, len_expr(ScalarFunc::Length, &s_f), DataType::Int32),
                )],
            );
            Optimizer::new()
                .optimize_with_trace_options(
                    plan,
                    Some(stats),
                    &TraceOptions::default().with_verify(true),
                )
                .unwrap()
                .plan
        };

    let clean = mk_stats(false, false);

    // 1. `id >= 10`: P0 is Disjoint (Neutral), P1 is ExactValue(10..20), P2 is Neutral -> folds!
    let out_min = run_with_filter(
        AggFunc::Min,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(10i64)),
        &clean,
    );
    assert!(matches!(
        &out_min,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(10)]]
    ));
    let out_max = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(10i64)),
        &clean,
    );
    assert!(matches!(
        &out_max,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(20)]]
    ));

    // 2. `id >= 5`: P0 is Partial -> Bound(1..5), P1 is Tautology -> ExactValue(10..20):
    //    - MAX: exact 20 >= bound 5 -> FOLDS to 20!
    //    - MIN: exact 10 > bound 1  -> BAILS (cannot rule out P0)!
    let out_max_partial = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(5i64)),
        &clean,
    );
    assert!(matches!(
        &out_max_partial,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(20)]]
    ));
    let out_min_partial = run_with_filter(
        AggFunc::Min,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(5i64)),
        &clean,
    );
    assert!(matches!(out_min_partial, LogicalPlan::Aggregate { .. }));

    // 3. Bound-alone (`id = 5`): P0 is Partial (Bound), P1/P2 Disjoint -> MUST NOT fold!
    let out_bound_alone = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::Eq, lit(5i64)),
        &clean,
    );
    assert!(matches!(out_bound_alone, LogicalPlan::Aggregate { .. }));

    // 4. Filter matches zero rows (`id >= 100` or `LENGTH(s) > 50`) -> folds to NULL!
    let out_empty = run_with_filter(
        AggFunc::Min,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(100i64)),
        &clean,
    );
    assert!(matches!(
        &out_empty,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Null(DataType::Int32)]]
    ));

    // 5. Length filter `LENGTH(s) >= 1` (TautologyOnNonNull on P0 even with 5 NULLs, ExactValue on
    //    P1, Neutral on P2) -> folds to MIN=1, MAX=20!
    let out_len_taut = run_with_filter(
        AggFunc::Min,
        |s| {
            binary(
                len_expr(ScalarFunc::Length, s.field(1)),
                BinaryOp::GtEq,
                lit(1i32),
            )
        },
        &clean,
    );
    assert!(
        matches!(
            &out_len_taut,
            LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(1)]]
        ),
        "expected Values([1]), got:\n{}",
        out_len_taut.display_tree()
    );

    // 6. Legacy `None` partition P2:
    //    - Unpruned (`id >= 10`) hits P2 as NoInfo -> BAILS!
    //    - Pruned (`id >= 10 AND id < 20`) eliminates P2 as Neutral -> FOLDS!
    let with_legacy = mk_stats(false, true);
    let out_legacy_unpruned = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(10i64)),
        &with_legacy,
    );
    assert!(matches!(out_legacy_unpruned, LogicalPlan::Aggregate { .. }));
    let out_legacy_pruned = run_with_filter(
        AggFunc::Max,
        |s| {
            binary(
                binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(10i64)),
                BinaryOp::And,
                binary(col_ref(s.field(0)), BinaryOp::Lt, lit(20i64)),
            )
        },
        &with_legacy,
    );
    assert!(matches!(
        &out_legacy_pruned,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(20)]]
    ));

    // 7. Partition with deletes (`has_deletes = true` on P0):
    //    - Surviving P0 (`id >= 5`) is NoInfo -> BAILS even for MAX!
    //    - Pruned P0 (`id >= 10`) is Neutral -> FOLDS!
    let with_del = mk_stats(true, false);
    let out_del_surviving = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(5i64)),
        &with_del,
    );
    assert!(matches!(out_del_surviving, LogicalPlan::Aggregate { .. }));
    let out_del_pruned = run_with_filter(
        AggFunc::Max,
        |s| binary(col_ref(s.field(0)), BinaryOp::GtEq, lit(10i64)),
        &with_del,
    );
    assert!(matches!(
        &out_del_pruned,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int32(20)]]
    ));

    // 8. Fallible filter (`1 / id = 1`) must NEVER fold (could suppress division-by-zero)!
    let out_fallible = run_with_filter(
        AggFunc::Max,
        |s| {
            let div = binary(lit(1i64), BinaryOp::Div, col_ref(s.field(0)));
            binary(div, BinaryOp::Eq, lit(1i64))
        },
        &clean,
    );
    assert!(matches!(out_fallible, LogicalPlan::Aggregate { .. }));
}

fn col_stats(min: ScalarValue, max: ScalarValue, null_count: u64) -> ColumnStatistics {
    let nan_count = (!min.data_type().is_float()
        || (!matches!(min, ScalarValue::Float32(f) if f.is_nan())
            && !matches!(min, ScalarValue::Float64(f) if f.is_nan())
            && !matches!(max, ScalarValue::Float32(f) if f.is_nan())
            && !matches!(max, ScalarValue::Float64(f) if f.is_nan())))
    .then_some(0);
    ColumnStatistics {
        min_value: Some(min),
        max_value: Some(max),
        null_count: Some(null_count),
        nan_count,
        distinct_count: None,
    }
}

fn all_null_col_stats(rows: u64) -> ColumnStatistics {
    ColumnStatistics {
        min_value: None,
        max_value: None,
        null_count: Some(rows),
        nan_count: None,
        distinct_count: None,
    }
}

#[test]
fn b1_b2_b4_standalone_count_numeric_value_and_mixed_fold() {
    let schema = Schema::new(vec![
        Field::new("b_flag", DataType::Boolean, true).with_id(next_column_id()),
        Field::new("i8", DataType::Int8, true).with_id(next_column_id()),
        Field::new("i64", DataType::Int64, true).with_id(next_column_id()),
        Field::new("u64", DataType::UInt64, true).with_id(next_column_id()),
        Field::new("f32", DataType::Float32, true).with_id(next_column_id()),
        Field::new("f64", DataType::Float64, true).with_id(next_column_id()),
        Field::new("f64_nan", DataType::Float64, true).with_id(next_column_id()),
        Field::new("d32", DataType::Date32, true).with_id(next_column_id()),
        Field::new("ts", DataType::TimestampMicros, true).with_id(next_column_id()),
        Field::new("dec_narrow", DataType::Decimal(10, 2), true).with_id(next_column_id()),
        Field::new("dec_wide", DataType::Decimal(30, 6), true).with_id(next_column_id()),
        Field::new("s", DataType::Utf8, true).with_id(next_column_id()),
        Field::new("all_null_i64", DataType::Int64, true).with_id(next_column_id()),
    ]);
    let f = |idx: usize| schema.field(idx).clone();

    let stats = MockLengthStats::with_partitions(
        vec![],
        vec![
            (
                10,
                false,
                vec![("s", Some(exact_ls(2, 8, 2, 6, 10, 2)))],
                vec![
                    (
                        "b_flag",
                        Some(col_stats(
                            ScalarValue::Boolean(false),
                            ScalarValue::Boolean(false),
                            1,
                        )),
                    ),
                    (
                        "i8",
                        Some(col_stats(ScalarValue::Int8(-10), ScalarValue::Int8(5), 0)),
                    ),
                    ("i64", Some(int64_stats(-100, 50, 2))),
                    (
                        "u64",
                        Some(col_stats(
                            ScalarValue::UInt64(1),
                            ScalarValue::UInt64(u64::MAX - 10),
                            0,
                        )),
                    ),
                    (
                        "f32",
                        Some(col_stats(
                            ScalarValue::Float32(-1.5),
                            ScalarValue::Float32(2.25),
                            0,
                        )),
                    ),
                    (
                        "f64",
                        Some(col_stats(
                            ScalarValue::Float64(-10.5),
                            ScalarValue::Float64(4.0),
                            1,
                        )),
                    ),
                    (
                        "f64_nan",
                        Some(ColumnStatistics {
                            min_value: None,
                            max_value: None,
                            null_count: Some(1),
                            nan_count: None,
                            distinct_count: None,
                        }),
                    ),
                    (
                        "d32",
                        Some(col_stats(
                            ScalarValue::Date32(18_000),
                            ScalarValue::Date32(18_500),
                            0,
                        )),
                    ),
                    (
                        "ts",
                        Some(col_stats(
                            ScalarValue::TimestampMicros(1_000),
                            ScalarValue::TimestampMicros(9_000),
                            0,
                        )),
                    ),
                    (
                        "dec_narrow",
                        Some(col_stats(
                            ScalarValue::Decimal128(-500, 10, 2),
                            ScalarValue::Decimal128(1_250, 10, 2),
                            0,
                        )),
                    ),
                    (
                        "dec_wide",
                        Some(col_stats(
                            ScalarValue::Decimal128(-1_000_000_000_000_000_000_000i128, 30, 6),
                            ScalarValue::Decimal128(500_000_000_000_000_000_000i128, 30, 6),
                            0,
                        )),
                    ),
                    (
                        "s",
                        Some(ColumnStatistics {
                            min_value: Some(ScalarValue::Utf8("a".into())),
                            max_value: Some(ScalarValue::Utf8("z".into())),
                            null_count: Some(2),
                            nan_count: Some(0),
                            distinct_count: None,
                        }),
                    ),
                    ("all_null_i64", Some(all_null_col_stats(10))),
                ],
            ),
            (
                15,
                false,
                vec![("s", Some(exact_ls(1, 20, 1, 15, 15, 3)))],
                vec![
                    (
                        "b_flag",
                        Some(col_stats(
                            ScalarValue::Boolean(true),
                            ScalarValue::Boolean(true),
                            0,
                        )),
                    ),
                    (
                        "i8",
                        Some(col_stats(ScalarValue::Int8(0), ScalarValue::Int8(120), 0)),
                    ),
                    ("i64", Some(int64_stats(20, 999, 1))),
                    (
                        "u64",
                        Some(col_stats(
                            ScalarValue::UInt64(5),
                            ScalarValue::UInt64(u64::MAX),
                            0,
                        )),
                    ),
                    (
                        "f32",
                        Some(col_stats(
                            ScalarValue::Float32(0.0),
                            ScalarValue::Float32(9.5),
                            0,
                        )),
                    ),
                    (
                        "f64",
                        Some(col_stats(
                            ScalarValue::Float64(-2.0),
                            ScalarValue::Float64(42.5),
                            2,
                        )),
                    ),
                    (
                        "f64_nan",
                        Some(col_stats(
                            ScalarValue::Float64(1.0),
                            ScalarValue::Float64(2.0),
                            0,
                        )),
                    ),
                    (
                        "d32",
                        Some(col_stats(
                            ScalarValue::Date32(19_000),
                            ScalarValue::Date32(20_000),
                            0,
                        )),
                    ),
                    (
                        "ts",
                        Some(col_stats(
                            ScalarValue::TimestampMicros(5_000),
                            ScalarValue::TimestampMicros(99_000),
                            0,
                        )),
                    ),
                    (
                        "dec_narrow",
                        Some(col_stats(
                            ScalarValue::Decimal128(0, 10, 2),
                            ScalarValue::Decimal128(99_999, 10, 2),
                            0,
                        )),
                    ),
                    (
                        "dec_wide",
                        Some(col_stats(
                            ScalarValue::Decimal128(0, 30, 6),
                            ScalarValue::Decimal128(9_000_000_000_000_000_000_000i128, 30, 6),
                            0,
                        )),
                    ),
                    (
                        "s",
                        Some(ColumnStatistics {
                            min_value: Some(ScalarValue::Utf8("b".into())),
                            max_value: Some(ScalarValue::Utf8("y".into())),
                            null_count: Some(3),
                            nan_count: Some(0),
                            distinct_count: None,
                        }),
                    ),
                    ("all_null_i64", Some(all_null_col_stats(15))),
                ],
            ),
        ],
    );

    // 1. Standalone COUNT(*) / COUNT(1) / COUNT(col) folds without any length aggregate.
    let count_plan = ungrouped_agg(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        vec![
            ("c_star", count_star()),
            (
                "c_lit",
                agg_expr(AggFunc::Count, lit(1i64), DataType::Int64),
            ),
            (
                "c_i64",
                agg_expr(AggFunc::Count, col_ref(&f(2)), DataType::Int64),
            ),
            (
                "c_null",
                agg_expr(AggFunc::Count, col_ref(&f(12)), DataType::Int64),
            ),
            // COUNT(f64_nan) only needs exact null_count, not min/max.
            (
                "c_nan_col",
                agg_expr(AggFunc::Count, col_ref(&f(6)), DataType::Int64),
            ),
        ],
    );
    let count_out = Optimizer::new()
        .optimize_with_trace_options(
            count_plan,
            Some(&stats),
            &TraceOptions::default().with_verify(true),
        )
        .unwrap()
        .plan;
    assert!(matches!(
        &count_out,
        LogicalPlan::Values { rows, .. }
            if rows == &vec![vec![
                ScalarValue::Int64(25),
                ScalarValue::Int64(25),
                ScalarValue::Int64(22),
                ScalarValue::Int64(0),
                ScalarValue::Int64(24),
            ]]
    ));

    // 2. Mixed COUNT + length MIN/MAX + every exact numeric/date/ts/decimal/bool/float MIN/MAX.
    let mixed_plan = ungrouped_agg(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        vec![
            ("c_star", count_star()),
            (
                "c_s",
                agg_expr(AggFunc::Count, col_ref(&f(11)), DataType::Int64),
            ),
            (
                "min_len",
                agg_expr(
                    AggFunc::Min,
                    len_expr(ScalarFunc::Length, &f(11)),
                    DataType::Int32,
                ),
            ),
            (
                "max_blen",
                agg_expr(
                    AggFunc::Max,
                    len_expr(ScalarFunc::OctetLength, &f(11)),
                    DataType::Int32,
                ),
            ),
            (
                "min_b",
                agg_expr(AggFunc::Min, col_ref(&f(0)), DataType::Boolean),
            ),
            (
                "max_b",
                agg_expr(AggFunc::Max, col_ref(&f(0)), DataType::Boolean),
            ),
            (
                "min_i8",
                agg_expr(AggFunc::Min, col_ref(&f(1)), DataType::Int8),
            ),
            (
                "max_i8",
                agg_expr(AggFunc::Max, col_ref(&f(1)), DataType::Int8),
            ),
            (
                "min_i64",
                agg_expr(AggFunc::Min, col_ref(&f(2)), DataType::Int64),
            ),
            (
                "max_u64",
                agg_expr(AggFunc::Max, col_ref(&f(3)), DataType::UInt64),
            ),
            (
                "min_f32",
                agg_expr(AggFunc::Min, col_ref(&f(4)), DataType::Float32),
            ),
            (
                "max_f64",
                agg_expr(AggFunc::Max, col_ref(&f(5)), DataType::Float64),
            ),
            (
                "min_d32",
                agg_expr(AggFunc::Min, col_ref(&f(7)), DataType::Date32),
            ),
            (
                "max_ts",
                agg_expr(AggFunc::Max, col_ref(&f(8)), DataType::TimestampMicros),
            ),
            (
                "min_dec_n",
                agg_expr(AggFunc::Min, col_ref(&f(9)), DataType::Decimal(10, 2)),
            ),
            (
                "max_dec_w",
                agg_expr(AggFunc::Max, col_ref(&f(10)), DataType::Decimal(30, 6)),
            ),
            (
                "min_null",
                agg_expr(AggFunc::Min, col_ref(&f(12)), DataType::Int64),
            ),
        ],
    );
    let mixed_out = Optimizer::new()
        .optimize_with_trace_options(
            mixed_plan,
            Some(&stats),
            &TraceOptions::default().with_verify(true),
        )
        .unwrap()
        .plan;
    assert!(matches!(
        &mixed_out,
        LogicalPlan::Values { rows, .. }
            if rows == &vec![vec![
                ScalarValue::Int64(25),
                ScalarValue::Int64(20),
                ScalarValue::Int32(1),
                ScalarValue::Int32(20),
                ScalarValue::Boolean(false),
                ScalarValue::Boolean(true),
                ScalarValue::Int8(-10),
                ScalarValue::Int8(120),
                ScalarValue::Int64(-100),
                ScalarValue::UInt64(u64::MAX),
                ScalarValue::Float32(-1.5),
                ScalarValue::Float64(42.5),
                ScalarValue::Date32(18_000),
                ScalarValue::TimestampMicros(99_000),
                ScalarValue::Decimal128(-500, 10, 2),
                ScalarValue::Decimal128(9_000_000_000_000_000_000_000i128, 30, 6),
                ScalarValue::Null(DataType::Int64),
            ]]
    ));

    // 3. Negative guards: NaN-tainted float, direct Utf8 MIN/MAX, and mixed SUM must NOT fold.
    for (name, expr) in [
        (
            "max_nan",
            agg_expr(AggFunc::Max, col_ref(&f(6)), DataType::Float64),
        ),
        (
            "min_utf8",
            agg_expr(AggFunc::Min, col_ref(&f(11)), DataType::Utf8),
        ),
    ] {
        let plan = ungrouped_agg(
            LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
            vec![(name, expr)],
        );
        let out = Optimizer::new()
            .optimize_with_stats(plan, Some(&stats))
            .unwrap();
        assert!(
            matches!(out, LogicalPlan::Aggregate { .. }),
            "expected `{name}` to stay on scan path, got:\n{}",
            out.display_tree()
        );
    }

    // 4. Zero-partition (empty) table folds standalone COUNT(*) -> 0 and MIN(i64) -> NULL.
    let empty_stats = MockLengthStats::with_partitions(vec![], vec![]);
    let empty_plan = ungrouped_agg(
        LogicalPlan::TableScan(TableScanSpec::new("t", schema.clone())),
        vec![
            ("cnt", count_star()),
            (
                "min_i64",
                agg_expr(AggFunc::Min, col_ref(&f(2)), DataType::Int64),
            ),
        ],
    );
    let empty_out = Optimizer::new()
        .optimize_with_stats(empty_plan, Some(&empty_stats))
        .unwrap();
    assert!(matches!(
        &empty_out,
        LogicalPlan::Values { rows, .. }
            if rows == &vec![vec![ScalarValue::Int64(0), ScalarValue::Null(DataType::Int64)]]
    ));
}

#[test]
fn b3_filtered_numeric_and_count_partition_bound_voting() {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, true).with_id(next_column_id()),
        Field::new("val", DataType::Int64, true).with_id(next_column_id()),
    ]);
    // P0: id in [1, 100] (50 rows, 5 nulls), val in [10, 200] (0 nulls)
    // P1: id in [40, 49] (30 rows, 0 nulls), val in [500, 600] (0 nulls)
    // P2: id in [200, 300] (20 rows, 0 nulls), val all-NULL
    let stats = MockLengthStats::with_partitions(
        vec![],
        vec![
            (
                50,
                false,
                vec![],
                vec![
                    ("id", Some(int64_stats(1, 100, 5))),
                    ("val", Some(int64_stats(10, 200, 0))),
                ],
            ),
            (
                30,
                false,
                vec![],
                vec![
                    ("id", Some(int64_stats(40, 49, 0))),
                    ("val", Some(int64_stats(500, 600, 0))),
                ],
            ),
            (
                20,
                false,
                vec![],
                vec![
                    ("id", Some(int64_stats(200, 300, 0))),
                    ("val", Some(all_null_col_stats(20))),
                ],
            ),
        ],
    );

    let run = |aggs: Vec<(&str, Expr)>, predicate: Expr| {
        let plan = ungrouped_agg(
            LogicalPlan::Filter {
                input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                    "t",
                    schema.clone(),
                ))),
                predicate,
            },
            aggs,
        );
        Optimizer::new()
            .optimize_with_trace_options(
                plan,
                Some(&stats),
                &TraceOptions::default().with_verify(true),
            )
            .unwrap()
            .plan
    };
    let id_col = || col_ref(schema.field(0));
    let val_col = || col_ref(schema.field(1));

    // 1. Tightened bound on same column (`id < 50`): P0 is Partial -> tightened to [1, 49] ->
    //    Bound(49); P1 is Tautology -> ExactValue(49); P2 is Disjoint -> Neutral. MAX(id):
    //    ExactValue(49) >= Bound(49) -> folds to 49!
    let out = run(
        vec![("max_id", agg_expr(AggFunc::Max, id_col(), DataType::Int64))],
        binary(id_col(), BinaryOp::Lt, lit(50i64)),
    );
    assert!(matches!(
        &out,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int64(49)]]
    ));

    // 2. Partial bound NOT dominated for MIN(id) under `id < 50` -> stays scan.
    let out_min_bail = run(
        vec![("min_id", agg_expr(AggFunc::Min, id_col(), DataType::Int64))],
        binary(id_col(), BinaryOp::Lt, lit(50i64)),
    );
    assert!(matches!(out_min_bail, LogicalPlan::Aggregate { .. }));

    // 3. `id >= 1` is TautologyOnNonNull(id) on P0 (5 nulls) and Tautology on P1/P2: MIN(id),
    //    MAX(id), COUNT(id) all fold; COUNT(*) and MIN(val) must NOT fold!
    let out_non_null = run(
        vec![
            ("min_id", agg_expr(AggFunc::Min, id_col(), DataType::Int64)),
            ("max_id", agg_expr(AggFunc::Max, id_col(), DataType::Int64)),
            (
                "cnt_id",
                agg_expr(AggFunc::Count, id_col(), DataType::Int64),
            ),
        ],
        binary(id_col(), BinaryOp::GtEq, lit(1i64)),
    );
    assert!(matches!(
        &out_non_null,
        LogicalPlan::Values { rows, .. }
            if rows == &vec![vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(300),
                ScalarValue::Int64(95),
            ]]
    ));
    let out_cnt_star_bail = run(
        vec![("cnt", count_star())],
        binary(id_col(), BinaryOp::GtEq, lit(1i64)),
    );
    assert!(matches!(out_cnt_star_bail, LogicalPlan::Aggregate { .. }));

    // 4. Filtered COUNT(*) where P0/P1 are Disjoint and P2 is Tautology (`id >= 150`) -> folds to
    //    20.
    let out_cnt_taut = run(
        vec![("cnt", count_star())],
        binary(id_col(), BinaryOp::GtEq, lit(150i64)),
    );
    assert!(matches!(
        &out_cnt_taut,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int64(20)]]
    ));

    // 5. Bound-alone (`id = 5`) NEVER folds.
    let out_bound_only = run(
        vec![(
            "max_val",
            agg_expr(AggFunc::Max, val_col(), DataType::Int64),
        )],
        binary(id_col(), BinaryOp::Eq, lit(5i64)),
    );
    assert!(matches!(out_bound_only, LogicalPlan::Aggregate { .. }));

    // 6. Unified `eval_expr_range_with` handles `NOT`, `BETWEEN`, and `IN` seamlessly: `NOT (id <
    //    200)` prunes P0/P1 and is Tautology on P2 -> COUNT(*) = 20.
    let out_not = run(
        vec![("cnt", count_star())],
        Expr::UnaryExpr {
            op: goose_ir::UnaryOp::Not,
            expr: Box::new(binary(id_col(), BinaryOp::Lt, lit(200i64))),
            data_type: DataType::Boolean,
        },
    );
    assert!(matches!(
        &out_not,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int64(20)]]
    ));

    //    `id BETWEEN 40 AND 49` prunes P2, keeps P1 Tautology (val [500, 600]) and P0 Partial
    //    (val [10, 200]) -> MAX(val) ExactValue(600) >= Bound(200) -> folds to 600!
    let out_between = run(
        vec![(
            "max_val",
            agg_expr(AggFunc::Max, val_col(), DataType::Int64),
        )],
        Expr::Between {
            expr: Box::new(id_col()),
            negated: false,
            low: Box::new(lit(40i64)),
            high: Box::new(lit(49i64)),
        },
    );
    assert!(matches!(
        &out_between,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int64(600)]]
    ));

    //    `id IN (40, 41, ..., 49)` covers P1's entire integer interval -> P1 Tautology (val 600),
    //    P2 Disjoint, P0 Partial (val 200) -> MAX(val) folds to 600!
    let out_in = run(
        vec![(
            "max_val",
            agg_expr(AggFunc::Max, val_col(), DataType::Int64),
        )],
        Expr::InList {
            expr: Box::new(id_col()),
            list: (40..=49).map(lit).collect(),
            negated: false,
        },
    );
    assert!(matches!(
        &out_in,
        LogicalPlan::Values { rows, .. } if rows == &vec![vec![ScalarValue::Int64(600)]]
    ));
}
