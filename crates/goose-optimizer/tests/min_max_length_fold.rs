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
