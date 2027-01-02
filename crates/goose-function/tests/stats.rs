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

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_filters;
use goose_function::stats::planning_stats;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::domain::ObservedDomain;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;
use goose_ir::next_column_id;

#[test]
fn floating_row_groups_require_complete_nan_counts() {
    let dt = DataType::Float64;
    let f = Field::new("f", dt.clone(), true).with_id(next_column_id());
    let schema = Schema::new(vec![f.clone()]);
    let group = |nan_count| ColumnStats {
        min: Some(ScalarValue::Float64(-1.0)),
        max: Some(ScalarValue::Float64(1.0)),
        null_count: Some(0),
        nan_count,
    };
    let plan = |a, b| planning_stats([Some((4, a)), Some((4, b))].into_iter()).unwrap();
    let finite = group(Some(0));
    for predicate in [col_ref(&f).gt(lit(1.0f64)), col_ref(&f).gte(lit(2.0f64))] {
        let (_, d) = ProvenDomain::from_predicate(&predicate, &schema).unwrap();
        let excluded = |s| {
            ObservedDomain::from_stats(&dt, &s, 8)
                .intersect(&d.to_observed())
                .is_empty()
        };
        for n in [None, Some(2), Some(0)] {
            let stats = plan(finite.clone(), group(n));
            assert_eq!(stats.nan_count, n);
            assert_eq!(excluded(stats), n == Some(0));
            assert_eq!(
                can_prune_with_filters(
                    std::slice::from_ref(&predicate),
                    &schema,
                    &[Some(group(n))]
                ),
                n == Some(0)
            );
        }
        for n in [0, 4] {
            let special = ColumnStats {
                min: None,
                max: None,
                null_count: Some(4 - n),
                nan_count: Some(n),
            };
            assert_eq!(excluded(plan(special.clone(), special)), n == 0);
        }
    }
}

fn stats(
    min: Option<ScalarValue>,
    max: Option<ScalarValue>,
    null_count: Option<u64>,
    nan_count: Option<u64>,
) -> ColumnStats {
    ColumnStats {
        min,
        max,
        null_count,
        nan_count,
    }
}

fn combined(left: (u64, ColumnStats), right: (u64, ColumnStats)) -> ColumnStats {
    let report = planning_stats([Some(left), Some(right)].into_iter()).unwrap();
    ColumnStats::from_ir(&report)
}

#[test]
fn merged_planning_bounds_require_complete_non_null_ranges() {
    let int = |v: i64| Some(ScalarValue::Int64(v));
    let known = stats(int(-3), int(5), Some(1), Some(0));
    let wide = combined(
        (6, known.clone()),
        (6, stats(int(2), int(9), Some(4), Some(0))),
    );
    assert_eq!((wide.min, wide.max), (int(-3), int(9)));
    assert_eq!((wide.null_count, wide.nan_count), (Some(5), Some(0)));

    for other in [
        stats(None, None, None, None),
        stats(int(-9), None, Some(0), None),
        stats(None, int(7), Some(0), None),
    ] {
        for (left, right) in [(&known, &other), (&other, &known)] {
            let merged = combined((6, left.clone()), (6, right.clone()));
            assert_eq!((merged.min, merged.max), (None, None), "{other:?}");
            assert_eq!(merged.nan_count, None);
            assert_eq!(merged.null_count, other.null_count.map(|n| n + 1));
        }
    }
    let full = stats(int(0), int(0), Some(u64::MAX), Some(u64::MAX));
    let one = stats(int(0), int(0), Some(1), Some(1));
    let merged = combined((2, full.clone()), (2, one.clone()));
    assert_eq!((merged.null_count, merged.nan_count), (None, None));
    assert!(planning_stats([Some((u64::MAX, full)), Some((1, one))].into_iter()).is_none());
}

/// Merges random units and checks the result against the rows they describe.
#[test]
fn merged_float_statistics_never_exclude_a_row() {
    fn sweep<T: Copy + Into<ScalarValue>>(dt: &DataType, lanes: &[T]) {
        let column = Field::new("f", dt.clone(), true);
        let schema = Schema::new(vec![column]);
        let is_nan = |v: &ScalarValue| match v {
            ScalarValue::Float32(v) => v.is_nan(),
            ScalarValue::Float64(v) => v.is_nan(),
            _ => false,
        };
        let units: Vec<Vec<ScalarValue>> = (0..1usize << lanes.len())
            .map(|bits| {
                let kept = (0..lanes.len()).filter(|i| bits >> i & 1 == 1);
                kept.map(|i| lanes[i].into()).collect()
            })
            .collect();
        // Writers may leave NaN out of the bounds, keep it in them, or not count it.
        let describe = |rows: &[ScalarValue], nan_in_bounds: bool, counted: bool| {
            let kept = || rows.iter().filter(|v| nan_in_bounds || !is_nan(v)).cloned();
            let nans = rows.iter().filter(|v| is_nan(v)).count() as u64;
            stats(kept().min(), kept().max(), Some(0), counted.then_some(nans))
        };
        for left in &units {
            for right in &units {
                for style in 0..16u8 {
                    let flag = |bit: u8| style >> bit & 1 == 1;
                    let merged = combined(
                        (left.len() as u64, describe(left, flag(0), flag(1))),
                        (right.len() as u64, describe(right, flag(2), flag(3))),
                    );
                    assert!(merged.min.as_ref().is_none_or(|v| !is_nan(v)), "{merged:?}");
                    assert!(merged.max.as_ref().is_none_or(|v| !is_nan(v)), "{merged:?}");
                    let group = [Some(merged.clone())];
                    for row in left.iter().chain(right) {
                        for predicate in [
                            col("f").eq(lit(row.clone())),
                            col("f").gte(lit(row.clone())),
                            col("f").lte(lit(row.clone())),
                        ] {
                            assert!(
                                !can_prune_with_filters(&[predicate], &schema, &group),
                                "{row:?} is hidden by {merged:?}"
                            );
                        }
                    }
                }
            }
        }
    }
    sweep(&DataType::Float64, &[-1.0f64, 2.0, f64::INFINITY, f64::NAN]);
    sweep(
        &DataType::Float32,
        &[-1.0f32, 2.0, f32::NEG_INFINITY, f32::NAN],
    );
}

#[test]
fn a_known_nan_count_lets_float_bounds_prune() {
    let float = |v: f64| Some(ScalarValue::Float64(v));
    let schema = Schema::new(vec![Field::new("f", DataType::Float64, true)]);
    let above = [col("f").gt(lit(5.0f64))];
    let below = [col("f").lt(lit(-5.0f64))];
    let nan = [col("f").eq(lit(f64::NAN))];
    let prunes = |stats: ColumnStats| {
        [&above, &below, &nan].map(|p| can_prune_with_filters(p, &schema, &[Some(stats.clone())]))
    };
    let complete = stats(float(-1.0), float(1.0), Some(0), Some(0));
    assert_eq!(prunes(complete.clone()), [true, true, true]);
    // NaN orders above every number.
    assert_eq!(
        prunes(stats(float(-1.0), float(1.0), Some(0), Some(2))),
        [false, true, false]
    );
    assert_eq!(
        prunes(stats(float(-1.0), float(1.0), Some(0), None)),
        [false, true, false]
    );
    // One missing end leaves the other usable.
    assert_eq!(
        prunes(stats(float(-1.0), None, Some(0), Some(0))),
        [false, true, true]
    );
    assert_eq!(
        prunes(stats(None, float(1.0), Some(0), Some(0))),
        [true, false, true]
    );
    // A NaN bound contradicts a zero count.
    assert_eq!(
        prunes(stats(float(-1.0), float(f64::NAN), Some(0), Some(0))),
        [false, true, false]
    );
    assert_eq!(
        prunes(stats(float(f64::NAN), float(f64::NAN), Some(0), None)),
        [false; 3]
    );
    assert_eq!(
        prunes(combined((4, complete.clone()), (4, complete))),
        [true, true, true]
    );

    // An exact finite float constant carries nan_count = Some(0) and prunes both sides and NaN;
    // an exact NaN constant keeps nan_count unknown and never prunes NaN or > 5.0.
    assert_eq!(
        prunes(ColumnStats::exact(ScalarValue::Float64(1.0))),
        [true, true, true]
    );
    assert_eq!(
        prunes(ColumnStats::exact(ScalarValue::Float64(f64::NAN))),
        [false; 3]
    );
    let exact_null = ColumnStats::exact(ScalarValue::Null(DataType::Int64));
    assert_eq!(
        (
            exact_null.min,
            exact_null.max,
            exact_null.null_count,
            exact_null.nan_count
        ),
        (None, None, None, Some(0))
    );
    let mut null_acc = goose_function::stats::PlanningStatsAccumulator::new();
    null_acc.push(Some((
        1,
        ColumnStats::exact(ScalarValue::Null(DataType::Int64)),
    )));
    assert_eq!(null_acc.finish().unwrap().null_count, None);

    // PlanningStatsAccumulator rejects contradictory nan_count and never leaks NaN into bounds.
    let mut acc = goose_function::stats::PlanningStatsAccumulator::new();
    acc.push(Some((
        10,
        stats(float(-1.0), float(f64::NAN), Some(0), Some(0)),
    )));
    let planned = acc.finish().unwrap();
    assert_eq!(planned.nan_count, None);
    assert_eq!(planned.min_value, None);
    assert_eq!(planned.max_value, None);
}

#[test]
fn partition_range_and_length_range_helpers_preserve_nullability_and_tautology() {
    use goose_function::stats::DataRange;
    use goose_function::stats::column_length_to_range;
    use goose_function::stats::nullability_range;
    use goose_function::stats::range_is_always_true;
    use goose_function::stats::range_without_nulls;
    use goose_ir::ColumnLengthStats;

    // All-NULL partition -> DataRange::all_null, without_nulls -> None.
    let all_null = stats(None, None, Some(10), None);
    let r = all_null.to_partition_range(&DataType::Int64, 10).unwrap();
    assert_eq!(r, DataRange::all_null(&DataType::Int64));
    assert!(range_without_nulls(&r).is_none());

    // Inverted bounds are rejected.
    let inverted = stats(
        Some(ScalarValue::Int64(10)),
        Some(ScalarValue::Int64(1)),
        Some(0),
        Some(0),
    );
    assert!(inverted.to_partition_range(&DataType::Int64, 5).is_none());

    // Non-null boolean tautology check.
    let always_true = DataRange::from_scalar(&ScalarValue::Boolean(true));
    assert!(range_is_always_true(&always_true));
    let nullable_true = DataRange::from_min_max(
        &DataType::Boolean,
        Some(&ScalarValue::Boolean(true)),
        Some(&ScalarValue::Boolean(true)),
        true,
    )
    .unwrap();
    assert!(!range_is_always_true(&nullable_true));
    assert!(range_is_always_true(
        &range_without_nulls(&nullable_true).unwrap()
    ));

    // Exact vs inexact / overflow length stats.
    let ls = ColumnLengthStats {
        min_byte_len: 2,
        max_byte_len: 10,
        min_char_len: 1,
        max_char_len: 6,
        total_rows: 10,
        null_count: 2,
        has_non_null: true,
        all_ascii: false,
        exact: true,
    };
    let br = column_length_to_range(&ls, true, 10).unwrap();
    assert_eq!(
        br.to_min_max(),
        (
            Some(ScalarValue::Int32(2)),
            Some(ScalarValue::Int32(10)),
            true
        )
    );
    let cr = column_length_to_range(&ls, false, 10).unwrap();
    assert_eq!(
        cr.to_min_max(),
        (
            Some(ScalarValue::Int32(1)),
            Some(ScalarValue::Int32(6)),
            true
        )
    );
    assert!(column_length_to_range(&ColumnLengthStats { exact: false, ..ls }, true, 10).is_none());
    assert!(
        column_length_to_range(
            &ColumnLengthStats {
                max_byte_len: (i32::MAX as u32) + 1,
                ..ls
            },
            true,
            10
        )
        .is_none()
    );

    // Nullability-only range distinguishes all-null vs mixed vs non-null.
    assert_eq!(
        nullability_range(false, true),
        DataRange::all_null(&DataType::Boolean)
    );
    assert!(nullability_range(true, true).contains_null());
    assert!(!nullability_range(true, false).contains_null());
}

#[test]
fn tri_state_stats_predicate_algebra_unifies_prune_filter_and_always_true() {
    use goose_function::predicate::EarlyPredicate;
    use goose_function::stats::ColumnStatsUnit;
    use goose_function::stats::StatsPredicateOutcome;
    use goose_function::stats::eval_predicate_on_stats;
    use goose_function::stats::eval_predicates_on_stats;
    use goose_ir::BinaryOp;
    use goose_vector::RuntimeFilter;

    let int_stats = stats(
        Some(ScalarValue::Int64(10)),
        Some(ScalarValue::Int64(20)),
        Some(0),
        Some(0),
    );
    let unit = ColumnStatsUnit::from_stats(&int_stats, Some(100));

    assert_eq!(
        eval_predicate_on_stats(
            &EarlyPredicate::Cmp {
                op: BinaryOp::GtEq,
                lit: ScalarValue::Int64(5),
            },
            unit,
            &DataType::Int64,
        ),
        StatsPredicateOutcome::AlwaysTrue
    );
    assert_eq!(
        eval_predicate_on_stats(
            &EarlyPredicate::Cmp {
                op: BinaryOp::Gt,
                lit: ScalarValue::Int64(20),
            },
            unit,
            &DataType::Int64,
        ),
        StatsPredicateOutcome::Prune
    );
    assert_eq!(
        eval_predicate_on_stats(
            &EarlyPredicate::Cmp {
                op: BinaryOp::Eq,
                lit: ScalarValue::Int64(15),
            },
            unit,
            &DataType::Int64,
        ),
        StatsPredicateOutcome::Filter
    );

    // Conjunction short-circuits to Prune if any predicate prunes, AlwaysTrue only if all are.
    assert_eq!(
        eval_predicates_on_stats(
            &[
                EarlyPredicate::IsNotNull,
                EarlyPredicate::Between {
                    low: ScalarValue::Int64(0),
                    high: ScalarValue::Int64(30),
                },
            ],
            unit,
            &DataType::Int64,
        ),
        StatsPredicateOutcome::AlwaysTrue
    );
    assert_eq!(
        eval_predicates_on_stats(
            &[
                EarlyPredicate::IsNotNull,
                EarlyPredicate::Cmp {
                    op: BinaryOp::Eq,
                    lit: ScalarValue::Int64(99),
                },
            ],
            unit,
            &DataType::Int64,
        ),
        StatsPredicateOutcome::Prune
    );

    // Float comparisons never return AlwaysTrue, and respect nan_count for Prune.
    let f_no_nan = stats(
        Some(ScalarValue::Float64(1.0)),
        Some(ScalarValue::Float64(2.0)),
        Some(0),
        Some(0),
    );
    let f_maybe_nan = stats(
        Some(ScalarValue::Float64(1.0)),
        Some(ScalarValue::Float64(2.0)),
        Some(0),
        None,
    );
    let gt_zero = EarlyPredicate::Cmp {
        op: BinaryOp::Gt,
        lit: ScalarValue::Float64(0.0),
    };
    let eq_nan = EarlyPredicate::Cmp {
        op: BinaryOp::Eq,
        lit: ScalarValue::Float64(f64::NAN),
    };
    assert_eq!(
        eval_predicate_on_stats(
            &gt_zero,
            ColumnStatsUnit::from_stats(&f_no_nan, Some(10)),
            &DataType::Float64
        ),
        StatsPredicateOutcome::Filter
    );
    assert_eq!(
        eval_predicate_on_stats(
            &eq_nan,
            ColumnStatsUnit::from_stats(&f_no_nan, Some(10)),
            &DataType::Float64
        ),
        StatsPredicateOutcome::Prune
    );
    assert_eq!(
        eval_predicate_on_stats(
            &eq_nan,
            ColumnStatsUnit::from_stats(&f_maybe_nan, Some(10)),
            &DataType::Float64
        ),
        StatsPredicateOutcome::Filter
    );

    // RuntimeFilter: RangeOnly covering bounds -> AlwaysTrue; Exact/Bloom -> Filter; Empty ->
    // Prune.
    let range_rf = RuntimeFilter::from_int_domain("k", &DataType::Int64, 0, 50, None, 0.5).unwrap();
    let exact_rf = RuntimeFilter::from_key_vectors(
        "k",
        &DataType::Int64,
        &[goose_vector::FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&[10, 20]),
            nulls: None,
        }],
    )
    .unwrap();
    let empty_rf = RuntimeFilter::empty("k");
    assert_eq!(
        eval_predicate_on_stats(&EarlyPredicate::Runtime(range_rf), unit, &DataType::Int64),
        StatsPredicateOutcome::AlwaysTrue
    );
    assert_eq!(
        eval_predicate_on_stats(&EarlyPredicate::Runtime(exact_rf), unit, &DataType::Int64),
        StatsPredicateOutcome::Filter
    );
    assert_eq!(
        eval_predicate_on_stats(&EarlyPredicate::Runtime(empty_rf), unit, &DataType::Int64),
        StatsPredicateOutcome::Prune
    );
}
