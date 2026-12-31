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

#[test]
fn merged_bounds_exist_only_when_both_sides_have_them() {
    let int = |v: i64| Some(ScalarValue::Int64(v));
    let known = stats(int(-3), int(5), Some(1), Some(0));
    let wide = known.merge(&stats(int(2), int(9), Some(4), Some(0)));
    assert_eq!((wide.min, wide.max), (int(-3), int(9)));
    assert_eq!((wide.null_count, wide.nan_count), (Some(5), Some(0)));

    for (other, min, max) in [
        (stats(None, None, None, None), None, None),
        (stats(int(-9), None, Some(0), None), int(-9), None),
        (stats(None, int(7), Some(0), None), None, int(7)),
    ] {
        for merged in [known.merge(&other), other.merge(&known)] {
            assert_eq!((&merged.min, &merged.max), (&min, &max), "{other:?}");
            assert_eq!(merged.nan_count, None);
            assert_eq!(merged.null_count, other.null_count.map(|n| n + 1));
        }
    }
    let full = stats(int(0), int(0), Some(u64::MAX), Some(u64::MAX));
    let merged = full.merge(&stats(int(0), int(0), Some(1), Some(1)));
    assert_eq!((merged.null_count, merged.nan_count), (None, None));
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
                    let merged =
                        describe(left, flag(0), flag(1)).merge(&describe(right, flag(2), flag(3)));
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
    assert_eq!(prunes(complete.merge(&complete)), [true, true, true]);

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
