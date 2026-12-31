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

use std::sync::Arc;

use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::DriverAggState;
use goose_exec::test_utils::operators::hash_agg::HashAggExec;
use goose_exec::test_utils::operators::hash_agg::HashAggMode;
use goose_exec::test_utils::operators::hash_agg::numeric::SUM_OVERFLOW;
use goose_exec::test_utils::operators::hash_agg::numeric::SUM_VALID;
use goose_exec::test_utils::operators::hash_agg::numeric::*;
use goose_exec::test_utils::operators::hash_agg::slot::AggSpec;
use goose_exec::test_utils::operators::hash_agg::slot::DecimalAverage;
use goose_exec::test_utils::primitives::AggregateOutcome;
use goose_exec::test_utils::primitives::lane_ir::LaneInst;
use goose_exec::test_utils::primitives::lane_ir::Reg;
use goose_exec::test_utils::primitives::lane_ir::TILE_LANES;
use goose_exec::test_utils::primitives::lane_ir::TileRegisterFile;
use goose_exec::test_utils::primitives::lane_ir::aggregate_plan;
use goose_exec::test_utils::primitives::open_addr::max_groups_for_slots;
use goose_exec::test_utils::primitives::scatter_agg::fixed_accumulators;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::avg;
use goose_ir::col;
use goose_ir::col_ref;
use goose_ir::count;
use goose_ir::count_star;
use goose_ir::max;
use goose_ir::min;
use goose_ir::sum;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

#[test]
fn grouped_avg_preserves_wide_physical_coefficients() {
    let mut input = vec![1; 512];
    input[511] = i128::from(i64::MAX) + 1;
    let flat = FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&input),
        precision: 5,
        scale: 0,
        nulls: None,
    };
    let mut avg = NumericAcc::DecimalLimbs {
        sum: false,
        scale: 0,
        totals: vec![WideDecimal::default()],
        counts: vec![0],
    };
    avg.update(&flat, (0..512).map(|row| (0, row)));
    assert!(
        matches!(avg, NumericAcc::DecimalLimbs { totals, counts, .. }
        if counts == [512] && totals[0].narrow() == Some(i128::from(i64::MAX) + 512))
    );
}

#[test]
fn dense_decimal_prefix_retains_overflow_and_wide_cancellation() {
    let input = FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&[i128::MAX, 1, -1, 17]),
        precision: 38,
        scale: 0,
        nulls: None,
    };
    let mut narrow = NumericAcc::DecimalSum {
        sums: vec![0],
        flags: vec![0],
    };
    assert!(narrow.update_dense_decimal(&input, 0));
    assert!(matches!(&narrow, NumericAcc::DecimalSum { flags, .. } if flags[0] == 0));
    assert!(narrow.update_dense_decimal(&input, 3));
    assert!(matches!(&narrow, NumericAcc::DecimalSum { sums, flags }
        if sums[0] == i128::MAX && flags[0] == (SUM_VALID | SUM_OVERFLOW)));
    let mut merged = NumericAcc::DecimalSum {
        sums: vec![0, 0],
        flags: vec![0, 0],
    };
    merged.merge(0, &narrow, 0);
    let mut empty = NumericAcc::DecimalSum {
        sums: vec![],
        flags: vec![],
    };
    empty.push();
    merged.merge(1, &empty, 0);
    assert!(matches!(merged, NumericAcc::DecimalSum { sums, flags }
        if sums == [i128::MAX, 0] && flags == [SUM_VALID | SUM_OVERFLOW, 0]));
    let mut wide = NumericAcc::DecimalLimbs {
        totals: vec![WideDecimal::default()],
        counts: vec![0],
        sum: true,
        scale: 0,
    };
    assert!(wide.update_dense_decimal(&input, 3));
    assert!(
        matches!(&wide, NumericAcc::DecimalLimbs { totals, counts, .. }
        if totals[0].narrow() == Some(i128::MAX) && counts[0] == 3)
    );
}

#[test]
fn paired_decimal_prefix_overflow_leaves_both_prior_states_for_replay() {
    let mut sum = NumericAcc::DecimalSum {
        sums: vec![i128::MAX - 1],
        flags: vec![1],
    };
    let mut total = WideDecimal::default();
    total.add(9);
    let mut avg = NumericAcc::DecimalLimbs {
        sum: false,
        scale: 2,
        totals: vec![total],
        counts: vec![3],
    };
    // SUM and AVG start from different restored states. The two additions cancel
    // mathematically, but ordinary narrow SUM records the intermediate overflow.
    let flat = FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&[2, -2]),
        precision: 15,
        scale: 2,
        nulls: None,
    };
    assert!(
        sum.update_decimal_pair(&mut avg, &flat, &[0, 0], &[])
            .is_none()
    );
    assert!(
        matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 1 && flags[0] == SUM_VALID)
    );
    assert!(
        matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(9) && counts[0] == 3)
    );
    sum.update(&flat, [(0, 0), (0, 1)].into_iter());
    avg.update(&flat, [(0, 0), (0, 1)].into_iter());
    assert!(
        matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 1 && flags[0] == (SUM_VALID | SUM_OVERFLOW))
    );
    assert!(
        matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(9) && counts[0] == 5)
    );
    assert_eq!(
        sum.update_decimal_pair(&mut avg, &flat, &[0], &[1])
            .unwrap()[0],
        1
    );
    assert!(
        matches!(&sum, NumericAcc::DecimalSum { sums, flags } if sums[0] == i128::MAX - 3 && flags[0] == (SUM_VALID | SUM_OVERFLOW))
    );
    assert!(
        matches!(&avg, NumericAcc::DecimalLimbs { totals, counts, .. } if totals[0].narrow() == Some(7) && counts[0] == 6)
    );
}

#[test]
fn empty_partial_accepts_extreme_constant_mean() {
    let (mut n, mut mean, mut m2) = (0, 0.0, 0.0);
    goose_exec::test_utils::operators::hash_agg::numeric::merge_variance(
        &mut n, &mut mean, &mut m2, 2, 1e180, 0.0,
    );
    assert_eq!((n, mean, m2), (2, 1e180, 0.0));
    assert_eq!(
        goose_exec::test_utils::operators::hash_agg::numeric::nonnegative_variance(-0.0).to_bits(),
        0
    );
    assert!(
        goose_exec::test_utils::operators::hash_agg::numeric::nonnegative_variance(f64::NAN)
            .is_nan()
    );
}

#[test]
fn grouped_wide_partials_preserve_selection_nulls_and_signed_carries() {
    for precision in [12, 18, 19, 34, 38] {
        let limit = 10i128.pow(precision.into()) - 1;
        let values: Vec<_> = (0..4096)
            .map(|i| if i % 512 < 256 { limit } else { -limit })
            .collect();
        let valid: Vec<_> = (0..values.len()).map(|i| i % 13 != 0).collect();
        let input = FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&values),
            precision,
            scale: 0,
            nulls: Some(Bitmap::from_bools(&valid)),
        };
        for groups in [1, 4, 16, 17] {
            let selected = (0..values.len()).rev().step_by(2).map(|r| (r % groups, r));
            let mut expected = vec![WideDecimal::default(); groups];
            let mut seen = vec![0; groups];
            for (g, r) in selected.clone().filter(|&(_, r)| valid[r]) {
                expected[g].add(values[r]);
                seen[g] += 1;
            }
            let mut state = NumericAcc::DecimalLimbs {
                sum: true,
                totals: vec![WideDecimal::default(); groups],
                counts: vec![0; groups],
                scale: 0,
            };
            state.update(&input, selected);
            let NumericAcc::DecimalLimbs { totals, counts, .. } = state else {
                unreachable!()
            };
            assert_eq!(counts, seen);
            for (observed, expected) in totals.iter().zip(expected) {
                assert_eq!(observed.parts(), expected.parts());
            }
        }
    }
}

#[test]
fn subtract_wide_coefficients_without_negating_i128_min() {
    let mut sum = WideDecimal::default();
    sum.add(i128::MAX);
    sum.add(i128::MAX);
    assert!(sum.narrow().is_none());
    sum.sub(i128::MAX);
    sum.sub(i128::MAX);
    sum.add(i128::MIN);
    sum.sub(i128::MIN);
    assert_eq!(sum.sum().unwrap(), 0);
}

#[test]
fn wide_coefficient_cancels_after_signed_overflow_and_roundtrips_on_wire() {
    let limit = 10i128.pow(38);
    for sign in [-1, 1] {
        let mut acc = WideDecimal::default();
        acc.add(sign * (limit - 1));
        assert_eq!(acc.sum().unwrap(), sign * (limit - 1));
        acc.add(sign);
        assert!(acc.sum().is_err());
        acc.add(sign * (limit - 1));
        assert!(acc.narrow().is_none());
        let (lo, hi) = acc.parts();
        assert!(lo.unsigned_abs() < limit as u128 && hi.unsigned_abs() < limit as u128);
        let mut restored = WideDecimal::from_parts(lo, hi);
        assert_eq!(restored.coefficient() / 2., sign as f64 * limit as f64);
        restored.add(-sign * (limit - 1));
        restored.add(-sign * (limit - 1));
        assert_eq!(restored.sum().unwrap(), sign);
    }
}
#[test]
fn wide_sum_checks_overflow_only_after_combining_all_selected_partials() {
    let schema = Schema::new(vec![Field::new("v", DataType::Decimal(38, 0), true)]);
    let spec = AggSpec::from_expr(&sum(col("v")), &schema).unwrap();
    let max = 10i128.pow(38) - 1;
    let mut dst = NumericAcc::new(&spec).unwrap();
    dst.push();
    assert!(
        dst.emit(0..1, &spec, HashAggMode::Final).unwrap()[0]
            .get_scalar(0)
            .is_null()
    );
    for (i, coeff) in [max, -max, 1].into_iter().enumerate() {
        let mut src = NumericAcc::new(&spec).unwrap();
        src.push();
        for _ in 0..2 {
            src.add_scalar(0, &ScalarValue::Decimal128(coeff, 38, 0));
        }
        let states = src.emit(0..1, &spec, HashAggMode::Partial).unwrap();
        assert_eq!(
            dst.merge_partials(&states, std::iter::once((0, 0)))
                .unwrap(),
            3
        );
        if i == 0 {
            assert!(
                dst.emit(0..1, &spec, HashAggMode::Final)
                    .unwrap_err()
                    .message
                    .contains("overflow")
            );
        }
    }
    assert_eq!(
        dst.emit(0..1, &spec, HashAggMode::Final).unwrap()[0].get_scalar(0),
        ScalarValue::Decimal128(2, 38, 0)
    );
}
#[test]
fn nullable_keys_and_numeric_partials_survive_partition_promotion() {
    let ty = DataType::Decimal(18, 2);
    for (decimal_key, width, date) in [
        (false, 3, false),
        (true, 1, false),
        (false, 2, false),
        (false, 2, true),
    ] {
        let keys = if decimal_key {
            vec![Field::new("k", ty.clone(), true)]
        } else {
            ["k", "b", "c"][..width]
                .iter()
                .map(|k| {
                    Field::new(
                        *k,
                        if date && *k == "b" {
                            DataType::Date32
                        } else {
                            DataType::Int32
                        },
                        true,
                    )
                })
                .collect()
        };
        let groups: Vec<_> = keys.iter().map(|f| col(&f.name)).collect();
        let mut fields = keys.clone();
        fields.push(Field::new("v", ty.clone(), true));
        let schema = Arc::new(Schema::new(fields));
        let args = [
            sum(col("v")),
            avg(col("v")),
            min(col("v")),
            max(col("v")),
            Expr::Aggregate {
                func: AggFunc::StddevSamp,
                args: vec![col("v")],

                order_by: Vec::new(),
                distinct: false,
                filter: None,
                data_type: DataType::Float64,
                ignore_nulls: false,
                limit: None,
            },
        ];
        let specs: Vec<_> = args
            .iter()
            .map(|e| AggSpec::from_expr(e, &schema).unwrap())
            .collect();
        let mut fields = keys.clone();
        for (i, spec) in specs.iter().enumerate() {
            fields.extend(spec.partial_fields(i));
        }
        let partial_schema = Arc::new(Schema::new(fields));
        let partial = HashAggExec::new(
            groups.clone(),
            &args,
            &schema,
            HashAggMode::Partial,
            partial_schema.clone(),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let mut states = vec![];
        for (batch_no, n) in [5000usize, 5000, 200].into_iter().enumerate() {
            let mut cols = vec![];
            for (ki, f) in keys.iter().enumerate() {
                let vals = (0..n)
                    .map(|i| match (ki, decimal_key) {
                        (0, _) if i == 0 => ScalarValue::Null(f.data_type.clone()),
                        (0, true) => ScalarValue::Decimal128(i as i128, 18, 2),
                        (0, false) => ScalarValue::Int32(i as i32),
                        (_, _) if i % 3 == ki => ScalarValue::Null(f.data_type.clone()),
                        (_, _) if date => ScalarValue::Date32(ki as i32),
                        (_, _) => ScalarValue::Int32(ki as i32),
                    })
                    .collect::<Vec<_>>();
                cols.push(Vector::from_scalars(&f.data_type, &vals).unwrap());
            }
            let vals = (0..n)
                .map(|i| {
                    if i == 1 {
                        ScalarValue::Null(ty.clone())
                    } else {
                        ScalarValue::Decimal128(100 * (batch_no as i128 + 1), 18, 2)
                    }
                })
                .collect::<Vec<_>>();
            cols.push(Vector::from_scalars(&ty, &vals).unwrap());
            let batch = RowVector::new(schema.clone(), cols).unwrap();
            let mut state = partial.new_driver_state();
            partial.ingest_batch(&mut state, &batch).unwrap();
            assert_eq!(
                matches!(
                    state,
                    DriverAggState::Row(
                        goose_exec::test_utils::operators::hash_agg::AdaptiveState::Partitioned { .. }
                    )
                ),
                n > 4096
            );
            states.push(state);
        }
        let batches = partial.finalize_parallel(states, 4, 256).unwrap();
        let mut fields = keys.clone();
        fields.extend(
            specs
                .iter()
                .map(|s| Field::new(&s.name, s.output_type.clone(), true)),
        );
        let final_agg = HashAggExec::new(
            groups,
            &args,
            &partial_schema,
            HashAggMode::Final,
            Arc::new(Schema::new(fields)),
            8,
            OperatorMetrics::new_arc(),
        )
        .unwrap();
        let mut states: Vec<_> = (0..4).map(|_| final_agg.new_driver_state()).collect();
        for (i, b) in batches.iter().enumerate() {
            if date {
                use goose_vector::SelectivityVector;
                let indices =
                    AlignedBuffer::from_slice(&(0..b.num_rows as u32).rev().collect::<Vec<_>>());
                let cols = b
                    .columns
                    .iter()
                    .map(|v| Vector::from_dictionary(indices.clone(), v.clone(), None).unwrap())
                    .collect();
                let shuffled = RowVector::new(b.schema.clone(), cols).unwrap();
                for parity in 0..2 {
                    let bits = (0..b.num_rows).map(|r| r % 2 == parity).collect::<Vec<_>>();
                    let part = shuffled
                        .clone()
                        .with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&bits)));
                    final_agg
                        .ingest_batch(&mut states[(i + parity) % 4], &part)
                        .unwrap();
                }
            } else {
                final_agg.ingest_batch(&mut states[i % 4], b).unwrap();
            }
        }
        let out = final_agg.finalize_parallel(states, 4, 512).unwrap();
        let mut seen = vec![false; 5000];
        for b in out {
            for r in 0..b.num_rows {
                let k = match b.column(0).get_scalar(r) {
                    ScalarValue::Null(_) => 0,
                    ScalarValue::Int32(v) => v as usize,
                    ScalarValue::Decimal128(v, ..) => v as usize,
                    _ => unreachable!(),
                };
                assert!(!std::mem::replace(&mut seen[k], true));
                let vals = &b.get_row(r)[keys.len()..];
                if k == 1 {
                    assert!(vals.iter().all(ScalarValue::is_null));
                    continue;
                }
                let n = if k < 200 { 3 } else { 2 };
                assert_eq!(
                    vals[0],
                    ScalarValue::Decimal128(if n == 3 { 600 } else { 300 }, 38, 2)
                );
                assert_eq!(
                    vals[1],
                    ScalarValue::Float64(if n == 3 { 2.0 } else { 1.5 })
                );
                assert_eq!(vals[2], ScalarValue::Decimal128(100, 18, 2));
                assert_eq!(vals[3], ScalarValue::Decimal128(n * 100, 18, 2));
                assert_eq!(
                    vals[4],
                    ScalarValue::Float64(if n == 3 { 1.0 } else { 0.5f64.sqrt() })
                );
            }
        }
        assert!(seen.iter().all(|v| *v));
    }
}

#[test]
fn numeric_merge_partials_rejects_negative_counts() {
    let low = Vector::from_scalars(
        &DataType::Decimal(38, 0),
        &[ScalarValue::Decimal128(10, 38, 0)],
    )
    .unwrap();
    let high = Vector::from_scalars(
        &DataType::Decimal(38, 0),
        &[ScalarValue::Decimal128(0, 38, 0)],
    )
    .unwrap();
    let neg = Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap();

    let mut avg = NumericAcc::DecimalLimbs {
        sum: false,
        totals: vec![WideDecimal::default()],
        counts: vec![0],
        scale: 2,
    };
    let err = avg
        .merge_partials(
            &[low.clone(), high.clone(), neg.clone()],
            std::iter::once((0, 0)),
        )
        .unwrap_err();
    assert!(err.message.contains("Negative partial aggregate count"));
    if let NumericAcc::DecimalLimbs { totals, counts, .. } = avg {
        assert_eq!(totals[0].parts(), (0, 0));
        assert_eq!(counts[0], 0);
    }

    let mut wide_sum = NumericAcc::DecimalLimbs {
        sum: true,
        totals: vec![WideDecimal::default()],
        counts: vec![0],
        scale: 2,
    };
    let err = wide_sum
        .merge_partials(&[neg.clone(), low, high], std::iter::once((0, 0)))
        .unwrap_err();
    assert!(err.message.contains("Negative partial aggregate count"));
    if let NumericAcc::DecimalLimbs { totals, counts, .. } = wide_sum {
        assert_eq!(totals[0].parts(), (0, 0));
        assert_eq!(counts[0], 0);
    }

    let mut stddev = NumericAcc::Stddev {
        counts: vec![0],
        means: vec![0.0],
        m2s: vec![0.0],
    };
    let stddev_states = [
        Vector::from_scalars(&DataType::Int64, &[ScalarValue::Int64(-1)]).unwrap(),
        Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(1.0)]).unwrap(),
        Vector::from_scalars(&DataType::Float64, &[ScalarValue::Float64(0.0)]).unwrap(),
    ];
    let err = stddev
        .merge_partials(&stddev_states, std::iter::once((0, 0)))
        .unwrap_err();
    assert!(err.message.contains("Negative partial aggregate count"));
}

#[test]
fn int_avg_preserves_exact_i128_sum_across_partial_merge_and_finalize() {
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new("x", DataType::Int64, true)]);
    let expr = goose_ir::Expr::Aggregate {
        func: AggFunc::Avg,
        args: vec![goose_ir::col("x")],
        distinct: false,
        order_by: vec![],
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let spec = AggSpec::from_expr(&expr, &schema).unwrap();
    assert!(spec.has_int_avg_state());
    assert_eq!(spec.partial_col_count(), 3);

    // Two partial partitions with values exceeding 53-bit f64 precision and opposite signs.
    // Group 0: [i64::MAX, i64::MAX, -i64::MAX, -i64::MAX, 10] -> exact sum = 10, count = 5, avg
    // = 2.0 Group 1: all NULL -> NULL
    // Group 2: [i64::MIN, i64::MAX] -> exact sum = -1, count = 2, avg = -0.5
    let mut p1 = NumericAcc::new(&spec).unwrap();
    let mut p2 = NumericAcc::new(&spec).unwrap();
    for _ in 0..3 {
        p1.push();
        p2.push();
    }
    let v1 = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Null(DataType::Int64),
            ScalarValue::Int64(i64::MIN),
        ],
    )
    .unwrap()
    .to_flat();
    let v2 = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(-i64::MAX),
            ScalarValue::Int64(-i64::MAX),
            ScalarValue::Int64(10),
            ScalarValue::Int64(i64::MAX),
        ],
    )
    .unwrap()
    .to_flat();
    p1.update(&v1, [(0, 0), (0, 1), (1, 2), (2, 3)].into_iter());
    p2.update(&v2, [(0, 0), (0, 1), (0, 2), (2, 3)].into_iter());

    let s1 = p1.emit(0..3, &spec, HashAggMode::Partial).unwrap();
    let s2 = p2.emit(0..3, &spec, HashAggMode::Partial).unwrap();
    assert_eq!(s1.len(), 3);

    // Merge both partials into Final IntAvg.
    let mut fin = NumericAcc::new(&spec).unwrap();
    for _ in 0..3 {
        fin.push();
    }
    fin.merge_partials(&s1, (0..3).map(|i| (i, i))).unwrap();
    fin.merge_partials(&s2, (0..3).map(|i| (i, i))).unwrap();
    let out = fin.emit(0..3, &spec, HashAggMode::Final).unwrap();
    assert_eq!(out[0].get_scalar(0), ScalarValue::Float64(2.0));
    assert_eq!(out[0].get_scalar(1), ScalarValue::Null(DataType::Float64));
    assert_eq!(out[0].get_scalar(2), ScalarValue::Float64(-0.5));

    // Direct finalize_partial_column matches Final emit on single partial state.
    let direct = spec.finalize_partial_column(&s2).unwrap();
    assert_eq!(
        direct.get_scalar(0),
        ScalarValue::Float64((-2i128 * i128::from(i64::MAX) + 10) as f64 / 3.0)
    );
    assert_eq!(direct.get_scalar(1), ScalarValue::Null(DataType::Float64));
    assert_eq!(direct.get_scalar(2), ScalarValue::Float64(i64::MAX as f64));

    // Dense single-group fast path (no nulls) matches exact sum.
    let mut dense = NumericAcc::new(&spec).unwrap();
    dense.push();
    let dv = Vector::from_scalars(
        &DataType::Int32,
        &[
            ScalarValue::Int32(10),
            ScalarValue::Int32(-4),
            ScalarValue::Int32(6),
        ],
    )
    .unwrap()
    .to_flat();
    assert!(dense.update_dense_decimal(&dv, 3));
    let dense_out = dense.emit(0..1, &spec, HashAggMode::Single).unwrap();
    assert_eq!(dense_out[0].get_scalar(0), ScalarValue::Float64(4.0));

    // Exact IEEE-754 round-to-nearest-even boundary parity against DecimalAverage(scale=0):
    // covers 0.5 ties, 53-bit mantissa ties ((2^53+1)/1 -> 2^53, (2^53+3)/1 -> 2^53+4),
    // negative ties, and non-power-of-two divisors.
    let boundary_cases: &[(&[i64], u64)] = &[
        (&[1, 2], 2),
        (&[3, 0], 2),
        (&[-1, -2], 2),
        (&[(1i64 << 53) + 1], 1),
        (&[(1i64 << 53) + 3], 1),
        (&[(1i64 << 53) + 1, (1i64 << 53) + 2], 2),
        (&[(1i64 << 53) + 1, 2, 0], 3),
    ];
    for &(vals, expected_cnt) in boundary_cases {
        let mut int_acc = NumericAcc::new(&spec).unwrap();
        int_acc.push();
        let mut dec_avg = DecimalAverage {
            total: WideDecimal::default(),
            count: 0,
            scale: 0,
        };
        let scalars: Vec<_> = vals.iter().map(|&v| ScalarValue::Int64(v)).collect();
        let flat = Vector::from_scalars(&DataType::Int64, &scalars)
            .unwrap()
            .to_flat();
        int_acc.update(&flat, (0..scalars.len()).map(|r| (0, r)));
        for &v in vals {
            dec_avg.total.add(i128::from(v));
            dec_avg.count += 1;
        }
        assert_eq!(dec_avg.count, expected_cnt);
        let got = int_acc.emit(0..1, &spec, HashAggMode::Single).unwrap()[0].get_scalar(0);
        let want = ScalarValue::Float64(dec_avg.value().unwrap());
        match (got, want) {
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                assert_eq!(a.to_bits(), b.to_bits(), "rounding mismatch on {vals:?}");
            }
            (g, w) => panic!("expected Float64, got {g:?} vs {w:?}"),
        }
    }
}

#[test]
fn stddev_centered_int_matches_moments_bit_exact_and_roundtrips_wire() {
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new("x", DataType::Int64, true)]);
    let expr = goose_ir::Expr::Aggregate {
        func: AggFunc::StddevSampCentered,
        args: vec![goose_ir::col("x")],
        distinct: false,
        order_by: vec![],
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let spec = AggSpec::from_expr(&expr, &schema).unwrap();
    assert!(spec.has_int_centered_stddev_state());

    let groups_data: [Vec<i64>; 5] = [
        vec![],
        vec![42],
        vec![i64::MAX, i64::MAX - 1],
        vec![i64::MIN, i64::MAX, i64::MIN + 1, i64::MAX - 1],
        vec![100, 102, 98, 104, 96],
    ];
    let mut acc = NumericAcc::new(&spec).unwrap();
    let mut expected_moments = Vec::new();
    for (g, vals) in groups_data.iter().enumerate() {
        acc.push();
        let mut m = goose_exec::test_utils::operators::hash_agg::moments::Moments::default();
        let scalars: Vec<_> = vals.iter().map(|&v| ScalarValue::Int64(v)).collect();
        for sv in &scalars {
            m.add_values(sv, sv);
        }
        if !scalars.is_empty() {
            let flat = Vector::from_scalars(&DataType::Int64, &scalars)
                .unwrap()
                .to_flat();
            acc.update(&flat, (0..scalars.len()).map(|r| (g, r)));
        }
        expected_moments.push(m);
    }

    // Single mode output must match Moments bit-for-bit.
    let single_out = acc.emit(0..5, &spec, HashAggMode::Single).unwrap();
    for (g, m) in expected_moments.iter().enumerate() {
        let got = single_out[0].get_scalar(g);
        let want = m
            .finish(AggFunc::StddevSampCentered)
            .map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64);
        match (&got, &want) {
            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                assert_eq!(a.to_bits(), b.to_bits(), "group {g} mismatch: {a} vs {b}");
            }
            _ => assert_eq!(got, want, "group {g} mismatch"),
        }
    }

    // Partial 4-column flat output must finalize identically.
    let partial_out = acc.emit(0..5, &spec, HashAggMode::Partial).unwrap();
    assert_eq!(partial_out.len(), 4);
    let finalized = spec.finalize_partial_column(&partial_out).unwrap();
    for g in 0..5 {
        assert_eq!(finalized.get_scalar(g), single_out[0].get_scalar(g));
    }

    // Split two-partial merge via Final flat columns must match direct Moments::merge.
    let mut left = NumericAcc::new(&spec).unwrap();
    let mut right = NumericAcc::new(&spec).unwrap();
    left.push();
    right.push();
    let lv = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Int64(i64::MAX - 2),
        ],
    )
    .unwrap()
    .to_flat();
    let rv = Vector::from_scalars(
        &DataType::Int64,
        &[
            ScalarValue::Int64(i64::MAX - 1),
            ScalarValue::Int64(i64::MAX - 3),
        ],
    )
    .unwrap()
    .to_flat();
    left.update(&lv, [(0, 0), (0, 1)].into_iter());
    right.update(&rv, [(0, 0), (0, 1)].into_iter());
    let lp = left.emit(0..1, &spec, HashAggMode::Partial).unwrap();
    let rp = right.emit(0..1, &spec, HashAggMode::Partial).unwrap();
    let partial_schema = Schema::new(spec.partial_fields(0));
    let final_spec =
        AggSpec::from_final_expr(&expr, &partial_schema, 0, DataType::Float64).unwrap();
    assert!(final_spec.has_int_centered_stddev_state());
    let mut merged_final = NumericAcc::new(&final_spec).unwrap();
    merged_final.push();
    assert_eq!(
        merged_final
            .merge_partials(&lp, [(0, 0)].into_iter())
            .unwrap(),
        4
    );
    assert_eq!(
        merged_final
            .merge_partials(&rp, [(0, 0)].into_iter())
            .unwrap(),
        4
    );
    let final_out = merged_final
        .emit(0..1, &final_spec, HashAggMode::Final)
        .unwrap();
    let mut m_left = goose_exec::test_utils::operators::hash_agg::moments::Moments::default();
    let mut m_right = goose_exec::test_utils::operators::hash_agg::moments::Moments::default();
    for v in [i64::MAX, i64::MAX - 2] {
        let sv = ScalarValue::Int64(v);
        assert!(m_left.add_values(&sv, &sv));
    }
    for v in [i64::MAX - 1, i64::MAX - 3] {
        let sv = ScalarValue::Int64(v);
        assert!(m_right.add_values(&sv, &sv));
    }
    assert!(m_left.merge(&m_right));
    left.merge(0, &right, 0);
    let merged_out = left.emit(0..1, &spec, HashAggMode::Single).unwrap();
    let want = ScalarValue::Float64(m_left.finish(AggFunc::StddevSampCentered).unwrap());
    assert_eq!(merged_out[0].get_scalar(0), want);
    assert_eq!(final_out[0].get_scalar(0), want);
}

fn single_aggregate(schema: &Schema, groups: Vec<Expr>, exprs: &[Expr]) -> Arc<HashAggExec> {
    let output = Schema::from_fields(
        groups
            .iter()
            .chain(exprs)
            .enumerate()
            .map(|(i, e)| Field::nullable(format!("a{i}"), e.get_type())),
    );
    Arc::new(
        HashAggExec::new(
            groups,
            exprs,
            schema,
            HashAggMode::Single,
            Arc::new(output),
            2,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    )
}

fn register_bytes(agg: &Arc<HashAggExec>, schema: &Schema) -> usize {
    let plan = aggregate_plan(agg, schema).unwrap();
    let file = TileRegisterFile::for_program(&plan.program);
    size_of_val(file.lo.as_slice())
        + size_of_val(file.hi.as_slice())
        + size_of_val(file.valid.as_slice())
}

#[test]
fn aggregate_admission_matches_the_fixed_buffers_for_each_register_type() {
    for ty in [
        DataType::Int64,
        DataType::UInt64,
        DataType::Float64,
        DataType::Decimal(18, 2),
        DataType::Decimal(38, 2),
    ] {
        let schema = Schema::from_fields([Field::nullable("x", ty.clone())]);
        let x = col_ref(schema.field(0));
        let agg = single_aggregate(
            &schema,
            vec![],
            &[
                count_star(),
                sum(x.clone()),
                avg(x.clone()),
                min(x.clone()),
                max(x),
            ],
        );
        let plan = aggregate_plan(&agg, &schema).unwrap();
        for groups in [0, 1, 65] {
            let columns = fixed_accumulators(&agg.agg_specs, groups);
            assert_eq!(
                plan.accumulator_bytes(groups),
                columns.approx_memory_bytes(),
                "{ty:?}, {groups} groups"
            );
        }
    }
}

#[test]
fn fused_agg_requires_initial_reservation() {
    let schema = Schema::from_fields([Field::new("x", DataType::Int64, false)]);
    let x = goose_ir::col_ref(schema.field(0));
    let batch = goose_test_kit::fixtures::row_batch(&schema, &[vec![ScalarValue::Int64(1); 65]]);
    for expr in [
        goose_ir::count_star(),
        filtered(count_star(), x.clone().gte(goose_ir::lit(1_i64))),
        sum(x.clone()),
        sum(x + goose_ir::lit(1_i64)),
    ] {
        let agg = single_aggregate(&schema, vec![], &[expr]);
        let state = aggregate_plan(&agg, &schema).unwrap().accumulator_bytes(1);
        let table = fixed_accumulators(&agg.agg_specs, 1);
        assert_eq!(state, table.approx_memory_bytes());
        let total = state + register_bytes(&agg, &schema);
        for limit in [total - 1, total] {
            let pool = goose_exec::MemoryPool::new(limit);
            let mut sink = agg.fused_sink(&schema, pool.clone()).unwrap();
            if limit < total {
                assert_eq!(
                    sink.finish().err().unwrap().code,
                    goose_ir::ErrorCode::MemoryLimitExceeded
                );
            } else {
                assert_eq!(pool.reserved_bytes(), total);
                sink.ingest(batch.clone(), None).unwrap();
                assert_eq!(pool.reserved_bytes(), total);
                let outcome = sink.finish().unwrap();
                assert!(matches!(&outcome, AggregateOutcome::Primitive(..)));
                assert_eq!(pool.reserved_bytes(), state);
                drop(outcome);
            }
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn fused_aggregates_share_bound_arguments_across_count_star() {
    let schema = Schema::new(vec![Field::new("x", DataType::Int64, false)]);
    let plus = |n: i64| goose_ir::col_ref(schema.field(0)) + goose_ir::lit(n);
    let exprs = [
        sum(plus(1)),
        goose_ir::count_star(),
        max(plus(1)),
        min(plus(2)),
    ];
    let agg = single_aggregate(&schema, vec![], &exprs);
    let plan = aggregate_plan(&agg, &schema).expect("fusible aggregate");
    let regs = &plan.agg_arg_regs;
    assert!(matches!(regs.as_slice(), [Some(a), None, Some(b), Some(c)] if a==b && a!=c));

    let batch = goose_test_kit::fixtures::row_batch(&schema, &[vec![ScalarValue::Int64(2); 65]]);
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(1);
    let tables = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &tables);
    let out = agg.fused_merge(vec![batch], &ctx).unwrap();
    assert_eq!(out[0].get_row(0), [195, 65, 3, 4].map(ScalarValue::Int64));
}

fn filtered(mut agg: Expr, predicate: Expr) -> Expr {
    let Expr::Aggregate { filter, .. } = &mut agg else {
        unreachable!()
    };
    *filter = Some(Box::new(predicate));
    agg
}

fn filtered_input(schema: &Schema, active: usize, stride: usize, replay: bool) -> RowVector {
    use ScalarValue::Boolean;
    use ScalarValue::Int64;
    use ScalarValue::Null;

    let rows = active * stride;
    let [mut keys, mut x, mut p, mut q] = std::array::from_fn(|_| Vec::with_capacity(rows));
    for i in 0..rows {
        let lane = i / stride;
        let key = if active == 63 { lane / 32 } else { lane % 2 };
        keys.push(Int64(key as i64));
        x.push(if i % 7 == 6 {
            Null(DataType::Int64)
        } else {
            Int64(i as i64 - 17)
        });
        // Group 1 never passes p, but every selected row still counts.
        p.push(if i % 5 == 3 {
            Null(DataType::Boolean)
        } else {
            Boolean(key == 0)
        });
        q.push(Boolean(i.is_multiple_of(3)));
    }
    let mut input = schema.clone();
    if replay {
        // The last tile introduces a nullable group key.
        input.fields[0] = schema.field(0).clone().with_nullable(true);
        keys[(active - 1) * stride] = Null(DataType::Int64);
    }
    let batch = goose_test_kit::fixtures::row_batch(&input, &[keys, x, p, q]);
    if stride == 1 {
        return batch;
    }
    let selected = (0..rows as u32).step_by(stride).collect::<Vec<_>>();
    batch.with_selection(SelectivityVector::from_sorted_u32_indices(rows, &selected))
}

#[test]
fn aggregate_filter_distinguishes_narrowed_masks_from_scalar_truth() {
    use goose_ir::ErrorCode::DivisionByZero;
    use goose_ir::lit;

    let schema = Schema::from_fields([
        Field::new("g", DataType::Boolean, false),
        Field::nullable("p", DataType::Boolean),
        Field::new("d", DataType::Int64, false),
        Field::new("q", DataType::Boolean, false),
    ])
    .with_global_ids();
    let trues = vec![ScalarValue::Boolean(true); 65];
    let mut flags = trues.clone();
    let mut divisors = vec![ScalarValue::Int64(1); 65];
    flags[64] = ScalarValue::Null(DataType::Boolean);
    divisors[64] = ScalarValue::Int64(0);
    let batch =
        goose_test_kit::fixtures::row_batch(&schema, &[trues.clone(), flags, divisors, trues]);
    let [g, p, d, q] = [0, 1, 2, 3].map(|i| col_ref(schema.field(i)));
    let division =
        goose_ir::binary(lit(8_i64), goose_ir::BinaryOp::IntDiv, d.clone()).gt(lit(0_i64));
    let guarded = p.clone().and(division.clone());
    let disjunction = guarded.clone().or(q.clone());
    let not = |expr| goose_ir::unary(goose_ir::UnaryOp::Not, expr);
    let overflow = (lit(i64::MAX) + (lit(1_i64) - d)).gt(lit(0_i64));
    let config = goose_exec::ExecutionConfig::default();
    let tables = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &tables);
    for (predicate, expected) in [
        (g.clone().and(disjunction.clone()), Ok(65)),
        (g.clone().and(not(q.clone()).or(guarded)), Ok(64)),
        (g.clone().and(q.clone().or(division.clone())), Ok(65)),
        (p.clone().and(overflow).or(q.clone()), Ok(65)),
        (disjunction.clone().and(g.clone()), Err(DivisionByZero)),
        (g.clone().and(not(disjunction)), Err(DivisionByZero)),
        (g.clone().and(division.clone().or(q)), Err(DivisionByZero)),
        (g.and(p.or(division)), Err(DivisionByZero)),
    ] {
        let agg = single_aggregate(&schema, vec![], &[filtered(count_star(), predicate)]);
        let mut state = agg.new_driver_state();
        let ordinary = agg.ingest_batch(&mut state, &batch);
        let mut sink = agg
            .fused_sink(&schema, goose_exec::MemoryPool::new(1 << 20))
            .unwrap();
        let fused = sink.ingest(batch.clone(), None);
        match expected {
            Ok(count) => {
                ordinary.unwrap();
                fused.unwrap();
                // Replay could hide a spurious error in the second tile.
                assert!(matches!(
                    sink.finish().unwrap(),
                    AggregateOutcome::Primitive(..)
                ));
                let ordinary = agg.finalize_parallel(vec![state], 1, 1024).unwrap();
                let fused = agg.fused_merge(vec![batch.clone()], &ctx).unwrap();
                assert_eq!(ordinary[0].get_row(0), [ScalarValue::Int64(count)]);
                assert_eq!(fused[0].get_row(0), ordinary[0].get_row(0));
            }
            Err(code) => {
                assert_eq!(ordinary.unwrap_err().code, code);
                assert_eq!(fused.unwrap_err().code, code);
            }
        }
    }
}

#[test]
fn aggregate_filters_share_values_without_removing_groups() {
    let schema = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::nullable("x", DataType::Int64),
        Field::nullable("p", DataType::Boolean),
        Field::nullable("q", DataType::Boolean),
    ])
    .with_global_ids();
    let x = || col_ref(schema.field(1));
    let p = || col_ref(schema.field(2));
    let q = || col_ref(schema.field(3));
    // At row 8 the denominator is zero and p is NULL. Both a guarded
    // argument and the right side of a FILTER conjunction must skip it.
    let quotient = || {
        goose_ir::binary(
            goose_ir::lit(10_i64),
            goose_ir::BinaryOp::IntDiv,
            x() + goose_ir::lit(9_i64),
        )
    };
    let guarded = goose_ir::binary(
        p(),
        goose_ir::BinaryOp::And,
        quotient().gte(goose_ir::lit(-10_i64)),
    );
    for unsupported in [
        filtered(goose_ir::count_distinct(x()), p()),
        filtered(min(x()), p()),
        filtered(count(q()), p()),
    ] {
        let agg = single_aggregate(&schema, vec![], &[unsupported]);
        assert!(aggregate_plan(&agg, &schema).is_none());
    }

    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let tables = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &tables);
    let first = filtered_input(&schema, 1, 1, false);
    // Two full words leave no tag to encode a late NULL. A direct
    // single-word key always has the table's separate NULL group.
    for width in 0..=2 {
        let groups = vec![col_ref(schema.field(0)); width];
        let only_star = single_aggregate(
            &schema,
            groups.clone(),
            &[filtered(count_star(), guarded.clone())],
        );
        assert!(aggregate_plan(&only_star, &schema).unwrap().agg_arg_regs[0].is_some());
        let plus_one = || x() + goose_ir::lit(1_i64);
        let agg = single_aggregate(
            &schema,
            groups,
            &[
                filtered(sum(x()), p()),
                count_star(),
                filtered(count_star(), p()),
                filtered(count(x()), p()),
                count(x()),
                filtered(sum(x()), q()),
                filtered(sum(quotient()), p()),
                filtered(count(quotient()), p()),
                filtered(count_star(), guarded.clone()),
                filtered(sum(plus_one()), p()),
                filtered(sum(plus_one()), q()),
                sum(plus_one()),
                filtered(sum(x()), x().gte(goose_ir::lit(1_i64))),
            ],
        );
        let plan = aggregate_plan(&agg, &schema).unwrap();
        assert!(
            !plan
                .program
                .insts
                .iter()
                .any(|op| matches!(op, LaneInst::ConstNull { .. }))
        );
        let regs = &plan.agg_arg_regs;
        assert_eq!(regs[1], None);
        assert!(regs[2].is_some());
        assert_eq!(regs[0], regs[3]);
        assert_ne!(regs[0], regs[4]);
        assert_ne!(regs[0], regs[5]);
        assert_eq!(regs[6], regs[7]);
        assert_ne!(regs[9], regs[10]);
        assert_ne!(regs[9], regs[11]);
        for (active, stride, replay) in [
            (63, 1, false),
            (64, 1, false),
            (65, 2, false),
            (65, 1, true),
            (65, 2, true),
        ] {
            let batch = filtered_input(&schema, active, stride, replay);
            let pool = goose_exec::MemoryPool::new(1 << 20);
            let mut sink = agg.fused_sink(&schema, pool.clone()).unwrap();
            sink.ingest(batch.clone(), None).unwrap();
            assert_eq!(
                matches!(sink.finish().unwrap(), AggregateOutcome::Ordinary(..)),
                width == 2 && replay
            );
            assert_eq!(pool.reserved_bytes(), 0);

            let mut state = agg.new_driver_state();
            agg.ingest_batch(&mut state, &first).unwrap();
            agg.ingest_batch(&mut state, &batch).unwrap();
            let ordinary = agg.finalize_parallel(vec![state], 1, 1024).unwrap();
            let fused = agg.fused_merge(vec![first.clone(), batch], &ctx).unwrap();
            let sorted = |batches: &[RowVector]| {
                let mut rows = goose_test_kit::fixtures::batches_to_rows(batches);
                rows.sort_unstable();
                rows
            };
            let actual = sorted(&fused);
            assert_eq!(
                actual,
                sorted(&ordinary),
                "width={width} active={active} replay={replay}"
            );
            if width != 0 {
                let skipped = actual
                    .iter()
                    .find(|r| r[0] == ScalarValue::Int64(1))
                    .unwrap();
                assert_eq!(
                    &skipped[width..width + 4],
                    &[
                        ScalarValue::Null(DataType::Int64),
                        ScalarValue::Int64((active / 2) as i64),
                        ScalarValue::Int64(0),
                        ScalarValue::Int64(0)
                    ]
                );
            }
        }
    }
}

#[test]
fn fused_groups_keep_their_budget_when_the_source_adds_a_qualifier() {
    let schema = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let agg = Arc::new(
        HashAggExec::new(
            vec![goose_ir::col_ref(schema.field(0))],
            &[goose_ir::count_star()],
            &schema,
            HashAggMode::Single,
            Arc::new(
                schema
                    .clone()
                    .with_field(Field::new("n", DataType::Int64, false)),
            ),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap(),
    );
    // Both groups fit. Migrating and staging every duplicate key would exceed the pool.
    let pool = goose_exec::MemoryPool::new(4096);
    let mut sink = agg.fused_sink(&schema, pool.clone()).unwrap();
    for (input, key, rows) in [(&schema, 0, 1), (&schema.with_qualifier("t"), 1, 4096)] {
        let column = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(rows, |_| key),
            nulls: None,
        });
        let batch = RowVector::new(Arc::new(input.clone()), vec![column]).unwrap();
        sink.ingest(batch, None).unwrap();
    }
    drop(sink.finish().unwrap());
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn fused_groups_distinguish_late_nulls_from_zero_across_key_widths() {
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let tables = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &tables);
    // Only the direct key can use a dedicated NULL group.
    for width in [1, 2] {
        let schema = Schema::new(
            (0..width)
                .map(|i| Field::new(format!("k{i}"), DataType::Int64, false))
                .collect(),
        )
        .with_global_ids();
        let agg = Arc::new(
            HashAggExec::new(
                schema.fields.iter().map(goose_ir::col_ref).collect(),
                &[goose_ir::count_star()],
                &schema,
                HashAggMode::Single,
                Arc::new(
                    schema
                        .clone()
                        .with_field(Field::new("n", DataType::Int64, false)),
                ),
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap(),
        );
        let initial = goose_test_kit::fixtures::row_batch(&schema, &vec![vec![0i64.into()]; width]);
        let mut valid = [true; 65];
        valid[64] = false;
        let mut zeros = vec![ScalarValue::Int64(0); width];
        let mut nulls = zeros.clone();
        nulls[width - 1] = ScalarValue::Null(DataType::Int64);
        zeros.push(ScalarValue::Int64(65));
        nulls.push(ScalarValue::Int64(1));
        let mut expected = [zeros, nulls];
        expected.sort_unstable();
        for qualified in [false, true] {
            let mut input = schema.clone();
            input.fields[width - 1] = schema.field(width - 1).clone().with_nullable(true);
            if qualified {
                input = input.with_qualifier("t");
            }
            // The last key is NULL in the second tile. Its payload is zero.
            let cols = (0..width)
                .map(|i| {
                    Vector::Flat(FlatVector::Int64 {
                        values: AlignedBuffer::from_fn(65, |_| 0),
                        nulls: (i + 1 == width).then(|| Bitmap::from_bools(&valid)),
                    })
                })
                .collect();
            let batch = RowVector::new(Arc::new(input), cols).unwrap();
            let before = agg.metrics.snapshot().batches_in;
            let output = agg.fused_merge(vec![initial.clone(), batch], &ctx).unwrap();
            assert_eq!(agg.metrics.snapshot().batches_in - before, 2);
            let mut actual = goose_test_kit::fixtures::batches_to_rows(&output);
            actual.sort_unstable();
            assert_eq!(actual, expected, "width={width} qualified={qualified}");
        }
    }
}

fn packed_ingest_bytes(agg: &Arc<HashAggExec>, input: &Schema, batch: &RowVector) -> usize {
    let probe = goose_exec::test_utils::fault::FailAfterNBytes::new(8 << 20);
    let mut sink = agg.fused_sink(input, probe.pool()).unwrap();
    sink.ingest(batch.clone(), None).unwrap();
    let bytes = probe.reserved_bytes();
    assert!(matches!(
        sink.finish().unwrap(),
        AggregateOutcome::Primitive(..)
    ));
    probe.assert_clean();
    bytes
}

#[test]
fn direct_transfer_releases_the_tile_before_evaluating_the_next_group_key() {
    use ScalarValue::Int64;
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;
    use goose_vector::eval_memory::EvalMemoryScope;

    let schema =
        Schema::from_fields(["k", "v"].map(|name| Field::new(name, DataType::Int64, false)))
            .with_global_ids();
    let swapped = Schema::from_fields([schema.field(1).clone(), schema.field(0).clone()]);
    let key = col_ref(schema.field(0)) + goose_ir::lit(1_i64);
    let agg = single_aggregate(&schema, vec![key], &[count_star()]);
    let keys = (0..8).map(Int64).collect::<Vec<_>>();
    let first = row_batch(&schema, &[keys.clone(), vec![Int64(0); 8]]);
    let bytes = packed_ingest_bytes(&agg, &schema, &first);
    for last in [7, i64::MAX] {
        let budget = FailAfterNBytes::new(bytes);
        let mut sink = agg.fused_sink(&schema, budget.pool()).unwrap();
        sink.ingest(first.clone(), None).unwrap();
        let mut tail = keys.clone();
        tail[7] = Int64(last);
        let second = row_batch(&swapped, &[vec![Int64(0); 8], tail]);
        // No spare bytes for evaluating k + 1 while the packed table and registers coexist.
        assert_eq!(budget.reserved_bytes(), bytes);
        let scope = EvalMemoryScope::enter(budget.pool());
        let result = sink.ingest(second, None);
        drop(scope);
        if last == i64::MAX {
            assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Overflow);
            drop(sink);
        } else {
            result.unwrap();
            let (state, charge) = sink.finish_ordinary().unwrap();
            let mut rows = batches_to_rows(&agg.finalize_parallel(vec![state], 1, 64).unwrap());
            rows.sort_unstable();
            assert_eq!(
                rows,
                (1..=8)
                    .map(|k| vec![Int64(k), Int64(2)])
                    .collect::<Vec<_>>()
            );
            drop(charge);
        }
        budget.assert_clean();
    }
}

#[test]
fn direct_groups_survive_reordered_columns_within_the_packed_budget() {
    use ScalarValue::*;
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    for (groups, edge) in [
        (8usize, Int8(i8::MIN)),
        (8, Int16(-1)),
        (512, Int32(i32::MIN)),
        (8, Int64(i64::MIN)),
        (8, UInt8(u8::MAX)),
        (8, UInt16(u16::MAX)),
        (8, UInt32(u32::MAX)),
        (8, UInt64(u64::MAX)),
        (512, UInt64(u64::MAX)),
        (8, Date32(-1)),
        (8, TimestampMicros(-1)),
    ] {
        let dt = edge.data_type();
        let schema = Schema::from_fields([
            Field::new("k", dt.clone(), false),
            Field::new("v", DataType::Decimal(18, 0), false),
        ])
        .with_global_ids();
        let v = col_ref(schema.field(1));
        let agg = single_aggregate(
            &schema,
            vec![col_ref(schema.field(0))],
            &[count_star(), sum(v.clone()), avg(v)],
        );
        // The lane plan must retain its groups when the source adds NULLs.
        let k = schema.field(0).clone().with_nullable(true);
        let v = schema.field(1).clone();
        let nullable = Schema::from_fields([k.clone(), v.clone()]);
        let swapped = Schema::from_fields([v, k]);
        let key = |i: usize| match i {
            1 => Null(dt.clone()),
            2 => edge.clone(),
            3 if dt == DataType::UInt64 => UInt64(1 << 63),
            4 if dt == DataType::UInt64 => UInt64(i64::MAX as u64),
            _ => Int64(i as i64).cast_to(&dt).unwrap(),
        };
        // One new key fits the existing capacity. Revisit all prior keys in reverse order.
        let copies = 512 / groups;
        let prefix = (0..groups - 1).cycle().take(512 - copies);
        let tail = (0..groups).rev().cycle().take(512);
        let dec = |i: usize| ScalarValue::Decimal128(i as i128, 18, 0);
        let first = row_batch(
            &nullable,
            &[
                prefix.clone().map(key).collect(),
                prefix.map(|i| dec(i + 1)).collect(),
            ],
        );
        let second = row_batch(
            &swapped,
            &[
                tail.clone().map(|i| dec(i + 3)).collect(),
                tail.map(key).collect(),
            ],
        );
        let check = |out: Vec<RowVector>| {
            let mut keys = std::collections::BTreeMap::from_iter((0..groups).map(|i| (key(i), i)));
            for row in batches_to_rows(&out) {
                let i = keys.remove(&row[0]).expect("unique group key");
                let (n, mean) = if i == groups - 1 {
                    (copies, i + 3)
                } else {
                    (2 * copies, i + 2)
                };
                assert_eq!(row[1], ScalarValue::Int64(n as i64));
                assert_eq!(row[2], ScalarValue::Decimal128((n * mean) as i128, 38, 0));
                assert_eq!(row[3], ScalarValue::Float64(mean as f64));
            }
            assert!(keys.is_empty());
        };

        // The larger prefix leaves no room for a second live set of aggregate columns.
        let budget = FailAfterNBytes::new(packed_ingest_bytes(&agg, &schema, &first));
        let mut sink = agg.fused_sink(&schema, budget.pool()).unwrap();
        sink.ingest(first.clone(), None).unwrap();
        sink.ingest(second.clone(), None).unwrap();
        let (state, charge) = sink.finish_ordinary().unwrap();
        assert_eq!(budget.reserved_bytes(), state.approx_memory_bytes());
        check(agg.finalize_parallel(vec![state], 1, 1024).unwrap());
        drop(charge);
        budget.assert_clean();

        check(agg.fused_merge(vec![first, second], &ctx).unwrap());
    }
}

#[test]
fn mixed_group_drivers_keep_cancelling_float_subtotals_in_order() {
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([
        Field::new("k", DataType::Utf8, false),
        Field::new("v", DataType::Float64, false),
    ])
    .with_global_ids();
    let key = ScalarValue::Utf8("k".into());
    let packed = row_batch(
        &schema,
        &[vec![key.clone()], vec![ScalarValue::Float64(f64::MAX)]],
    );
    // The long key switches just the middle driver to ordinary grouping.
    let ordinary = row_batch(
        &schema,
        &[
            vec![key.clone(), ScalarValue::Utf8("long key".into())],
            vec![ScalarValue::Float64(-f64::MAX), ScalarValue::Float64(0.)],
        ],
    );
    let inputs = vec![packed.clone(), ordinary, packed];
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(inputs.len());
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    let v = col_ref(schema.field(1));
    for (expr, expected) in [(sum(v.clone()), f64::MAX), (avg(v), f64::MAX / 3.)] {
        let agg = single_aggregate(&schema, vec![col_ref(schema.field(0))], &[expr]);
        let rows = batches_to_rows(&agg.fused_merge(inputs.clone(), &ctx).unwrap());
        assert_eq!(rows.len(), 2);
        let row = rows.iter().find(|row| row[0] == key).unwrap();
        assert_eq!(row[1], ScalarValue::Float64(expected));
    }
}

#[test]
fn untracked_lane_driver_survives_explicit_flush() {
    use goose_exec::test_utils::engine::pipeline::PipelineSinkKind;
    use goose_exec::test_utils::engine::pipeline::sink::build_driver_sink;
    use goose_exec::test_utils::engine::steps::DriverSink;
    use goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let exec = single_aggregate(&schema, vec![col_ref(schema.field(0))], &[count_star()]);
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(std::env::temp_dir()));
    let spill = Arc::new(AggSpillCoordinator::new(exec.clone(), runtime, 64, None, 1));
    let kind = PipelineSinkKind::HashAgg {
        lanes: Some(aggregate_plan(&exec, &schema).unwrap()),
        spill: Some(spill.clone()),
        exec,
    };
    let config = goose_exec::ExecutionConfig::default();
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    let DriverSink::HashAgg(mut sink) =
        build_driver_sink(&kind, 0, 1, &ctx, &OperatorMetrics::new_arc()).unwrap()
    else {
        unreachable!()
    };
    let batch = row_batch(&schema, &[vec![ScalarValue::Int64(42)]]);
    sink.ingest(batch.clone(), None).unwrap();
    sink.flush_memory(&|| Ok(())).unwrap();
    sink.ingest(batch, None).unwrap();
    assert!(matches!(
        sink.finish().unwrap(),
        AggregateOutcome::Primitive(..)
    ));
    assert!(!spill.has_spilled());
}

#[test]
fn mixed_group_merge_reuses_the_table_for_duplicate_packed_keys() {
    use ScalarValue::*;
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([
        Field::nullable("k", DataType::Utf8),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let agg = single_aggregate(
        &schema,
        vec![col_ref(schema.field(0))],
        &[count_star(), sum(col_ref(schema.field(1)))],
    );
    // The second group chunk starts at NULL. Its sums differ from the first chunk.
    let mut rows = (0..640)
        .map(|i| (Utf8(format!("{i:03}")), i - 320))
        .collect::<Vec<_>>();
    rows[512].0 = Null(DataType::Utf8);
    // The long key forces an ordinary driver that revisits both chunks.
    let extra = [
        (Utf8("long key".into()), 7),
        (Null(DataType::Utf8), -11),
        (Utf8("000".into()), 13),
    ];
    let batch = |rows: &[(ScalarValue, i64)]| {
        let (keys, values) = rows.iter().map(|(k, v)| (k.clone(), Int64(*v))).unzip();
        row_batch(&schema, &[keys, values])
    };
    let packed = batch(&rows);
    let source = packed_ingest_bytes(&agg, &schema, &packed);

    let catalog = Default::default();
    let run = |drivers: usize, limit| {
        let budget = FailAfterNBytes::new(limit);
        let mut inputs = vec![packed.clone(); drivers];
        if drivers > 1 {
            // Source group IDs must not double as destination IDs.
            inputs[1] = packed.take(&(0..packed.num_rows as u32).rev().collect::<Vec<_>>());
        }
        inputs.insert(1, batch(&extra));
        let config = goose_exec::ExecutionConfig::default().with_num_drivers(inputs.len());
        let ctx =
            goose_exec::ExecutionContext::local(&config, &catalog).with_memory_pool(budget.pool());
        let op = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&budget.pool())));
        let output = op.fused_merge(inputs, &ctx).unwrap();
        let mut expected = std::collections::BTreeMap::new();
        for (input, copies) in [(&rows[..], drivers as i64), (&extra[..], 1)] {
            for (key, value) in input {
                let (count, total) = expected.entry(key.clone()).or_insert((0, 0));
                *count += copies;
                *total += copies * value;
            }
        }
        for row in batches_to_rows(&output) {
            let (count, total) = expected.remove(&row[0]).expect("unique input key");
            assert_eq!(row[1..], [Int64(count), Int64(total)]);
        }
        assert!(expected.is_empty());
        drop((output, op, ctx));
        budget.assert_clean();
        budget.peak_bytes()
    };

    // Without spill, both tables and one decoded input batch should suffice.
    // Reserving a partial batch and its routed copy would exceed this budget.
    let mut target = agg.new_driver_state();
    agg.ingest_batch(&mut target, &packed).unwrap();
    let limit =
        source + target.approx_memory_bytes() + packed.num_rows * schema.nominal_row_bytes();
    drop(target);
    let one = run(1, limit);

    // Each extra driver owns its packed input. Identical keys require no
    // additional groups in the ordinary table during the mixed merge.
    run(16, one + 15 * source);
}

#[test]
fn mixed_groups_check_unsigned_partials_and_keep_wide_decimal_totals() {
    use ScalarValue::*;
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([
        Field::nullable("k", DataType::Utf8),
        Field::nullable("u", DataType::UInt64),
        Field::nullable("d", DataType::Decimal(38, 0)),
    ])
    .with_global_ids();
    let d = col_ref(schema.field(2));
    let agg = single_aggregate(
        &schema,
        vec![col_ref(schema.field(0))],
        &[sum(col_ref(schema.field(1))), sum(d.clone()), avg(d)],
    );
    let null = || Null(DataType::UInt64);
    let batch = |a, b, value| {
        let d = Decimal128(value, 38, 0);
        row_batch(
            &schema,
            &[
                vec![Utf8("x".into()), Utf8("x".into()), Null(DataType::Utf8)],
                vec![a, b, null()],
                vec![d.clone(), d, Null(DataType::Decimal(38, 0))],
            ],
        )
    };
    let mut ordinary = batch(null(), null(), 0);
    Arc::make_mut(&mut ordinary.schema).fields.swap(0, 1);
    ordinary.columns.swap(0, 1);
    let m = 1i128 << 126;
    let budget = FailAfterNBytes::new(1 << 20);

    // A packed unsigned partial must fit at migration, before final output.
    let mut sink = agg.fused_sink(&schema, budget.pool()).unwrap();
    sink.ingest(batch(UInt64(u64::MAX), UInt64(1), m), None)
        .unwrap();
    let err = sink.ingest(ordinary.clone(), None).unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::Overflow);
    assert_eq!(err.message, "Unsigned SUM overflow");
    budget.assert_clean();

    // Only the first packed total (+2^127) exceeds i128. The second is
    // -2^127 + 6, and the ordinary driver contributes two zeros to AVG.
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(3);
    let catalog = Default::default();
    let ctx =
        goose_exec::ExecutionContext::local(&config, &catalog).with_memory_pool(budget.pool());
    let inputs = vec![
        batch(UInt64(u64::MAX - 1), UInt64(1), m),
        ordinary,
        batch(null(), null(), 3 - m),
    ];
    let mut rows = batches_to_rows(&agg.fused_merge(inputs, &ctx).unwrap());
    rows.sort_by_key(|row| row[0].is_null());
    let live = vec![
        Utf8("x".into()),
        UInt64(u64::MAX),
        Decimal128(6, 38, 0),
        Float64(1.0),
    ];
    let empty = live.iter().map(|v| Null(v.data_type())).collect();
    assert_eq!(rows, [live, empty]);
    budget.assert_clean();
}

#[test]
fn evicted_and_resident_groups_merge_with_a_late_null_key() {
    // Compare mixed and all-packed drivers on the same spill boundary.
    check_evicted_and_resident_groups(|i| ScalarValue::Int32(-i), true);
    check_evicted_and_resident_groups(|i| ScalarValue::Int64(i64::from(i)), false);
}

fn check_evicted_and_resident_groups(key: fn(i32) -> ScalarValue, swap_last: bool) {
    use goose_exec::MemoryPool;
    use goose_vector::SpillRuntime;

    const GROUPS: i32 = 4096;
    let dt = key(0).data_type();
    let schema = Schema::from_fields([
        Field::new("k", dt.clone(), false),
        Field::new("v", DataType::Int64, false),
    ])
    .with_global_ids();
    let agg = single_aggregate(
        &schema,
        vec![col_ref(schema.field(0))],
        &[count_star(), sum(col_ref(schema.field(1)))],
    );
    let mut expected = std::collections::BTreeMap::new();
    let mut batch = |keys: Vec<ScalarValue>, value| {
        for key in &keys {
            let (count, sum) = expected.entry(key.clone()).or_insert((0i64, 0i64));
            *count += 1;
            *sum += value;
        }
        let mut input = schema.clone();
        input.fields[0] = schema
            .field(0)
            .clone()
            .with_nullable(keys.iter().any(ScalarValue::is_null));
        let values = vec![ScalarValue::Int64(value); keys.len()];
        goose_test_kit::fixtures::row_batch(&input, &[keys, values])
    };
    let keys: Vec<_> = (0..GROUPS).map(key).collect();
    let first = batch(keys.clone(), 1);
    // The first driver fills this budget. Admitting the next one evicts it.
    let pool = MemoryPool::new(packed_ingest_bytes(&agg, &schema, &first));

    // Driver two fills the same table. Its next tile needs one new group,
    // then revisits zero 63 times. The following tile adds a late NULL.
    let mut second = keys;
    second.push(key(GROUPS));
    second.extend(std::iter::repeat_n(key(0), 63));
    let tail = vec![ScalarValue::Null(dt), key(0), key(1)];
    second.extend_from_slice(&tail);
    let second = batch(second, 10);
    // Driver three revisits the resident tail, including two keys also on disk.
    let mut third = batch(tail, 100);
    if swap_last {
        // Preserve column IDs but force this driver into ordinary aggregation.
        Arc::make_mut(&mut third.schema).fields.swap(0, 1);
        third.columns.swap(0, 1);
    }
    let inputs = vec![first, second, third];
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(3);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog)
        .with_memory_pool(pool.clone())
        .with_spill_runtime(disk.clone());
    let op = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&pool)));
    let output = op.fused_merge(inputs, &ctx).unwrap();
    assert!(disk.bytes_spilled() > 0);
    for row in goose_test_kit::fixtures::batches_to_rows(&output) {
        let (count, sum) = expected.remove(&row[0]).expect("unique input key");
        assert_eq!(
            row[1..],
            [ScalarValue::Int64(count), ScalarValue::Int64(sum)]
        );
    }
    assert!(expected.is_empty());
    drop((output, op, ctx));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn fused_agg_reports_expression_errors_before_charging_for_migration() {
    let schema =
        Schema::from_fields(["x", "other"].map(|name| Field::new(name, DataType::Int64, false)))
            .with_global_ids();
    let arg = goose_ir::binary(
        goose_ir::lit(1_i64),
        goose_ir::BinaryOp::IntDiv,
        goose_ir::col_ref(schema.field(0)),
    );
    // COUNT(*) adds state without adding registers. A second live copy
    // cannot fit even after the driver releases the register file.
    let mut aggregates = vec![goose_ir::count_star(); 128];
    aggregates.push(sum(arg));
    let agg = single_aggregate(&schema, vec![], &aggregates);
    let plan = aggregate_plan(&agg, &schema).unwrap();
    let bytes = plan.accumulator_bytes(1) + register_bytes(&agg, &schema);
    let mut values = vec![ScalarValue::Int64(1); 129];
    values[128] = ScalarValue::Int64(0);
    let batch =
        goose_test_kit::fixtures::row_batch(&schema, &[values, vec![ScalarValue::Int64(1); 129]])
            .with_selection(SelectivityVector::from_sorted_u32_indices(
                129,
                &(0..129).step_by(2).collect::<Vec<_>>(),
            ));
    for (changed_layout, divisor) in [(false, 0), (true, 0), (true, 1)] {
        let pool = goose_exec::MemoryPool::new(bytes);
        let mut sink = agg.fused_sink(&schema, pool.clone()).unwrap();
        let input = if changed_layout {
            // Reusing slot 0 would hide division by zero or add 0 to the running sum.
            sink.ingest(batch.slice(0, 128), None).unwrap();
            let swapped = Schema::from_fields([schema.field(1).clone(), schema.field(0).clone()]);
            goose_test_kit::fixtures::row_batch(
                &swapped,
                &[vec![2i64.into()], vec![ScalarValue::Int64(divisor)]],
            )
        } else {
            batch.clone()
        };
        let result = sink.ingest(input, None);
        if divisor == 0 {
            assert_eq!(
                result.unwrap_err().code,
                goose_ir::ErrorCode::DivisionByZero
            );
            drop(sink);
        } else {
            result.unwrap();
            let (state, charge) = sink.finish_ordinary().unwrap();
            assert!(state.has_groups());
            assert_eq!(pool.reserved_bytes(), plan.accumulator_bytes(1));
            let output = agg.finalize_parallel(vec![state], 1, 1024).unwrap();
            assert_eq!(
                goose_test_kit::fixtures::batches_to_rows(&output),
                [vec![ScalarValue::Int64(65); aggregates.len()]]
            );
            drop(charge);
        }
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn mixed_global_drivers_preserve_reduction_order_and_empty_results() {
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema =
        Schema::from_fields(["x", "other"].map(|name| Field::new(name, DataType::Float64, false)))
            .with_global_ids();
    let agg = single_aggregate(
        &schema,
        vec![],
        &[count_star(), sum(col_ref(schema.field(0)))],
    );
    let swapped = Schema::from_fields([schema.field(1).clone(), schema.field(0).clone()]);
    let lane = |x| row_batch(&schema, &[vec![ScalarValue::Float64(x)], vec![0.0.into()]]);
    let ordinary = row_batch(&swapped, &[vec![0.0.into()], vec![1.0.into()]]);
    let empty = RowVector::empty(Arc::new(schema.clone()));
    // With this fixed merge order, the first +1 rounds away at 2^53.
    // Combining the two drivers of either kind first would yield 2.
    let big = 9_007_199_254_740_992.0;
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(4);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    for (inputs, count, sum) in [
        (
            vec![lane(big), ordinary.clone(), lane(-big), ordinary],
            4,
            ScalarValue::Float64(1.0),
        ),
        (
            vec![empty.clone(), empty],
            0,
            ScalarValue::Null(DataType::Float64),
        ),
    ] {
        let output = agg.fused_merge(inputs, &ctx).unwrap();
        assert_eq!(
            batches_to_rows(&output),
            [vec![ScalarValue::Int64(count), sum]]
        );
    }
}

#[test]
fn idle_global_drivers_do_not_reorder_distinct_floats() {
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([Field::new("x", DataType::Float64, false)]);
    let x = col_ref(schema.field(0));
    let mut exprs = [sum(x.clone()), avg(x)];
    for expr in &mut exprs {
        let Expr::Aggregate { distinct, .. } = expr else {
            unreachable!()
        };
        *distinct = true;
    }
    let agg = single_aggregate(&schema, vec![], &exprs);
    let batch = |values: &[f64]| {
        row_batch(
            &schema,
            &[values.iter().copied().map(ScalarValue::Float64).collect()],
        )
    };
    let last = batch(&[1.0, 3.0]);
    // Adding 1 at 2^53 rounds it away. The last driver repeats that value
    // and contributes only 3, whether the idle driver comes first or second.
    let big = 9_007_199_254_740_992.0;
    for (values, total) in [([big, 1.0, -big], 3.0), ([big, -big, 1.0], 4.0)] {
        let first = batch(&values);
        for slot in [0, 1] {
            let mut states: Vec<_> = (0..3).map(|_| agg.new_driver_state()).collect();
            agg.ingest_batch(&mut states[slot], &first).unwrap();
            agg.ingest_batch(&mut states[2], &last).unwrap();
            let output = agg.finalize_parallel(states, 3, 1024).unwrap();
            assert_eq!(
                batches_to_rows(&output),
                [vec![
                    ScalarValue::Float64(total),
                    ScalarValue::Float64(total / 4.0)
                ]]
            );
        }
    }
}

#[test]
fn global_output_spills_only_under_pressure() {
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::memory_pool::estimate_batches_bytes;
    use goose_vector::SpillRuntime;

    let schema = Schema::from_fields([Field::new("x", DataType::Int64, false)]);
    let counts = vec![count_star(); 32];
    let agg = single_aggregate(&schema, vec![], &counts);
    let batch = goose_test_kit::fixtures::row_batch(&schema, &[vec![1i64.into()]]);
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(1);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    let reference = agg.fused_merge(vec![batch.clone()], &ctx).unwrap();
    let bytes = estimate_batches_bytes(&reference);
    // One wide row exceeds a quarter of either pool. Only the smaller pool
    // lacks downstream headroom after the driver state has been released.
    for (limit, spill) in [(bytes * 3, false), (bytes * 3 / 2, true)] {
        let budget = FailAfterNBytes::new(limit);
        let dir = tempfile::tempdir().unwrap();
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let ctx = ctx
            .clone()
            .with_memory_pool(budget.pool())
            .with_spill_runtime(disk.clone());
        let out = agg.fused_merge(vec![batch.clone()], &ctx).unwrap();
        assert_eq!(out[0].get_row(0), vec![ScalarValue::Int64(1); counts.len()]);
        assert_eq!(disk.files_created() > 0, spill);
        drop((out, ctx));
        budget.assert_clean();
    }
}

#[test]
fn packed_output_keeps_its_charge_until_the_stream_takes_ownership() {
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::spill_buffer::SpillableBatchBuffer;
    use goose_io::DiskSpillRuntime;
    use goose_io::QuerySpillAccount;
    use goose_io::SpillCapacityPolicy;
    use goose_io::SpillFaultHook;
    use goose_io::SpillGovernor;
    use goose_ir::ErrorCode::Cancelled;
    use goose_ir::ErrorCode::MemoryLimitExceeded;
    use goose_ir::ErrorCode::Overflow;
    use goose_ir::ErrorCode::QuotaExceeded;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_vector::SpillRuntime;

    enum SealFault {
        Cancel(Arc<AtomicBool>),
        ReplayDiskFull,
    }

    impl SpillFaultHook for SealFault {
        fn before_flush(&self, path: &std::path::Path) -> std::io::Result<()> {
            let name = path.file_name().unwrap_or_default().to_string_lossy();
            match self {
                Self::Cancel(flag) if name.starts_with("FusedPrimitivesOutput_") => {
                    flag.store(true, Ordering::Release);
                }
                Self::ReplayDiskFull if name.starts_with("HashAggSpillOutput_") => {
                    return Err(std::io::ErrorKind::StorageFull.into());
                }
                _ => {}
            }
            Ok(())
        }
    }

    let groups = 256;
    let schema = Schema::from_fields([
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ])
    .with_global_ids();
    let keys = schema.fields[..2].iter().map(col_ref).collect();
    let mut exprs = vec![count_star(); 12];
    exprs.push(sum(col_ref(schema.field(2))));
    let agg = single_aggregate(&schema, keys, &exprs);
    let input = |overflow| {
        let mut key: Vec<_> = (0..groups).map(|i| ScalarValue::Int64(i as i64)).collect();
        key.push(ScalarValue::Int64(0));
        let mut x = vec![ScalarValue::Int64(1); groups + 1];
        if overflow {
            x[0] = ScalarValue::Int64(i64::MAX);
        }
        goose_test_kit::fixtures::row_batch(&schema, &[key.clone(), key, x])
    };
    let config = goose_exec::ExecutionConfig::default().with_batch_size(64);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    // Measure the stream with its real vector capacities. The packed keys have
    // retired by the last batch, but the source accumulators are still live.
    let probe = FailAfterNBytes::new(1 << 20);
    let mut output = SpillableBatchBuffer::new(
        Some(probe.pool()),
        None,
        OperatorMetrics::new_arc(),
        "reference",
    );
    let reference = agg.fused_merge(vec![input(false)], &ctx).unwrap();
    let mut expected = batches_to_rows(&reference);
    expected.sort_unstable();
    output.extend(reference).unwrap();
    let peak = probe.reserved_bytes()
        + aggregate_plan(&agg, &schema)
            .unwrap()
            .accumulator_bytes(groups);
    drop(output);
    probe.assert_clean();

    // Group zero overflows on finalization, after another output batch has
    // already been denied at the exact ingestion limit.
    let tight = packed_ingest_bytes(&agg, &schema, &input(false));
    // Deny an earlier batch while the packed keys can still be spilled.
    let replay = tight.midpoint(peak);
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(DiskSpillRuntime::with_governor(
        dir.path(),
        Arc::new(SpillGovernor::with_policy(SpillCapacityPolicy::explicit(
            None, 0,
        ))),
        QuerySpillAccount::anonymous(),
    ));
    let published = || {
        let metrics = agg.metrics.snapshot();
        (metrics.rows_out, metrics.batches_out, metrics.output_bytes)
    };
    for (limit, overflow, spill, error) in [
        (tight, false, false, Some(MemoryLimitExceeded)),
        (tight, true, false, Some(Overflow)),
        (peak - 1, false, false, Some(MemoryLimitExceeded)),
        (peak, false, false, None),
        (peak - 1, false, true, None),
        (peak - 1, false, true, Some(Cancelled)),
        (replay, false, true, Some(QuotaExceeded)),
        (replay, false, true, None),
    ] {
        let before = published();
        let files = disk.files_created();
        let budget = FailAfterNBytes::new(limit);
        let mut ctx = ctx.clone().with_memory_pool(budget.pool());
        if spill {
            ctx = ctx.with_spill_runtime(disk.clone());
        }
        if error == Some(Cancelled) {
            let flag = Arc::new(AtomicBool::new(false));
            disk.governor()
                .set_fault_hook(Some(Arc::new(SealFault::Cancel(flag.clone()))));
            ctx = ctx.with_shared_cancelled(flag);
        } else if error == Some(QuotaExceeded) {
            disk.governor()
                .set_fault_hook(Some(Arc::new(SealFault::ReplayDiskFull)));
        }
        let result = agg.fused_merge(vec![input(overflow)], &ctx);
        disk.governor().set_fault_hook(None);
        if let Some(code) = error {
            assert_eq!(result.unwrap_err().code, code);
            assert_eq!(published(), before);
        } else {
            let batches = result.unwrap();
            if !spill {
                assert_eq!(budget.peak_bytes(), peak);
            }
            assert_eq!(disk.files_created() > files, spill);
            let mut rows = batches_to_rows(&batches);
            if limit == replay {
                rows.sort_unstable();
            } else {
                assert_eq!(batches.len(), 4);
            }
            assert_eq!(rows, expected);
            let after = published();
            assert_eq!(after.0 - before.0, groups as u64);
            assert_eq!(after.1 - before.1, batches.len() as u64);
        }
        drop(ctx);
        budget.assert_clean();
        assert_eq!(disk.live_bytes(), 0);
    }
}

#[test]
fn skewed_packed_groups_preserve_floating_reduction_order() {
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;

    let schema = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::new("x", DataType::Float64, false),
    ])
    .with_global_ids();
    let input = |groups: usize, value| {
        let keys = (0..groups).map(|i| ScalarValue::Int64(i as i64)).collect();
        row_batch(&schema, &[keys, vec![ScalarValue::Float64(value); groups]])
    };
    // The first two drivers cancel. Combining the positive subtotals
    // first would overflow to infinity.
    let inputs = vec![
        input(1, f64::MAX),
        input(1, -f64::MAX),
        input(8193, f64::MAX),
    ];
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(3);
    let catalog = Default::default();
    let ctx = goose_exec::ExecutionContext::local(&config, &catalog);
    let x = col_ref(schema.field(1));
    for (expr, expected) in [(sum(x.clone()), f64::MAX), (avg(x), f64::MAX / 3.0)] {
        let agg = single_aggregate(&schema, vec![col_ref(schema.field(0))], &[expr]);
        let rows = batches_to_rows(&agg.fused_merge(inputs.clone(), &ctx).unwrap());
        assert_eq!(rows.len(), 8193);
        let shared = rows
            .iter()
            .find(|row| row[0] == ScalarValue::Int64(0))
            .unwrap();
        assert_eq!(shared[1], ScalarValue::Float64(expected));
    }
}

#[test]
fn high_cardinality_fused_groups_keep_their_packed_budget() {
    use goose_vector::SpillRuntime;

    // Ordinary radix staging must not require a second group table for packed keys.
    let _guard = goose_ir::GlobalContext::isolated()
        .simulation(goose_ir::runtime::SimRuntime::from_seed(7))
        .build()
        .enter();
    let catalog = Default::default();
    let schema = Schema::from_fields([
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ])
    .with_global_ids();
    let input = |n| {
        let key = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from_fn(n, |i| i as i64),
            nulls: None,
        });
        RowVector::new(Arc::new(schema.clone()), vec![key.clone(), key]).unwrap()
    };
    for (width, groups) in [(1, 32_768), (2, 32_769)] {
        let keys = schema.fields[..width].iter().map(col_ref).collect();
        let agg = single_aggregate(&schema, keys, &[count_star()]);
        let inputs = [input(groups), input(65)];
        let run = |drivers, configured, limit, spill: Option<Arc<dyn SpillRuntime>>| {
            let config = goose_exec::ExecutionConfig::default().with_num_drivers(drivers);
            let budget = goose_exec::test_utils::fault::FailAfterNBytes::new(limit);
            let mut op = agg.as_ref().clone().with_memory_pool(Some(&budget.pool()));
            op.metrics = OperatorMetrics::new_arc();
            if configured {
                op.enable_shared_partitions(&schema, 2, Some(limit), false);
                assert!(op.uses_radix());
            }
            let mut ctx = goose_exec::ExecutionContext::local(&config, &catalog)
                .with_memory_pool(budget.pool());
            if let Some(disk) = spill {
                ctx = ctx.with_spill_runtime(disk);
            }
            let out = Arc::new(op).fused_merge(inputs.to_vec(), &ctx).unwrap();
            let mut seen = vec![false; groups];
            for batch in &out {
                for row in batch.active_indices() {
                    let ScalarValue::Int64(k) = batch.column(0).get_scalar(row) else {
                        panic!()
                    };
                    assert!(!std::mem::replace(&mut seen[k as usize], true));
                    assert_eq!(
                        batch.column(width - 1).get_scalar(row),
                        ScalarValue::Int64(k)
                    );
                    let count = 1 + i64::from(k < 65);
                    assert_eq!(
                        batch.column(width).get_scalar(row),
                        ScalarValue::Int64(count)
                    );
                }
            }
            assert!(seen.into_iter().all(|present| present));
            drop((out, ctx));
            budget.assert_clean();
            budget.peak_bytes()
        };
        // A second driver with only 65 groups should not require rebuilding
        // the large input while holding every output partition in memory.
        let serial = run(1, false, 32 << 20, None);
        let packed = run(2, false, 32 << 20, None);
        assert!(
            packed <= serial + serial / 4,
            "{width} keys: {packed} vs {serial}"
        );
        assert_eq!(run(2, true, packed, None), packed);

        // The output alone exceeds a quarter of the pool. Once the tables
        // retire, retaining it still leaves over half the pool free.
        let dir = tempfile::tempdir().unwrap();
        let disk = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
        let limit = groups * (width + 1) * size_of::<i64>() * 3;
        run(2, false, limit, Some(disk.clone()));
        assert_eq!(disk.files_created(), 0);
    }
}

#[test]
fn evicted_packed_driver_can_reclaim_a_sibling_table() {
    use std::sync::Barrier;

    use goose_exec::MemoryPool;
    use goose_exec::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator;
    use goose_test_kit::fixtures::batches_to_rows;
    use goose_test_kit::fixtures::row_batch;
    use goose_vector::SpillRuntime;

    let schema = Schema::from_fields([Field::new("k", DataType::Int64, false)]).with_global_ids();
    let agg = single_aggregate(&schema, vec![col_ref(schema.field(0))], &[count_star()]);
    let pool = MemoryPool::new(512 << 10);
    let agg = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&pool)));
    let dir = tempfile::tempdir().unwrap();
    let disk = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
    let spill = Arc::new(AggSpillCoordinator::new(
        agg.clone(),
        disk.clone(),
        64,
        Some(&pool),
        2,
    ));
    let sink = || {
        let keep = col_ref(schema.field(0)).gt(goose_ir::lit(0_i64));
        agg.fused_sink_with_input_filter(&schema, Some(spill.clone()), pool.clone(), Some(keep))
            .unwrap()
    };
    let input = |n| row_batch(&schema, &[vec![ScalarValue::Int64(1); n]]);

    // Leave room for exactly one table. Starting the second driver evicts the first.
    let mut first = sink();
    let mut held = MemoryReservation::new(Some(pool.clone()), "OtherDriver");
    held.try_grow(pool.available_bytes()).unwrap();
    first.ingest(input(1), None).unwrap();
    let mut second = sink();
    second.ingest(input(2), None).unwrap();
    let written = disk.bytes_spilled();
    assert!(written > 0);
    first
        .ingest(RowVector::empty(Arc::new(schema.clone())), None)
        .unwrap();
    assert_eq!(disk.bytes_spilled(), written);

    second.flush_memory(&|| Ok(())).unwrap();
    let written = disk.bytes_spilled();
    // A nonempty batch resumes the first driver, but WHERE rejects every row.
    // The empty table must give the only available driver budget back.
    first
        .ingest(row_batch(&schema, &[vec![ScalarValue::Int64(0)]]), None)
        .unwrap();
    assert_eq!(pool.reserved_bytes(), held.bytes());
    assert_eq!(disk.bytes_spilled(), written);

    // Race two evicted drivers for one table. Whichever resumes second needs
    // the other's committed groups to be reclaimable before it can proceed.
    let start = Barrier::new(2);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            start.wait();
            first.ingest(input(4), None).unwrap();
        });
        start.wait();
        second.ingest(input(8), None).unwrap();
    });
    assert!(disk.bytes_spilled() > written);
    drop(held);
    for mut driver in [first, second] {
        driver.flush_memory(&|| Ok(())).unwrap();
        assert!(matches!(
            driver.finish().unwrap(),
            AggregateOutcome::Evicted
        ));
    }
    let output = spill
        .finalize(Vec::new(), None, Some(pool.clone()), None, None)
        .unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = output.next_batch().unwrap() {
        rows.extend(batches_to_rows(&[batch]));
    }
    assert_eq!(rows, [vec![ScalarValue::Int64(1), ScalarValue::Int64(15)]]);
    drop((output, spill));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grouped_extrema_merge_selected_partials_in_sql_order() {
    use goose_exec::test_utils::operators::hash_agg::slot::ColumnarAccs;

    for ty in [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Date32,
        DataType::TimestampMicros,
    ] {
        let schema = Schema::from_fields([Field::nullable("v", ty.clone())]);
        let arg = col_ref(schema.field(0));
        let specs =
            [min(arg.clone()), max(arg)].map(|expr| AggSpec::from_expr(&expr, &schema).unwrap());
        let mut accs = ColumnarAccs::new(Arc::new(Vec::from(specs)));
        accs.push_group();
        accs.push_group();

        let mut values = super::order_pool(&ty);
        let low = values.iter().min().unwrap().clone();
        let high = values.iter().max().unwrap().clone();
        let null = ScalarValue::Null(ty.clone());
        values.insert(0, null.clone());
        let col = Vector::from_scalars(&ty, &values).unwrap();
        let rows: Vec<_> = (0..values.len()).rev().collect();
        let mut groups = vec![0; values.len()];
        groups[values.len() - 1] = 1;
        accs.merge_partials(&groups, &rows, &[col.clone(), col])
            .unwrap();
        let out = accs.emit_columns(0, 2, HashAggMode::Final).unwrap();
        for (col, expected) in out.iter().zip([low, high]) {
            assert_eq!(col.get_scalar(0), expected, "{ty:?}");
            assert_eq!(col.get_scalar(1), null, "{ty:?}");
        }

        let bad = Vector::new_constant(ScalarValue::Boolean(false), 1);
        assert!(accs.merge_partials(&[0], &[], &[bad.clone(), bad]).is_err());
    }
}

#[test]
fn packed_groups_resume_after_writing_the_committed_prefix() {
    use std::sync::OnceLock;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use goose_exec::MemoryPool;
    use goose_exec::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator;
    use goose_exec::test_utils::primitives::open_addr::MIN_TABLE_SLOTS;
    use goose_exec::test_utils::primitives::open_addr::max_groups_for_slots;
    use goose_io::DiskSpillRuntime;
    use goose_ir::ErrorCode;
    use goose_vector::IoError;
    use goose_vector::SpillFileReader;
    use goose_vector::SpillFileWriter;
    use goose_vector::SpillRuntime;

    struct SpillProbe {
        pool: Arc<MemoryPool>,
        state_bytes: OnceLock<usize>,
        partial_rows: AtomicUsize,
        swap_slots: bool,
        rival: Option<OnceLock<MemoryReservation>>,
    }
    struct Observed<T>(T, Arc<SpillProbe>);

    impl SpillRuntime for Observed<DiskSpillRuntime> {
        fn create_spill_file(&self, tag: &str) -> exn::Result<Box<dyn SpillFileWriter>, IoError> {
            Ok(Box::new(Observed(
                self.0.create_spill_file(tag)?,
                self.1.clone(),
            )))
        }
        fn bytes_spilled(&self) -> u64 {
            self.0.bytes_spilled()
        }
        fn files_created(&self) -> u64 {
            self.0.files_created()
        }
    }

    impl SpillFileWriter for Observed<Box<dyn SpillFileWriter>> {
        fn retained_bytes(&self) -> usize {
            self.0.retained_bytes()
        }
        fn write_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            self.0.write_batch(batch)
        }
        fn write_streaming_batch(&mut self, batch: &RowVector) -> exn::Result<u64, IoError> {
            if self.1.state_bytes.get().is_none() {
                self.1
                    .partial_rows
                    .fetch_add(batch.num_rows, Ordering::Relaxed);
            }
            if let Some(rival) = &self.1.rival {
                rival.get_or_init(|| {
                    let mut held = MemoryReservation::new(Some(self.1.pool.clone()), "OtherDriver");
                    held.try_grow(self.1.pool.available_bytes()).unwrap();
                    held
                });
            }
            self.0.write_streaming_batch(batch)
        }
        fn finish(self: Box<Self>) -> exn::Result<Box<dyn SpillFileReader>, IoError> {
            let Self(writer, probe) = *self;
            Ok(Box::new(Observed(writer.finish()?, probe)))
        }
    }

    impl SpillFileReader for Observed<Box<dyn SpillFileReader>> {
        fn num_batches(&self) -> usize {
            self.0.num_batches()
        }
        fn batch_rows(&self, index: usize) -> Option<usize> {
            self.0.batch_rows(index)
        }
        fn decoded_batch_bytes(&self, index: usize) -> Option<usize> {
            self.0.decoded_batch_bytes(index)
        }
        fn read_working_bytes(&self, index: usize) -> Option<usize> {
            self.0.read_working_bytes(index)
        }
        fn read_batch(&self, index: usize) -> exn::Result<RowVector, IoError> {
            self.1.state_bytes.get_or_init(|| {
                self.1.pool.reserved_bytes() - self.0.read_working_bytes(index).unwrap()
            });
            let mut batch = self.0.read_batch(index)?;
            if self.1.swap_slots {
                let mut fields = batch.schema.fields.to_vec();
                fields.swap(0, 1);
                batch.schema = Arc::new(Schema::from_fields(fields));
                batch.columns.swap(0, 1);
            }
            Ok(batch)
        }
    }

    const GROUPS: usize = 2049;
    let schema = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::new("i", DataType::Int64, true),
        Field::new("f", DataType::Float64, false),
        Field::new("u", DataType::UInt64, false),
    ])
    .with_global_ids();
    let key = col_ref(schema.field(0));
    let key_only = single_aggregate(&schema, vec![key.clone()], &[count_star()]);
    let agg = single_aggregate(
        &schema,
        vec![key],
        &[
            count_star(),
            avg(col_ref(schema.field(1))),
            avg(col_ref(schema.field(2))),
            sum(col_ref(schema.field(2))),
            sum(col_ref(schema.field(3))),
            min(col_ref(schema.field(1))),
            max(col_ref(schema.field(1))),
            min(col_ref(schema.field(2))),
            max(col_ref(schema.field(2))),
            min(col_ref(schema.field(3))),
            max(col_ref(schema.field(3))),
        ],
    );
    let float = |i: usize, second: bool| {
        if !second && i.is_multiple_of(3) {
            f64::NAN
        } else {
            i as f64 + if second { 0.75 } else { 0.25 }
        }
    };
    let input = |n: usize, second: bool| {
        let valid: Vec<_> = (0..n).map(|i| !(i % GROUPS).is_multiple_of(5)).collect();
        let value = if second { i64::MIN } else { i64::MAX };
        let unsigned = if n > GROUPS {
            2
        } else if second {
            1
        } else {
            u64::MAX - 1
        };
        RowVector::new(
            Arc::new(schema.clone()),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_fn(n, |i| (i % GROUPS) as i64),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_fn(n, |_| value),
                    nulls: Some(Bitmap::from_bools(&valid)),
                }),
                Vector::Flat(FlatVector::Float64 {
                    values: AlignedBuffer::from_fn(n, |i| float(i % GROUPS, second)),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::UInt64 {
                    values: AlignedBuffer::from_fn(n, |_| unsigned),
                    nulls: None,
                }),
            ],
        )
        .unwrap()
    };

    let pool = MemoryPool::new(8 << 20);
    let first = input(GROUPS - 1, false);
    let mut sink = agg.fused_sink(&schema, pool.clone()).unwrap();
    // Replay keeps the accumulator layout but only computes keys.
    let initial_bytes =
        pool.reserved_bytes() - register_bytes(&agg, &schema) + register_bytes(&key_only, &schema);
    sink.ingest(first.clone(), None).unwrap();
    let limit = pool.reserved_bytes();
    drop(sink);
    assert_eq!(pool.reserved_bytes(), 0);

    // One extra group denies growth. With a little scratch the original
    // keys should stay resident across repeats. A second driver can still
    // force eviction of the entire first table.
    let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
    let catalog = Default::default();
    for (overlap, repeats, expected_error) in [
        (None, 1, None),
        (None, 4, None),
        (None, 1, Some(ErrorCode::DataCorruption)),
        (Some(0), 1, None),
        (Some(65), 1, None),
        (Some(1), 1, Some(ErrorCode::Overflow)),
    ] {
        let inputs = match overlap {
            None => vec![input(GROUPS * repeats, false)],
            Some(n) => {
                let mut next = input(n, true);
                if expected_error == Some(ErrorCode::Overflow) {
                    // Each partial fits. Only the merged unsigned sum overflows.
                    next.columns[3] = Vector::new_constant(ScalarValue::UInt64(2), n);
                }
                vec![first.clone(), next]
            }
        };
        let groups = inputs[0].num_rows / repeats;
        let dir = tempfile::tempdir().unwrap();
        let scratch = if repeats > 1 { initial_bytes } else { 0 };
        let pool = MemoryPool::new(limit + scratch);
        let probe = Arc::new(SpillProbe {
            pool: pool.clone(),
            state_bytes: OnceLock::new(),
            partial_rows: AtomicUsize::new(0),
            swap_slots: expected_error == Some(ErrorCode::DataCorruption),
            rival: None,
        });
        let disk = Arc::new(Observed(DiskSpillRuntime::new(dir.path()), probe.clone()));
        let ctx = goose_exec::ExecutionContext::local(&config, &catalog)
            .with_memory_pool(pool.clone())
            .with_spill_runtime(disk.clone());
        let op = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&pool)));
        let result = op.fused_merge(inputs, &ctx);
        assert!(disk.bytes_spilled() > 0);
        if let Some(code) = expected_error {
            assert_eq!(result.expect_err("invalid spill result").code, code);
            drop((op, ctx));
            assert_eq!(pool.reserved_bytes(), 0);
            continue;
        }
        let out = result.unwrap();
        if overlap.is_none() {
            // Ordinary replay holds no state charge at the first read.
            assert_eq!(probe.state_bytes.get(), Some(&initial_bytes));
        }
        if repeats > 1 {
            let spilled = probe.partial_rows.load(Ordering::Relaxed);
            assert!((groups..groups * repeats).contains(&spilled), "{spilled}");
        }
        let mut rows = goose_test_kit::fixtures::batches_to_rows(&out);
        rows.sort_unstable();
        assert_eq!(rows.len(), groups);
        for (i, row) in rows.into_iter().enumerate() {
            let repeated = i < overlap.unwrap_or(0);
            let int_avg = if i.is_multiple_of(5) {
                ScalarValue::Null(DataType::Float64)
            } else {
                // The two signed extremes have an exact sum of -1.
                ScalarValue::Float64(if repeated { -0.5 } else { i64::MAX as f64 })
            };
            let int = |v| {
                if i.is_multiple_of(5) {
                    ScalarValue::Null(DataType::Int64)
                } else {
                    ScalarValue::Int64(v)
                }
            };
            let left = float(i, false);
            let right = float(i, repeated);
            let total = if repeated { left + right } else { left };
            let (a, b) = (ScalarValue::Float64(left), ScalarValue::Float64(right));
            assert_eq!(
                row,
                [
                    ScalarValue::Int64(i as i64),
                    ScalarValue::Int64(repeats as i64 + i64::from(repeated)),
                    int_avg,
                    ScalarValue::Float64(if repeated { total / 2.0 } else { total }),
                    ScalarValue::Float64(total * repeats as f64),
                    ScalarValue::UInt64(if repeats > 1 {
                        2 * repeats as u64
                    } else if repeated {
                        u64::MAX
                    } else {
                        u64::MAX - 1
                    }),
                    int(if repeated { i64::MIN } else { i64::MAX }),
                    int(i64::MAX),
                    a.clone().min(b.clone()),
                    a.max(b),
                    ScalarValue::UInt64(if repeats > 1 {
                        2
                    } else if repeated {
                        1
                    } else {
                        u64::MAX - 1
                    }),
                    ScalarValue::UInt64(if repeats > 1 { 2 } else { u64::MAX - 1 }),
                ]
            );
        }
        drop((out, op, ctx));
        assert_eq!(pool.reserved_bytes(), 0);
    }

    // Give the register file more space than the partial batch needs.
    // A competing driver takes every byte released during the first write.
    let key = col_ref(schema.field(0));
    let arg = key.clone() + goose_ir::lit(1_i64) + goose_ir::lit(2_i64);
    let agg = single_aggregate(&schema, vec![key], &[count(arg)]);
    let agg = Arc::new(agg.as_ref().clone().with_memory_pool(Some(&pool)));
    let dir = tempfile::tempdir().unwrap();
    let probe = Arc::new(SpillProbe {
        pool: pool.clone(),
        state_bytes: OnceLock::new(),
        partial_rows: AtomicUsize::new(0),
        swap_slots: false,
        rival: Some(OnceLock::new()),
    });
    let disk = Arc::new(Observed(DiskSpillRuntime::new(dir.path()), probe.clone()));
    let spill = Arc::new(AggSpillCoordinator::new(
        agg.clone(),
        disk,
        128,
        Some(&pool),
        1,
    ));
    let mut sink = agg
        .fused_sink_with_spill(&schema, Some(spill.clone()), pool.clone())
        .unwrap();
    let mut pressure = MemoryReservation::new(Some(pool.clone()), "Pressure");
    pressure.try_grow(pool.available_bytes() - 1).unwrap();
    let full = max_groups_for_slots(MIN_TABLE_SLOTS) as usize;
    let batch = input(full + 1, false);
    sink.ingest(batch.slice(0, full), None).unwrap();
    sink.ingest(batch.slice(full, 1), None).unwrap();
    assert_eq!(probe.partial_rows.load(Ordering::Relaxed), full);
    let rival = probe.rival.as_ref().unwrap().get().unwrap();
    drop(pressure);

    // Explicit eviction still releases the resumed table, including the new key.
    sink.flush_memory(&|| Ok(())).unwrap();
    assert_eq!(probe.partial_rows.load(Ordering::Relaxed), full + 1);
    assert_eq!(pool.reserved_bytes(), rival.bytes());
    assert!(spill.has_spilled());
    sink.ingest(input(65, true), None).unwrap();
    assert!(matches!(
        sink.finish().unwrap(),
        AggregateOutcome::Primitive(..)
    ));
    drop((spill, probe));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn split_spill_tile_preserves_the_second_half_of_the_validity_bitmap() {
    use goose_exec::MemoryPool;
    use goose_exec::MemoryReservation;
    use goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator;

    let schema = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::nullable("v", DataType::Int64),
    ])
    .with_global_ids();
    let agg = single_aggregate(
        &schema,
        vec![col_ref(schema.field(0))],
        &[count(col_ref(schema.field(1)))],
    );
    let dir = tempfile::tempdir().unwrap();
    let pool = MemoryPool::new(512 << 10);
    let spill = Arc::new(AggSpillCoordinator::new(
        agg.clone(),
        Arc::new(goose_io::DiskSpillRuntime::new(dir.path())),
        64,
        Some(&pool),
        1,
    ));
    let mut sink = agg
        .fused_sink_with_spill(&schema, Some(spill.clone()), pool.clone())
        .unwrap();

    // Only the initial table fits. The 64 distinct keys cannot be probed together.
    let mut held = MemoryReservation::new(Some(pool.clone()), "OtherDriver");
    held.try_grow(pool.available_bytes()).unwrap();
    let input = goose_test_kit::fixtures::row_batch(
        &schema,
        &[
            (0..64).map(ScalarValue::Int64).collect(),
            (0..64)
                .map(|i| {
                    if i < 32 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64(i)
                    }
                })
                .collect(),
        ],
    );
    sink.ingest(input, None).unwrap();
    assert!(spill.has_spilled());
    drop(held);
    sink.flush_memory(&|| Ok(())).unwrap();
    assert!(matches!(sink.finish().unwrap(), AggregateOutcome::Evicted));
    let output = spill
        .finalize(Vec::new(), None, Some(pool.clone()), None, None)
        .unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = output.next_batch().unwrap() {
        rows.extend(goose_test_kit::fixtures::batches_to_rows(&[batch]));
    }
    rows.sort_unstable();
    assert_eq!(rows.len(), 64);
    for (i, row) in rows.into_iter().enumerate() {
        assert_eq!(
            row,
            [
                ScalarValue::Int64(i as i64),
                ScalarValue::Int64(i64::from(i >= 32))
            ]
        );
    }
    drop((output, spill));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn packed_output_pressure_cannot_hide_a_sibling_sum_overflow() {
    use goose_exec::test_utils::fault::FailAfterNBytes;
    use goose_exec::test_utils::primitives::hash::DEFAULT_HASH_SEED;
    use goose_exec::test_utils::primitives::hash::hash_mix64;
    use goose_exec::test_utils::primitives::open_addr::OpenAddrTable64;
    use goose_ir::ErrorCode::MemoryLimitExceeded;
    use goose_ir::ErrorCode::Overflow;
    use goose_test_kit::fixtures::row_batch;

    let _guard = goose_ir::GlobalContext::isolated()
        .simulation(goose_ir::runtime::SimRuntime::from_seed(7))
        .build()
        .enter();
    let schema = Schema::from_fields([
        Field::new("k", DataType::Int64, false),
        Field::new("x", DataType::Int64, false),
    ])
    .with_global_ids();
    let agg = single_aggregate(
        &schema,
        vec![col_ref(schema.field(0))],
        &[count_star(), sum(col_ref(schema.field(1)))],
    );
    let config = goose_exec::ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(4096);
    let catalog = Default::default();
    let groups = 4200;
    // Each driver occupies a separate radix partition. Both source tables
    // and one scratch table fit. A second partition cannot start while
    // the first retains its output, and the combined table cannot grow.
    let table = |capacity| {
        OpenAddrTable64::with_accumulators(8192, &agg.agg_specs, capacity).approx_memory_bytes()
    };
    let limit = 2 * table(8192) + 2 * groups * size_of::<u32>() + table(groups);
    let input = |part: u64, overflow: bool| {
        let mut keys: Vec<_> = (0..)
            .filter(|&k| (hash_mix64(k, DEFAULT_HASH_SEED) >> 48) & 1 == part)
            .take(groups)
            .map(|k| ScalarValue::Int64(k as i64))
            .collect();
        keys.push(keys[0].clone());
        let mut values = vec![ScalarValue::Int64(1); groups + 1];
        if overflow {
            values[0] = ScalarValue::Int64(i64::MAX);
        }
        row_batch(&schema, &[keys, values])
    };
    for (bad, code) in [
        (None, MemoryLimitExceeded),
        (Some(0), Overflow),
        (Some(1), Overflow),
    ] {
        let budget = FailAfterNBytes::new(limit);
        let ctx =
            goose_exec::ExecutionContext::local(&config, &catalog).with_memory_pool(budget.pool());
        let batches = (0..2).map(|p| input(p, bad == Some(p))).collect();
        let err = agg.fused_merge(batches, &ctx).unwrap_err();
        assert_eq!(err.code, code, "overflow in partition {bad:?}");
        assert_eq!(agg.metrics.snapshot().rows_out, 0);
        drop(ctx);
        budget.assert_clean();
    }
}

/// The merge must admit its full storage while the source table is still live.
/// A failed partition must leave no output or metrics behind before replay.
#[test]
fn fused_merge_charges_the_merged_tables() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
        Field::new("p", DataType::Boolean, false),
    ]));
    let input = |keys: std::ops::Range<i64>| {
        let p: Vec<_> = keys
            .clone()
            .map(|k| ScalarValue::Boolean(k % 3 == 0))
            .collect();
        let keys: Vec<_> = keys.map(ScalarValue::Int64).collect();
        let column = Vector::from_scalars(&DataType::Int64, &keys).unwrap();
        let predicate = Vector::from_scalars(&DataType::Boolean, &p).unwrap();
        RowVector::new(schema.clone(), vec![column.clone(), column, predicate]).unwrap()
    };
    // Replay reads the computed key directly. Applying the expression
    // again would flip its sign, and NULL must stay distinct from zero.
    let a = col_ref(schema.field(0));
    let b = col_ref(schema.field(1));
    let computed = Expr::Case {
        operand: None,
        when_then: vec![(
            a.clone().neq(goose_ir::lit(1i64)),
            -goose_ir::cast(a.clone(), DataType::Float64),
        )],
        else_expr: None,
        data_type: DataType::Float64,
    };
    for (key_bytes, group_exprs) in [(8, vec![computed]), (16, vec![a, b.clone()])] {
        let value = sum(b.clone());
        let total = if key_bytes == 16 {
            filtered(value, col_ref(schema.field(2)))
        } else {
            value
        };
        let agg = single_aggregate(&schema, group_exprs, &[count_star(), total]);
        let plan = aggregate_plan(&agg, &schema).unwrap();
        let table_bytes = |slots, groups| {
            slots * size_of::<u32>()
                + max_groups_for_slots(slots) as usize * (key_bytes + size_of::<u64>())
                + plan.accumulator_bytes(groups)
        };
        let largest = table_bytes(8192, 8192);
        // With 8,400 input groups, at least one of the two partitions must
        // admit 4,200 entries beside the input tables and the gid index.
        let indexed = 2 * largest + 8400 * size_of::<u32>();
        let parallel = indexed + table_bytes(8192, 4200);
        for (inputs, merged_bytes) in [
            // All 200 groups exist already. The two input drivers fit exactly.
            (
                [0..4000, 0..200],
                table_bytes(8192, 4096) + table_bytes(512, 256) + 2 * register_bytes(&agg, &schema),
            ),
            // The 200 new groups double the 4096 accumulators of the larger table.
            ([0..4000, 4000..4200], largest + table_bytes(512, 256)),
            ([0..4200, 0..4200], parallel),
            ([0..4200, 4200..8400], parallel),
        ] {
            let label = format!("{key_bytes}-byte keys, {inputs:?}");
            let groups = inputs[0].end.max(inputs[1].end) as usize;
            let cancelled = std::sync::atomic::AtomicBool::new(false);
            let run = |limit: usize, spill: bool| {
                // The simulated pool merges one partition at a time.
                let _guard = goose_ir::GlobalContext::isolated()
                    .simulation(goose_ir::runtime::SimRuntime::from_seed(7))
                    .build()
                    .enter();
                let config = goose_exec::ExecutionConfig::default().with_num_drivers(2);
                let catalog = std::collections::HashMap::new();
                let dir = tempfile::tempdir().unwrap();
                let disk = Arc::new(goose_io::DiskSpillRuntime::new(dir.path()));
                let budget = goose_exec::test_utils::fault::FailAfterNBytes::new(limit);
                let mut op = agg.as_ref().clone().with_memory_pool(Some(&budget.pool()));
                op.metrics = OperatorMetrics::new_arc();
                let agg = Arc::new(op);
                let mut ctx = goose_exec::ExecutionContext::local(&config, &catalog)
                    .with_cancelled(&cancelled)
                    .with_memory_pool(budget.pool());
                if spill {
                    ctx = ctx.with_spill_runtime(disk.clone());
                }
                let result = agg.fused_merge(inputs.clone().map(input).to_vec(), &ctx);
                let metrics = agg.metrics.snapshot();
                if let Ok(batches) = &result {
                    assert_eq!(metrics.rows_out, groups as u64, "{label}");
                    assert_eq!(metrics.batches_out, batches.len() as u64, "{label}");
                } else {
                    assert_eq!(metrics.rows_out, 0, "{label}");
                }
                let result = result.map(|batches| {
                    let mut rows: Vec<_> = batches
                        .iter()
                        .flat_map(|b| b.active_indices().map(|row| b.get_row(row)))
                        .collect();
                    rows.sort_unstable();
                    rows
                });
                drop(ctx);
                budget.assert_clean();
                (result, goose_vector::SpillRuntime::bytes_spilled(&*disk))
            };
            let expected = run(1 << 30, false).0.unwrap();
            assert_eq!(expected.len(), groups, "{label}");
            if key_bytes == 16 {
                assert_eq!(expected[1][3], ScalarValue::Null(DataType::Int64));
                assert_eq!(
                    expected[3][3],
                    ScalarValue::Int64(if inputs[1].start == 0 { 6 } else { 3 })
                );
            } else {
                assert_eq!(expected[0][0], ScalarValue::Null(DataType::Float64));
                assert_eq!(expected[1][0], ScalarValue::Float64(1.0 - groups as f64));
                assert_eq!(expected[groups - 1][0], ScalarValue::Float64(0.0));
            }
            if inputs[0].end == 4000 {
                assert!(run(merged_bytes, false).0.unwrap() == expected, "{label}");
            }
            if groups == 4000 {
                continue;
            }
            if inputs[0] == inputs[1] {
                // Refuse the index, then a partition. The original tables still
                // merge in place, with every contribution applied exactly once.
                for limit in [indexed - 1, merged_bytes - 1] {
                    assert!(run(limit, false).0.unwrap() == expected, "{label}");
                }
            } else {
                let refused = run(merged_bytes - 1, false).0.err();
                assert_eq!(
                    refused.map(|err| err.code),
                    Some(goose_ir::ErrorCode::MemoryLimitExceeded),
                    "{label}"
                );
            }
            let (rows, spilled) = run(merged_bytes - 1, true);
            assert!(rows.unwrap() == expected && spilled > 0, "{label}");

            cancelled.store(true, std::sync::atomic::Ordering::Release);
            // Deny the bucket allocation so no partition can see cancellation first.
            let cancel_at = merged_bytes.min(indexed) - 1;
            let (cancelled, spilled) = run(cancel_at, true);
            assert_eq!(
                cancelled.unwrap_err().code,
                goose_ir::ErrorCode::Cancelled,
                "{label}"
            );
            assert_eq!(spilled, 0, "{label}");
        }
    }
}

#[test]
fn stddev_samp_adjacent_doubles_single_and_partial() {
    let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
    let expr = Expr::Aggregate {
        func: AggFunc::StddevSamp,
        args: vec![col("x")],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let spec = AggSpec::from_expr(&expr, &schema).unwrap();
    let input = FlatVector::Float64 {
        values: AlignedBuffer::from_slice(&[10000000000000002.0, 10000000000000004.0]),
        nulls: None,
    };
    let mut single = NumericAcc::new(&spec).unwrap();
    single.push();
    single.update(&input, [(0, 0), (0, 1)].into_iter());
    let expected = ScalarValue::Float64(std::f64::consts::SQRT_2);
    assert_eq!(
        single.emit(0..1, &spec, HashAggMode::Single).unwrap()[0].get_scalar(0),
        expected
    );

    let mut partial = NumericAcc::new(&spec).unwrap();
    partial.push();
    partial.push();
    partial.update(&input, [(0, 0), (1, 1)].into_iter());
    let states = partial.emit(0..2, &spec, HashAggMode::Partial).unwrap();
    let mut merged = NumericAcc::new(&spec).unwrap();
    merged.push();
    merged
        .merge_partials(&states, [(0, 0), (0, 1)].into_iter())
        .unwrap();
    assert_eq!(
        merged.emit(0..1, &spec, HashAggMode::Final).unwrap()[0].get_scalar(0),
        expected
    );
}

#[test]
fn add_variance_power_of_two_fast_path_is_bit_exact() {
    let naive = |vals: &[f64]| -> (u64, f64, f64) {
        let (mut n, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
        for &v in vals {
            n += 1;
            let delta = v - mean;
            mean += delta / n as f64;
            m2 += delta * (v - mean);
        }
        (n, mean, m2)
    };
    for seq in [
        vec![0.0, 1.0, 2.0, 3.0, 4.0],
        vec![-0.0, 10.5, -3.25, 7.125, 0.0],
        vec![f64::INFINITY, 1.0],
        vec![f64::NEG_INFINITY, 1.0],
        vec![f64::NAN, 1.0],
        vec![f64::MAX, f64::MAX, f64::MAX, f64::MAX],
    ] {
        let (mut n, mut mean, mut m2) = (0u64, 0.0f64, 0.0f64);
        for &v in &seq {
            add_variance(&mut n, &mut mean, &mut m2, v);
        }
        let (en, em, em2) = naive(&seq);
        assert_eq!(n, en);
        if em.is_nan() {
            assert!(mean.is_nan());
        } else {
            assert_eq!(mean.to_bits(), em.to_bits(), "mean bits differ on {seq:?}");
        }
        if em2.is_nan() {
            assert!(m2.is_nan());
        } else {
            assert_eq!(m2.to_bits(), em2.to_bits(), "m2 bits differ on {seq:?}");
        }
    }
}

#[test]
fn stddev_samp_non_finite_values_yield_nan_single_and_partial() {
    let schema = Schema::new(vec![Field::new("x", DataType::Float64, false)]);
    let expr = Expr::Aggregate {
        func: AggFunc::StddevSamp,
        args: vec![col("x")],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let spec = AggSpec::from_expr(&expr, &schema).unwrap();

    for vals in [
        [1.0, f64::INFINITY],
        [1.0, f64::NEG_INFINITY],
        [f64::INFINITY, 1.0],
    ] {
        let input = FlatVector::Float64 {
            values: AlignedBuffer::from_slice(&vals),
            nulls: None,
        };
        let mut single = NumericAcc::new(&spec).unwrap();
        single.push();
        single.update(&input, [(0, 0), (0, 1)].into_iter());
        match single.emit(0..1, &spec, HashAggMode::Single).unwrap()[0].get_scalar(0) {
            ScalarValue::Float64(v) => {
                assert!(v.is_nan(), "expected NaN in Single for {vals:?}, got {v}")
            }
            other => panic!("expected Float64(NaN) in Single for {vals:?}, got {other:?}"),
        }

        let mut partial = NumericAcc::new(&spec).unwrap();
        partial.push();
        partial.push();
        partial.update(&input, [(0, 0), (1, 1)].into_iter());
        let states = partial.emit(0..2, &spec, HashAggMode::Partial).unwrap();
        let mut merged = NumericAcc::new(&spec).unwrap();
        merged.push();
        merged
            .merge_partials(&states, [(0, 0), (0, 1)].into_iter())
            .unwrap();
        match merged.emit(0..1, &spec, HashAggMode::Final).unwrap()[0].get_scalar(0) {
            ScalarValue::Float64(v) => {
                assert!(
                    v.is_nan(),
                    "expected NaN in Partial+Final for {vals:?}, got {v}"
                )
            }
            other => panic!("expected Float64(NaN) in Partial+Final for {vals:?}, got {other:?}"),
        }
    }
}

#[test]
fn decimal_limbs_and_int_avg_partial_emit_constant_high_and_merge() {
    let sum_spec = AggSpec {
        func: AggFunc::Sum,
        arg_expr: Some(goose_ir::col("x")),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Default::default(),
        input_type: DataType::Decimal(18, 2),
        output_type: DataType::Decimal(38, 2),
        wide_decimal_sum: true,
        distinct: false,
        ignore_nulls: false,
        limit: None,
        name: "s".into(),
    };
    let mut small = NumericAcc::new(&sum_spec).unwrap();
    for _ in 0..4 {
        small.push();
    }
    let vals = Vector::from_scalars(
        &DataType::Decimal(18, 2),
        &[
            ScalarValue::Decimal128(100, 18, 2),
            ScalarValue::Decimal128(250, 18, 2),
            ScalarValue::Decimal128(-50, 18, 2),
            ScalarValue::Decimal128(400, 18, 2),
        ],
    )
    .unwrap()
    .to_flat();
    small.update(&vals, (0..4).map(|i| (i, i)));
    let partial = small.emit(0..4, &sum_spec, HashAggMode::Partial).unwrap();
    assert_eq!(partial.len(), 3);
    // Uniform count=1 and all-zero high limb both emit as Constant vectors.
    assert!(matches!(
        &partial[0],
        Vector::Constant(c) if *c.value() == ScalarValue::Int64(1) && c.len == 4
    ));
    assert!(matches!(
        &partial[2],
        Vector::Constant(c) if *c.value() == ScalarValue::Decimal128(0, 38, 0) && c.len == 4
    ));

    // Round-trip through GooseFrame and merge directly without flattening constants.
    let schema = Arc::new(goose_ir::Schema::new(sum_spec.partial_fields(0)));
    let batch = goose_vector::RowVector::new(Arc::clone(&schema), partial).unwrap();
    let slab = goose_vector::GooseFrame::encode_batch_aligned(&batch);
    let decoded = goose_vector::GooseFrame::mount_slab(slab).unwrap();
    assert!(matches!(&decoded.columns[0], Vector::Constant(_)));
    assert!(matches!(&decoded.columns[2], Vector::Constant(_)));

    let mut merged = NumericAcc::new(&sum_spec).unwrap();
    for _ in 0..4 {
        merged.push();
    }
    merged
        .merge_partials(&decoded.columns, (0..4).map(|i| (i, i)))
        .unwrap();
    merged
        .merge_partials(&decoded.columns, (0..4).map(|i| (i, i)))
        .unwrap();
    let out = merged.emit(0..4, &sum_spec, HashAggMode::Final).unwrap();
    assert_eq!(out[0].get_scalar(0), ScalarValue::Decimal128(200, 38, 2));
    assert_eq!(out[0].get_scalar(2), ScalarValue::Decimal128(-100, 38, 2));

    // Negative constant count must still be rejected.
    let neg_cnt = Vector::new_constant(ScalarValue::Int64(-1), 4);
    let err = merged
        .merge_partials(
            &[
                neg_cnt,
                decoded.columns[1].clone(),
                decoded.columns[2].clone(),
            ],
            std::iter::once((0, 0)),
        )
        .unwrap_err();
    assert!(err.message.contains("Negative partial aggregate count"));

    // The first non-zero high word may occur inside a slice. Fill its
    // prefix with zero and retain the trailing zero after it.
    let mut wide = NumericAcc::new(&sum_spec).unwrap();
    for _ in 0..4 {
        wide.push();
    }
    let huge = Vector::from_scalars(
        &DataType::Decimal(38, 2),
        &[ScalarValue::Decimal128(-20_000_000_000_000_000_000, 38, 2)],
    )
    .unwrap()
    .to_flat();
    wide.update(&huge, std::iter::once((2, 0)));
    let wide_partial = wide.emit(1..4, &sum_spec, HashAggMode::Partial).unwrap();
    for (row, hi) in [0, -2, 0].into_iter().enumerate() {
        assert_eq!(
            wide_partial[2].get_scalar(row),
            ScalarValue::Decimal128(hi, 38, 0)
        );
    }
}

fn decimal_accumulators(groups: usize) -> Vec<NumericAcc> {
    vec![
        NumericAcc::DecimalSum {
            sums: vec![0; groups],
            flags: vec![0; groups],
        },
        NumericAcc::DecimalLimbs {
            sum: true,
            totals: vec![WideDecimal::default(); groups],
            counts: vec![0; groups],
            scale: 2,
        },
        NumericAcc::DecimalLimbs {
            sum: false,
            totals: vec![WideDecimal::default(); groups],
            counts: vec![0; groups],
            scale: 2,
        },
        NumericAcc::DecimalExtremum {
            values: vec![0; groups],
            valid: vec![0; groups],
            min: true,
        },
        NumericAcc::DecimalExtremum {
            values: vec![0; groups],
            valid: vec![0; groups],
            min: false,
        },
    ]
}

fn decimal_state(acc: &NumericAcc) -> Vec<(i128, i128, u64)> {
    match acc {
        NumericAcc::DecimalSum { sums, flags } => sums
            .iter()
            .zip(flags)
            .map(|(&s, &f)| (s, 0, u64::from(f)))
            .collect(),
        NumericAcc::DecimalLimbs { totals, counts, .. } => totals
            .iter()
            .zip(counts)
            .map(|(t, &c)| {
                let (low, high) = t.parts();
                (low, high, c)
            })
            .collect(),
        NumericAcc::DecimalExtremum { values, valid, .. } => values
            .iter()
            .zip(valid)
            .map(|(&v, &f)| (v, 0, u64::from(f)))
            .collect(),
        _ => unreachable!("decimal accumulator"),
    }
}

fn narrow_and_wide(raw: &[i64], nulls: Option<Bitmap>) -> (FlatVector, FlatVector) {
    let wide: Vec<i128> = raw.iter().map(|&v| i128::from(v)).collect();
    (
        FlatVector::Int64 {
            values: AlignedBuffer::from_slice(raw),
            nulls: nulls.clone(),
        },
        FlatVector::Decimal128 {
            values: AlignedBuffer::from_slice(&wide),
            precision: 18,
            scale: 2,
            nulls,
        },
    )
}

#[test]
fn narrow_decimal_coefficients_match_decimal128_bit_for_bit() {
    let n = 600usize;
    let small: Vec<i64> = (0..n).map(|i| (i as i64 - 300) * 1_234_567).collect();
    let large: Vec<i64> = (0..n)
        .map(|i| match i % 5 {
            0 => i64::MAX - i as i64,
            1 => i64::MIN + i as i64,
            _ => (i as i64 - 300) * 987_654_321_987,
        })
        .collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 13 != 5).collect();
    for raw in [&small, &large] {
        for nulls in [None, Some(Bitmap::from_bools(&valid))] {
            let (narrow, wide) = narrow_and_wide(raw, nulls.clone());
            // Small-group lanes, wide group counts, a few rows, and selected rows.
            let shapes: Vec<(usize, Vec<(usize, usize)>)> = vec![
                (4, (0..n).map(|r| (r % 4, r)).collect()),
                (20, (0..n).map(|r| (r % 20, r)).collect()),
                (3, (0..40).map(|r| (r / 14, r)).collect()),
                (
                    2,
                    (0..n).filter(|r| r % 3 != 0).map(|r| (r % 2, r)).collect(),
                ),
            ];
            for (groups, rows) in &shapes {
                let mut narrow_accs = decimal_accumulators(*groups);
                let mut wide_accs = decimal_accumulators(*groups);
                for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs) {
                    a.update(&narrow, rows.iter().copied());
                    b.update(&wide, rows.iter().copied());
                    assert_eq!(decimal_state(a), decimal_state(b));
                }
            }
            // Scalars of either physical width update the same state.
            let mut narrow_accs = decimal_accumulators(1);
            let mut wide_accs = decimal_accumulators(1);
            for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs) {
                for &v in raw.iter().take(7) {
                    a.add_scalar(0, &ScalarValue::Int64(v));
                    b.add_scalar(0, &ScalarValue::Decimal128(i128::from(v), 18, 2));
                }
                assert_eq!(decimal_state(a), decimal_state(b));
            }
        }
        // Dense single-group folds, including a prior sum that a prefix wraps.
        let (narrow, wide) = narrow_and_wide(raw, None);
        for start in [0, i128::MAX - 10, i128::MIN + 10] {
            for len in [0, 1, 33, n] {
                let mut narrow_accs = decimal_accumulators(1);
                let mut wide_accs = decimal_accumulators(1);
                for (a, b) in narrow_accs.iter_mut().zip(&mut wide_accs).take(3) {
                    a.add_scalar(0, &ScalarValue::Decimal128(start, 38, 2));
                    b.add_scalar(0, &ScalarValue::Decimal128(start, 38, 2));
                    assert!(a.update_dense_decimal(&narrow, len));
                    assert!(b.update_dense_decimal(&wide, len));
                    assert_eq!(
                        decimal_state(a),
                        decimal_state(b),
                        "start {start} len {len}"
                    );
                }
            }
        }
    }
    let (narrow_nulls, _) = narrow_and_wide(&small, Some(Bitmap::from_bools(&valid)));
    let mut sum = decimal_accumulators(1).remove(0);
    assert!(!sum.update_dense_decimal(&narrow_nulls, n));
}

#[test]
fn narrow_decimal_pair_matches_decimal128_and_leaves_state_on_wrap() {
    let n = 520usize;
    let raw: Vec<i64> = (0..n).map(|i| (i as i64 - 200) * 7_654_321).collect();
    let gids: Vec<u32> = (0..n).map(|i| (i % 3) as u32).collect();
    let selected: Vec<usize> = (0..n).filter(|r| r % 4 != 1).collect();
    let selected_gids: Vec<u32> = selected.iter().map(|&r| (r % 3) as u32).collect();
    let valid: Vec<bool> = (0..n).map(|i| i % 11 != 2).collect();
    for nulls in [None, Some(Bitmap::from_bools(&valid))] {
        let (narrow, wide) = narrow_and_wide(&raw, nulls);
        for (gids, rows) in [(&gids, &[][..]), (&selected_gids, &selected[..])] {
            let mut states = Vec::new();
            for flat in [&narrow, &wide] {
                let mut accs = decimal_accumulators(3);
                let mut avg = accs.remove(2);
                let mut sum = accs.remove(0);
                let seen = sum
                    .update_decimal_pair(&mut avg, flat, gids, rows)
                    .expect("no prefix wraps");
                states.push((seen, decimal_state(&sum), decimal_state(&avg)));
            }
            assert_eq!(states[0], states[1]);
        }
    }
    // A wrapping prefix leaves both accumulators for replay.
    let (narrow, _) = narrow_and_wide(&[i64::MAX, i64::MAX], None);
    let mut sum = NumericAcc::DecimalSum {
        sums: vec![i128::MAX - 1],
        flags: vec![SUM_VALID],
    };
    let mut avg = decimal_accumulators(1).remove(2);
    assert!(
        sum.update_decimal_pair(&mut avg, &narrow, &[0, 0], &[])
            .is_none()
    );
    assert_eq!(decimal_state(&sum), vec![(i128::MAX - 1, 0, 1)]);
    assert_eq!(decimal_state(&avg), vec![(0, 0, 0)]);
}

#[test]
fn stddev_and_var_decimal128_scale38_matches_scalar_single_rounding() {
    // 10^38 is not exactly representable in f64, so `v as f64 / 10f64.powi(38)`
    // double-rounds differently from `goose_ir::decimal::to_f64(v, 38)`.
    let scale = 38i8;
    let raw_vals: Vec<i128> = (1i128..=16)
        .map(|k| 10_i128.pow(36) * k + 123_456_789_012_345_678_901_i128 * k)
        .collect();
    assert!(
        raw_vals.iter().any(|&v| {
            let naive = v as f64 / 10f64.powi(i32::from(scale));
            let exact = goose_ir::decimal::to_f64(v, scale);
            naive.to_bits() != exact.to_bits()
        }),
        "test inputs must exercise double-rounding divergence"
    );

    let flat = FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(&raw_vals),
        precision: 38,
        scale,
        nulls: None,
    };
    let mut vec_acc = NumericAcc::Stddev {
        counts: vec![0],
        means: vec![0.0],
        m2s: vec![0.0],
    };
    vec_acc.update(&flat, (0..raw_vals.len()).map(|r| (0, r)));

    // Compare vectorized NumericAcc::Stddev against scalar AggSlot::Stddev (`cast_to(Float64)`).
    let mut scalar_acc = goose_exec::test_utils::operators::hash_agg::slot::AggSlot::Stddev {
        n: 0,
        mean: 0.0,
        m2: 0.0,
    };
    for &v in &raw_vals {
        scalar_acc.add_scalar(&ScalarValue::Decimal128(v, 38, scale));
    }

    let NumericAcc::Stddev { counts, means, m2s } = vec_acc else {
        unreachable!()
    };
    let goose_exec::test_utils::operators::hash_agg::slot::AggSlot::Stddev { n, mean, m2 } =
        scalar_acc
    else {
        unreachable!()
    };
    assert_eq!(counts[0], n);
    assert_eq!(means[0].to_bits(), mean.to_bits());
    assert_eq!(m2s[0].to_bits(), m2.to_bits());

    // End-to-end grouped HashAggExec for STDDEV_SAMP on DECIMAL(38, 38) (routes via
    // NumericAcc::Stddev).
    let dec_dt = DataType::Decimal(38, scale);
    let schema = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("v", dec_dt, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("g", DataType::Int64, false),
        Field::new("sd", DataType::Float64, true),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::new_filled(1, raw_vals.len()),
                nulls: None,
            }),
            Vector::Flat(flat),
        ],
    )
    .unwrap();
    let agg_expr = Expr::Aggregate {
        func: AggFunc::StddevSamp,
        args: vec![col("v")],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type: DataType::Float64,
        ignore_nulls: false,
        limit: None,
    };
    let exec = HashAggExec::new(
        vec![col("g")],
        &[agg_expr],
        &schema,
        HashAggMode::Single,
        output,
        1,
        OperatorMetrics::new_arc(),
    )
    .unwrap();
    let mut state = exec.new_driver_state();
    exec.ingest_batch(&mut state, &batch).unwrap();
    let out_batches = exec.finalize_parallel(vec![state], 1, 1024).unwrap();
    assert_eq!(out_batches.len(), 1);
    let out = &out_batches[0];
    assert_eq!(out.num_rows, 1);
    let ScalarValue::Float64(got_sd) = out.column(1).get_scalar(0) else {
        panic!("expected Float64 stddev");
    };
    let expect_sd = (m2 / (n - 1) as f64).sqrt();
    assert_eq!(got_sd.to_bits(), expect_sd.to_bits());
}

fn decimal_register(values: [i128; TILE_LANES], valid: u64) -> TileRegisterFile {
    TileRegisterFile {
        lo: vec![values.map(|v| v as u64)],
        hi: vec![values.map(|v| (v >> 64) as i64)],
        valid: vec![valid],
    }
}

#[test]
fn wide_decimal_tiles_preserve_carries_for_global_and_single_run() {
    use goose_exec::test_utils::operators::hash_agg::slot::TypedAccCol;
    use goose_exec::test_utils::primitives::scatter_agg::SegmentedRun64;
    use goose_exec::test_utils::primitives::scatter_agg::global_reduce;
    use goose_exec::test_utils::primitives::scatter_agg::scatter_segmented_runs;

    let schema = Schema::from_fields([Field::nullable("v", DataType::Decimal(38, 0))]);
    let arg = col_ref(schema.field(0));
    let agg = single_aggregate(&schema, vec![], &[sum(arg.clone()), avg(arg)]);
    let args = [Some(Reg(0)); 2];
    let lanes: [u8; TILE_LANES] = std::array::from_fn(|i| i as u8);
    let m = 10i128.pow(38) - 1;
    let mixed = std::array::from_fn(|i| if i < 32 { m } else { 1 - m });

    for gid in [0, 1] {
        let mut table = fixed_accumulators(&agg.agg_specs, gid + 1);
        let mut total = WideDecimal::default();
        let mut count = 0u64;
        // A pair contributes one. The last two tiles omit opposite ends
        // of a pair through a NULL and a short tail respectively.
        for (values, valid, len) in [
            (mixed, u64::MAX, 64),
            ([m; TILE_LANES], u64::MAX, 64),
            ([1 - m; TILE_LANES], u64::MAX, 64),
            (mixed, !1, 64),
            (mixed, u64::MAX, 63),
        ] {
            let regs = decimal_register(values, valid);
            if gid == 0 {
                global_reduce(&mut table, &args, &regs, u64::MAX, len);
            } else {
                let run = SegmentedRun64 {
                    end: len as u8,
                    ..Default::default()
                };
                scatter_segmented_runs(&mut table, &args, &regs, &lanes[..len], &[run], &[1]);
            }

            // Checking only the final cancellation would miss a truncated i128 subtotal.
            for (i, &value) in values[..len].iter().enumerate() {
                if valid >> i & 1 != 0 {
                    total.add(value);
                    count += 1;
                }
            }
            let (lo, hi) = total.parts();
            let mut expected = vec![(0, 0, 0); gid + 1];
            expected[gid] = (lo, hi, count);
            for col in &table.cols {
                let TypedAccCol::Numeric(acc) = col else {
                    unreachable!()
                };
                assert_eq!(decimal_state(acc), expected, "group {gid}, {count} rows");
            }
        }
        let out = table.emit_columns(gid, 1, HashAggMode::Single).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Decimal128(159, 38, 0));
        assert_eq!(out[1].get_scalar(0), ScalarValue::Float64(0.5));
    }
}

#[test]
fn packed_decimal_partials_preserve_selected_limbs_and_narrow_overflow() {
    use goose_exec::test_utils::primitives::scatter_agg::scatter_agg;

    for precision in [18, 38] {
        let schema = Schema::from_fields([Field::nullable("v", DataType::Decimal(precision, 2))]);
        let arg = col_ref(schema.field(0));
        let agg = single_aggregate(
            &schema,
            vec![],
            &[
                sum(arg.clone()),
                avg(arg.clone()),
                min(arg.clone()),
                max(arg),
            ],
        );
        let specs = &agg.agg_specs;
        // At precision 38 each nonempty group has a total outside i128.
        let limit = 10i128.pow(u32::from(precision)) - 1;
        let dec = |v| ScalarValue::Decimal128(v, precision, 2);
        let mut values = [0i128; TILE_LANES];
        values[..5].copy_from_slice(&[limit, limit, -limit, -limit, 125]);
        values[63] = limit;
        let regs = decimal_register(values, 0b1_1111);
        let mut source = fixed_accumulators(specs, 3);
        scatter_agg(
            &mut source,
            &[Some(Reg(0)); 4],
            &regs,
            &[0, 1, 2, 3, 4, 63],
            &[0, 0, 2, 2, 2, 1],
        );
        let states = source.emit_columns(0, 3, HashAggMode::Partial).unwrap();
        let mut packed = fixed_accumulators(specs, 2);
        packed
            .merge_partials(&[0, 1, 0], &[2, 1, 0], &states)
            .unwrap();
        let expected = [
            ScalarValue::Decimal128(125, 38, 2),
            ScalarValue::Float64(0.25),
            dec(-limit),
            dec(limit),
        ];
        let out = packed.emit_columns(0, 2, HashAggMode::Single).unwrap();
        assert_eq!(out.len(), expected.len());
        for (col, value) in out.iter().zip(expected) {
            assert_eq!(col.get_scalar(0), value);
            assert!(col.get_scalar(1).is_null());
        }
        // Cancellation makes the high word constant even across the empty group.
        for (index, high) in [(0, 2), (1, 1)] {
            let spec = &specs[index];
            if index == 0 && !spec.wide_decimal_sum {
                continue;
            }
            let partials = packed.cols[index]
                .emit_slice(0, 2, spec, HashAggMode::Partial)
                .unwrap();
            assert!(matches!(&partials[high], Vector::Constant(c)
                if c.len == 2 && *c.value() == ScalarValue::Decimal128(0,38,0)));
        }
        // A full scatter can still be permuted. The last lane is the only
        // positive value and belongs to the singleton group in both reducers.
        let unit = if precision == 18 { 1 } else { 1i128 << 72 };
        let mut words = [-100 * unit; TILE_LANES];
        words[TILE_LANES - 1] = 100 * unit;
        let lanes: [u8; TILE_LANES] = std::array::from_fn(|i| (TILE_LANES - 1 - i) as u8);
        let mut gids = [1; TILE_LANES];
        gids[0] = 0;
        let input = decimal_register(words, u64::MAX);
        let mut table = fixed_accumulators(specs, 2);
        scatter_agg(&mut table, &[Some(Reg(0)); 4], &input, &lanes, &gids);
        let out = table.emit_columns(0, 2, HashAggMode::Single).unwrap();
        for (group, n) in [1i128, -63].into_iter().enumerate() {
            let total = ScalarValue::Decimal128(n * 100 * unit, 38, 2);
            let mean = ScalarValue::Float64((n.signum() * unit) as f64);
            assert_eq!(out[0].get_scalar(group), total);
            assert_eq!(out[1].get_scalar(group), mean);
        }
        if precision == 18 {
            // Bring the prefix to the i128 boundary, scatter +limit and -limit,
            // then cancel x. Only the first prefix fits throughout the sequence.
            let x = 10i128.pow(38) - 1;
            let exact = i128::MAX - x - limit;
            let specs = Arc::new(vec![specs[0].clone()]);
            for y in [exact, exact + 1, x] {
                let partials = [Vector::from_scalars(
                    &DataType::Decimal(38, 2),
                    &[x, y, -x].map(|v| ScalarValue::Decimal128(v, 38, 2)),
                )
                .unwrap()];
                let mut narrow = fixed_accumulators(&specs, 1);
                narrow.merge_partials(&[0, 0], &[0, 1], &partials).unwrap();
                scatter_agg(&mut narrow, &[Some(Reg(0))], &regs, &[0, 2], &[0, 0]);
                narrow.merge_partials(&[0], &[2], &partials).unwrap();
                let result = narrow.emit_columns(0, 1, HashAggMode::Single);
                if y == exact {
                    assert_eq!(
                        result.unwrap()[0].get_scalar(0),
                        ScalarValue::Decimal128(y, 38, 2)
                    );
                } else {
                    assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Overflow);
                }
            }
        }
    }
}
