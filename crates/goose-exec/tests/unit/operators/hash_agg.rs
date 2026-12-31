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

mod approx_quantile;
mod count_distinct;
mod exec;
mod filtered;
mod fused_decimal;
mod moments;
mod numeric;
mod ordered;
mod packed;
mod rollup;
mod scaling;
mod shared;
mod slot;
mod spill;
mod table;

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::hash_agg::adaptive::AdaptiveState;
use goose_exec::test_utils::operators::hash_agg::extended::ExtendedAgg;
use goose_exec::test_utils::operators::hash_agg::filtered as agg_filtered;
use goose_exec::test_utils::operators::hash_agg::filtered::arg_stats;
use goose_exec::test_utils::operators::hash_agg::filtered::arg_stats::ArgStats;
use goose_exec::test_utils::operators::hash_agg::slot::typed::TypedAccCol;
use goose_exec::test_utils::operators::hash_agg::*;
use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::LogicalPlan;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::TableScanSpec;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::SpillRuntime;
use goose_vector::TableSource;
use goose_vector::Vector;

use crate::unit::operators::scalar_batch;

fn arg(func: AggFunc, payload: Expr, order: Expr, data_type: DataType) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![payload, order],
        order_by: vec![],
        distinct: false,
        filter: None,
        data_type,
        ignore_nulls: false,
        limit: None,
    }
}

fn filtered_arg(
    func: AggFunc,
    payload: Expr,
    order: Expr,
    data_type: DataType,
    filter: &str,
) -> Expr {
    Expr::Aggregate {
        func,
        args: vec![payload, order],
        order_by: vec![],
        distinct: false,
        filter: Some(Box::new(col(filter))),
        data_type,
        ignore_nulls: false,
        limit: None,
    }
}

fn mix(x: u64) -> u64 {
    let mut z = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^ (z >> 31)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum KeyOrder {
    Ascending,
    Descending,
    /// Repeats keys so that ties occur within and across batches.
    Random,
}

impl KeyOrder {
    fn key(self, row: usize) -> i64 {
        match self {
            Self::Ascending => row as i64,
            Self::Descending => -(row as i64),
            Self::Random => (mix(row as u64) % 1009) as i64,
        }
    }
}

/// The first strictly best `(key, row)` of each group, as the batch update ranks it.
fn batch_best(
    keys: impl Iterator<Item = (u32, i64, usize)>,
    min: bool,
) -> BTreeMap<u32, (i64, usize)> {
    let mut best = BTreeMap::new();
    for (group, key, row) in keys {
        best.entry(group)
            .and_modify(|(k, r): &mut (i64, usize)| {
                if (min && key < *k) || (!min && key > *k) {
                    (*k, *r) = (key, row);
                }
            })
            .or_insert((key, row));
    }
    best
}

#[test]
fn high_cardinality_arg_extrema_skip_losing_rows_and_share_one_key_scan() {
    const BATCH: usize = 4096;
    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("cents", DataType::Int64, false),
        Field::new("eid", DataType::Int64, false),
    ]));
    let specs = Arc::new(
        [
            arg(AggFunc::ArgMax, col("region"), col("eid"), DataType::Utf8),
            arg(AggFunc::ArgMax, col("cents"), col("eid"), DataType::Int64),
            arg(AggFunc::ArgMin, col("cents"), col("eid"), DataType::Int64),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>(),
    );
    let region = |row: usize| format!("region-with-a-long-name-{:02}", row % 37);
    let cents = |row: usize| row as i64 * 10 - 7;
    for groups in [64usize, 65, 128, 1_000, 10_000] {
        // 7919 is prime, so this permutes the groups and spreads each across batches.
        let gid = |row: usize| ((row % groups) * 7919 % groups) as u32;
        let rows = (groups * 3).max(3 * BATCH);
        for order in [KeyOrder::Ascending, KeyOrder::Descending, KeyOrder::Random] {
            let mut accs = ColumnarAccs::new(Arc::clone(&specs));
            for _ in 0..groups {
                accs.push_group();
            }
            let mut model_max: Vec<Option<(i64, usize)>> = vec![None; groups];
            let mut model_min: Vec<Option<(i64, usize)>> = vec![None; groups];
            let (mut max_updates, mut min_updates, mut pairs) = (0u64, 0u64, 0u64);
            let mut expected = ArgStats::default();
            arg_stats::take();
            for start in (0..rows).step_by(BATCH) {
                let end = (start + BATCH).min(rows);
                let batch = scalar_batch(
                    Arc::clone(&schema),
                    &[
                        &(start..end)
                            .map(|r| ScalarValue::Utf8(region(r)))
                            .collect::<Vec<_>>(),
                        &(start..end)
                            .map(|r| ScalarValue::Int64(cents(r)))
                            .collect::<Vec<_>>(),
                        &(start..end)
                            .map(|r| ScalarValue::Int64(order.key(r)))
                            .collect::<Vec<_>>(),
                    ],
                );
                let gids: Vec<u32> = (start..end).map(gid).collect();
                let args = agg_filtered::arguments(&specs, &batch).unwrap();
                agg_filtered::update(&mut accs, end - start, Some(&gids), &[], &args);

                // Each window ranks its rows once per sharing cluster.
                for w in (start..end).step_by(agg_filtered::ARG_WINDOW) {
                    let we = (w + agg_filtered::ARG_WINDOW).min(end);
                    let keys = || (w..we).map(|r| (gid(r), order.key(r), r));
                    let max = batch_best(keys(), false);
                    pairs += max.len() as u64;
                    for (group, (key, row)) in max {
                        let state = &mut model_max[group as usize];
                        if state.is_none_or(|(k, _)| key > k) {
                            *state = Some((key, row));
                            max_updates += 1;
                        }
                    }
                    for (group, (key, row)) in batch_best(keys(), true) {
                        let state = &mut model_min[group as usize];
                        if state.is_none_or(|(k, _)| key < k) {
                            *state = Some((key, row));
                            min_updates += 1;
                        }
                    }
                    // Both ARG_MAX accumulators share one scan; ARG_MIN ranks separately.
                    expected.scans += 2;
                    expected.shared_scans += 1;
                    expected.ranked_rows += 2 * (we - w) as u64;
                }
            }
            // Only winners materialize their payload and key.
            expected.updates = 2 * max_updates + min_updates;
            expected.scalar_at = expected.updates;
            expected.key_scalars = expected.updates;
            let stats = arg_stats::take();
            // Tables no larger than a window index groups without probing.
            assert_eq!(stats.probes == 0, groups <= agg_filtered::ARG_WINDOW);
            assert!(stats.probes < 2 * rows as u64, "{}", stats.probes);
            // The scratch is exactly what an ingest reserves for a full batch.
            let reserved = agg_filtered::arg_scratch_bytes(&specs, BATCH, true);
            assert_eq!(stats.scratch_bytes, reserved as u64);
            let stats = ArgStats {
                probes: 0,
                scratch_bytes: 0,
                ..stats
            };
            assert_eq!(stats, expected, "{groups} groups, {order:?}");
            assert!(max_updates <= pairs && min_updates <= pairs);
            match order {
                KeyOrder::Descending => assert_eq!(max_updates, groups as u64),
                KeyOrder::Ascending => assert_eq!(min_updates, groups as u64),
                KeyOrder::Random => assert!(max_updates < pairs && min_updates < pairs),
            }

            let out = accs.emit_columns(0, groups, HashAggMode::Single).unwrap();
            for group in 0..groups {
                let (_, max_row) = model_max[group].unwrap();
                let (_, min_row) = model_min[group].unwrap();
                assert_eq!(
                    [0, 1, 2].map(|c| out[c].get_scalar(group)),
                    [
                        ScalarValue::Utf8(region(max_row)),
                        ScalarValue::Int64(cents(max_row)),
                        ScalarValue::Int64(cents(min_row)),
                    ],
                    "{groups} groups, {order:?}, group {group}"
                );
            }
        }
    }
}

#[test]
fn arg_extrema_on_one_key_retain_null_payloads() {
    use ScalarValue::Int64;
    use ScalarValue::Null;

    let schema = Arc::new(Schema::new(vec![
        Field::new("region", DataType::Utf8, true),
        Field::new("cents", DataType::Int64, true),
        Field::new("eid", DataType::Int64, true),
    ]));
    let specs = Arc::new(
        [
            arg(AggFunc::ArgMax, col("region"), col("eid"), DataType::Utf8),
            arg(AggFunc::ArgMax, col("cents"), col("eid"), DataType::Int64),
            arg(AggFunc::ArgMin, col("region"), col("eid"), DataType::Utf8),
            arg(AggFunc::ArgMin, col("cents"), col("eid"), DataType::Int64),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>(),
    );
    let text = |s: &str| ScalarValue::Utf8(s.into());
    let no_text = Null(DataType::Utf8);
    let no_int = Null(DataType::Int64);
    // (group, region, cents, eid)
    let rows = [
        (0, no_text.clone(), Int64(50), Int64(5)),
        (0, text("d"), no_int.clone(), Int64(4)),
        (0, text("c"), Int64(30), Int64(3)),
        (0, text("z"), Int64(99), no_int.clone()),
        (1, no_text.clone(), no_int.clone(), Int64(1)),
        (1, no_text.clone(), no_int.clone(), Int64(2)),
        (2, text("x"), Int64(1), no_int.clone()),
        (3, text("first"), Int64(1), Int64(7)),
        (3, text("second"), Int64(2), Int64(7)),
        (3, text("low"), Int64(3), Int64(1)),
        (3, text("low again"), Int64(4), Int64(1)),
    ];
    let mut accs = ColumnarAccs::new(Arc::clone(&specs));
    for _ in 0..4 {
        accs.push_group();
    }
    let run = |accs: &mut ColumnarAccs, rows: &[(u32, ScalarValue, ScalarValue, ScalarValue)]| {
        let column = |f: fn(&(u32, ScalarValue, ScalarValue, ScalarValue)) -> ScalarValue| {
            rows.iter().map(f).collect::<Vec<_>>()
        };
        let batch = scalar_batch(
            Arc::clone(&schema),
            &[
                &column(|r| r.1.clone()),
                &column(|r| r.2.clone()),
                &column(|r| r.3.clone()),
            ],
        );
        let gids: Vec<u32> = rows.iter().map(|r| r.0).collect();
        let args = agg_filtered::arguments(&specs, &batch).unwrap();
        arg_stats::take();
        agg_filtered::update(accs, rows.len(), Some(&gids), &[], &args);
        arg_stats::take()
    };
    let stats = run(&mut accs, &rows);
    // NULL payloads do not disqualify a row, so accumulators on the same key share one scan.
    assert_eq!((stats.scans, stats.shared_scans), (2, 2));
    assert_eq!(stats.scalar_at, stats.updates);
    let out = |accs: &ColumnarAccs| {
        let cols = accs.emit_columns(0, 4, HashAggMode::Single).unwrap();
        (0..4)
            .map(|g| (0..4).map(|c| cols[c].get_scalar(g)).collect::<Vec<_>>())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        out(&accs),
        [
            vec![no_text.clone(), Int64(50), text("c"), Int64(30)],
            vec![
                no_text.clone(),
                no_int.clone(),
                no_text.clone(),
                no_int.clone()
            ],
            vec![
                no_text.clone(),
                no_int.clone(),
                no_text.clone(),
                no_int.clone()
            ],
            vec![text("first"), Int64(1), text("low"), Int64(3)],
        ]
    );

    // Partial/Final merge must preserve a NULL winner carried by a strictly more extreme key.
    let mut partial_null_winner = ColumnarAccs::new(Arc::clone(&specs));
    partial_null_winner.push_group();
    run(
        &mut partial_null_winner,
        &[(0, no_text.clone(), Int64(50), Int64(10))],
    );
    let mut partial_non_null = ColumnarAccs::new(Arc::clone(&specs));
    partial_non_null.push_group();
    run(
        &mut partial_non_null,
        &[(0, text("fallback"), Int64(10), Int64(5))],
    );
    let mut merged = ColumnarAccs::new(Arc::clone(&specs));
    merged.push_group();
    for p in [&partial_non_null, &partial_null_winner] {
        let cols = p.emit_columns(0, 1, HashAggMode::Partial).unwrap();
        merged.merge_partials(&[0], &[], &cols).unwrap();
    }
    let merged_out = merged.emit_columns(0, 1, HashAggMode::Single).unwrap();
    assert_eq!(
        [
            merged_out[0].get_scalar(0),
            merged_out[1].get_scalar(0),
            merged_out[2].get_scalar(0),
            merged_out[3].get_scalar(0),
        ],
        [no_text.clone(), Int64(50), text("fallback"), Int64(10)]
    );

    // Without NULL payloads, each direction scans the key once. A tie keeps
    // the earlier winner and a strictly better key replaces it.
    let stats = run(
        &mut accs,
        &[
            (0, text("e"), Int64(60), Int64(6)),
            (3, text("tie"), Int64(9), Int64(7)),
            (3, text("lowest"), Int64(8), Int64(0)),
        ],
    );
    assert_eq!((stats.scans, stats.shared_scans), (2, 2));
    assert_eq!((stats.updates, stats.scalar_at), (4, 4));
    assert_eq!(
        out(&accs)[0],
        [text("e"), Int64(60), text("c"), Int64(30)].to_vec()
    );
    assert_eq!(
        out(&accs)[3],
        [text("first"), Int64(1), text("lowest"), Int64(8)].to_vec()
    );
}

/// Reverses a column behind dictionary codes and masks every eleventh code.
/// A masked code points past the dictionary when `oob` is set.
fn dictionary(vector: &Vector, oob: bool) -> Vector {
    let n = vector.len();
    let values: Vec<_> = (0..n).rev().map(|i| vector.get_scalar(i)).collect();
    let valid = |i: usize| i % 11 != 3;
    Vector::Dictionary(DictionaryVector {
        values: Arc::new(
            Vector::from_scalars(&vector.data_type(), &values)
                .unwrap()
                .to_flat(),
        ),
        indices: goose_vector::AlignedBuffer::from_slice(
            &(0..n)
                .map(|i| {
                    if oob && !valid(i) {
                        u32::MAX
                    } else {
                        (n - 1 - i) as u32
                    }
                })
                .collect::<Vec<_>>(),
        ),
        nulls: Some(Bitmap::from_bools(&(0..n).map(valid).collect::<Vec<_>>())),
    })
}

/// Equality that also distinguishes float bit patterns and decimal scales.
fn same_bits(a: &ScalarValue, b: &ScalarValue) -> bool {
    match (a, b) {
        (ScalarValue::Float64(x), ScalarValue::Float64(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Float32(x), ScalarValue::Float32(y)) => x.to_bits() == y.to_bits(),
        (ScalarValue::Decimal128(x, p, s), ScalarValue::Decimal128(y, q, t)) => {
            (x, p, s) == (y, q, t)
        }
        (ScalarValue::Variant(x), ScalarValue::Variant(y)) => x.as_bytes() == y.as_bytes(),
        _ => a == b,
    }
}

/// NaNs with distinct payload bits and both signed zeros.
fn odd_f64(h: u64) -> f64 {
    [
        f64::from_bits(0x7FF8_0000_0000_0001),
        f64::from_bits(0xFFF8_0000_0000_0002),
        f64::NAN,
        -0.0,
        0.0,
    ][(h % 5) as usize]
}

/// Ordering keys drawn from small pools so that ties are common.
fn order_pool(ty: &DataType) -> Vec<ScalarValue> {
    use ScalarValue::*;
    match ty {
        DataType::Int8 => [i8::MIN, -1, 0, i8::MAX].map(Int8).to_vec(),
        DataType::Int16 => [i16::MIN, -1, 0, i16::MAX].map(Int16).to_vec(),
        DataType::Int32 => [i32::MIN, -1, 0, i32::MAX].map(Int32).to_vec(),
        DataType::Int64 => (-3..4).map(Int64).collect(),
        DataType::UInt8 => [0, 1, u8::MAX].map(UInt8).to_vec(),
        DataType::UInt16 => [0, 1, u16::MAX].map(UInt16).to_vec(),
        DataType::UInt32 => [0, 1, u32::MAX].map(UInt32).to_vec(),
        DataType::UInt64 => [0, 1, u64::MAX].map(UInt64).to_vec(),
        DataType::Float32 => [
            f32::NAN,
            -0.0,
            0.0,
            f32::INFINITY,
            -1.5,
            f32::from_bits(0xFFC0_0001),
        ]
        .map(Float32)
        .to_vec(),
        DataType::Float64 => vec![
            Float64(f64::NAN),
            Float64(-0.0),
            Float64(0.0),
            Float64(f64::INFINITY),
            Float64(f64::NEG_INFINITY),
            Float64(1.5),
            Float64(-f64::NAN),
            Float64(f64::from_bits(0x7FF8_0000_0000_0001)),
        ],
        DataType::Binary => [vec![], vec![0], vec![0, 255], vec![255]]
            .map(Binary)
            .to_vec(),
        DataType::Variant => [-2, 0, 9]
            .map(|v| Variant(goose_ir::VariantValue::int(v)))
            .to_vec(),
        DataType::Decimal(..) => [-12_345, -5, 0, 5, 99_999]
            .map(|v| Decimal128(v, 12, 2))
            .to_vec(),
        DataType::Utf8 => ["", "a", "b", "an out-of-line ordering key", "界"]
            .map(|s| Utf8(s.into()))
            .to_vec(),
        DataType::TimestampMicros => [i64::MIN, -1, 0, 1_700_000_000_000_000]
            .map(TimestampMicros)
            .to_vec(),
        DataType::Date32 => [-1, 0, 19_000].map(Date32).to_vec(),
        DataType::Boolean => vec![Boolean(false), Boolean(true)],
        other => unreachable!("{other:?}"),
    }
}

#[test]
fn arg_extrema_match_row_at_a_time_reference_across_types_encodings_and_filters() {
    // Batches span two ranking windows.
    const ROWS: usize = 1_500;
    let order_types = [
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
        DataType::Decimal(12, 2),
        DataType::Utf8,
        DataType::Binary,
        DataType::Variant,
        DataType::TimestampMicros,
        DataType::Date32,
        DataType::Boolean,
    ];
    for order_type in order_types {
        let schema = Arc::new(Schema::new(vec![
            Field::new("p_text", DataType::Utf8, true),
            Field::new("p_float", DataType::Float64, true),
            Field::new("p_dec", DataType::Decimal(18, 3), true),
            Field::new("o", order_type.clone(), true),
            Field::new("f", DataType::Boolean, true),
            Field::new("g", DataType::Boolean, true),
            Field::new("o2", DataType::Int64, true),
        ]));
        let mut aggs = Vec::new();
        for func in [AggFunc::ArgMin, AggFunc::ArgMax] {
            for (payload, ty) in [
                (col("p_text"), DataType::Utf8),
                (col("p_float"), DataType::Float64),
                (col("p_dec"), DataType::Decimal(18, 3)),
                (lit(ScalarValue::Int64(7)), DataType::Int64),
            ] {
                aggs.push(arg(func, payload.clone(), col("o"), ty.clone()));
                aggs.push(filtered_arg(func, payload, col("o"), ty, "f"));
            }
            // Another filter mask, another ordering column and a literal key.
            aggs.push(filtered_arg(
                func,
                col("p_text"),
                col("o"),
                DataType::Utf8,
                "g",
            ));
            aggs.push(arg(func, col("p_float"), col("o2"), DataType::Float64));
            aggs.push(filtered_arg(
                func,
                col("p_dec"),
                col("o2"),
                DataType::Decimal(18, 3),
                "g",
            ));
            aggs.push(arg(
                func,
                col("p_float"),
                lit(ScalarValue::Int64(3)),
                DataType::Float64,
            ));
        }
        let specs = Arc::new(
            aggs.iter()
                .map(|e| AggSpec::from_expr(e, &schema).unwrap())
                .collect::<Vec<_>>(),
        );
        let pool = order_pool(&order_type);
        let pick = |seed: u64, row: usize, null_every: u64| {
            let h = mix(seed ^ (row as u64).wrapping_mul(0x100_0000_01B3));
            (!h.is_multiple_of(null_every)).then_some(h >> 8)
        };
        let columns = |batch: usize| {
            let rows = (0..ROWS).map(|i| batch * ROWS + i);
            let text = rows
                .clone()
                .map(|r| match pick(1, r, 9) {
                    Some(h) => ScalarValue::Utf8(format!("payload-{}-with-padding", h % 50)),
                    None => ScalarValue::Null(DataType::Utf8),
                })
                .collect::<Vec<_>>();
            let float = rows
                .clone()
                .map(|r| match pick(2, r, 7) {
                    Some(h) if h % 3 == 0 => ScalarValue::Float64(odd_f64(h / 3)),
                    Some(h) => ScalarValue::Float64(h as f64),
                    None => ScalarValue::Null(DataType::Float64),
                })
                .collect::<Vec<_>>();
            let dec = rows
                .clone()
                .map(|r| match pick(3, r, 8) {
                    Some(h) => ScalarValue::Decimal128(i128::from(h % 100_000) - 50_000, 18, 3),
                    None => ScalarValue::Null(DataType::Decimal(18, 3)),
                })
                .collect::<Vec<_>>();
            let order = rows
                .clone()
                .map(|r| match pick(4, r, 6) {
                    Some(h) => pool[(h % pool.len() as u64) as usize].clone(),
                    None => ScalarValue::Null(order_type.clone()),
                })
                .collect::<Vec<_>>();
            let mask = |seed| {
                rows.clone()
                    .map(|r| match pick(seed, r, 5) {
                        Some(h) => ScalarValue::Boolean(h % 3 != 0),
                        None => ScalarValue::Null(DataType::Boolean),
                    })
                    .collect::<Vec<_>>()
            };
            let order2 = rows
                .clone()
                .map(|r| match pick(7, r, 4) {
                    Some(h) => ScalarValue::Int64((h % 13) as i64),
                    None => ScalarValue::Null(DataType::Int64),
                })
                .collect::<Vec<_>>();
            [text, float, dec, order, mask(5), mask(6), order2]
                .iter()
                .zip(schema.fields())
                .map(|(values, field)| Vector::from_scalars(&field.data_type, values).unwrap())
                .collect::<Vec<_>>()
        };
        // Three groups index directly; two thousand exceed a window and probe.
        for groups in [3u32, 2_000] {
            for encoded in [false, true] {
                for selected in [false, true] {
                    let mut accs = ColumnarAccs::new(Arc::clone(&specs));
                    for _ in 0..groups {
                        accs.push_group();
                    }
                    let mut reference: Vec<Vec<ExtendedAgg>> = specs
                        .iter()
                        .map(|s| (0..groups).map(|_| ExtendedAgg::new(s)).collect())
                        .collect();
                    arg_stats::take();
                    for b in 0..3 {
                        let vectors = columns(b)
                            .into_iter()
                            .enumerate()
                            .map(|(c, v)| {
                                // Encode the text payload and both ordering keys.
                                if encoded && matches!(c, 0 | 3 | 6) {
                                    dictionary(&v, c == 3)
                                } else {
                                    v
                                }
                            })
                            .collect::<Vec<_>>();
                        let mut batch = RowVector::new(Arc::clone(&schema), vectors).unwrap();
                        let active: Vec<usize> = if selected {
                            (0..ROWS).filter(|r| r % 5 != 2).collect()
                        } else {
                            Vec::new()
                        };
                        if selected {
                            batch = batch.with_selection(SelectivityVector::from_bitmap(
                                Bitmap::from_bools(
                                    &(0..ROWS).map(|r| r % 5 != 2).collect::<Vec<_>>(),
                                ),
                            ));
                        }
                        let positions = if selected { active.len() } else { ROWS };
                        let row_of = |p: usize| if selected { active[p] } else { p };
                        let gids: Vec<u32> = (0..positions)
                            .map(|p| {
                                (mix(row_of(p) as u64 + b as u64 * 7) % u64::from(groups)) as u32
                            })
                            .collect();
                        let args = agg_filtered::arguments(&specs, &batch).unwrap();
                        agg_filtered::update(&mut accs, positions, Some(&gids), &active, &args);
                        let scalar = |e: &Expr, row: usize| match e {
                            Expr::Literal(v) => v.clone(),
                            Expr::Column { name, .. } => {
                                let c = schema.fields.iter().position(|f| f.name == *name);
                                batch.column(c.unwrap()).get_scalar(row)
                            }
                            other => unreachable!("{other:?}"),
                        };
                        for (s, spec) in specs.iter().enumerate() {
                            for (p, &gid) in gids.iter().enumerate() {
                                let row = row_of(p);
                                if spec
                                    .filter_expr
                                    .as_ref()
                                    .is_some_and(|f| scalar(f, row) != ScalarValue::Boolean(true))
                                {
                                    continue;
                                }
                                let value = scalar(spec.arg_expr.as_ref().unwrap(), row);
                                let order = scalar(spec.extra_arg.as_ref().unwrap(), row);
                                reference[s][gid as usize].add(&value, Some(&order));
                            }
                        }
                    }
                    let stats = arg_stats::take();
                    // Matching scalar kinds never fall back to the per-row path.
                    assert_eq!(stats.scalar_at, stats.updates, "{order_type:?}");
                    assert_eq!(stats.key_scalars, stats.updates, "{order_type:?}");
                    assert_eq!(stats.probe_fallbacks, 0);
                    // Partial states carry the winning key, so they must match bit for bit.
                    let out = accs
                        .emit_columns(0, groups as usize, HashAggMode::Partial)
                        .unwrap();
                    let mut c = 0;
                    for (s, spec) in specs.iter().enumerate() {
                        for (g, state) in reference[s].iter().enumerate() {
                            let want = state.partial(spec).unwrap();
                            let got = [out[c].get_scalar(g), out[c + 1].get_scalar(g)];
                            assert!(
                                got.iter().zip(&want).all(|(a, b)| same_bits(a, b)),
                                "{order_type:?} groups={groups} encoded={encoded} \
                                 selected={selected} spec={s} group={g}: {got:?} != {want:?}"
                            );
                        }
                        c += 2;
                    }
                }
            }
        }
    }
}

#[test]
fn typed_state_comparison_rescales_decimals_and_falls_back_on_other_kinds() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Int64, false),
        Field::new("o", DataType::Decimal(10, 2), false),
    ]));
    let spec = AggSpec::from_expr(
        &arg(AggFunc::ArgMax, col("v"), col("o"), DataType::Int64),
        &schema,
    )
    .unwrap();
    let specs = Arc::new(vec![spec]);
    for (current, typed_wins) in [
        // 1.000 at scale 3 equals 1.00, so the earlier state keeps the tie.
        (ScalarValue::Decimal128(1_000, 12, 3), Some(false)),
        (ScalarValue::Decimal128(999, 12, 3), Some(true)),
        // Extreme magnitudes and scales compare without overflow.
        (ScalarValue::Decimal128(i128::MAX, 38, 0), Some(false)),
        (ScalarValue::Decimal128(-i128::MAX, 38, 0), Some(true)),
        (ScalarValue::Decimal128(i128::MAX, 38, 38), Some(false)),
        (ScalarValue::Decimal128(1, 38, 38), Some(true)),
        (
            ScalarValue::Decimal128(100_000_000_000, 38, 11),
            Some(false),
        ),
        // A state of another kind compares by kind through the scalar path.
        (ScalarValue::Int64(i64::MAX), None),
    ] {
        let mut accs = ColumnarAccs::new(Arc::clone(&specs));
        accs.push_group();
        accs.merge_partials(
            &[0],
            &[],
            &[
                Vector::new_constant(ScalarValue::Int64(-1), 1),
                Vector::new_constant(current.clone(), 1),
            ],
        )
        .unwrap();
        let batch = scalar_batch(
            Arc::clone(&schema),
            &[
                &[ScalarValue::Int64(5)],
                &[ScalarValue::Decimal128(100, 10, 2)],
            ],
        );
        let args = agg_filtered::arguments(&specs, &batch).unwrap();
        arg_stats::take();
        agg_filtered::update(&mut accs, 1, Some(&[0]), &[], &args);
        let stats = arg_stats::take();
        let wins = ScalarValue::Decimal128(100, 10, 2) > current;
        assert!(typed_wins.is_none_or(|w| w == wins), "{current:?}");
        let out = accs.emit_columns(0, 1, HashAggMode::Single).unwrap();
        assert_eq!(
            out[0].get_scalar(0),
            ScalarValue::Int64(if wins { 5 } else { -1 }),
            "{current:?}"
        );
        let fallback = typed_wins.is_none();
        assert_eq!(stats.updates, u64::from(wins && !fallback), "{current:?}");
        // The scalar path materializes the key, then the payload only if it wins.
        let keys = u64::from(fallback);
        assert_eq!(stats.scalar_at, keys + u64::from(wins), "{current:?}");
    }
}

fn text_batch(schema: &Arc<Schema>, rows: &[(&str, i64)]) -> RowVector {
    scalar_batch(
        Arc::clone(schema),
        &[
            &rows
                .iter()
                .map(|(v, _)| ScalarValue::Utf8((*v).into()))
                .collect::<Vec<_>>(),
            &rows
                .iter()
                .map(|(_, o)| ScalarValue::Int64(*o))
                .collect::<Vec<_>>(),
        ],
    )
}

#[test]
fn arg_winner_replacement_tracks_state_bytes_without_a_full_recount() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
    ]));
    let specs = Arc::new(vec![
        AggSpec::from_expr(
            &arg(AggFunc::ArgMax, col("v"), col("o"), DataType::Utf8),
            &schema,
        )
        .unwrap(),
    ]);
    let mut accs = ColumnarAccs::new(Arc::clone(&specs));
    for _ in 0..3 {
        accs.push_group();
    }
    let ingest = |accs: &mut ColumnarAccs, rows: &[(&str, i64)], gids: &[u32]| {
        let args = agg_filtered::arguments(&specs, &text_batch(&schema, rows)).unwrap();
        agg_filtered::update(accs, rows.len(), Some(gids), &[], &args);
        let TypedAccCol::Fallback(slots) = &accs.cols[0] else {
            unreachable!()
        };
        let (tracked, walked, recount) = slots.accounting();
        assert!(!recount, "a winner update must not force a full walk");
        assert_eq!(tracked, walked);
        tracked
    };
    let long = "a payload long enough to live out of line";
    let start = ingest(&mut accs, &[("short", 1), (long, 1)], &[0, 1]);
    let grown = ingest(&mut accs, &[(&long.repeat(4), 2)], &[0]);
    assert!(grown > start, "{start} -> {grown}");
    let shrunk = ingest(&mut accs, &[("tiny", 3)], &[0]);
    assert!(shrunk < grown, "{grown} -> {shrunk}");
    let same = long.replace('a', "b");
    assert_eq!(ingest(&mut accs, &[(&same, 2)], &[1]), shrunk);
    // Losing and tying rows leave every state untouched.
    arg_stats::take();
    assert_eq!(
        ingest(&mut accs, &[("loser", 0), ("tie", 3), ("x", 1)], &[0, 0, 1]),
        shrunk
    );
    assert_eq!(arg_stats::take().updates, 0);

    // A state of another scalar kind takes the scalar path, still incrementally.
    let mut other = ColumnarAccs::new(Arc::clone(&specs));
    other.push_group();
    other
        .merge_partials(
            &[0],
            &[],
            &[
                Vector::new_constant(ScalarValue::Utf8("kept".into()), 1),
                Vector::new_constant(ScalarValue::Float64(1.0), 1),
            ],
        )
        .unwrap();
    // Restoring a partial writes the states directly; one measurement settles it.
    other.approx_memory_bytes();
    let before = ingest(&mut other, &[("never", 9)], &[0]);
    assert!(before > 0);
}

#[test]
fn arg_ties_keep_the_first_state_across_batches_merges_and_restored_partials() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
    ]));
    let specs = Arc::new(
        [AggFunc::ArgMax, AggFunc::ArgMin]
            .map(|f| AggSpec::from_expr(&arg(f, col("v"), col("o"), DataType::Utf8), &schema))
            .into_iter()
            .collect::<Result<Vec<_>, _>>()
            .unwrap(),
    );
    let ingest = |accs: &mut ColumnarAccs, rows: &[(&str, i64)]| {
        let args = agg_filtered::arguments(&specs, &text_batch(&schema, rows)).unwrap();
        let gids = vec![0; rows.len()];
        agg_filtered::update(accs, rows.len(), Some(&gids), &[], &args);
    };
    let results = |accs: &ColumnarAccs| {
        let out = accs.emit_columns(0, 1, HashAggMode::Single).unwrap();
        [out[0].get_scalar(0), out[1].get_scalar(0)]
    };
    let text = |s: &str| ScalarValue::Utf8(s.into());
    let accs = |rows: &[&[(&str, i64)]]| {
        let mut accs = ColumnarAccs::new(Arc::clone(&specs));
        accs.push_group();
        for batch in rows {
            ingest(&mut accs, batch);
        }
        accs
    };
    // Ties within a batch, then across batches, keep the first row.
    let first = accs(&[&[("a1", 5), ("a2", 5)], &[("a3", 5)]]);
    assert_eq!(results(&first), [text("a1"), text("a1")]);
    let second = accs(&[&[("b1", 5)]]);

    // Driver states merge into the receiving state, which wins a tie.
    let mut merged = accs(&[&[("a1", 5)]]);
    merged.merge_group_from(0, &second, 0);
    assert_eq!(results(&merged), [text("a1"), text("a1")]);
    let mut merged = accs(&[&[("b1", 5)]]);
    merged.merge_group_from(0, &first, 0);
    assert_eq!(results(&merged), [text("b1"), text("b1")]);

    // Partial states, as a final stage or a spill restore reads them, merge in
    // row order; a later tying row keeps the restored winner.
    let partial = |accs: &ColumnarAccs| accs.emit_columns(0, 1, HashAggMode::Partial).unwrap();
    let mut restored = ColumnarAccs::new(Arc::clone(&specs));
    restored.push_group();
    restored
        .merge_partials(&[0], &[], &partial(&second))
        .unwrap();
    restored
        .merge_partials(&[0], &[], &partial(&first))
        .unwrap();
    assert_eq!(results(&restored), [text("b1"), text("b1")]);
    ingest(&mut restored, &[("c1", 5)]);
    assert_eq!(results(&restored), [text("b1"), text("b1")]);
    ingest(&mut restored, &[("c2", 6), ("c3", 4)]);
    assert_eq!(results(&restored), [text("c2"), text("c3")]);
}

#[test]
fn arg_updates_ignore_empty_batches_and_bound_scratch_for_any_batch_size() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
    ]));
    let specs = Arc::new(vec![
        AggSpec::from_expr(
            &arg(AggFunc::ArgMin, col("v"), col("o"), DataType::Utf8),
            &schema,
        )
        .unwrap(),
    ]);
    // The scratch reservation stops growing at one window, and a global
    // aggregate keeps its winner on the stack.
    let window = agg_filtered::arg_scratch_bytes(&specs, agg_filtered::ARG_WINDOW, true);
    assert!(window > 0);
    assert_eq!(
        agg_filtered::arg_scratch_bytes(&specs, 1 << 20, true),
        window
    );
    assert!(agg_filtered::arg_scratch_bytes(&specs, 1, true) < window);
    assert_eq!(agg_filtered::arg_scratch_bytes(&[], 1 << 20, true), 0);
    let global = agg_filtered::arg_scratch_bytes(&specs, 1 << 20, false);
    assert_eq!(global, agg_filtered::arg_scratch_bytes(&specs, 1, false));
    assert!(global < agg_filtered::arg_scratch_bytes(&specs, 1, true));

    // A table with a large group ID and an empty batch.
    let groups = 70_000;
    let mut accs = ColumnarAccs::new(Arc::clone(&specs));
    for _ in 0..groups {
        accs.push_group();
    }
    arg_stats::take();
    let empty = text_batch(&schema, &[]);
    let args = agg_filtered::arguments(&specs, &empty).unwrap();
    agg_filtered::update(&mut accs, 0, Some(&[]), &[], &args);
    assert_eq!(arg_stats::take(), ArgStats::default());
    let last = groups as u32 - 1;
    let batch = text_batch(&schema, &[("x", 3), ("y", 1), ("z", 2)]);
    let args = agg_filtered::arguments(&specs, &batch).unwrap();
    agg_filtered::update(&mut accs, 3, Some(&[last, 0, last]), &[], &args);
    let out = accs.emit_columns(0, groups, HashAggMode::Single).unwrap();
    assert_eq!(out[0].get_scalar(groups - 1), ScalarValue::Utf8("z".into()));
    assert_eq!(out[0].get_scalar(0), ScalarValue::Utf8("y".into()));
    assert!(out[0].get_scalar(1).is_null());
}

#[test]
fn colliding_group_ids_fall_back_row_at_a_time_inside_each_filter() {
    const GROUPS: usize = 512;
    const ROWS: usize = 16;
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
        Field::new("f", DataType::Boolean, false),
        Field::new("g", DataType::Boolean, false),
    ]));
    let specs = Arc::new(
        [
            filtered_arg(AggFunc::ArgMin, col("v"), col("o"), DataType::Utf8, "f"),
            filtered_arg(AggFunc::ArgMax, col("v"), col("o"), DataType::Utf8, "g"),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>(),
    );
    // Sixteen distinct IDs share one bucket of the window's 32-slot table, so
    // mapping them takes 136 probe steps against a budget of 128.
    let bucket = |gid: u32| u64::from(gid).wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 59;
    let gids: Vec<u32> = (0..GROUPS as u32)
        .filter(|&gid| bucket(gid) == bucket(1))
        .take(ROWS)
        .collect();
    assert_eq!(gids.len(), ROWS);
    // Each filter admits one row. The filtered payloads and keys are compacted,
    // so every rejected row maps to the admitted row's values.
    let (min_row, max_row) = (5, 11);
    let payload = |r: usize| ScalarValue::Utf8(format!("payload-{r}"));
    let batch = scalar_batch(
        Arc::clone(&schema),
        &[
            &(0..ROWS).map(payload).collect::<Vec<_>>(),
            &(0..ROWS)
                .map(|r| ScalarValue::Int64((r % 3) as i64))
                .collect::<Vec<_>>(),
            &(0..ROWS)
                .map(|r| ScalarValue::Boolean(r == min_row))
                .collect::<Vec<_>>(),
            &(0..ROWS)
                .map(|r| ScalarValue::Boolean(r == max_row))
                .collect::<Vec<_>>(),
        ],
    );
    let mut accs = ColumnarAccs::new(Arc::clone(&specs));
    for _ in 0..GROUPS {
        accs.push_group();
    }
    let args = agg_filtered::arguments(&specs, &batch).unwrap();
    arg_stats::take();
    agg_filtered::update(&mut accs, ROWS, Some(&gids), &[], &args);
    let stats = arg_stats::take();
    assert_eq!(stats.probe_fallbacks, 1);
    assert_eq!(stats.probes, (ROWS * agg_filtered::ARG_PROBE_BUDGET) as u64);
    assert_eq!((stats.scans, stats.ranked_rows), (0, 0));
    let out = accs.emit_columns(0, GROUPS, HashAggMode::Single).unwrap();
    for (c, row) in [(0, min_row), (1, max_row)] {
        for g in 0..GROUPS {
            let got = out[c].get_scalar(g);
            if g == gids[row] as usize {
                assert_eq!(got, payload(row), "column {c}");
            } else {
                assert!(got.is_null(), "column {c} group {g}: {got:?}");
            }
        }
    }
}

/// The tracked bytes, the bytes a full walk would count, and the recount
/// flag of every row-state column of a local or global driver state.
fn state_accounting(state: &DriverAggState) -> Vec<(usize, usize, bool)> {
    let accs = match state {
        DriverAggState::Global { accs, .. } => accs,
        DriverAggState::I64(AdaptiveState::Local { table, .. }) => &table.accs,
        DriverAggState::Utf8(AdaptiveState::Local { table, .. }) => &table.accs,
        DriverAggState::Row(AdaptiveState::Local { table, .. }) => &table.accs,
        _ => panic!("expected a local or global driver state"),
    };
    accs.cols
        .iter()
        .filter_map(|col| match col {
            TypedAccCol::Fallback(slots) => Some(slots.accounting()),
            _ => None,
        })
        .collect()
}

/// Ingests `batch` while the pool has only `headroom` bytes left, if given.
/// Returns the ARG_MIN / ARG_MAX work and the state bytes they track, which
/// must match a full walk before the state is charged.
fn ingest_with_headroom(
    agg: &HashAggExec,
    pool: &Arc<goose_exec::MemoryPool>,
    state: &mut DriverAggState,
    retained: &mut MemoryReservation,
    batch: &RowVector,
    headroom: Option<usize>,
) -> (ArgStats, usize) {
    let mut hog = MemoryReservation::new(Some(pool.clone()), "hog");
    if let Some(headroom) = headroom {
        hog.try_grow(pool.available_bytes() - headroom).unwrap();
    }
    arg_stats::take();
    let ingest = agg
        .try_ingest_batch(state, batch, false, true, false, Some(retained))
        .unwrap();
    assert!(matches!(ingest, Ingest::Applied));
    let stats = arg_stats::take();
    // Only winners materialize their payload and key.
    assert_eq!(stats.scalar_at, stats.updates);
    assert_eq!(stats.key_scalars, stats.updates);
    let mut tracked = 0;
    for (bytes, walked, recount) in state_accounting(state) {
        assert!(!recount, "an update forced a walk over every group");
        assert_eq!(bytes, walked);
        tracked += bytes;
    }
    drop(hog);
    state.charge_to(retained).unwrap();
    (stats, tracked)
}

#[test]
fn arg_extrema_update_row_at_a_time_when_the_pool_refuses_ranking_scratch() {
    // Sixty-four accumulators over four-row batches: the per-accumulator
    // metadata is most of the ranking scratch.
    const AGGS: usize = 64;
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
        Field::new("f", DataType::Boolean, false),
    ]));
    let aggs: Vec<Expr> = (0..AGGS)
        .map(|i| {
            let func = [AggFunc::ArgMin, AggFunc::ArgMax][i % 2];
            if i % 4 < 2 {
                arg(func, col("v"), col("o"), DataType::Utf8)
            } else {
                filtered_arg(func, col("v"), col("o"), DataType::Utf8, "f")
            }
        })
        .collect();
    let batch = |b: usize| {
        let rows = b * 4..b * 4 + 4;
        scalar_batch(
            Arc::clone(&schema),
            &[
                &rows
                    .clone()
                    .map(|r| ScalarValue::Int64((r % 2) as i64))
                    .collect::<Vec<_>>(),
                &rows
                    .clone()
                    .map(|r| ScalarValue::Utf8(format!("v{r}")))
                    .collect::<Vec<_>>(),
                &rows
                    .clone()
                    .map(|r| ScalarValue::Int64((r * 7 % 5) as i64))
                    .collect::<Vec<_>>(),
                &rows
                    .map(|r| ScalarValue::Boolean(r % 3 != 1))
                    .collect::<Vec<_>>(),
            ],
        )
    };
    for grouped in [false, true] {
        let keys = if grouped { vec![col("k")] } else { vec![] };
        let fields = keys
            .iter()
            .map(|_| Field::new("k", DataType::Int64, false))
            .chain((0..AGGS).map(|i| Field::new(format!("a{i}"), DataType::Utf8, true)))
            .collect();
        let pool = goose_exec::MemoryPool::new(64 << 20);
        let agg = HashAggExec::new(
            keys,
            &aggs,
            &schema,
            HashAggMode::Single,
            Arc::new(Schema::new(fields)),
            1,
            OperatorMetrics::new_arc(),
        )
        .unwrap()
        .with_memory_pool(Some(&pool));
        let scratch = agg_filtered::arg_scratch_bytes(&agg.agg_specs, 4, grouped);
        assert!(scratch > agg_filtered::arg_scratch_bytes(&agg.agg_specs[..1], 4, grouped));
        // Leaves the pool `headroom` bytes while each later batch is ingested.
        // The first batch creates every group with room to spare.
        let run = |headroom: Option<usize>| {
            let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
            let mut state = agg.new_driver_state();
            for b in 0..6 {
                let headroom = headroom.filter(|_| b > 0);
                let (stats, _) = ingest_with_headroom(
                    &agg,
                    &pool,
                    &mut state,
                    &mut retained,
                    &batch(b),
                    headroom,
                );
                let ranked = headroom.is_none_or(|h| h >= scratch);
                assert_eq!(stats.scans > 0, ranked, "batch {b} headroom {headroom:?}");
                assert_eq!(stats.unranked_rows > 0, !ranked, "batch {b}");
                let expected = if ranked { scratch } else { 0 };
                assert_eq!(stats.scratch_bytes, expected as u64, "batch {b}");
            }
            let mut rows: Vec<_> = agg
                .finalize_parallel(vec![state], 1, 1024)
                .unwrap()
                .iter()
                .flat_map(rows_of)
                .collect();
            rows.sort();
            rows
        };
        let ranked = run(None);
        assert_eq!(ranked.len(), if grouped { 2 } else { 1 });
        assert!(ranked.iter().flatten().all(|v| !v.is_null()));
        // One byte short of the ranking scratch, the same accumulators update
        // row at a time with identical results; exactly enough ranks again.
        assert_eq!(run(Some(scratch - 1)), ranked, "grouped={grouped}");
        assert_eq!(run(Some(scratch)), ranked, "grouped={grouped}");
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn refused_ranking_scratch_never_materializes_losing_variable_width_keys() {
    const BIG: usize = 1 << 20;
    for ty in [DataType::Utf8, DataType::Binary] {
        let key = |c: char, len: usize| match ty {
            DataType::Utf8 => ScalarValue::Utf8(c.to_string().repeat(len)),
            _ => ScalarValue::Binary(vec![c as u8; len]),
        };
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
            Field::new("o", ty.clone(), false),
        ]));
        let aggs = [AggFunc::ArgMax, AggFunc::ArgMin]
            .map(|func| arg(func, col("v"), col("o"), DataType::Utf8));
        // Two rows per group, each with a payload and an ordering key.
        let batch = |rows: [(&str, ScalarValue); 2]| {
            let rows: Vec<_> = (0..2)
                .flat_map(|k| rows.clone().map(|(v, o)| (k, v, o)))
                .collect();
            scalar_batch(
                Arc::clone(&schema),
                &[
                    &rows
                        .iter()
                        .map(|(k, _, _)| ScalarValue::Int64(*k))
                        .collect::<Vec<_>>(),
                    &rows
                        .iter()
                        .map(|(_, v, _)| ScalarValue::Utf8((*v).into()))
                        .collect::<Vec<_>>(),
                    &rows.iter().map(|(_, _, o)| o.clone()).collect::<Vec<_>>(),
                ],
            )
        };
        for grouped in [false, true] {
            let keys = if grouped { vec![col("k")] } else { vec![] };
            let fields = keys
                .iter()
                .map(|_| Field::new("k", DataType::Int64, false))
                .chain(["hi", "lo"].map(|name| Field::new(name, DataType::Utf8, true)))
                .collect();
            let pool = goose_exec::MemoryPool::new(256 << 20);
            let agg = HashAggExec::new(
                keys,
                &aggs,
                &schema,
                HashAggMode::Single,
                Arc::new(Schema::new(fields)),
                1,
                OperatorMetrics::new_arc(),
            )
            .unwrap()
            .with_memory_pool(Some(&pool));
            let scratch = agg_filtered::arg_scratch_bytes(&agg.agg_specs, 4, grouped);
            let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
            let mut state = agg.new_driver_state();
            // The first batch ranks and sets small winning keys in both directions.
            let first = batch([("lo", key('a', 1)), ("hi", key('z', 1))]);
            let (stats, settled) =
                ingest_with_headroom(&agg, &pool, &mut state, &mut retained, &first, None);
            assert!(stats.scans > 0 && stats.updates > 0);
            // Without ranking scratch, megabyte keys between the winners and
            // a tie with each winner lose, so nothing is materialized and the
            // tracked state does not change.
            for losing in [
                [("big", key('m', BIG)), ("bigger", key('n', BIG))],
                [("tie", key('z', 1)), ("tie", key('a', 1))],
            ] {
                let (stats, tracked) = ingest_with_headroom(
                    &agg,
                    &pool,
                    &mut state,
                    &mut retained,
                    &batch(losing),
                    Some(scratch - 1),
                );
                assert_eq!(stats.scans, 0, "{ty:?} grouped={grouped}");
                assert_eq!(stats.unranked_rows, 8, "{ty:?} grouped={grouped}");
                assert_eq!(
                    (stats.updates, stats.scalar_at, stats.key_scalars),
                    (0, 0, 0),
                    "{ty:?} grouped={grouped}"
                );
                assert_eq!(tracked, settled, "{ty:?} grouped={grouped}");
            }
            let rows: Vec<_> = agg
                .finalize_parallel(vec![state], 1, 1024)
                .unwrap()
                .iter()
                .flat_map(rows_of)
                .collect();
            assert_eq!(rows.len(), if grouped { 2 } else { 1 });
            let winners = ["hi", "lo"].map(|v| ScalarValue::Utf8(v.into()));
            for row in rows {
                assert_eq!(row[row.len() - 2..], winners, "{ty:?} grouped={grouped}");
            }
            drop(retained);
            assert_eq!(pool.reserved_bytes(), 0);
        }
    }
}

#[test]
fn global_constant_keys_stop_at_the_first_candidate() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("v", DataType::Utf8, true),
        Field::new("f", DataType::Boolean, false),
        Field::new("o", DataType::Int64, false),
    ]));
    let specs = Arc::new(
        [
            arg(AggFunc::ArgMin, col("v"), col("o"), DataType::Utf8),
            filtered_arg(
                AggFunc::ArgMax,
                col("v"),
                lit(ScalarValue::Int64(5)),
                DataType::Utf8,
                "f",
            ),
        ]
        .iter()
        .map(|e| AggSpec::from_expr(e, &schema).unwrap())
        .collect::<Vec<_>>(),
    );
    // Two NULL payloads lead, and the filter rejects the first three rows.
    // The ordering column is a constant vector; the filtered key is a literal.
    let payloads = [None, None, Some("a"), Some("b"), Some("c"), Some("d")];
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Utf8,
                &payloads.map(|v| {
                    v.map_or(ScalarValue::Null(DataType::Utf8), |v| {
                        ScalarValue::Utf8(v.into())
                    })
                }),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Boolean,
                &[false, false, false, true, true, true].map(ScalarValue::Boolean),
            )
            .unwrap(),
            Vector::new_constant(ScalarValue::Int64(5), payloads.len()),
        ],
    )
    .unwrap();
    for rank_args in [true, false] {
        let mut accs = ColumnarAccs::new(Arc::clone(&specs));
        accs.push_group();
        let args = agg_filtered::arguments(&specs, &batch).unwrap();
        for pass in 0..2 {
            arg_stats::take();
            agg_filtered::update_with(&mut accs, payloads.len(), None, &[], &args, rank_args);
            let stats = arg_stats::take();
            // Each accumulator examines exactly one candidate per batch, and
            // only the first batch replaces the empty states.
            let examined = if rank_args {
                stats.ranked_rows
            } else {
                stats.unranked_rows
            };
            assert_eq!(examined, 2, "rank_args={rank_args} pass={pass}");
            assert_eq!(stats.updates, if pass == 0 { 2 } else { 0 });
        }
        let out = accs.emit_columns(0, 1, HashAggMode::Single).unwrap();
        assert_eq!(out[0].get_scalar(0), ScalarValue::Null(DataType::Utf8));
        assert_eq!(out[1].get_scalar(0), ScalarValue::Utf8("b".into()));
    }
}

/// Rows of `SELECT region, SUM(cents) FROM (SELECT uid, ARG_MAX(region, eid),
/// ARG_MAX(cents, eid) FROM events GROUP BY uid) GROUP BY region` and of the
/// inner aggregate, by execution mode.
struct ArgQuery {
    catalog: HashMap<String, Arc<dyn TableSource>>,
    inner: LogicalPlan,
    outer: LogicalPlan,
    expected_inner: Vec<Vec<ScalarValue>>,
    expected_outer: Vec<Vec<ScalarValue>>,
    /// With tied event IDs, the payloads each user may report per column.
    /// Which tied row a parallel merge keeps depends on the merge order.
    tied: Option<BTreeMap<i64, [Vec<ScalarValue>; 2]>>,
}

impl ArgQuery {
    fn new(rows: usize, users: usize, ties: bool) -> Self {
        let input = Schema::new(vec![
            Field::new("uid", DataType::Int64, false),
            Field::new("region", DataType::Utf8, true),
            Field::new("cents", DataType::Int64, true),
            Field::new("eid", DataType::Int64, true),
        ])
        .with_global_ids();
        let region = |r: usize| {
            (r % 89 != 5).then(|| format!("region-{:03}-of-a-long-list", mix(r as u64) % 65))
        };
        let cents = |r: usize| (r % 97 != 11).then(|| (mix(r as u64 ^ 77) % 10_000) as i64);
        // Event IDs are unique unless `ties` pairs adjacent rows of one user
        // under one event ID.
        let pair = |r: usize| if ties { r / 2 } else { r };
        let eid = |r: usize| (r % 101 != 13).then(|| ((pair(r) * 7919 + 13) % rows) as i64);
        let uid = |r: usize| (mix(pair(r) as u64 ^ 5) % users as u64) as i64;
        let batches = (0..rows)
            .step_by(1024)
            .map(|start| {
                let rows = start..(start + 1024).min(rows);
                let column = |ty: &DataType, f: &dyn Fn(usize) -> ScalarValue| {
                    Vector::from_scalars(ty, &rows.clone().map(f).collect::<Vec<_>>()).unwrap()
                };
                RowVector::new(
                    Arc::new(input.clone()),
                    vec![
                        column(&DataType::Int64, &|r| ScalarValue::Int64(uid(r))),
                        column(&DataType::Utf8, &|r| {
                            region(r).map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8)
                        }),
                        column(&DataType::Int64, &|r| {
                            cents(r).map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
                        }),
                        column(&DataType::Int64, &|r| {
                            eid(r).map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64)
                        }),
                    ],
                )
                .unwrap()
            })
            .collect();

        // Each user keeps the latest event with a non-NULL eid, retaining NULL payloads.
        let mut best: BTreeMap<i64, [Option<(i64, usize)>; 2]> = BTreeMap::new();
        for r in 0..rows {
            let entry = best.entry(uid(r)).or_default();
            let Some(e) = eid(r) else {
                continue;
            };
            for slot in entry.iter_mut() {
                if slot.is_none_or(|(k, _)| e > k) {
                    *slot = Some((e, r));
                }
            }
        }
        let mut tied: BTreeMap<i64, [Vec<ScalarValue>; 2]> = BTreeMap::new();
        for r in 0..rows {
            let entry = tied.entry(uid(r)).or_default();
            for (c, (by, value)) in best[&uid(r)]
                .iter()
                .zip([
                    region(r).map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                    cents(r).map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                ])
                .enumerate()
            {
                if let Some((e, _)) = by
                    && eid(r) == Some(*e)
                {
                    entry[c].push(value);
                }
            }
        }
        let mut sums: BTreeMap<Option<String>, Option<i64>> = BTreeMap::new();
        let expected_inner = best
            .iter()
            .map(|(&u, [by_region, by_cents])| {
                let region = by_region.and_then(|(_, r)| region(r));
                let cents = by_cents.and_then(|(_, r)| cents(r));
                let sum = sums.entry(region.clone()).or_default();
                if let Some(c) = cents {
                    *sum = Some(sum.unwrap_or(0) + c);
                }
                vec![
                    ScalarValue::Int64(u),
                    region.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                    cents.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                ]
            })
            .collect();
        let expected_outer = sums
            .into_iter()
            .map(|(region, sum)| {
                vec![
                    region.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::Utf8),
                    sum.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64),
                ]
            })
            .collect();

        let inner_schema = Schema::new(vec![
            input.field(0).clone(),
            Field::new("region", DataType::Utf8, true).with_id(goose_ir::next_column_id()),
            Field::new("cents", DataType::Int64, true).with_id(goose_ir::next_column_id()),
        ]);
        let inner = LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: vec![],
            input: Box::new(LogicalPlan::TableScan(TableScanSpec::new(
                "events",
                input.clone(),
            ))),
            group_exprs: vec![goose_ir::col_ref(input.field(0))],
            aggr_exprs: vec![
                arg(
                    AggFunc::ArgMax,
                    goose_ir::col_ref(input.field(1)),
                    goose_ir::col_ref(input.field(3)),
                    DataType::Utf8,
                ),
                arg(
                    AggFunc::ArgMax,
                    goose_ir::col_ref(input.field(2)),
                    goose_ir::col_ref(input.field(3)),
                    DataType::Int64,
                ),
            ],
            schema: inner_schema.clone(),
        };
        let outer = LogicalPlan::Aggregate {
            grouping_sets: vec![],
            default_groups: vec![],
            input: Box::new(inner.clone()),
            group_exprs: vec![goose_ir::col_ref(inner_schema.field(1))],
            aggr_exprs: vec![goose_ir::sum(goose_ir::col_ref(inner_schema.field(2)))],
            schema: Schema::new(vec![
                inner_schema.field(1).clone(),
                Field::new("SUM(cents)", DataType::Int64, true).with_id(goose_ir::next_column_id()),
            ]),
        };
        let source = goose_vector::MemoryTableSource::new("events", input, batches);
        Self {
            catalog: HashMap::from([(
                "events".to_owned(),
                Arc::new(source) as Arc<dyn TableSource>,
            )]),
            inner,
            outer,
            expected_inner,
            expected_outer,
            tied: ties.then_some(tied),
        }
    }

    fn check(
        &self,
        config: &goose_exec::ExecutionConfig,
        run: impl Fn(&goose_exec::PhysicalPlan) -> Vec<Vec<ScalarValue>>,
    ) {
        if let Some(tied) = &self.tied {
            let plan = goose_exec::PhysicalPlanner::new(config, &self.catalog)
                .plan(&self.inner)
                .unwrap();
            let rows = run(&plan);
            // Every user appears exactly once.
            let mut uids: Vec<i64> = rows
                .iter()
                .map(|row| match row[0] {
                    ScalarValue::Int64(uid) => uid,
                    _ => panic!("{row:?}"),
                })
                .collect();
            uids.sort_unstable();
            assert!(uids.iter().eq(tied.keys()), "users differ");
            for row in rows {
                let ScalarValue::Int64(uid) = row[0] else {
                    panic!("{row:?}")
                };
                for (value, allowed) in row[1..].iter().zip(&tied[&uid]) {
                    // A NULL result means no row had both a key and a payload.
                    assert!(
                        allowed.iter().any(|a| same_bits(a, value))
                            || (value.is_null() && allowed.is_empty()),
                        "user {uid}: {value:?} not in {allowed:?}"
                    );
                }
            }
            return;
        }
        for (logical, expected) in [
            (&self.inner, &self.expected_inner),
            (&self.outer, &self.expected_outer),
        ] {
            let plan = goose_exec::PhysicalPlanner::new(config, &self.catalog)
                .plan(logical)
                .unwrap();
            let mut rows = run(&plan);
            rows.sort();
            let mut expected = expected.clone();
            expected.sort();
            assert_eq!(rows.len(), expected.len());
            assert!(rows == expected, "first mismatch: {:?}", {
                rows.iter().zip(expected.iter()).find(|(a, b)| a != b)
            });
        }
    }
}

fn rows_of(batch: &RowVector) -> Vec<Vec<ScalarValue>> {
    let batch = batch.compact();
    (0..batch.num_rows).map(|r| batch.get_row(r)).collect()
}

#[test]
fn arg_extrema_merge_exactly_across_drivers_and_distributed_partial_states() {
    let queries = [
        ArgQuery::new(60_000, 12_000, false),
        ArgQuery::new(60_000, 12_000, true),
    ];
    let base = goose_exec::ExecutionConfig::default();
    for config in [
        base.clone().with_num_drivers(1),
        base.clone()
            .with_num_drivers(4)
            .with_batch_size(97)
            .with_morsel_size(97),
        base.clone()
            .with_num_drivers(2)
            .with_batch_size(512)
            .with_execution_mode(goose_exec::ExecutionMode::DistributedInProcess {
                num_workers: 2,
            }),
    ] {
        for query in &queries {
            query.check(&config, |plan| {
                let ctx = goose_exec::ExecutionContext::local(&config, &query.catalog);
                let batches = goose_exec::execute_physical_plan(plan, &ctx).unwrap().0;
                batches.iter().flat_map(rows_of).collect()
            });
        }
    }
}

#[test]
fn high_cardinality_arg_extrema_spill_and_restore_under_a_tight_pool() {
    const LIMIT: usize = 4 << 20;
    let config = goose_exec::ExecutionConfig::default()
        .with_num_drivers(2)
        .with_batch_size(256)
        .with_morsel_size(256);
    for ties in [false, true] {
        let query = ArgQuery::new(60_000, 20_000, ties);
        let dir = std::env::temp_dir().join(format!(
            "goose-arg-extrema-spill-{}-{ties}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
        let pool = goose_exec::MemoryPool::new(LIMIT);
        query.check(&config, |plan| {
            let ctx = goose_exec::ExecutionContext::local(&config, &query.catalog)
                .with_memory_pool(pool.clone())
                .with_spill_runtime(runtime.clone());
            let stream = goose_exec::execute_physical_plan_stream(plan, &ctx).unwrap();
            // Convert each batch to rows so only operator state competes for the pool.
            let rows = stream.flat_map(|batch| rows_of(&batch.unwrap())).collect();
            drop(ctx);
            rows
        });
        assert!(runtime.bytes_spilled() > 0, "the tight pool must spill");
        assert_eq!(pool.reserved_bytes(), 0);
        assert!(pool.peak_bytes() <= LIMIT, "peak {}", pool.peak_bytes());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}

#[test]
fn spill_runs_keep_the_first_of_equal_keys_for_both_directions() {
    const USERS: usize = 3_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("uid", DataType::Int64, false),
        Field::new("v", DataType::Utf8, false),
        Field::new("o", DataType::Int64, false),
    ]));
    let output = Arc::new(Schema::new(vec![
        Field::new("uid", DataType::Int64, false),
        Field::new("lo", DataType::Utf8, true),
        Field::new("hi", DataType::Utf8, true),
    ]));
    let pool = goose_exec::MemoryPool::new(64 << 20);
    let agg = HashAggExec::new(
        vec![col("uid")],
        &[
            arg(AggFunc::ArgMin, col("v"), col("o"), DataType::Utf8),
            arg(AggFunc::ArgMax, col("v"), col("o"), DataType::Utf8),
        ],
        &schema,
        HashAggMode::Single,
        output,
        4,
        OperatorMetrics::new_arc(),
    )
    .unwrap()
    .with_memory_pool(Some(&pool));
    let dir = std::env::temp_dir().join(format!("goose-arg-first-runs-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let runtime = Arc::new(goose_io::DiskSpillRuntime::new(&dir));
    let spill = goose_exec::test_utils::operators::hash_agg::spill::AggSpillCoordinator::new(
        Arc::new(agg.clone()),
        runtime.clone(),
        1024,
        Some(&pool),
        1,
    );
    // Every pass gives each user the same key with a payload of its own, in
    // a different user order.
    let payload = |pass: usize, u: usize| format!("pass-{pass}-user-{u:04}-with-a-long-payload");
    let ingest = |state: &mut DriverAggState, retained: &mut _, pass: usize| {
        let users: Vec<usize> = (0..USERS)
            .map(|i| (i * 7919 + pass * 131) % USERS)
            .collect();
        let batch = scalar_batch(
            Arc::clone(&schema),
            &[
                &users
                    .iter()
                    .map(|&u| ScalarValue::Int64(u as i64))
                    .collect::<Vec<_>>(),
                &users
                    .iter()
                    .map(|&u| ScalarValue::Utf8(payload(pass, u)))
                    .collect::<Vec<_>>(),
                &users
                    .iter()
                    .map(|&u| ScalarValue::Int64((u % 7) as i64))
                    .collect::<Vec<_>>(),
            ],
        );
        let ingest = agg
            .try_ingest_batch(state, &batch, false, true, false, Some(retained))
            .unwrap();
        assert!(matches!(ingest, Ingest::Applied), "pass {pass}");
        state.charge_to(retained).unwrap();
    };
    let mut retained = MemoryReservation::new(Some(pool.clone()), "driver");
    // The first two passes each write a spill run of their own, in order;
    // the last pass stays in memory.
    for pass in 0..2 {
        let mut state = agg.new_driver_state();
        ingest(&mut state, &mut retained, pass);
        let spilled = runtime.bytes_spilled();
        spill
            .spill_driver_state(state, &mut retained, None)
            .unwrap();
        spill.flush_staged().unwrap();
        assert!(runtime.bytes_spilled() > spilled, "pass {pass} must spill");
    }
    let mut state = agg.new_driver_state();
    ingest(&mut state, &mut retained, 2);
    let stream = spill
        .finalize(
            vec![(state, retained)],
            None,
            Some(pool.clone()),
            None,
            None,
        )
        .unwrap();
    let mut rows = Vec::new();
    while let Some(batch) = stream.next_batch().unwrap() {
        rows.extend(rows_of(&batch));
    }
    drop(stream);
    // Every user appears exactly once.
    let mut uids: Vec<_> = rows.iter().map(|row| row[0].clone()).collect();
    uids.sort();
    let users: Vec<_> = (0..USERS as i64).map(ScalarValue::Int64).collect();
    assert_eq!(uids, users);
    for row in rows {
        let ScalarValue::Int64(u) = row[0] else {
            panic!("{row:?}")
        };
        // Equal keys keep the first state in both directions.
        let first = ScalarValue::Utf8(payload(0, u as usize));
        assert_eq!(row[1..], [first.clone(), first], "user {u}");
    }
    drop(spill);
    assert_eq!(pool.reserved_bytes(), 0);
    std::fs::remove_dir_all(&dir).unwrap();
}
