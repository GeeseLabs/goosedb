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

//! A runtime filter may keep extra rows but never drops a row whose key was built,
//! whatever the probe column's encoding.

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::*;

fn scalar(dt: &DataType, key: i64) -> ScalarValue {
    match dt {
        DataType::Int8 => ScalarValue::Int8(key as i8),
        DataType::Int16 => ScalarValue::Int16(key as i16),
        DataType::Int32 => ScalarValue::Int32(key as i32),
        DataType::Int64 => ScalarValue::Int64(key),
        DataType::UInt8 => ScalarValue::UInt8(key as u8),
        DataType::UInt16 => ScalarValue::UInt16(key as u16),
        DataType::UInt32 => ScalarValue::UInt32(key as u32),
        DataType::UInt64 => ScalarValue::UInt64(key as u64),
        DataType::Date32 => ScalarValue::Date32(key as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(key),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(key.into(), *p, *s),
        DataType::Utf8 => ScalarValue::Utf8(format!("member-of-the-set-{key:+020}")),
        DataType::Binary => ScalarValue::Binary(key.to_le_bytes().to_vec()),
        other => panic!("no key for {other}"),
    }
}

fn domain(dt: &DataType) -> (i64, i64) {
    match dt {
        DataType::Int8 => (i8::MIN.into(), i8::MAX.into()),
        DataType::Int16 => (i16::MIN.into(), i16::MAX.into()),
        DataType::Int32 | DataType::Date32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::UInt8 => (0, u8::MAX.into()),
        DataType::UInt16 => (0, u16::MAX.into()),
        DataType::UInt32 => (0, u32::MAX.into()),
        DataType::UInt64 => (0, i64::MAX),
        DataType::Decimal(..) => (-999_999_999_999_999_999, 999_999_999_999_999_999),
        _ => (i64::MIN, i64::MAX),
    }
}

fn key_sets(dt: &DataType) -> Vec<Vec<i64>> {
    let (lo, hi) = domain(dt);
    let low = 3.max(lo);
    vec![
        Vec::new(),
        vec![low],
        vec![lo, hi],
        (low..low + 100).step_by(3).collect(),
        // Sparse enough to leave the exact bitset for a Bloom filter.
        (0..100_i128)
            .map(|i| {
                let step = (i128::from(hi) - i128::from(lo)) / 101;
                (i128::from(lo) + i * step) as i64
            })
            .collect(),
    ]
}

/// Probe encodings, each with the logical key of every row.
fn probes(dt: &DataType, keys: &[i64]) -> Vec<(Vector, Vec<Option<i64>>)> {
    let (lo, hi) = domain(dt);
    let mut pool: Vec<i64> = keys.to_vec();
    pool.extend([lo, hi, 0.max(lo), 4.max(lo)]);
    pool.extend(
        keys.iter()
            .flat_map(|&k| [k.saturating_add(1).min(hi), k.saturating_sub(1).max(lo)]),
    );
    let rows: Vec<Option<i64>> = (0..150)
        .map(|i| (i % 9 != 4).then(|| pool[i % pool.len()]))
        .collect();
    let column = |rows: &[Option<i64>]| {
        let values: Vec<_> = rows
            .iter()
            .map(|k| k.map_or(ScalarValue::Null(dt.clone()), |k| scalar(dt, k)))
            .collect();
        Vector::from_scalars(dt, &values).unwrap()
    };
    let mut out = vec![(column(&rows), rows.clone())];
    out.push((
        Vector::new_constant(scalar(dt, pool[0]), 70),
        vec![Some(pool[0]); 70],
    ));
    out.push((Vector::new_null(dt.clone(), 70), vec![None; 70]));
    // One dictionary smaller than the batch and one larger than it.
    for len in [rows.len(), 3] {
        let codes: Vec<u32> = (0..len).map(|i| ((i * 7) % rows.len()) as u32).collect();
        let valid: Vec<bool> = (0..len).map(|i| i % 5 != 2).collect();
        let logical = (0..len)
            .map(|i| valid[i].then(|| rows[codes[i] as usize]).flatten())
            .collect();
        let dictionary = Vector::from_dictionary(
            codes.into(),
            column(&rows),
            Some(Bitmap::from_bools(&valid)),
        )
        .unwrap();
        out.push((dictionary, logical));
    }
    out
}

#[test]
fn filters_keep_every_built_key_in_every_probe_encoding() {
    let types = [
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Decimal(18, 2),
        DataType::Utf8,
        DataType::Binary,
    ];
    for dt in types {
        for keys in key_sets(&dt) {
            let values: Vec<_> = keys.iter().map(|&k| scalar(&dt, k)).collect();
            let inputs = [Vector::from_scalars(&dt, &values).unwrap().to_flat()];
            for exact_bytes in [0, 64, usize::MAX] {
                let filter =
                    RuntimeFilter::from_key_vectors_with_budget("k", &dt, &inputs, exact_bytes)
                        .unwrap_or_else(|| panic!("no filter for {dt}"));
                for (probe, rows) in probes(&dt, &keys) {
                    let len = probe.len();
                    let selections = [
                        None,
                        Some(SelectivityVector::all(len)),
                        Some(SelectivityVector::empty(len)),
                        Some(SelectivityVector::from_bitmap(Bitmap::from_bools(
                            &(0..len).map(|i| i % 2 == 0).collect::<Vec<_>>(),
                        ))),
                    ];
                    for active in selections {
                        let selected = filter.eval_on_vector(&probe, active.as_ref());
                        assert_eq!(selected.len(), len);
                        for (row, key) in rows.iter().enumerate() {
                            let live = active.as_ref().is_none_or(|a| a.is_selected(row));
                            let member = key.is_some_and(|key| keys.contains(&key));
                            let kept = selected.is_selected(row);
                            let context = format!("{dt} {keys:?} row {row} key {key:?}");
                            assert!(!(live && member) || kept, "lost {context}");
                            assert!(!kept || (live && key.is_some()), "added {context}");
                            if filter.is_exact() {
                                assert_eq!(kept, live && member, "inexact {context}");
                            }
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn zone_map_expressions_follow_the_filter_shape_and_probe_type() {
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_ir::col;
    use goose_ir::lit;

    let schema = |dt: DataType| Schema::new(vec![Field::new("k", dt, true)]);
    let ints = schema(DataType::Int32);
    let empty = RuntimeFilter::empty("k");
    assert_eq!(empty.to_zone_map_expr_for_schema(&ints), lit(false));
    let single = RuntimeFilter::from_i32_range("k", 4, 4, 0.5);
    assert_eq!(
        single.to_zone_map_expr_for_schema(&ints),
        col("k").eq(lit(ScalarValue::Int32(4)))
    );
    // Sparse keys prune gaps with a list, and drop the list once it is large.
    let sparse = RuntimeFilter::from_i64_keys("k", &[1, 1 << 40]);
    assert!(matches!(
        sparse.to_zone_map_expr_for_schema(&schema(DataType::Int64)),
        goose_ir::Expr::InList { ref list, negated: false, .. } if list.len() == 2
    ));
    let many: Vec<i64> = (0..2_000).map(|i| i << 32).collect();
    assert!(matches!(
        RuntimeFilter::from_i64_keys("k", &many)
            .to_zone_map_expr_for_schema(&schema(DataType::Int64)),
        goose_ir::Expr::Between { negated: false, .. }
    ));
    let dated = RuntimeFilter::from_date32_keys("k", &[7]);
    assert_eq!(
        dated.to_zone_map_expr_for_schema(&schema(DataType::Date32)),
        col("k").eq(lit(ScalarValue::Date32(7)))
    );
    assert_eq!(dated.to_zone_map_expr_for_schema(&ints), lit(true));
}
