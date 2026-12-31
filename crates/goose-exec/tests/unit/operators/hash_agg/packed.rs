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

use std::collections::HashMap;
use std::sync::Arc;

use goose_exec::test_utils::operators::hash_agg::packed::*;
use goose_exec::test_utils::operators::hash_agg::table::GenericAggTable;
use goose_exec::test_utils::operators::hash_agg::table::KeyColReader;
use goose_exec::test_utils::operators::hash_agg::table::ResolvedKeyVec;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::Vector;

#[test]
fn packed_and_mixed_probes_preserve_nulls_collisions_and_float_equivalence() {
    use goose_ir::DataType::*;
    let scalar = |ty: &DataType, r: usize| match ty {
        Boolean => ScalarValue::Boolean(r.is_multiple_of(2)),
        // Force several growth steps under a single colliding hash.
        Int32 => ScalarValue::Int32(r as i32 % 19 - 2),
        Int64 => ScalarValue::Int64(r as i64 % 3 - 2),
        Date32 => ScalarValue::Date32(r as i32 % 3 - 2),
        TimestampMicros => ScalarValue::TimestampMicros(r as i64 % 3 - 2),
        Float32 => {
            ScalarValue::Float32([0., -0., f32::NAN, f32::from_bits(0xff800001), -3.][r % 5])
        }
        Float64 => ScalarValue::Float64(
            [0., -0., f64::NAN, f64::from_bits(0xfff0000000000001), -3.][r % 5],
        ),
        Decimal(p, s) => ScalarValue::Decimal128((r as i128 % 3 - 2) * 10i128.pow(37), *p, *s),
        Utf8 => ScalarValue::Utf8(["short", "a long out-of-line string"][r % 2].into()),
        Variant => ScalarValue::Variant(
            goose_ir::variant::parse_json([r#"{"a":1}"#, r#"{"b":[2,3]}"#][r % 2]).unwrap(),
        ),
        Binary => ScalarValue::Binary(vec![0xff; r % 3 * 13]),
        Int8 | Int16 | UInt8 | UInt16 | UInt32 | UInt64 => {
            ScalarValue::from_integer((r % 3) as i128, ty).unwrap()
        }
        _ => unreachable!(),
    };
    for (types, width) in [
        (vec![Int32, Date32], 64),
        (vec![Int32, Int64], 64),
        (vec![TimestampMicros, Float64], 128),
        (vec![Int32, Float32, Int32, Date32], 128),
        (
            vec![UInt8, UInt8, UInt16, UInt32, Int32, Int32, Int32, UInt16],
            192,
        ),
        (vec![UInt16, UInt16, UInt8, UInt8, Decimal(7, 2)], 192),
        (vec![Boolean, Int32], 64),
        (vec![Int8, Int16, UInt8, UInt16], 64),
        (vec![UInt32, UInt64], 128),
        (vec![Binary, UInt64], 128),
        (vec![Decimal(38, 0)], 128),
        (vec![Utf8, Boolean, Utf8, Float64], 128),
    ] {
        let mut table = GenericAggTable::new(types.clone(), Arc::new(vec![]), 16);
        let mut reference = HashMap::new();
        for batch_idx in 0..3 {
            let cols = types
                .iter()
                .enumerate()
                .map(|(c, ty)| {
                    let vals = (0..257)
                        .map(|r| {
                            if batch_idx == 1 && (r + c) % 7 == 0 {
                                ScalarValue::Null(ty.clone())
                            } else if batch_idx == 0 && *ty == Utf8 {
                                ScalarValue::Utf8(["", "a", "a\0", "雪"][r % 4].into())
                            } else if batch_idx == 0 && *ty == Binary {
                                ScalarValue::Binary(vec![0xff; r % 4])
                            } else {
                                scalar(ty, r)
                            }
                        })
                        .collect::<Vec<_>>();
                    Vector::from_scalars(ty, &vals).unwrap()
                })
                .collect::<Vec<_>>();
            let resolved = cols
                .iter()
                .map(ResolvedKeyVec::from_vector)
                .collect::<Vec<_>>();
            let readers = resolved
                .iter()
                .map(ResolvedKeyVec::as_reader)
                .collect::<Vec<_>>();
            let packed = Packed::batch(std::slice::from_ref(&table), &readers, 257, None);
            if batch_idx == 0 {
                let size = packed.as_ref().map_or(0, |v| match v.words {
                    Words::Small(_) => 64,
                    Words::Large(_) => 128,
                    Words::Wide(_) => 192,
                });
                assert_eq!(size, width);
            }
            let hashes = vec![17; 257]; // Force every unequal key to share the same hash tag.
            let mut gids = vec![];
            let rows = (0..257)
                .rev()
                .filter(|r| batch_idx != 2 || r % 3 == 0)
                .collect::<Vec<_>>();
            table.probe_batch(packed.as_ref(), &readers, &hashes, &rows, &mut gids);
            assert_eq!(gids.len(), rows.len());
            for (gid, r) in gids.into_iter().zip(rows) {
                let tuple = cols.iter().map(|c| c.get_scalar(r)).collect::<Vec<_>>();
                let next = reference.len() as u32;
                assert_eq!(gid, *reference.entry(tuple).or_insert(next));
            }
            assert_eq!(table.num_groups, reference.len());
        }
    }
}

#[test]
fn adaptive_int64_packing_handles_nullable_pairs_triples_and_widening() {
    use goose_ir::DataType::Int64;
    // Pair of nullable Int64s with positive U31 keys packs into 64 bits (Small),
    // widens to 128 bits (Large) when negative I32 keys arrive, and seamlessly falls back
    // to unpacked probe when full 64-bit values + nulls exceed 128 bits.
    let mut table = GenericAggTable::new(vec![Int64, Int64], Arc::new(vec![]), 16);
    let mut reference = HashMap::new();
    type PairBatch = (Vec<(Option<i64>, Option<i64>)>, Option<usize>);
    let batches: Vec<PairBatch> = vec![
        (
            vec![
                (Some(10), Some(2001)),
                (None, Some(2001)),
                (Some(10), Some(2002)),
            ],
            Some(64),
        ),
        (
            vec![
                (Some(-5), Some(-2001)),
                (Some(10), Some(2001)),
                (None, Some(2001)),
            ],
            Some(128),
        ),
        (
            vec![
                (Some(i64::MAX), Some(i64::MIN)),
                (Some(-5), Some(2001)),
                (None, Some(2001)),
            ],
            None,
        ),
    ];
    for (rows_data, expected_bits) in batches {
        let c0 = Vector::from_scalars(
            &Int64,
            &rows_data
                .iter()
                .map(|(a, _)| a.map_or(ScalarValue::Null(Int64), ScalarValue::Int64))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let c1 = Vector::from_scalars(
            &Int64,
            &rows_data
                .iter()
                .map(|(_, b)| b.map_or(ScalarValue::Null(Int64), ScalarValue::Int64))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let cols = [c0, c1];
        let resolved: Vec<_> = cols.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let packed = Packed::batch(
            std::slice::from_ref(&table),
            &readers,
            rows_data.len(),
            None,
        );
        let actual_bits = packed.as_ref().map(|p| match p.words {
            Words::Small(_) => 64,
            Words::Large(_) => 128,
            Words::Wide(_) => 192,
        });
        assert_eq!(actual_bits, expected_bits);
        let hashes = vec![99; rows_data.len()];
        let mut gids = Vec::new();
        table.probe_batch(packed.as_ref(), &readers, &hashes, &[], &mut gids);
        for (gid, key) in gids.into_iter().zip(rows_data) {
            let next = reference.len() as u32;
            assert_eq!(gid, *reference.entry(key).or_insert(next));
        }
    }

    // Triple of small/medium Int64s (U16 + U8 + nullable U31 = 56 bits) packs into u64.
    let mut triple = GenericAggTable::new(vec![Int64, Int64, Int64], Arc::new(vec![]), 16);
    let cols = [
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Int64(2000), ScalarValue::Int64(2000)],
        )
        .unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(42), ScalarValue::Int64(42)]).unwrap(),
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Null(Int64), ScalarValue::Int64(1_500_000)],
        )
        .unwrap(),
    ];
    let resolved: Vec<_> = cols.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers: Vec<_> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let packed = Packed::batch(std::slice::from_ref(&triple), &readers, 2, None);
    assert!(matches!(
        packed.as_ref().map(|p| &p.words),
        Some(Words::Small(_))
    ));
    let mut gids = Vec::new();
    triple.probe_batch(packed.as_ref(), &readers, &[7, 7], &[], &mut gids);
    assert_eq!(gids, vec![0, 1]);

    // Widening the first two columns to U31 promotes the triple smoothly to u128
    // while still matching previously stored U16/U8 keys.
    let wide_cols = [
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Int64(2000), ScalarValue::Int64(100_000)],
        )
        .unwrap(),
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Int64(42), ScalarValue::Int64(100_000)],
        )
        .unwrap(),
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Int64(1_500_000), ScalarValue::Int64(1_500_000)],
        )
        .unwrap(),
    ];
    let wide_res: Vec<_> = wide_cols.iter().map(ResolvedKeyVec::from_vector).collect();
    let wide_readers: Vec<_> = wide_res.iter().map(ResolvedKeyVec::as_reader).collect();
    let wide_packed = Packed::batch(std::slice::from_ref(&triple), &wide_readers, 2, None);
    assert!(matches!(
        wide_packed.as_ref().map(|p| &p.words),
        Some(Words::Large(_))
    ));
    gids.clear();
    triple.probe_batch(wide_packed.as_ref(), &wide_readers, &[7, 7], &[], &mut gids);
    assert_eq!(gids, vec![1, 2]);

    // 5-column Int64 key with narrow domains (U16 + U31 + U8 + U8 + U16 = 79 bits)
    // packs into u128 instead of falling back to unpacked generic probing.
    let mut five = GenericAggTable::new(vec![Int64; 5], Arc::new(vec![]), 16);
    let five_cols = [
        Vector::from_scalars(
            &Int64,
            &[ScalarValue::Int64(2001), ScalarValue::Int64(2001)],
        )
        .unwrap(),
        Vector::from_scalars(
            &Int64,
            &[
                ScalarValue::Int64(10_001_001),
                ScalarValue::Int64(10_001_001),
            ],
        )
        .unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(5), ScalarValue::Int64(6)]).unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(3), ScalarValue::Int64(3)]).unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(420), ScalarValue::Int64(420)]).unwrap(),
    ];
    let five_res: Vec<_> = five_cols.iter().map(ResolvedKeyVec::from_vector).collect();
    let five_readers: Vec<_> = five_res.iter().map(ResolvedKeyVec::as_reader).collect();
    let five_packed = Packed::batch(std::slice::from_ref(&five), &five_readers, 2, None);
    assert!(matches!(
        five_packed.as_ref().map(|p| &p.words),
        Some(Words::Large(_))
    ));
    gids.clear();
    five.probe_batch(
        five_packed.as_ref(),
        &five_readers,
        &[11, 12],
        &[],
        &mut gids,
    );
    assert_eq!(gids, vec![0, 1]);

    // 2-column Int64 pair with small values already fits in Words::Small under U31,
    // so it must promote directly to U31 and keep an identical layout when larger
    // U31 values arrive (no mid-partition refill).
    let mut pair = GenericAggTable::new(vec![Int64, Int64], Arc::new(vec![]), 16);
    let small_pair = [
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(1), ScalarValue::Int64(2)]).unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(10), ScalarValue::Int64(20)]).unwrap(),
    ];
    let sp_res: Vec<_> = small_pair.iter().map(ResolvedKeyVec::from_vector).collect();
    let sp_readers: Vec<_> = sp_res.iter().map(ResolvedKeyVec::as_reader).collect();
    let sp_packed = Packed::batch(std::slice::from_ref(&pair), &sp_readers, 2, None).unwrap();
    assert!(matches!(sp_packed.words, Words::Small(_)));
    assert!(sp_packed.layout.fields[0].enc == IntEnc::U31);
    assert!(sp_packed.layout.fields[1].enc == IntEnc::U31);
    gids.clear();
    pair.probe_batch(Some(&sp_packed), &sp_readers, &[1, 2], &[], &mut gids);
    let big_pair = [
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(500_000)]).unwrap(),
        Vector::from_scalars(&Int64, &[ScalarValue::Int64(900_000)]).unwrap(),
    ];
    let bp_res: Vec<_> = big_pair.iter().map(ResolvedKeyVec::from_vector).collect();
    let bp_readers: Vec<_> = bp_res.iter().map(ResolvedKeyVec::as_reader).collect();
    let bp_packed = Packed::batch(std::slice::from_ref(&pair), &bp_readers, 1, None).unwrap();
    assert!(bp_packed.layout == sp_packed.layout);
}

#[test]
fn static_packed_hashes_stay_invariant_across_null_encodings() {
    use goose_ir::DataType::*;
    // 2-column Int32 stays on dynamic u64 / pair-hash path.
    assert!(Layout::static_fixed(&[Int32, Int32]).is_none());
    // 2-column narrow pair <= 64 bits and 5-column narrow+Int32 <= 128 bits qualify.
    assert!(Layout::static_fixed(&[UInt8, Int32]).is_some());
    let types = [UInt8, UInt16, UInt8, Int32, Int32];
    assert!(Layout::static_fixed(&types).is_some());
    // Narrowable Int64 schemas that exceed 128 static bits (e.g. DS57/DS47) must
    // defer to dynamic `Layout::new` (`Words::Large`), while schemas whose minimum
    // dynamic width still exceeds 128 bits qualify for 192-bit static `Words::Wide`.
    assert!(Layout::static_fixed(&[UInt8, UInt16, UInt8, Int64, Int64]).is_none());
    assert!(Layout::static_fixed(&[UInt8, UInt16, UInt8, UInt8, Int64, Int64]).is_none());
    let wide_fixed = Layout::static_fixed(&[Int32, Int32, Int32, Int32, Int32]).unwrap();
    assert!(wide_fixed.bits > 128 && wide_fixed.bits <= 192);

    // Same non-null row with nulls=None vs nulls=Some(mixed) vs Constant must hash identically.
    let batch_no_nulls = vec![
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3)]).unwrap(),
        Vector::from_scalars(&UInt16, &[ScalarValue::UInt16(711)]).unwrap(),
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(2)]).unwrap(),
        Vector::from_scalars(&Int32, &[ScalarValue::Int32(1999)]).unwrap(),
        Vector::from_scalars(&Int32, &[ScalarValue::Int32(12)]).unwrap(),
    ];
    let batch_mixed = vec![
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3), ScalarValue::Null(UInt8)]).unwrap(),
        Vector::from_scalars(
            &UInt16,
            &[ScalarValue::UInt16(711), ScalarValue::Null(UInt16)],
        )
        .unwrap(),
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(2), ScalarValue::UInt8(0)]).unwrap(),
        Vector::from_scalars(&Int32, &[ScalarValue::Int32(1999), ScalarValue::Int32(0)]).unwrap(),
        Vector::from_scalars(&Int32, &[ScalarValue::Int32(12), ScalarValue::Int32(0)]).unwrap(),
    ];
    let batch_const_null = vec![
        Vector::new_constant(ScalarValue::Null(UInt8), 1),
        Vector::new_constant(ScalarValue::Null(UInt16), 1),
        Vector::new_constant(ScalarValue::UInt8(0), 1),
        Vector::new_constant(ScalarValue::Int32(0), 1),
        Vector::new_constant(ScalarValue::Int32(0), 1),
    ];
    let mut h_no_nulls = Vec::new();
    let mut h_mixed = Vec::new();
    let mut h_const = Vec::new();
    assert!(fill_static_hashes(&types, &batch_no_nulls, &mut h_no_nulls));
    assert!(fill_static_hashes(&types, &batch_mixed, &mut h_mixed));
    assert!(fill_static_hashes(&types, &batch_const_null, &mut h_const));
    assert_eq!(h_no_nulls[0], h_mixed[0]);
    assert_eq!(h_mixed[1], h_const[0]);
    assert_ne!(h_no_nulls[0], h_mixed[1]);

    let layout = Layout::static_fixed(&types).unwrap();
    assert_eq!(layout.hash_input_row(&batch_no_nulls, 0), h_no_nulls[0]);
    assert_eq!(layout.hash_input_row(&batch_mixed, 0), h_mixed[0]);
    assert_eq!(layout.hash_input_row(&batch_mixed, 1), h_mixed[1]);
    assert_eq!(layout.hash_input_row(&batch_const_null, 0), h_const[0]);

    let dict_col0 = Vector::Dictionary(goose_vector::DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&[0, 1]),
        values: Arc::new(
            Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(3), ScalarValue::Null(UInt8)])
                .unwrap()
                .to_flat(),
        ),
        nulls: None,
    });
    let batch_dict = vec![
        dict_col0,
        batch_mixed[1].clone(),
        batch_mixed[2].clone(),
        batch_mixed[3].clone(),
        batch_mixed[4].clone(),
    ];
    assert_eq!(layout.hash_input_row(&batch_dict, 0), h_mixed[0]);
    assert_eq!(layout.hash_input_row(&batch_dict, 1), h_mixed[1]);

    // Also verify <= 64-bit u64 static layout parity between batch, readers, and input_row.
    let narrow_types = [UInt8, Int16];
    let narrow_layout = Layout::static_fixed(&narrow_types).unwrap();
    let narrow_batch = vec![
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(7), ScalarValue::Null(UInt8)]).unwrap(),
        Vector::from_scalars(&Int16, &[ScalarValue::Int16(-12), ScalarValue::Int16(42)]).unwrap(),
    ];
    let mut narrow_hashes = Vec::new();
    assert!(fill_static_hashes(
        &narrow_types,
        &narrow_batch,
        &mut narrow_hashes
    ));
    let resolved: Vec<ResolvedKeyVec<'_>> = narrow_batch
        .iter()
        .map(ResolvedKeyVec::from_vector)
        .collect();
    let readers: Vec<KeyColReader<'_>> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    for (row, &expected) in narrow_hashes.iter().enumerate() {
        assert_eq!(narrow_layout.hash_input_row(&narrow_batch, row), expected);
        assert_eq!(narrow_layout.hash_readers_row(&readers, row), expected);
    }
}

#[test]
fn dictionary_pairs_and_flat_batches_share_static_packed_hashes() {
    use goose_ir::DataType::*;
    let key_types = vec![UInt8, Int16];
    let mut table = GenericAggTable::new(key_types.clone(), Arc::new(vec![]), 16);
    let left_vals = Arc::new(
        Vector::from_scalars(&UInt8, &[ScalarValue::UInt8(1), ScalarValue::UInt8(2)])
            .unwrap()
            .to_flat(),
    );
    let right_vals = Arc::new(
        Vector::from_scalars(&Int16, &[ScalarValue::Int16(10), ScalarValue::Int16(-20)])
            .unwrap()
            .to_flat(),
    );
    let n = 64usize;
    let left_indices: Vec<u32> = (0..n).map(|i| (i % 2) as u32).collect();
    let right_indices: Vec<u32> = (0..n).map(|i| ((i / 2) % 2) as u32).collect();
    let dict_keys = vec![
        Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&left_indices),
            values: left_vals,
            nulls: None,
        }),
        Vector::Dictionary(goose_vector::DictionaryVector {
            indices: goose_vector::AlignedBuffer::from_slice(&right_indices),
            values: right_vals,
            nulls: None,
        }),
    ];
    let mut gids = Vec::new();
    assert!(
        table
            .dictionary_pairs(&dict_keys, &[], n, &mut gids)
            .is_some()
    );
    assert_eq!(table.num_groups, 4);

    let flat_keys = [
        Vector::from_scalars(
            &UInt8,
            &[
                ScalarValue::UInt8(1),
                ScalarValue::UInt8(2),
                ScalarValue::UInt8(1),
                ScalarValue::UInt8(2),
            ],
        )
        .unwrap(),
        Vector::from_scalars(
            &Int16,
            &[
                ScalarValue::Int16(10),
                ScalarValue::Int16(10),
                ScalarValue::Int16(-20),
                ScalarValue::Int16(-20),
            ],
        )
        .unwrap(),
    ];
    let resolved: Vec<ResolvedKeyVec<'_>> =
        flat_keys.iter().map(ResolvedKeyVec::from_vector).collect();
    let readers: Vec<KeyColReader<'_>> = resolved.iter().map(ResolvedKeyVec::as_reader).collect();
    let layout = Layout::static_fixed(&key_types).unwrap();
    let batch = Packed::batch_static(layout, &readers, 4, None);
    let mut hashes = Vec::new();
    batch.fill_hashes(&mut hashes);
    gids.clear();
    table.probe_batch(Some(&batch), &readers, &hashes, &[], &mut gids);
    assert_eq!(table.num_groups, 4);
}

#[test]
fn nullable_i32_and_u32_pairs_pack_into_u64_and_widen_on_high_bit() {
    use goose_ir::DataType::*;
    // 1. Nullable `(Int32, Int32)` with non-negative keys (0..=i32::MAX) + NULLs fits in 64-bit
    //    `Words::Small` (31+1 + 31+1 = 64 bits), then widens to `Words::Large` when a negative i32
    //    arrives while keeping every existing & new group distinct.
    let key_types = vec![Int32, Int32];
    let mut table = GenericAggTable::new(key_types, Arc::new(vec![]), 16);
    let probe_pair = |table: &mut GenericAggTable, a: &[Option<i32>], b: &[Option<i32>]| {
        let va = Vector::from_scalars(
            &Int32,
            &a.iter()
                .map(|v| v.map_or(ScalarValue::Null(Int32), ScalarValue::Int32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let vb = Vector::from_scalars(
            &Int32,
            &b.iter()
                .map(|v| v.map_or(ScalarValue::Null(Int32), ScalarValue::Int32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let vecs = [va, vb];
        let resolved: Vec<ResolvedKeyVec<'_>> =
            vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let mut hashes = vec![0u64; a.len()];
        for (ki, kv) in vecs.iter().enumerate() {
            goose_function::hash_key_column(kv, &mut hashes, ki, vecs.len());
        }
        let batch = Packed::batch(std::slice::from_ref(table), &readers, a.len(), None)
            .expect("nullable Int32 pair packs");
        let mut gids = Vec::new();
        table.probe_batch(Some(&batch), &readers, &hashes, &[], &mut gids);
        gids
    };

    let g1 = probe_pair(
        &mut table,
        &[Some(0), None, Some(12_000_000), Some(i32::MAX), None],
        &[Some(0), Some(0), Some(300_000), None, None],
    );
    assert_eq!(table.num_groups, 5);
    assert!(matches!(
        table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Small(_))
    ));

    // Re-probing existing non-negative & NULL groups hits the same gids in `Words::Small`.
    let g1_dup = probe_pair(
        &mut table,
        &[None, Some(0), Some(i32::MAX)],
        &[Some(0), Some(0), None],
    );
    assert_eq!(g1_dup, vec![g1[1], g1[0], g1[3]]);
    assert_eq!(table.num_groups, 5);
    assert!(matches!(
        table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Small(_))
    ));

    // Introducing negative `i32` values widens to `Words::Large` without colliding with
    // previously stored positive or NULL groups.
    let g2 = probe_pair(
        &mut table,
        &[Some(-1), Some(i32::MIN), Some(0), None, Some(-1)],
        &[Some(0), None, Some(0), Some(0), Some(0)],
    );
    assert_eq!(table.num_groups, 7);
    assert_eq!(g2[2], g1[0]);
    assert_eq!(g2[3], g1[1]);
    assert_eq!(g2[0], g2[4]);
    assert!(matches!(
        table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Large(_))
    ));

    // Subsequent non-negative batch stays in `Words::Large` because stored `or_bits`
    // recorded bit 31, avoiding layout ping-pong.
    let g3 = probe_pair(
        &mut table,
        &[Some(-1), Some(12_000_000)],
        &[Some(0), Some(300_000)],
    );
    assert_eq!(g3, vec![g2[0], g1[2]]);
    assert!(matches!(
        table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Large(_))
    ));

    // 2. Nullable `(UInt32, Date32)` with `< 2^31` packs into `Words::Small`, then widens to
    //    `Words::Large` on `u32::MAX`.
    let mut u32_table = GenericAggTable::new(vec![UInt32, Date32], Arc::new(vec![]), 16);
    let probe_u32_date = |table: &mut GenericAggTable, a: &[Option<u32>], b: &[Option<i32>]| {
        let va = Vector::from_scalars(
            &UInt32,
            &a.iter()
                .map(|v| v.map_or(ScalarValue::Null(UInt32), ScalarValue::UInt32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let vb = Vector::from_scalars(
            &Date32,
            &b.iter()
                .map(|v| v.map_or(ScalarValue::Null(Date32), ScalarValue::Date32))
                .collect::<Vec<_>>(),
        )
        .unwrap();
        let vecs = [va, vb];
        let resolved: Vec<ResolvedKeyVec<'_>> =
            vecs.iter().map(ResolvedKeyVec::from_vector).collect();
        let readers: Vec<KeyColReader<'_>> =
            resolved.iter().map(ResolvedKeyVec::as_reader).collect();
        let mut hashes = vec![0u64; a.len()];
        for (ki, kv) in vecs.iter().enumerate() {
            goose_function::hash_key_column(kv, &mut hashes, ki, vecs.len());
        }
        let batch = Packed::batch(std::slice::from_ref(table), &readers, a.len(), None)
            .expect("nullable UInt32+Date32 pair packs");
        let mut gids = Vec::new();
        table.probe_batch(Some(&batch), &readers, &hashes, &[], &mut gids);
        gids
    };
    let ug1 = probe_u32_date(
        &mut u32_table,
        &[Some(500_000), None],
        &[Some(11_000), None],
    );
    assert_eq!(u32_table.num_groups, 2);
    assert!(matches!(
        u32_table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Small(_))
    ));
    let ug2 = probe_u32_date(
        &mut u32_table,
        &[Some(u32::MAX), Some(500_000)],
        &[Some(11_000), Some(11_000)],
    );
    assert_eq!(u32_table.num_groups, 3);
    assert_eq!(ug2[1], ug1[0]);
    assert!(matches!(
        u32_table.keys.packed.as_ref().map(|p| &p.words),
        Some(Words::Large(_))
    ));
}
