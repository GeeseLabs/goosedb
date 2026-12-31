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

use goose_exec::test_utils::operators::hash_agg::packed::Layout;
use goose_exec::test_utils::operators::hash_agg::packed::encode;
use goose_exec::test_utils::operators::hash_agg::table::KeyColReader;
use goose_exec::test_utils::operators::hash_join::lookup::KeyScratch;
use goose_exec::test_utils::operators::hash_join::lookup::Lookup;
use goose_exec::test_utils::operators::hash_join::lookup::Storage;
use goose_exec::test_utils::primitives::key_pack::KeyLayout;
use goose_exec::test_utils::primitives::key_pack::KeyPackLayout;
use goose_exec::test_utils::primitives::key_pack::OrderedKeyCol as PackedCol;
use goose_exec::test_utils::primitives::key_pack::PackedKeyWidth;
use goose_ir::DataType;
use goose_ir::SortExpr;
use goose_ir::col;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;

fn check_keys(flat: FlatVector, ranks: &[u8]) {
    let keys = [flat];
    let v = &keys[0];
    let reader = KeyColReader::from_flat(v);
    let layout = Layout::new(&[v.data_type()], &[reader], &[], vec![]).unwrap();
    let mut words = vec![0u128; ranks.len()];
    encode(&mut words, layout.fields[0], &KeyColReader::from_flat(v));
    for (row, &word) in words.iter().enumerate() {
        let mut scalar = [0u128];
        encode(
            &mut scalar,
            layout.fields[0],
            &KeyColReader::Const(&v.get_scalar(row)),
        );
        assert_eq!(scalar[0], word);
    }
    for asc in [true, false] {
        let radix = KeyLayout::plan(&keys, &[SortExpr::new(col("k"), asc, false)]).unwrap();
        let window = PackedCol::from_flat(v, asc);
        let key = |i| radix.encode_row_u128(&keys, i);
        for (i, &a) in ranks.iter().enumerate() {
            for (j, &b) in ranks.iter().enumerate() {
                let expected = if asc { a.cmp(&b) } else { b.cmp(&a) };
                assert_eq!(words[i] == words[j], a == b);
                assert_eq!(key(i).cmp(&key(j)), expected);
                if let Some(w) = window {
                    assert_eq!(w.key(i).cmp(&w.key(j)), expected);
                }
            }
        }
    }
}

#[test]
fn scalar_and_column_keys_agree_on_sql_equivalence_and_order() {
    macro_rules! boundaries {
        ($kind:ident, $ty:ty $(, $field:ident: $value:expr)*) => {
            check_keys(FlatVector::$kind {
                values: AlignedBuffer::from_slice(&[<$ty>::MIN, -1, 0, 1, <$ty>::MAX]),
                nulls: None,
                $($field: $value,)*
            }, &[0, 1, 2, 3, 4]);
        };
    }
    boundaries!(Int8, i8);
    boundaries!(Int16, i16);
    boundaries!(Int32, i32);
    boundaries!(Int64, i64);
    boundaries!(Date32, i32);
    boundaries!(TimestampMicros, i64);
    boundaries!(Decimal128, i128, precision: 38, scale: 2);
    macro_rules! floats {
        ($kind:ident, $ty:ty) => {
            check_keys(
                FlatVector::$kind {
                    values: AlignedBuffer::from_slice(&[
                        <$ty>::NEG_INFINITY,
                        -1.0,
                        -0.0,
                        0.0,
                        1.0,
                        <$ty>::INFINITY,
                        <$ty>::NAN,
                        <$ty>::from_bits(!0),
                    ]),
                    nulls: None,
                },
                &[0, 1, 2, 2, 3, 4, 5, 5],
            );
        };
    }
    floats!(Float32, f32);
    floats!(Float64, f64);
}

#[test]
fn nullable_fields_ignore_payload_and_sort_independently_of_direction() {
    let field = |valid: &[bool]| FlatVector::Int16 {
        values: AlignedBuffer::from_slice(&[0, 0, 0, 1, -1]),
        nulls: Some(Bitmap::from_bools(valid)),
    };
    let keys = [
        field(&[true, true, false, false, false]),
        field(&[true, false, true, false, false]),
    ];
    let layout = Layout::static_fixed(&[DataType::Int16, DataType::Int16]).unwrap();
    let mut words = [0u64; 5];
    for (field, key) in layout.fields.iter().zip(&keys) {
        encode(&mut words, *field, &KeyColReader::from_flat(key));
    }
    let (a, b) = (1 << 16, 1 << 33);
    assert_eq!(words, [0, b, a, a | b, a | b]);
    for first in [false, true] {
        for asc in [false, true] {
            let specs = [
                SortExpr::new(col("a"), asc, first),
                SortExpr::new(col("b"), !asc, !first),
            ];
            let radix = KeyLayout::plan_fixed_nullable(&keys, &specs, 6).unwrap();
            let encoded = |row| radix.encode_row_u64(&keys, row);
            let order = if first { [2, 3, 0, 1] } else { [1, 0, 3, 2] };
            assert!(order.windows(2).all(|w| encoded(w[0]) < encoded(w[1])));
            assert_eq!(encoded(3), encoded(4));
        }
    }
}

#[test]
fn composite_width_limits_preserve_the_last_bit() {
    macro_rules! pair {
        ($kind:ident) => {
            FlatVector::$kind {
                values: AlignedBuffer::from_slice(&[0, 1]),
                nulls: None,
            }
        };
    }
    for (key, bytes, tagged) in [
        (pair!(Int16), 4, Some(PackedKeyWidth::U64)),
        (pair!(Int32), 8, Some(PackedKeyWidth::W128)),
        (pair!(Int64), 16, None),
    ] {
        let types = [key.data_type(), key.data_type()];
        let keys = [key.take(&[0, 0]), key];
        let specs = ["a", "b"].map(|name| SortExpr::new(col(name), true, false));
        let plan = |cap| KeyLayout::plan_with_cap(&keys, &specs, cap).unwrap();
        assert!(!plan(bytes - 1).exact);
        assert!(plan(bytes).exact);
        assert_eq!(plan(bytes).total_bytes, bytes);
        let key = |i| plan(bytes).encode_row_u128(&keys, i);
        assert_eq!(key(1) ^ key(0), 1 << (128 - bytes * 8));
        let layout = KeyPackLayout::plan(&types, &[true; 2]).unwrap();
        assert_eq!(layout.fields[1].bit_offset as usize, bytes * 4);
        assert_eq!(
            KeyPackLayout::plan(&types, &[false; 2]).map(|p| p.width()),
            tagged
        );
    }
}

fn ints(a: i64, b: i64) -> FlatVector {
    FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[a, b]),
        nulls: None,
    }
}

#[test]
fn join_domains_at_capacity_accept_constant_suffixes_and_reject_overflow() {
    for (second, last, bits) in [
        (0, 0, 64),
        (1, 0, 65),
        (i64::MIN, 0, 128),
        (i64::MIN, 1, 129),
    ] {
        let keys = vec![ints(i64::MIN, i64::MAX), ints(0, second), ints(0, last)];
        let index = Lookup::build(keys.clone(), 2, 1).unwrap();
        assert!(matches!(
            (&index.storage, bits),
            (Storage::DomainU64 { .. }, 64)
                | (Storage::DomainU128 { .. }, 65 | 128)
                | (Storage::Generic { .. }, 129)
        ));
        let mut scratch = KeyScratch::default();
        let probe = index.probe(&keys, 2, scratch.buffers());
        assert!(probe.contains(0) && probe.contains(1));
    }
}

#[test]
fn packed_word_roundtrips_u64_u128_and_u192_across_limb_boundaries() {
    use goose_exec::test_utils::primitives::key_pack::PackedWord;
    use goose_exec::test_utils::primitives::key_pack::U192;

    let mut w64 = 0u64;
    w64 |= u64::shifted(0xABCD, 12);
    w64 |= u64::shifted(1, 63);
    assert_eq!(w64.extract(12, 16), 0xABCD);
    assert!(w64.bit_set(63));
    assert!(!w64.bit_set(62));

    let mut w128 = 0u128;
    w128 |= u128::shifted(0xDEAD_BEEF_CAFE_BABEu128, 48);
    w128 |= u128::shifted(1, 127);
    assert_eq!(w128.extract(48, 64), 0xDEAD_BEEF_CAFE_BABE);
    assert!(w128.bit_set(127));
    assert!(!w128.bit_set(126));

    // Exercise U192 shifts and extracts spanning both 64-bit limb boundaries (64 and 128).
    let mut w192 = U192::default();
    let low_span: u128 = 0x1234_5678_9ABC_DEF0;
    let hi_span: u128 = 0x0FED_CBA9_8765_4321;
    w192 |= U192::shifted(low_span, 56);
    w192 |= U192::shifted(hi_span, 124);
    w192 |= U192::shifted(1, 191);
    assert_eq!(w192.extract(56, 64), low_span);
    assert_eq!(w192.extract(124, 64), hi_span);
    assert!(w192.bit_set(191));
    assert!(!w192.bit_set(190));
    assert_ne!(w192.hash(), U192::default().hash());
}

#[test]
fn inline_string_packing_matches_across_key_pack_layout_and_hash_agg() {
    use goose_vector::StringViewBuilder;

    let layout = KeyPackLayout::plan(&[DataType::Utf8], &[false]).unwrap();
    assert_eq!(layout.width(), PackedKeyWidth::U64);
    let mut keys = [0u64; 5];
    let mut builder = StringViewBuilder::with_capacity(keys.len());
    for (slot, text) in keys.iter_mut().zip(["", "a", "ab", "xyz"]) {
        builder.append_str(text);
        *slot = KeyPackLayout::encode_inline_str(text.as_bytes(), 3).unwrap();
    }
    builder.append_null();
    let flat = builder.finish();
    let unpacked = layout.unpack_u64_keys(&keys, None);
    assert_eq!(unpacked.len(), 1);
    for row in 0..keys.len() {
        assert_eq!(unpacked[0].get_scalar(row), flat.get_scalar(row));
    }
    assert!(KeyPackLayout::encode_inline_str(b"abcd", 3).is_none());
    assert!(KeyPackLayout::encode_inline_str(b"12345678", 7).is_none());

    // hash_agg::packed encodes the same canonical 26-bit payload bits as KeyPackLayout.
    let reader = KeyColReader::from_flat(&flat);
    let agg_layout = Layout::new(&[DataType::Utf8], &[reader], &[], vec![]).unwrap();
    let mut agg_words = [0u64; 5];
    encode(
        &mut agg_words,
        agg_layout.fields[0],
        &KeyColReader::from_flat(&flat),
    );
    let payload_mask = (1u64 << 26) - 1;
    for row in 0..4 {
        assert_eq!(agg_words[row] & payload_mask, keys[row] & payload_mask);
    }
    // Row 4 is NULL: hash_agg marks the null bit at bit 26 with zeroed payload.
    assert_eq!(agg_words[4], 1u64 << 26);
}

#[test]
fn packed_fields_keep_validity_separate_from_adjacent_bits() {
    use goose_exec::test_utils::primitives::span::Wide128;
    use goose_ir::ScalarValue;

    let types = [
        DataType::Utf8,
        DataType::Boolean,
        DataType::UInt8,
        DataType::Int32,
        DataType::Boolean,
    ];
    let layout = KeyPackLayout::plan(&types, &[false, true, true, false, true]).unwrap();
    assert_eq!(layout.width(), PackedKeyWidth::W128);

    // The first byte of the high word precedes the signed field. Both
    // validity bits are followed by a true Boolean, even on NULL rows.
    let rows = [
        (Some("éclair"), Some(i32::MIN)),
        (Some(""), None),
        (None, Some(0)),
    ];
    let inline = |s: &str| KeyPackLayout::encode_inline_str(s.as_bytes(), 7).unwrap();
    let tagged = |n: i32| (1i64 << 32) | i64::from(n.cast_unsigned());
    let keys = rows.map(|(text, number)| Wide128 {
        lo: text.map_or(0, inline) | (1 << 60),
        hi: 1 | (number.map_or(0, tagged) << 8) | (1 << 41),
    });
    let cols = layout.unpack_w128_keys(&keys, None);
    assert_eq!(cols.len(), types.len());
    for (row, (text, number)) in rows.into_iter().enumerate() {
        let expected = [
            text.map_or(ScalarValue::Null(DataType::Utf8), ScalarValue::from),
            ScalarValue::Boolean(true),
            ScalarValue::UInt8(1),
            number.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32),
            ScalarValue::Boolean(true),
        ];
        for (col, value) in cols.iter().zip(expected) {
            assert_eq!(col.get_scalar(row), value);
        }
    }
}
