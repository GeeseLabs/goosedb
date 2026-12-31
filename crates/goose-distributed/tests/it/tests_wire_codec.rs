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

use goose_distributed::MAX_DECOMPRESSED_CHUNK_BYTES;
use goose_distributed::decode_wire_chunk as decode_row_vector_chunk;
use goose_distributed::encode_wire_chunk_compressed as encode_row_vector_chunk_compressed;
use goose_distributed::finish_wire_chunk;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::variant::parse_json;
use goose_vector::COMPRESSED_CHUNK_FLAG;
use goose_vector::DictionaryVector;
use goose_vector::RowVector;
use goose_vector::Vector;
use goose_vector::encode_row_vector_chunk;

use crate::common::make_batch;

#[test]
fn wire_lz4_compression_and_codec_roundtrip() {
    let n = 512usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("i64_col", DataType::Int64, true),
        Field::new("dec_col", DataType::Decimal(24, 2), true),
        Field::new("str_col", DataType::Utf8, true),
        Field::new("var_col", DataType::Variant, true),
        Field::new("bool_col", DataType::Boolean, true),
        Field::new("const_col", DataType::Int64, false),
        Field::new("dict_col", DataType::Utf8, true),
        Field::new("f64_col", DataType::Float64, true),
    ]));

    let mut i64s = Vec::with_capacity(n);
    let mut decs = Vec::with_capacity(n);
    let mut strs = Vec::with_capacity(n);
    let mut vars = Vec::with_capacity(n);
    let mut bools = Vec::with_capacity(n);
    // Values a lossy rendering would merge: NaN payloads, signed zeros, a subnormal and
    // neighbours one ULP apart.
    let floats = [
        f64::from_bits(0x7ff8_0000_0000_0001),
        -0.0,
        0.0,
        f64::from_bits(1),
        0.1,
        f64::from_bits(0.1f64.to_bits() + 1),
        f64::NEG_INFINITY,
    ];
    let mut f64s = Vec::with_capacity(n);
    for i in 0..n {
        i64s.push(if i.is_multiple_of(13) {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i % 7) as i64 * 1_000)
        });
        decs.push(if i.is_multiple_of(11) {
            ScalarValue::Null(DataType::Decimal(24, 2))
        } else {
            ScalarValue::Decimal128((i % 5) as i128 * 999_999, 24, 2)
        });
        strs.push(if i.is_multiple_of(9) {
            ScalarValue::Null(DataType::Utf8)
        } else {
            ScalarValue::Utf8(format!(
                "repetitive_region_label_{:02}_aaaaaaaaaaaaaaaaaaaa",
                i % 6
            ))
        });
        vars.push(if i.is_multiple_of(10) {
            ScalarValue::Null(DataType::Variant)
        } else {
            ScalarValue::Variant(
                parse_json(&format!(
                    r#"{{"region":"us-east-{}","active":true,"tier":{}}}"#,
                    i % 4,
                    i % 3
                ))
                .unwrap(),
            )
        });
        bools.push(if i.is_multiple_of(17) {
            ScalarValue::Null(DataType::Boolean)
        } else {
            ScalarValue::Boolean(i.is_multiple_of(2))
        });
        f64s.push(if i.is_multiple_of(19) {
            ScalarValue::Null(DataType::Float64)
        } else {
            ScalarValue::Float64(floats[i % floats.len()])
        });
    }

    let dict_values = Vector::from_scalars(
        &DataType::Utf8,
        &[
            ScalarValue::Utf8("alpha".into()),
            ScalarValue::Utf8("beta".into()),
            ScalarValue::Utf8("gamma".into()),
            ScalarValue::Utf8("delta".into()),
        ],
    )
    .unwrap();
    let dict_indices: Vec<u32> = (0..n).map(|i| (i % 4) as u32).collect();

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int64, &i64s).unwrap(),
            Vector::from_scalars(&DataType::Decimal(24, 2), &decs).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &strs).unwrap(),
            Vector::from_scalars(&DataType::Variant, &vars).unwrap(),
            Vector::from_scalars(&DataType::Boolean, &bools).unwrap(),
            Vector::new_constant(ScalarValue::Int64(42), n),
            Vector::Dictionary(DictionaryVector {
                indices: dict_indices.into(),
                values: Arc::new(dict_values.to_flat()),
                nulls: None,
            }),
            Vector::from_scalars(&DataType::Float64, &f64s).unwrap(),
        ],
        n,
    )
    .unwrap();

    let raw = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let compressed = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
    let header_word = u32::from_le_bytes(compressed[..4].try_into().unwrap());
    assert_ne!(
        header_word & COMPRESSED_CHUNK_FLAG,
        0,
        "repetitive multi-type chunk must set COMPRESSED_CHUNK_FLAG"
    );
    assert!(
        compressed.len() < raw.len(),
        "compressed wire chunk ({}) must shrink repetitive payload ({})",
        compressed.len(),
        raw.len()
    );
    let decoded = decode_row_vector_chunk(&compressed).unwrap();
    assert_lossless(&decoded, std::slice::from_ref(&batch));

    // Small (<1 KiB) and high-entropy incompressible chunks must skip compression cleanly and still
    // roundtrip identically; truncated chunks must return DataCorruption.
    let small_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let small_batch = make_batch(
        &small_schema,
        vec![vec![
            ScalarValue::Utf8("tiny".into()),
            ScalarValue::Utf8("payload".into()),
        ]],
    );
    let small_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&small_batch));
    assert_eq!(
        u32::from_le_bytes(small_wire[..4].try_into().unwrap()) & COMPRESSED_CHUNK_FLAG,
        0
    );
    assert_lossless(
        &decode_row_vector_chunk(&small_wire).unwrap(),
        &[small_batch],
    );

    let entropy_vals: Vec<ScalarValue> = (0..128_u64)
        .map(|i| ScalarValue::Utf8(high_entropy_tag(i + 777, 64)))
        .collect();
    let entropy_batch = make_batch(&small_schema, vec![entropy_vals]);
    let entropy_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&entropy_batch));
    assert_lossless(
        &decode_row_vector_chunk(&entropy_wire).unwrap(),
        &[entropy_batch],
    );
    let trunc_err = decode_row_vector_chunk(&compressed[..compressed.len() - 5]).unwrap_err();
    assert_eq!(trunc_err.code, ErrorCode::DataCorruption);
}

/// Asserts that a codec round trip reproduced every batch exactly, in row order: field names,
/// types and nullability, row counts, and every value with its type. Decimals must keep their
/// precision and scale, and floats their bit patterns, including NaN payloads and signed zeros.
#[track_caller]
fn assert_lossless(decoded: &[RowVector], original: &[RowVector]) {
    assert_eq!(decoded.len(), original.len(), "batch count");
    for (b, (got, want)) in decoded.iter().zip(original).enumerate() {
        let fields = |batch: &RowVector| -> Vec<String> {
            let fields = batch.schema.fields.iter();
            fields
                .map(|f| format!("{}:{}:{}", f.name, f.data_type, f.nullable))
                .collect()
        };
        assert_eq!(fields(got), fields(want), "batch {b} schema");
        let (got, want) = (got.compact(), want.compact());
        assert_eq!(got.num_rows, want.num_rows, "batch {b} row count");
        for row in 0..want.num_rows {
            for (c, (g, w)) in got.get_row(row).iter().zip(&want.get_row(row)).enumerate() {
                let same_bits = match (g, w) {
                    (ScalarValue::Float64(g), ScalarValue::Float64(w)) => {
                        g.to_bits() == w.to_bits()
                    }
                    (ScalarValue::Float32(g), ScalarValue::Float32(w)) => {
                        g.to_bits() == w.to_bits()
                    }
                    _ => true,
                };
                assert!(
                    g.data_type() == w.data_type() && g == w && same_bits,
                    "batch {b} row {row} column {c}: decoded {g:?}::{}, original {w:?}::{}",
                    g.data_type(),
                    w.data_type()
                );
            }
        }
    }
}

fn high_entropy_tag(seed: u64, width: usize) -> String {
    let mut x = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut out = String::with_capacity(width);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    while out.len() < width {
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        let v = x.wrapping_mul(0x2545_f491_4f6c_dd1d);
        for shift in (0..16).step_by(4) {
            if out.len() >= width {
                break;
            }
            out.push(HEX[((v >> (shift * 4)) & 0xf) as usize] as char);
        }
        x = x.wrapping_add(0x6c8e_9cf5_7093_2bd5);
    }
    out
}

#[test]
fn wire_column_codec_all_v1_types_and_encodings_roundtrip() {
    use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
    use goose_vector::ColEncodeReport;
    use goose_vector::GOOSE_FRAME_FLAG_COLUMN_ENCODED;
    use goose_vector::GooseFrame;
    use goose_vector::MutableAlignedSlab;
    use goose_vector::RowVectorChunkEncoder;
    use goose_vector::WireColumnEncoding;
    use goose_vector::row_vector_chunk_decode_reservation;

    let n = 512usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("i8_col", DataType::Int8, true),
        Field::new("i16_col", DataType::Int16, true),
        Field::new("i32_col", DataType::Int32, true),
        Field::new("i64_for", DataType::Int64, true),
        Field::new("i64_delta", DataType::Int64, true),
        Field::new("i64_pfor", DataType::Int64, true),
        Field::new("i64_rle", DataType::Int64, true),
        Field::new("i64_ext", DataType::Int64, true),
        Field::new("u8_col", DataType::UInt8, true),
        Field::new("u16_col", DataType::UInt16, true),
        Field::new("u32_col", DataType::UInt32, true),
        Field::new("u64_for", DataType::UInt64, true),
        Field::new("date_col", DataType::Date32, true),
        Field::new("ts_col", DataType::TimestampMicros, true),
        Field::new("dec_narrow", DataType::Decimal(18, 2), true),
        Field::new("dec_wide_narrow_vals", DataType::Decimal(38, 6), true),
        Field::new("dec_wide_overflow", DataType::Decimal(38, 6), true),
        Field::new("all_null_i64", DataType::Int64, true),
    ]));

    let mut i8s = Vec::with_capacity(n);
    let mut i16s = Vec::with_capacity(n);
    let mut i32s = Vec::with_capacity(n);
    let mut i64_for = Vec::with_capacity(n);
    let mut i64_delta = Vec::with_capacity(n);
    let mut i64_pfor = Vec::with_capacity(n);
    let mut i64_rle = Vec::with_capacity(n);
    let mut i64_ext = Vec::with_capacity(n);
    let mut u8s = Vec::with_capacity(n);
    let mut u16s = Vec::with_capacity(n);
    let mut u32s = Vec::with_capacity(n);
    let mut u64_for = Vec::with_capacity(n);
    let mut dates = Vec::with_capacity(n);
    let mut ts = Vec::with_capacity(n);
    let mut dec_narrow = Vec::with_capacity(n);
    let mut dec_wide_narrow = Vec::with_capacity(n);
    let mut dec_wide_overflow = Vec::with_capacity(n);
    let all_null_i64 = vec![ScalarValue::Null(DataType::Int64); n];

    for i in 0..n {
        let is_null = i % 19 == 0;
        i8s.push(if is_null {
            ScalarValue::Null(DataType::Int8)
        } else {
            ScalarValue::Int8((i % 7) as i8 - 3)
        });
        i16s.push(if is_null {
            ScalarValue::Null(DataType::Int16)
        } else {
            ScalarValue::Int16(1_000 + (i % 15) as i16)
        });
        i32s.push(if is_null {
            ScalarValue::Null(DataType::Int32)
        } else {
            ScalarValue::Int32(-50_000 + (i as i32) * 3)
        });
        i64_for.push(if is_null {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(10_000_000 + (i % 64) as i64)
        });
        i64_delta.push(if is_null {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(-1_000_000 + (i as i64) * 5)
        });
        // Outlier at row 0 and every 64th row exercises PFOR exception patching + median anchor.
        i64_pfor.push(if i == 0 || i % 64 == 0 {
            ScalarValue::Int64(1_000_000_000_000_000 + i as i64)
        } else if is_null {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64(42 + (i % 32) as i64)
        });
        i64_rle.push(if is_null {
            ScalarValue::Null(DataType::Int64)
        } else {
            ScalarValue::Int64((i / 32) as i64 * 100_000)
        });
        i64_ext.push(match i % 5 {
            0 => ScalarValue::Int64(i64::MIN),
            1 => ScalarValue::Int64(i64::MAX),
            2 => ScalarValue::Int64(0),
            3 => ScalarValue::Null(DataType::Int64),
            _ => ScalarValue::Int64(-1),
        });
        u8s.push(if is_null {
            ScalarValue::Null(DataType::UInt8)
        } else {
            ScalarValue::UInt8((i % 8) as u8)
        });
        u16s.push(if is_null {
            ScalarValue::Null(DataType::UInt16)
        } else {
            ScalarValue::UInt16(40_000 + (i % 31) as u16)
        });
        u32s.push(if is_null {
            ScalarValue::Null(DataType::UInt32)
        } else {
            ScalarValue::UInt32(3_000_000_000 + (i % 127) as u32)
        });
        u64_for.push(if is_null {
            ScalarValue::Null(DataType::UInt64)
        } else {
            ScalarValue::UInt64((u64::MAX - 10_000) + (i % 500) as u64)
        });
        dates.push(if is_null {
            ScalarValue::Null(DataType::Date32)
        } else {
            ScalarValue::Date32(-10_000 + (i / 16) as i32)
        });
        // Non-multiple-of-1000 and negative pre-1970 microseconds prove raw i64 identity
        // (no `.goose` `nanos_to_micros` scaling).
        ts.push(if is_null {
            ScalarValue::Null(DataType::TimestampMicros)
        } else {
            ScalarValue::TimestampMicros(-86_400_000_001 + (i as i64) * 13)
        });
        dec_narrow.push(if is_null {
            ScalarValue::Null(DataType::Decimal(18, 2))
        } else {
            ScalarValue::Decimal128(-123_456 + (i as i128) * 7, 18, 2)
        });
        dec_wide_narrow.push(if is_null {
            ScalarValue::Null(DataType::Decimal(38, 6))
        } else {
            ScalarValue::Decimal128((i / 16) as i128 * 999, 38, 6)
        });
        dec_wide_overflow.push(if i == 17 {
            ScalarValue::Decimal128(i128::from(i64::MAX) + 123_456, 38, 6)
        } else if i == 31 {
            ScalarValue::Decimal128(i128::from(i64::MIN) - 123_456, 38, 6)
        } else if is_null {
            ScalarValue::Null(DataType::Decimal(38, 6))
        } else {
            ScalarValue::Decimal128(i as i128, 38, 6)
        });
    }

    let batch = RowVector::new_with_rows(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(&DataType::Int8, &i8s).unwrap(),
            Vector::from_scalars(&DataType::Int16, &i16s).unwrap(),
            Vector::from_scalars(&DataType::Int32, &i32s).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i64_for).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i64_delta).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i64_pfor).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i64_rle).unwrap(),
            Vector::from_scalars(&DataType::Int64, &i64_ext).unwrap(),
            Vector::from_scalars(&DataType::UInt8, &u8s).unwrap(),
            Vector::from_scalars(&DataType::UInt16, &u16s).unwrap(),
            Vector::from_scalars(&DataType::UInt32, &u32s).unwrap(),
            Vector::from_scalars(&DataType::UInt64, &u64_for).unwrap(),
            Vector::from_scalars(&DataType::Date32, &dates).unwrap(),
            Vector::from_scalars(&DataType::TimestampMicros, &ts).unwrap(),
            Vector::from_scalars(&DataType::Decimal(18, 2), &dec_narrow).unwrap(),
            Vector::from_scalars(&DataType::Decimal(38, 6), &dec_wide_narrow).unwrap(),
            Vector::from_scalars(&DataType::Decimal(38, 6), &dec_wide_overflow).unwrap(),
            Vector::from_scalars(&DataType::Int64, &all_null_i64).unwrap(),
        ],
        n,
    )
    .unwrap();

    // Verify single-pass O(N) selector picks PFOR for positive-outlier column, RLE for runs,
    // DeltaBitPack for monotonic timestamps/deltas, ForBitPack for UInt64, and None for wide
    // Decimal.
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(
            &batch.column(5).to_flat()
        ),
        Some(WireColumnEncoding::PforFastLanes1024)
    );
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(
            &batch.column(6).to_flat()
        ),
        Some(WireColumnEncoding::Rle)
    );
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(
            &batch.column(11).to_flat()
        ),
        Some(WireColumnEncoding::ForBitPack)
    );
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(
            &batch.column(13).to_flat()
        ),
        Some(WireColumnEncoding::DeltaBitPack)
    );
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(
            &batch.column(16).to_flat()
        ),
        None
    );

    // PFOR estimator regression counterexamples (must stay exact on `min_v` unsigned deltas):
    // 1. Alternating `[0, i32::MAX]` (500 highs > n/16): Int32 is incompressible (`None`), Int64
    //    picks `ForBitPack` (never misestimates 11 B PFOR).
    let alt_i32 = Vector::from_scalars(
        &DataType::Int32,
        &(0..1_000)
            .map(|i| ScalarValue::Int32(if i % 2 == 0 { 0 } else { i32::MAX }))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(&alt_i32),
        None
    );
    let alt_i64 = Vector::from_scalars(
        &DataType::Int64,
        &(0..1_000)
            .map(|i| ScalarValue::Int64(if i % 2 == 0 { 0 } else { i64::from(i32::MAX) }))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(&alt_i64),
        Some(WireColumnEncoding::ForBitPack)
    );
    // 2. `999 * 10 + 1 * (-1_000_000_000)` must pick `Rle`, never hijacked by median-anchor PFOR.
    let neg_outlier_rle = Vector::from_scalars(
        &DataType::Int64,
        &(0..1_000)
            .map(|i| ScalarValue::Int64(if i == 500 { -1_000_000_000 } else { 10 }))
            .collect::<Vec<_>>(),
    )
    .unwrap()
    .to_flat();
    assert_eq!(
        goose_distributed::test_utils::shuffle::select_wire_column_encoding(&neg_outlier_rle),
        Some(WireColumnEncoding::Rle)
    );

    let hints = vec![
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::DeltaBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::DeltaBitPack),
        Some(WireColumnEncoding::PforFastLanes1024),
        Some(WireColumnEncoding::Rle),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::ForBitPack),
        Some(WireColumnEncoding::Rle),
        Some(WireColumnEncoding::DeltaBitPack),
        Some(WireColumnEncoding::DeltaBitPack),
        Some(WireColumnEncoding::Rle),
        Some(WireColumnEncoding::ForBitPack), // wide Decimal overflows i64 -> falls back to FLAT
        Some(WireColumnEncoding::ForBitPack),
    ];

    let mut enc = RowVectorChunkEncoder::default();
    let mut reports: Vec<ColEncodeReport> = Vec::new();
    let outcome = enc
        .try_push_with_column_codecs(
            &batch,
            &hints,
            Some(&goose_distributed::FormatWireColumnCodec),
            Some(&mut reports),
        )
        .unwrap();
    assert!(outcome.used_column_encoding);
    assert!(outcome.decoded_column_bytes > 0);
    assert_eq!(
        reports[5].used_encoding,
        Some(WireColumnEncoding::PforFastLanes1024)
    );
    assert_eq!(reports[6].used_encoding, Some(WireColumnEncoding::Rle));
    assert_eq!(
        reports[11].used_encoding,
        Some(WireColumnEncoding::ForBitPack)
    );
    assert_eq!(
        reports[13].used_encoding,
        Some(WireColumnEncoding::DeltaBitPack)
    );
    assert_eq!(
        reports[14].used_encoding,
        Some(WireColumnEncoding::DeltaBitPack)
    );
    assert_eq!(reports[15].used_encoding, Some(WireColumnEncoding::Rle));
    assert_eq!(
        reports[16].used_encoding, None,
        "wide Decimal must fall back to FLAT"
    );

    // Under Auto (`compress = false`), column-encoded chunk emits COLUMN_ENCODED_CHUNK_FLAG
    // without outer LZ4.
    let wire = enc.finish();
    let plain = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let header_word = u32::from_le_bytes(wire[..4].try_into().unwrap());
    assert_ne!(header_word & COLUMN_ENCODED_CHUNK_FLAG, 0);
    assert_eq!(header_word & COMPRESSED_CHUNK_FLAG, 0);
    assert!(
        wire.len() < plain.len() / 2,
        "column-encoded chunk ({}) must substantially shrink plain ({})",
        wire.len(),
        plain.len()
    );
    let decoded_col_bytes = u64::from_le_bytes(wire[4..12].try_into().unwrap()) as usize;
    assert_eq!(decoded_col_bytes, outcome.decoded_column_bytes);
    let reservation = row_vector_chunk_decode_reservation(&wire).unwrap();
    assert!(
        reservation >= wire.len() + decoded_col_bytes,
        "reservation {reservation} must pre-account for decoded_column_bytes {decoded_col_bytes}"
    );
    let decoded = decode_row_vector_chunk(&wire).unwrap();
    assert_lossless(&decoded, std::slice::from_ref(&batch));

    // On a pure column-encoded numeric batch, even `finish_wire_chunk(..., true)` skips outer
    // LZ4 (zero double compression).
    let pure_num = RowVector::new_with_rows(
        Arc::new(Schema::new(vec![
            Field::new("i64_for", DataType::Int64, true),
            Field::new("i64_pfor", DataType::Int64, true),
            Field::new("ts_col", DataType::TimestampMicros, true),
        ])),
        vec![
            batch.column(3).clone(),
            batch.column(5).clone(),
            batch.column(13).clone(),
        ],
        n,
    )
    .unwrap();
    let mut pure_enc = RowVectorChunkEncoder::default();
    pure_enc
        .try_push_with_column_codecs(
            &pure_num,
            &[
                Some(WireColumnEncoding::ForBitPack),
                Some(WireColumnEncoding::PforFastLanes1024),
                Some(WireColumnEncoding::DeltaBitPack),
            ],
            Some(&goose_distributed::FormatWireColumnCodec),
            None,
        )
        .unwrap();
    assert!(!pure_enc.should_attempt_outer_lz4());
    let pure_wire = finish_wire_chunk(pure_enc, true);
    let pure_hdr = u32::from_le_bytes(pure_wire[..4].try_into().unwrap());
    assert_ne!(pure_hdr & COLUMN_ENCODED_CHUNK_FLAG, 0);
    assert_eq!(pure_hdr & COMPRESSED_CHUNK_FLAG, 0);
    assert_lossless(&decode_row_vector_chunk(&pure_wire).unwrap(), &[pure_num]);

    // 0-row and 1-row batches roundtrip cleanly through both direct codec and GooseFrame.
    let codec: &dyn goose_vector::WireColumnCodec = &goose_distributed::FormatWireColumnCodec;
    for rows in [0usize, 1usize] {
        let sub = batch.slice(0, rows);
        let mut frame = Vec::new();
        GooseFrame::try_encode_batch_with_column_codecs(
            &sub,
            &hints,
            Some(codec),
            None,
            &mut frame,
        )
        .unwrap();
        let mounted = GooseFrame::mount_slab_with_codec(
            MutableAlignedSlab::from_slice(&frame).freeze(),
            Some(codec),
        )
        .unwrap();
        assert_lossless(&[mounted], std::slice::from_ref(&sub));
        for &col_enc in &[
            WireColumnEncoding::ForBitPack,
            WireColumnEncoding::DeltaBitPack,
            WireColumnEncoding::PforFastLanes1024,
            WireColumnEncoding::Rle,
        ] {
            let flat = sub.column(3).to_flat();
            let mut body = Vec::new();
            assert!(codec.encode_flat_values(&flat, col_enc, &mut body).unwrap());
            let round = codec
                .decode_flat_values(
                    col_enc,
                    &DataType::Int64,
                    rows,
                    flat.nulls().cloned(),
                    &body,
                    true,
                )
                .unwrap();
            assert_eq!(round.len(), rows);
            if rows == 1 {
                assert_eq!(round.get_scalar(0), flat.get_scalar(0));
            }
        }
        // UInt64 rejects non-ForBitPack gracefully without mutating output buffer.
        let mut u64_body = Vec::new();
        assert!(
            !codec
                .encode_flat_values(
                    &sub.column(11).to_flat(),
                    WireColumnEncoding::DeltaBitPack,
                    &mut u64_body
                )
                .unwrap()
        );
        assert!(u64_body.is_empty());
        assert!(
            codec
                .encode_flat_values(
                    &sub.column(11).to_flat(),
                    WireColumnEncoding::ForBitPack,
                    &mut u64_body
                )
                .unwrap()
        );
        let u64_round = codec
            .decode_flat_values(
                WireColumnEncoding::ForBitPack,
                &DataType::UInt64,
                rows,
                sub.column(11).to_flat().nulls().cloned(),
                &u64_body,
                true,
            )
            .unwrap();
        assert_eq!(u64_round.len(), rows);
    }

    // Verify GooseFrame::is_column_encoded matches the header flag.
    let mut single_frame = Vec::new();
    let f_out = GooseFrame::try_encode_batch_with_column_codecs(
        &batch,
        &hints,
        Some(codec),
        None,
        &mut single_frame,
    )
    .unwrap();
    assert!(f_out.used_column_encoding);
    assert!(GooseFrame::is_column_encoded(&single_frame));
    let flags = u16::from_le_bytes(single_frame[6..8].try_into().unwrap());
    assert_ne!(flags & GOOSE_FRAME_FLAG_COLUMN_ENCODED, 0);
}

#[test]
fn wire_column_codec_corrupt_truncated_and_forged_headers_fail_closed() {
    use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
    use goose_vector::GooseFrame;
    use goose_vector::MutableAlignedSlab;
    use goose_vector::RowVectorChunkEncoder;
    use goose_vector::WireColumnEncoding;
    use goose_vector::row_vector_chunk_decode_reservation;

    let n = 256usize;
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Decimal(6, 2), false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Decimal(6, 2),
                &(0..n as i128)
                    .map(|i| ScalarValue::Decimal128(i * 10, 6, 2))
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let hints = [
        Some(WireColumnEncoding::DeltaBitPack),
        Some(WireColumnEncoding::ForBitPack),
    ];
    let codec: &dyn goose_vector::WireColumnCodec = &goose_distributed::FormatWireColumnCodec;
    let mut enc = RowVectorChunkEncoder::default();
    let outcome = enc
        .try_push_with_column_codecs(&batch, &hints, Some(codec), None)
        .unwrap();
    let wire = enc.finish();

    // 1. Every truncated prefix must return DataCorruption without panicking.
    for len in 0..wire.len() {
        let err = decode_row_vector_chunk(&wire[..len]).unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "prefix len={len}");
    }

    // 2. Forged `decoded_column_bytes` (0, under-claimed, over-claimed, > 512 MiB) fail closed.
    for forged in [
        0u64,
        8u64,
        (outcome.decoded_column_bytes as u64) - 8,
        (outcome.decoded_column_bytes as u64) + 8,
        (512 * 1024 * 1024) + 1,
        u64::MAX,
    ] {
        let mut bad = wire.clone();
        bad[4..12].copy_from_slice(&forged.to_le_bytes());
        let err = decode_row_vector_chunk(&bad).unwrap_err();
        assert_eq!(
            err.code,
            ErrorCode::DataCorruption,
            "forged decoded_column_bytes={forged}"
        );
    }

    // 3. Column-encoded frame smuggled inside a chunk WITHOUT COLUMN_ENCODED_CHUNK_FLAG fails
    //    closed.
    let mut smuggled = 1u32.to_le_bytes().to_vec();
    smuggled.extend_from_slice(&wire[12..]);
    let err = decode_row_vector_chunk(&smuggled).unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 4. Clearing GOOSE_FRAME_FLAG_COLUMN_ENCODED while keeping column tag 4..=7 fails closed.
    let mut frame = Vec::new();
    GooseFrame::try_encode_batch_with_column_codecs(&batch, &hints, Some(codec), None, &mut frame)
        .unwrap();
    let mut bad_flag = frame.clone();
    bad_flag[6..8].copy_from_slice(&0u16.to_le_bytes());
    let err = GooseFrame::mount_slab_with_codec(
        MutableAlignedSlab::from_slice(&bad_flag).freeze(),
        Some(codec),
    )
    .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 5. Trailing garbage bytes on every WireColumnEncoding payload fail closed.
    let flat_i64 = batch.column(0).to_flat();
    for &col_enc in &[
        WireColumnEncoding::ForBitPack,
        WireColumnEncoding::DeltaBitPack,
        WireColumnEncoding::PforFastLanes1024,
        WireColumnEncoding::Rle,
    ] {
        let mut body = Vec::new();
        assert!(
            codec
                .encode_flat_values(&flat_i64, col_enc, &mut body)
                .unwrap()
        );
        let mut with_trailing = body.clone();
        with_trailing.push(0xAA);
        let err = codec
            .decode_flat_values(col_enc, &DataType::Int64, n, None, &with_trailing, true)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "{col_enc:?} trailing");
        let truncated = &body[..body.len().saturating_sub(1)];
        let err = codec
            .decode_flat_values(col_enc, &DataType::Int64, n, None, truncated, true)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::DataCorruption, "{col_enc:?} truncated");
    }

    // 6. Out-of-precision Decimal128 value in untrusted FOR payload fails closed.
    let bad_dec_src = Vector::from_scalars(
        &DataType::Int64,
        &vec![ScalarValue::Int64(9_999_999); 16], // exceeds Decimal(6, 2) max 999_999
    )
    .unwrap()
    .to_flat();
    let mut bad_dec_body = Vec::new();
    codec
        .encode_flat_values(
            &bad_dec_src,
            WireColumnEncoding::ForBitPack,
            &mut bad_dec_body,
        )
        .unwrap();
    let err = codec
        .decode_flat_values(
            WireColumnEncoding::ForBitPack,
            &DataType::Decimal(6, 2),
            16,
            None,
            &bad_dec_body,
            true,
        )
        .unwrap_err();
    assert_eq!(err.code, ErrorCode::DataCorruption);

    // 7. `try_push_bounded_with_column_codecs` enforces `decoded_column_bytes` in decode_budget and
    //    rolls back cleanly on rejection.
    let res = row_vector_chunk_decode_reservation(&wire).unwrap();
    let mut bounded = RowVectorChunkEncoder::default();
    assert!(
        bounded
            .try_push_bounded_with_column_codecs(&batch, res / 2, &hints, Some(codec), None)
            .unwrap()
            .is_none()
    );
    assert_eq!(bounded.encoded_bytes(), 0);
    assert!(!bounded.has_column_encoded_frames());
    let generous = res * 3;
    assert!(
        bounded
            .try_push_bounded_with_column_codecs(&batch, generous, &hints, Some(codec), None)
            .unwrap()
            .is_some()
    );
    let bounded_wire = bounded.finish();
    assert_ne!(
        u32::from_le_bytes(bounded_wire[..4].try_into().unwrap()) & COLUMN_ENCODED_CHUNK_FLAG,
        0
    );
    assert!(row_vector_chunk_decode_reservation(&bounded_wire).unwrap() <= generous);

    // 8. Dual-flag (COMPRESSED_CHUNK_FLAG | COLUMN_ENCODED_CHUNK_FLAG) roundtrip, reservation,
    //    truncation, and forged decoded_column_bytes rejection on a mixed numeric + wide Utf8
    //    batch.
    let mixed_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let mixed_batch = RowVector::new(
        mixed_schema,
        vec![
            Vector::from_scalars(
                &DataType::Int64,
                &(0..n as i64).map(ScalarValue::Int64).collect::<Vec<_>>(),
            )
            .unwrap(),
            Vector::from_scalars(
                &DataType::Utf8,
                &(0..n)
                    .map(|i| {
                        ScalarValue::Utf8(format!(
                            "repetitive_dual_flag_payload_{:02}_aaaaaaaaaaaaaaaaaaaaaaaa",
                            i % 4
                        ))
                    })
                    .collect::<Vec<_>>(),
            )
            .unwrap(),
        ],
    )
    .unwrap();
    let mut dual_enc = RowVectorChunkEncoder::default();
    let dual_out = dual_enc
        .try_push_with_column_codecs(
            &mixed_batch,
            &[Some(WireColumnEncoding::DeltaBitPack)],
            Some(codec),
            None,
        )
        .unwrap();
    assert!(dual_out.used_column_encoding);
    assert!(dual_enc.should_attempt_outer_lz4());
    let dual_wire = finish_wire_chunk(dual_enc, true);
    let dual_header = u32::from_le_bytes(dual_wire[..4].try_into().unwrap());
    assert_ne!(dual_header & COMPRESSED_CHUNK_FLAG, 0);
    assert_ne!(dual_header & COLUMN_ENCODED_CHUNK_FLAG, 0);
    let dual_res = row_vector_chunk_decode_reservation(&dual_wire).unwrap();
    assert!(dual_res >= dual_wire.len() + dual_out.decoded_column_bytes);
    assert_lossless(
        &decode_row_vector_chunk(&dual_wire).unwrap(),
        &[mixed_batch],
    );
    // Forged decoded_column_bytes inside a dual-flag header (bytes 8..16) must fail closed.
    let mut forged_dual = dual_wire.clone();
    forged_dual[8..16].copy_from_slice(&8u64.to_le_bytes());
    assert_eq!(
        decode_row_vector_chunk(&forged_dual).unwrap_err().code,
        ErrorCode::DataCorruption
    );
    assert_eq!(
        decode_row_vector_chunk(&dual_wire[..14]).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}

#[test]
fn wire_column_codec_randomized_fast_equiv_slow_differential() {
    use std::sync::atomic::AtomicBool;

    use goose_distributed::test_utils::protocol::OutgoingExchange;
    use goose_distributed::test_utils::shuffle::transport;
    use goose_distributed::test_utils::shuffle::with_streaming_shuffle_with_transport;
    use goose_exec::FastPath;
    use goose_exec::FastPathSet;
    use goose_exec::FastPathSwitches;
    use goose_exec::MemoryPool;
    use goose_exec::ShuffleWireCompression;
    use goose_ir::Partitioning;
    use goose_vector::COLUMN_ENCODED_CHUNK_FLAG;
    use parking_lot::Mutex;

    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("i8", DataType::Int8, true),
        Field::new("u64", DataType::UInt64, true),
        Field::new("ts", DataType::TimestampMicros, true),
        Field::new("dec", DataType::Decimal(20, 4), true),
        Field::new("pfor", DataType::Int64, true),
        Field::new("rle", DataType::Int32, true),
        Field::new("txt", DataType::Utf8, true),
    ]));

    let mut seed = 0x517c_c1b7_2722_0a95u64;
    let mut next_u64 = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };

    let mut batches = Vec::new();
    for b_idx in 0..16usize {
        let rows = match b_idx {
            0 => 0,
            1 => 1,
            2 => 7,
            _ => 64 + (next_u64() as usize % 384),
        };
        let mut ks = Vec::with_capacity(rows);
        let mut i8s = Vec::with_capacity(rows);
        let mut u64s = Vec::with_capacity(rows);
        let mut tss = Vec::with_capacity(rows);
        let mut decs = Vec::with_capacity(rows);
        let mut pfors = Vec::with_capacity(rows);
        let mut rles = Vec::with_capacity(rows);
        let mut txts = Vec::with_capacity(rows);
        for r in 0..rows {
            let v = next_u64();
            ks.push(ScalarValue::Int64((b_idx as i64) * 1_000 + r as i64));
            i8s.push(if v % 11 == 0 {
                ScalarValue::Null(DataType::Int8)
            } else {
                ScalarValue::Int8((v % 16) as i8 - 8)
            });
            u64s.push(if v % 13 == 0 {
                ScalarValue::Null(DataType::UInt64)
            } else {
                ScalarValue::UInt64((u64::MAX - 50_000) + (v % 4_096))
            });
            tss.push(if v % 17 == 0 {
                ScalarValue::Null(DataType::TimestampMicros)
            } else {
                ScalarValue::TimestampMicros(-10_000_000 + ((b_idx * 500 + r) as i64) * 7)
            });
            // Inject wide (> i64) decimal on one batch to exercise mid-stream fallback.
            decs.push(if b_idx == 10 && r == 3 {
                ScalarValue::Decimal128(i128::from(i64::MAX) + 777, 20, 4)
            } else if v % 9 == 0 {
                ScalarValue::Null(DataType::Decimal(20, 4))
            } else {
                ScalarValue::Decimal128((r / 8) as i128 * 250 - 500, 20, 4)
            });
            pfors.push(if r % 50 == 0 {
                ScalarValue::Int64(if r == 0 { i64::MAX / 2 } else { i64::MIN / 2 })
            } else if v % 19 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else {
                ScalarValue::Int64((v % 128) as i64)
            });
            rles.push(if v % 23 == 0 {
                ScalarValue::Null(DataType::Int32)
            } else {
                ScalarValue::Int32((r / 24) as i32 * 10)
            });
            txts.push(if v % 7 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("v{}", v % 5))
            });
        }
        batches.push(
            RowVector::new_with_rows(
                Arc::clone(&schema),
                vec![
                    Vector::from_scalars(&DataType::Int64, &ks).unwrap(),
                    Vector::from_scalars(&DataType::Int8, &i8s).unwrap(),
                    Vector::from_scalars(&DataType::UInt64, &u64s).unwrap(),
                    Vector::from_scalars(&DataType::TimestampMicros, &tss).unwrap(),
                    Vector::from_scalars(&DataType::Decimal(20, 4), &decs).unwrap(),
                    Vector::from_scalars(&DataType::Int64, &pfors).unwrap(),
                    Vector::from_scalars(&DataType::Int32, &rles).unwrap(),
                    Vector::from_scalars(&DataType::Utf8, &txts).unwrap(),
                ],
                rows,
            )
            .unwrap(),
        );
    }

    let run = |fast_paths: &FastPathSwitches| {
        let mut ex = OutgoingExchange::for_targets(
            99,
            Partitioning::Hash(vec![goose_ir::col("k")], 4),
            vec![
                "10.0.0.1:9001".to_string(),
                "10.0.0.2:9001".to_string(),
                "10.0.0.3:9001".to_string(),
                "10.0.0.4:9001".to_string(),
            ],
            4,
            None,
            ShuffleWireCompression::Auto,
        );
        ex.local_target_idx = Some(0);
        ex.attempt = Some(1);
        let frames = Mutex::new(std::collections::BTreeMap::<u16, Vec<Arc<Vec<u8>>>>::new());
        with_streaming_shuffle_with_transport(
            &ex,
            1,
            &AtomicBool::new(false),
            transport(
                usize::MAX,
                &MemoryPool::unbounded(),
                None,
                Some(&|bucket, _, bytes| {
                    frames.lock().entry(bucket).or_default().push(bytes);
                    Ok(())
                }),
            )
            .with_fast_paths(fast_paths),
            |s| {
                let mut w = s.writer();
                for b in &batches {
                    w.push(b.clone())?;
                }
                w.finish()
            },
        )
        .unwrap();
        frames.into_inner()
    };

    let fast_sw = FastPathSwitches::default();
    let slow_sw =
        FastPathSwitches::disabling(FastPathSet::default().with(FastPath::ShuffleColumnEncoding));
    let fast_frames = run(&fast_sw);
    let slow_frames = run(&slow_sw);

    assert!(
        fast_sw.selections().count(FastPath::ShuffleColumnEncoding) > 0,
        "FastPath::ShuffleColumnEncoding must fire when enabled"
    );
    assert_eq!(
        slow_sw.selections().count(FastPath::ShuffleColumnEncoding),
        0,
        "FastPath::ShuffleColumnEncoding must not fire when disabled"
    );

    let mut fast_remote_bytes = 0usize;
    let mut slow_remote_bytes = 0usize;
    let mut saw_col_flag = false;
    assert_eq!(
        fast_frames.keys().collect::<Vec<_>>(),
        slow_frames.keys().collect::<Vec<_>>()
    );
    for (&bucket, f_chunks) in &fast_frames {
        let s_chunks = &slow_frames[&bucket];
        let mut f_rows = Vec::new();
        for c in f_chunks {
            if bucket != 0 {
                fast_remote_bytes += c.len();
                if (u32::from_le_bytes(c[..4].try_into().unwrap()) & COLUMN_ENCODED_CHUNK_FLAG) != 0
                {
                    saw_col_flag = true;
                }
            }
            for batch in decode_row_vector_chunk(c).unwrap() {
                for r in 0..batch.num_rows {
                    f_rows.push(batch.get_row(r));
                }
            }
        }
        let mut s_rows = Vec::new();
        for c in s_chunks {
            assert_eq!(
                u32::from_le_bytes(c[..4].try_into().unwrap()) & COLUMN_ENCODED_CHUNK_FLAG,
                0,
                "disabled fast path must not emit COLUMN_ENCODED_CHUNK_FLAG"
            );
            if bucket != 0 {
                slow_remote_bytes += c.len();
            }
            for batch in decode_row_vector_chunk(c).unwrap() {
                for r in 0..batch.num_rows {
                    s_rows.push(batch.get_row(r));
                }
            }
        }
        assert_eq!(f_rows, s_rows, "Fast != Slow on bucket {bucket}");
    }
    assert!(
        saw_col_flag,
        "expected remote buckets to use COLUMN_ENCODED_CHUNK_FLAG"
    );
    assert!(
        fast_remote_bytes < slow_remote_bytes,
        "column encoding must reduce remote bytes: fast={fast_remote_bytes} slow={slow_remote_bytes}"
    );
}

#[test]
fn lz4_wire_chunk_compression_roundtrip_and_corruption_bounds() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let n = 512usize;
    let ids: Vec<ScalarValue> = (0..n).map(|i| ScalarValue::Int64(i as i64 % 8)).collect();
    let tags: Vec<ScalarValue> = (0..n)
        .map(|i| {
            ScalarValue::Utf8(format!(
                "compressible_wire_exchange_payload_segment_{:02}",
                i % 4
            ))
        })
        .collect();
    let batch = RowVector::new(
        schema,
        vec![
            Vector::from_scalars(&DataType::Int64, &ids).unwrap(),
            Vector::from_scalars(&DataType::Utf8, &tags).unwrap(),
        ],
    )
    .unwrap();

    let raw_wire = encode_row_vector_chunk(std::slice::from_ref(&batch));
    let comp_wire = encode_row_vector_chunk_compressed(std::slice::from_ref(&batch));
    let header = u32::from_le_bytes(comp_wire[0..4].try_into().unwrap());
    assert_ne!(header & COMPRESSED_CHUNK_FLAG, 0);
    assert!(
        comp_wire.len() * 2 < raw_wire.len(),
        "expected LZ4 wire chunk < 50% of raw size: comp={}, raw={}",
        comp_wire.len(),
        raw_wire.len()
    );
    let decoded = decode_row_vector_chunk(&comp_wire).unwrap();
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0], batch);

    // Corrupt uncompressed_len above MAX_DECOMPRESSED_CHUNK_BYTES -> DataCorruption.
    let mut zip_bomb = comp_wire.clone();
    let over_cap = (MAX_DECOMPRESSED_CHUNK_BYTES as u32) + 1;
    zip_bomb[4..8].copy_from_slice(&over_cap.to_le_bytes());
    assert_eq!(
        decode_row_vector_chunk(&zip_bomb).unwrap_err().code,
        ErrorCode::DataCorruption
    );
}
