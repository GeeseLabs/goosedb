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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::IoError;
use goose_parquet::decoder::EarlyPredicate;
use goose_parquet::decoder::test_utils::PageSlice;
use goose_parquet::decoder::test_utils::RleStream;
use goose_parquet::decoder::test_utils::compiled_pred::*;
use goose_parquet::decoder::test_utils::filter::*;
use goose_parquet::decoder::test_utils::gather::*;
use goose_parquet::decoder::test_utils::rle_bitpack::*;
use goose_parquet::decoder::test_utils::sink::*;
use goose_parquet::decoder::test_utils::thrift_scan::*;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use goose_vector::Vector;
use goose_vector::runtime_filter::RuntimeFilter;
use parquet::basic::Compression;
use parquet::file::metadata::ColumnChunkMetaData;
fn encode_varint(mut v: u64, dst: &mut Vec<u8>) {
    loop {
        let mut b = (v & 0x7F) as u8;
        v >>= 7;
        if v != 0 {
            b |= 0x80;
        }
        dst.push(b);
        if v == 0 {
            break;
        }
    }
}

fn encode_bitpacked_run(vals: &[u32], bw: u8, dst: &mut Vec<u8>) {
    let num_groups = vals.len().div_ceil(8);
    encode_varint(((num_groups as u64) << 1) | 1, dst);
    let bw_u = bw as usize;
    let total_bytes = (num_groups * 8 * bw_u) / 8;
    let start = dst.len();
    dst.resize(start + total_bytes, 0);
    for (i, &val) in vals.iter().enumerate() {
        let mut v = val as u64;
        let bit_off = i * bw_u;
        for b in 0..bw_u {
            if (v & 1) != 0 {
                let pos = bit_off + b;
                dst[start + (pos >> 3)] |= 1u8 << (pos & 7);
            }
            v >>= 1;
        }
    }
}

fn encode_rle_run(val: u32, run_len: usize, bw: u8, dst: &mut Vec<u8>) {
    encode_varint((run_len as u64) << 1, dst);
    let byte_width = (bw as usize).div_ceil(8);
    for i in 0..byte_width {
        dst.push(((val >> (8 * i)) & 0xFF) as u8);
    }
}

#[test]
fn selected_plain_utf8_preserves_nulls_and_validates_discarded_values() {
    let buf = b"\x01\x00\x00\x00a\x03\x00\x00\x00xyz\x02\x00\x00\x00\xc3\xa9";
    let mut valid = MutableBitmap::with_capacity(4);
    for v in [true, false, true, true] {
        valid.push(v);
    }
    let valid = valid.freeze();
    let out = gather_plain_utf8(buf, 4, Some(&valid), [1, 3].into_iter()).unwrap();
    assert!(out.is_null(0));
    assert_eq!(out.get_scalar(1), ScalarValue::Utf8("é".into()));
    let mut malformed = buf.to_vec();
    malformed[4] = 0xff;
    assert!(gather_plain_utf8(&malformed, 4, Some(&valid), [3].into_iter()).is_err());
}
#[test]
fn dense_text_keeps_only_live_out_of_line_storage() {
    let long = "long UTF-8 text for one selected view 🪲";
    for text in ["short", long] {
        let mut page = Vec::with_capacity(8192);
        page.resize(31, 0); // Encoded definition levels.
        let start = page.len();
        page.extend_from_slice(&(text.len() as u32).to_le_bytes());
        page.extend_from_slice(text.as_bytes());
        page.extend_from_slice(&1u32.to_le_bytes());
        page.push(b'z');
        page.resize(4096, 0); // Unused bytes in the declared value area and spare capacity.
        let mut valid = MutableBitmap::with_capacity(3);
        for v in [true, false, true] {
            valid.push(v);
        }
        let end = page.len();
        let pointer = page.as_ptr();
        let out = dense_text_page(&mut page, start..end, 3, Some(valid.freeze())).unwrap();
        assert_eq!(page.as_ptr(), pointer);
        assert_eq!(out.get_scalar(0), ScalarValue::Utf8(text.into()));
        assert!(out.is_null(1));
        assert_eq!(out.get_scalar(2), ScalarValue::Utf8("z".into()));
        let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = out else {
            unreachable!()
        };
        if text == "short" {
            assert!(buffers.is_empty());
        } else {
            assert_eq!(buffers.len(), 1);
            assert_eq!(buffers[0].as_slice(), text.as_bytes());
        }
    }

    let mut page = vec![0; 4 + long.len()];
    page[..4].copy_from_slice(&(long.len() as u32).to_le_bytes());
    page[4..].copy_from_slice(long.as_bytes());
    let pointer = page.as_ptr();
    let end = page.len();
    let out = dense_text_page(&mut page, 0..end, 1, None).unwrap();
    let Vector::Flat(FlatVector::Utf8 { buffers, .. }) = out else {
        unreachable!()
    };
    assert_eq!(buffers[0].as_ptr(), pointer);
    assert_eq!(page.capacity(), 0);
}

#[test]
fn materialized_hybrid_decoder_checks_widths_and_incomplete_groups() {
    let mut decoded = Vec::new();
    decode_rle_hybrid_u32(&[], 0, 8, &mut decoded).unwrap();
    assert_eq!(decoded, [0; 8]);
    assert!(decode_rle_hybrid_u32(&[], 33, 8, &mut decoded).is_err());
    for width in 1..=32 {
        let mut packed = Vec::new();
        let mask = u32::MAX >> (32 - width);
        let expected: [u32; 79] =
            std::array::from_fn(|i| (i as u32).wrapping_mul(0x9e37_79b9) & mask);
        encode_bitpacked_run(&expected, width, &mut packed);
        decode_rle_hybrid_u32(&packed, width, expected.len(), &mut decoded).unwrap();
        assert_eq!(decoded, expected);
        // Padding in the last group is optional.
        let required = 1 + (expected.len() * usize::from(width)).div_ceil(8);
        decode_rle_hybrid_u32(&packed[..required], width, expected.len(), &mut decoded).unwrap();
        assert_eq!(decoded, expected);
        for size in 0..required {
            assert!(
                decode_rle_hybrid_u32(&packed[..size], width, expected.len(), &mut decoded)
                    .is_err()
            );
        }
    }
}

#[test]
fn repeated_runs_reject_values_wider_than_the_bit_width() {
    let mut decoded = Vec::new();
    // Whole-byte widths have no spare bits to carry an oversized value.
    for width in (1..32u8).filter(|w| w % 8 != 0) {
        let mask = u32::MAX >> (32 - width);
        let mut run = Vec::new();
        encode_rle_run(mask, 5, width, &mut run);
        decode_rle_hybrid_u32(&run, width, 5, &mut decoded).unwrap();
        assert_eq!(decoded, [mask; 5]);
        run.clear();
        encode_rle_run(mask + 1, 5, width, &mut run);
        assert!(decode_rle_hybrid_u32(&run, width, 5, &mut decoded).is_err());
    }
    // A definition level of 2 is neither NULL nor valid at max level 1.
    assert!(decode_def_levels_1(&[0x0A, 0x02], 5).is_err());
    assert!(decode_dict_ids(&[0x0A, 0x09], 3, 5, 8, &mut decoded).is_err());
}

#[test]
fn hybrid_sparse_dense_and_materialized_decoders_agree() {
    for width in 0..=32u8 {
        let mask = (1u64 << width).saturating_sub(1) as u32;
        let expected: Vec<u32> = std::iter::repeat_n(1 & mask, 11)
            .chain((0..19).map(|i| (i % 8) & mask))
            .collect();
        let mut data = Vec::new();
        if width != 0 {
            encode_rle_run(1, 11, width, &mut data);
            let start = data.len();
            encode_bitpacked_run(&expected[11..], width, &mut data);
            // Keep only the meaningful bits in the final group.
            data.truncate(start + 1 + (19 * width as usize).div_ceil(8));
        }

        let mut decoded = Vec::new();
        decode_dict_ids(&data, width, 30, 8, &mut decoded).unwrap();
        assert_eq!(decoded, expected, "width {width}");

        // The page starts after the morsel. Keep both runs and holes near
        // group boundaries. Preserve previously gathered pages in the output.
        let stream = RleStream {
            data: &data,
            bit_width: width,
            non_null_count: 30,
            dict_len: 8,
        };
        let dense: Vec<u32> = (3..33).filter(|r| ![5, 14, 21].contains(r)).collect();
        let mut gathered = MutableBuffer::filled(123, 1);
        append_dense_dict_ids(stream, &dense, 17, 20, &mut gathered).unwrap();
        assert_eq!(gathered[0], 123);
        assert_eq!(
            &gathered[1..],
            dense
                .iter()
                .map(|&r| expected[(r - 3) as usize])
                .collect::<Vec<_>>()
        );

        let active = [0, 5, 8, 9, 17, 22, 27];
        let mut sparse = Vec::new();
        visit_rle_sparse(stream, 2, 0, &active, |row, id| {
            sparse.push((row, id));
        })
        .unwrap();
        assert_eq!(sparse, active.map(|r| (r, expected[r as usize + 2])));

        let mut rows = Vec::new();
        let mut ids = Vec::new();
        filter_rle_dict_dense(
            stream,
            PageSlice {
                morsel_start: 0,
                page_row_base: 0,
                local_start: 3,
                local_end: 30,
                ov_start: 0,
                ov_end: 27,
                active: None,
            },
            &[0b1010_1011],
            &mut rows,
            Some(&mut ids),
        )
        .unwrap();
        let dense: Vec<_> = expected[3..]
            .iter()
            .copied()
            .enumerate()
            .filter(|&(_, id)| (0b1010_1011 & (1 << id)) != 0)
            .map(|(row, id)| (row as u32, id))
            .collect();
        assert_eq!(rows.into_iter().zip(ids).collect::<Vec<_>>(), dense);

        let dictionary: Vec<u8> = (10..18i32).flat_map(i32::to_le_bytes).collect();
        let mut sink = BufferedSink::<i32>::with_capacity(27);
        gather_rle_raw_dict_dense(&data, width, 30, 3, 30, &dictionary, &mut sink).unwrap();
        let values = sink.finish(None, &DataType::Int32);
        assert_eq!(values.len(), 27);
        for (row, &id) in expected[3..].iter().enumerate() {
            assert_eq!(values.get_scalar(row), ScalarValue::Int32(10 + id as i32));
        }
    }
}

#[test]
fn compiled_runtime_filters_match_materialized_extreme_ranges() {
    const LIMIT: i64 = goose_vector::runtime_filter::EXACT_BITSET_MAX_SPAN as i64;
    for (min, max) in [
        (i64::MIN, i64::MIN + LIMIT),
        (i64::MAX - LIMIT - 1, i64::MAX),
        (i32::MIN as i64, i32::MIN as i64 + LIMIT),
        (i32::MAX as i64 - LIMIT - 1, i32::MAX as i64),
    ] {
        let dt = if i32::try_from(min).is_ok() {
            DataType::Int32
        } else {
            DataType::Int64
        };
        let keys = [min, min + 63, min + 64, max];
        // 1. Sparse keys across LIMIT span must fall back to Bloom (density guard)
        let sparse_rf = if dt == DataType::Int32 {
            RuntimeFilter::from_i32_keys("k", &keys.map(|v| v as i32))
        } else {
            RuntimeFilter::from_i64_keys("k", &keys)
        };
        assert!(!sparse_rf.is_exact());

        // 2. Also test explicit exact bitset at extreme min/max boundaries when span == LIMIT
        let mut rfs = vec![sparse_rf];
        if max - min == LIMIT {
            let num_bits = (LIMIT as usize) + 1;
            let mut bs = vec![0u64; num_bits.div_ceil(64)];
            for &k in &keys {
                let off = (k as i128 - min as i128) as usize;
                bs[off >> 6] |= 1u64 << (off & 63);
            }
            let exact_rf = if dt == DataType::Int32 {
                RuntimeFilter::from_exact_i32_bitset("k", min as i32, max as i32, bs, 0.01)
            } else {
                RuntimeFilter::from_exact_i64_bitset("k", min, max, bs, 0.01)
            };
            assert!(exact_rf.is_exact());
            rfs.push(exact_rf);
        }

        let inputs = [min, min + 1, min + 63, min + 64, max, max.saturating_add(1)];
        let mut bytes = Vec::new();
        let scalars: Vec<_> = inputs
            .iter()
            .map(|&v| match dt {
                DataType::Int32 => {
                    let v = i32::try_from(v).unwrap_or(i32::MIN);
                    bytes.extend_from_slice(&v.to_le_bytes());
                    ScalarValue::Int32(v)
                }
                _ => {
                    bytes.extend_from_slice(&v.to_le_bytes());
                    ScalarValue::Int64(v)
                }
            })
            .collect();
        let materialized = Vector::from_scalars(&dt, &scalars).unwrap();
        for rf in rfs {
            let expected = rf.eval_on_vector(&materialized, None).to_indices();
            for key_row in [0, 2, 3, 4] {
                assert!(expected.contains(&key_row));
            }
            let predicates = [EarlyPredicate::Runtime(rf)];
            let compiled = CompiledPreds::compile(&dt, &predicates).unwrap();
            let mut words = Vec::new();
            eval_compiled_on_raw_dict(&compiled, &bytes, inputs.len(), &mut words);
            let actual: Vec<_> = (0..inputs.len() as u32)
                .filter(|&id| dict_word_is_set(&words, inputs.len(), id))
                .collect();
            assert_eq!(actual, expected);
        }
    }
}

#[test]
fn compiled_sparse_integer_set_preserves_gaps_and_extreme_bounds() {
    use goose_vector::runtime_filter::CompressedBitsetPlan;

    for (min, dt) in [
        (i64::MIN, DataType::Int64),
        (i32::MAX as i64 - 500_000, DataType::Int32),
    ] {
        let offsets = [0u64, 1, 63, 64, 127, 128, 4095, 4096, 4097, 131071, 499999];
        let plan = CompressedBitsetPlan::new(499999, 1400, 1400, 65536).unwrap();
        let upper = plan.max_bytes();
        let set = plan.build(offsets.into_iter()).unwrap();
        assert_eq!(set.cardinality(), offsets.len());
        assert!(set.allocated_bytes() <= upper);
        let integer32 = dt == DataType::Int32;
        let rf = if integer32 {
            RuntimeFilter::from_exact_i32_bitset("k", min as i32, (min + 499999) as i32, set, 0.1)
        } else {
            RuntimeFilter::from_exact_i64_bitset("k", min, min + 499999, set, 0.1)
        };
        let predicates = [EarlyPredicate::Runtime(rf)];
        let compiled = CompiledPreds::compile(&dt, &predicates).unwrap();
        let mut bytes = Vec::new();
        let probes = [
            0u64, 2, 63, 64, 65, 127, 128, 129, 4094, 4095, 4096, 4097, 4100, 262144, 499998,
            499999, 500000,
        ];
        for offset in probes {
            let v = min + offset as i64;
            if integer32 {
                bytes.extend_from_slice(&(v as i32).to_le_bytes());
            } else {
                bytes.extend_from_slice(&v.to_le_bytes());
            }
        }
        let mut words = Vec::new();
        eval_compiled_on_raw_dict(&compiled, &bytes, probes.len(), &mut words);
        for (i, probe) in probes.iter().enumerate() {
            assert_eq!(
                dict_word_is_set(&words, probes.len(), i as u32),
                offsets.contains(probe)
            );
        }
    }
}

#[test]
fn compiled_membership_keeps_values_outside_a_partial_bitmap() {
    let rf = RuntimeFilter::from_exact_i64_bitset("k", -4, 124, vec![1u64], 0.1);
    assert!(!rf.is_exact());
    let preds = [EarlyPredicate::Runtime(rf)];
    let values = [-5i32, -4, -3, 59, 60, 124, 125];
    for dt in [DataType::Int32, DataType::Int64] {
        let compiled = CompiledPreds::compile(&dt, &preds).unwrap();
        let mut bytes = Vec::new();
        for v in values {
            if dt == DataType::Int32 {
                bytes.extend_from_slice(&v.to_le_bytes());
            } else {
                bytes.extend_from_slice(&i64::from(v).to_le_bytes());
            }
        }
        let mut words = Vec::new();
        eval_compiled_on_raw_dict(&compiled, &bytes, values.len(), &mut words);
        let matches = (0..values.len())
            .filter(|&i| dict_word_is_set(&words, values.len(), i as u32))
            .map(|i| values[i])
            .collect::<Vec<_>>();
        assert_eq!(matches, [-4, 60, 124]);
    }
}

#[test]
fn hybrid_dictionary_decoders_return_errors_for_invalid_runs_and_ids() {
    let mut invalid_id = Vec::new();
    encode_bitpacked_run(&[0, 0, 1], 1, &mut invalid_id);

    // A filter may hide the corrupt row, but the high-survival path
    // validates all logical codes. Padding beyond those rows is ignored.
    let mut gathered = MutableBuffer::new();
    let bad_stream = RleStream {
        data: &invalid_id,
        bit_width: 1,
        non_null_count: 3,
        dict_len: 1,
    };
    assert!(append_dense_dict_ids(bad_stream, &[0, 1], 0, 0, &mut gathered).is_err());
    append_dense_dict_ids(
        RleStream {
            non_null_count: 2,
            ..bad_stream
        },
        &[0, 1],
        0,
        0,
        &mut gathered,
    )
    .unwrap();

    let mut oversized_run = Vec::new();
    encode_varint(u64::MAX, &mut oversized_run);

    let mut invalid_header = [0x80; 10];
    invalid_header[9] = 0x02;
    for data in [&invalid_id[..], &oversized_run, &invalid_header, &[3], &[]] {
        let mut output = Vec::new();
        let stream = RleStream {
            data,
            bit_width: 1,
            non_null_count: 3,
            dict_len: 1,
        };
        let slice = PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: 0,
            local_end: 3,
            ov_start: 0,
            ov_end: 3,
            active: None,
        };
        assert!(decode_dict_ids(data, 1, 3, 1, &mut output).is_err());
        assert!(visit_rle_sparse(stream, 0, 0, &[2], |_, _| {}).is_err());
        let mut rows = Vec::new();
        assert!(filter_rle_dict_dense(stream, slice, &[1], &mut rows, None).is_err());
        let mut sink = BufferedSink::<i32>::with_capacity(3);
        assert!(gather_rle_raw_dict_dense(data, 1, 3, 0, 3, &[0; 4], &mut sink).is_err());
    }

    // A width-zero stream represents repeated ID zero, which still has to exist.
    assert!(decode_dict_ids(&[], 0, 3, 0, &mut Vec::new()).is_err());

    // Invalid bit widths (> 32, including >= 64) must return errors rather than overflow
    // shifts.
    for bad_width in [33u8, 64, 255] {
        let stream = RleStream {
            data: &[],
            bit_width: bad_width,
            non_null_count: 4,
            dict_len: 8,
        };
        let slice = PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: 0,
            local_end: 4,
            ov_start: 0,
            ov_end: 4,
            active: None,
        };
        assert!(decode_rle_hybrid_u32(&[], bad_width, 4, &mut Vec::new()).is_err());
        assert!(decode_dict_ids(&[], bad_width, 4, 8, &mut Vec::new()).is_err());
        assert!(visit_rle_sparse(stream, 0, 0, &[0], |_, _| {}).is_err());
        assert!(filter_rle_dict_dense(stream, slice, &[1], &mut Vec::new(), None).is_err());
        let mut sink = BufferedSink::<i32>::with_capacity(4);
        assert!(gather_rle_raw_dict_dense(&[], bad_width, 4, 0, 4, &[0; 32], &mut sink).is_err());
    }
}

#[test]
fn visit_dict_range_slices_all_group_boundaries_and_checks_bounds() {
    // 13 repeated codes + 95 bit-packed codes (spans leading partial, 32-code
    // unrolled blocks, remaining full 8-code group, and trailing partial group).
    let bw = 3u8;
    let expected: Vec<u32> = std::iter::repeat_n(2u32, 13)
        .chain((0..95u32).map(|i| (i * 5 + 1) % 8))
        .collect();
    let mut data = Vec::new();
    encode_rle_run(2, 13, bw, &mut data);
    let bp_start = data.len();
    encode_bitpacked_run(&expected[13..], bw, &mut data);
    data.truncate(bp_start + 1 + (95 * usize::from(bw)).div_ceil(8));

    let total = expected.len();
    let dict_bytes: Vec<u8> = (100..108i32).flat_map(i32::to_le_bytes).collect();
    // Exercise: empty, single-group interior, cross-run, unrolled 32-code blocks + tails.
    let slices = [
        (0, 0),
        (15, 19),
        (13, 13 + 32),
        (14, 13 + 95),
        (5, 13 + 77),
        (13 + 88, total),
        (0, total),
    ];
    for (lo, hi) in slices {
        let mut got = Vec::new();
        visit_dict_range(&data, bw, total, lo, hi, 8, |block| match block {
            IdBlock::Repeated(id, len) => got.resize(got.len() + len, id),
            IdBlock::Values(ids) => got.extend_from_slice(ids),
        })
        .unwrap();
        assert_eq!(got, expected[lo..hi], "slice {lo}..{hi}");

        // Check filter (both with and without kept IDs) and raw gather agree on every slice.
        let pass_word = 0b0101_0110u64;
        let stream = RleStream {
            data: &data,
            bit_width: bw,
            non_null_count: total,
            dict_len: 8,
        };
        let slice = PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: lo,
            local_end: hi,
            ov_start: 10,
            ov_end: 10 + (hi - lo),
            active: None,
        };
        let mut rows_only = Vec::new();
        filter_rle_dict_dense(stream, slice, &[pass_word], &mut rows_only, None).unwrap();
        let mut rows_with_ids = Vec::new();
        let mut kept_ids = Vec::new();
        filter_rle_dict_dense(
            stream,
            slice,
            &[pass_word],
            &mut rows_with_ids,
            Some(&mut kept_ids),
        )
        .unwrap();
        let want_pairs: Vec<(u32, u32)> = expected[lo..hi]
            .iter()
            .copied()
            .enumerate()
            .filter(|&(_, id)| ((pass_word >> id) & 1) != 0)
            .map(|(k, id)| (10 + k as u32, id))
            .collect();
        assert_eq!(
            rows_only,
            want_pairs.iter().map(|&(r, _)| r).collect::<Vec<_>>()
        );
        assert_eq!(
            rows_with_ids.into_iter().zip(kept_ids).collect::<Vec<_>>(),
            want_pairs
        );

        let mut sink = BufferedSink::<i32>::with_capacity(hi - lo);
        gather_rle_raw_dict_dense(&data, bw, total, lo, hi, &dict_bytes, &mut sink).unwrap();
        let vec = sink.finish(None, &DataType::Int32);
        assert_eq!(vec.len(), hi - lo);
        for (k, &id) in expected[lo..hi].iter().enumerate() {
            assert_eq!(vec.get_scalar(k), ScalarValue::Int32(100 + id as i32));
        }
    }

    // dict_len = 7 < (1 << 3): ID 7 must be rejected when inside the visited slice,
    // and accepted when outside the visited slice.
    let first_seven = expected.iter().position(|&id| id == 7).unwrap();
    assert!(visit_dict_range(&data, bw, total, first_seven, first_seven + 1, 7, |_| {}).is_err());
    assert!(visit_dict_range(&data, bw, total, 0, first_seven, 7, |_| {}).is_ok());
}

fn plain_v1_page(value: i32, crc: Option<u32>) -> Vec<u8> {
    let mut page = vec![0x15, 0, 0x15, 8, 0x15, 8];
    if let Some(crc) = crc {
        page.push(0x15);
        let crc = crc as i32;
        encode_varint(((crc as u32) << 1 ^ (crc >> 31) as u32) as u64, &mut page);
        page.push(0x1c);
    } else {
        page.push(0x2c);
    }
    page.extend_from_slice(&[0x15, 2, 0x15, 0, 0x15, 6, 0x15, 6, 0, 0]);
    page.extend_from_slice(&value.to_le_bytes());
    page
}

#[test]
fn fast_page_scanner_checks_header_and_preserves_checksum_fallback() {
    use parquet::column::page::PageReader;
    use parquet::file::serialized_reader::SerializedPageReader;
    use parquet::schema::parser::parse_message_type;
    use parquet::schema::types::SchemaDescriptor;

    let plain = plain_v1_page(42, None);
    let mut scanner = FastPageScanner::new(&plain);
    let page = scanner.next_page().unwrap().unwrap();
    assert!(matches!(
        page.kind,
        RawPageKind::DataV1 { num_values: 1, .. }
    ));
    assert_eq!(page.compressed, &42i32.to_le_bytes());
    assert!(scanner.next_page().unwrap().is_none());
    let mut scanner = FastPageScanner::new(&plain[..plain.len() - 1]);
    assert!(matches!(
        scanner.next_page(),
        Err(FastPageError::Invalid(_))
    ));

    let descriptor = SchemaDescriptor::new(Arc::new(
        parse_message_type("message r { REQUIRED INT32 datum; }").unwrap(),
    ));
    for (value, valid) in [(42, true), (43, false)] {
        // CRC32 of the ordinary four-byte little-endian integer 42.
        let bytes = plain_v1_page(value, Some(0xeecb_9046));
        match FastPageScanner::new(&bytes).next_page() {
            Ok(Some(page)) => {
                assert!(valid);
                assert_eq!(page.compressed, &value.to_le_bytes());
            }
            Err(FastPageError::Invalid(msg)) => {
                assert!(!valid);
                assert!(msg.contains("CRC"), "{msg}");
            }
            Err(FastPageError::Fallback) => panic!("unexpected fallback on CRC-bearing page"),
            Ok(None) => panic!("expected one page"),
        }
        let meta = ColumnChunkMetaData::builder(descriptor.column(0))
            .set_num_values(1)
            .set_total_compressed_size(bytes.len() as i64)
            .build()
            .unwrap();
        let mut reader =
            SerializedPageReader::new(Arc::new(bytes::Bytes::from(bytes)), &meta, 1, None).unwrap();
        assert_eq!(reader.get_next_page().is_ok(), valid);
    }
}

#[test]
fn compact_values_check_widths_and_boolean_map_lengths() {
    let mut i32_bytes = Vec::new();
    encode_varint(u64::from(u32::MAX) + 1, &mut i32_bytes);
    assert!(matches!(
        read_thrift_i32(&i32_bytes, &mut 0),
        Err(FastPageError::Invalid(_))
    ));
    let mut id_bytes = vec![5];
    encode_varint(u64::from(u16::MAX) + 1, &mut id_bytes);
    assert!(matches!(
        read_thrift_field_header(&id_bytes, &mut 0, 0),
        Err(FastPageError::Invalid(_))
    ));

    let bool_map = [2, 0x11, 1, 2, 2, 1];
    let mut pos = 0;
    skip_thrift_value(&bool_map, &mut pos, 11, 0).unwrap();
    assert_eq!(pos, bool_map.len());
    assert!(skip_thrift_value(&bool_map[..5], &mut 0, 11, 0).is_err());
}

#[test]
fn snappy_checks_declared_size_before_growing_scratch() {
    assert!(read_snappy_len(&[0x80, 0x80, 0x80, 0x80, 0x10]).is_err());
    assert!(read_snappy_len(&[0xff, 0xff, 0xff, 0xff, 0x0f]).is_ok());
    let mut scratch = Vec::new();
    let page = [0x80, 0x80, 0x04]; // 65,536 declared bytes with no tokens.
    assert!(
        decompress_raw_page(Compression::SNAPPY, &page, 65_536, true, 0, &mut scratch).is_err()
    );
    assert_eq!(scratch.capacity(), 0);
    assert!(decompress_raw_page(Compression::SNAPPY, &[0, 0], 0, true, 0, &mut scratch).is_err());
    assert!(decompress_raw_page(Compression::SNAPPY, &[0], 0, true, 0, &mut scratch).is_ok());
}

#[test]
fn snappy_decompressor_handles_literals_rle_overlaps_and_errors() {
    // Hand-craft a raw Snappy stream exercising:
    // 1. short literal (<= 16B)
    // 2. medium literal (17..=60B)
    // 3. copy-1 with offset=1 (RLE fill)
    // 4. copy-1 with overlapping offset=3 < len=11
    // 5. copy-1 with offset=8, len=11 (overlapping 8-byte fast path)
    // 6. copy-2 with offset >= 16, len=25 (multi-16B fast path)
    // 7. copy-4 with offset >= 16, len=4
    // 8. long literal (> 60B, 1-byte extra length)
    let mut expected = Vec::new();
    let mut stream = Vec::new();

    // Reserve space for length varint later; encode tokens into `tokens`
    let mut tokens = Vec::new();

    // 1. short literal: 5 bytes "ABCDE"
    let lit1 = b"ABCDE";
    tokens.push(((lit1.len() - 1) as u8) << 2);
    tokens.extend_from_slice(lit1);
    expected.extend_from_slice(lit1);

    // 2. medium literal: 37 bytes
    let lit2: Vec<u8> = (0..37u8).map(|i| b'a' + (i % 26)).collect();
    tokens.push(((lit2.len() - 1) as u8) << 2);
    tokens.extend_from_slice(&lit2);
    expected.extend_from_slice(&lit2);

    // 3. copy-1 offset=1, len=10 (RLE repeat of last byte)
    tokens.push(1 | (((10 - 4) as u8) << 2));
    tokens.push(1);
    let last_b = *expected.last().unwrap();
    expected.extend(std::iter::repeat_n(last_b, 10));

    // 4. copy-1 offset=3, len=11 (overlapping 3-byte pattern)
    tokens.push(1 | (((11 - 4) as u8) << 2));
    tokens.push(3);
    for _ in 0..11 {
        let b = expected[expected.len() - 3];
        expected.push(b);
    }

    // 5. copy-1 offset=8, len=11 (8-byte overlapping fast path)
    tokens.push(1 | (((11 - 4) as u8) << 2));
    tokens.push(8);
    for _ in 0..11 {
        let b = expected[expected.len() - 8];
        expected.push(b);
    }

    // 6. copy-2 offset=32, len=25 (offset >= 16, len > 16)
    tokens.push(2 | (((25 - 1) as u8) << 2));
    tokens.extend_from_slice(&32u16.to_le_bytes());
    for _ in 0..25 {
        let b = expected[expected.len() - 32];
        expected.push(b);
    }

    // 7. copy-4 offset=48, len=9
    tokens.push(3 | (((9 - 1) as u8) << 2));
    tokens.extend_from_slice(&48u32.to_le_bytes());
    for _ in 0..9 {
        let b = expected[expected.len() - 48];
        expected.push(b);
    }

    // 8. long literal: 120 bytes (len_code = 60 -> 1 extra byte)
    let lit3: Vec<u8> = (0..120u8).map(|i| i.wrapping_mul(37)).collect();
    tokens.push(60u8 << 2);
    tokens.push((lit3.len() - 1) as u8);
    tokens.extend_from_slice(&lit3);
    expected.extend_from_slice(&lit3);

    // Final short tail copy-1 (exercises tail loop!)
    tokens.push(1 | (((5 - 4) as u8) << 2));
    tokens.push(16);
    for _ in 0..5 {
        let b = expected[expected.len() - 16];
        expected.push(b);
    }

    encode_varint(expected.len() as u64, &mut stream);
    stream.extend_from_slice(&tokens);

    let mut dst = vec![0xAAu8; expected.len()];
    snappy_decompress_into(&stream, &mut dst, expected.len()).unwrap();
    assert_eq!(&dst[..expected.len()], expected.as_slice());

    // Verify error handling for mismatched length, OOB offset, and truncated input
    assert!(snappy_decompress_into(&stream, &mut dst, expected.len() - 1).is_err());
    assert!(snappy_decompress_into(&[], &mut dst, 0).is_err());
    let bad_offset = [4u8, 0, b'x', 1, 5]; // offset 5 > out_pos 1
    let mut small = vec![0u8; 4];
    assert!(snappy_decompress_into(&bad_offset, &mut small, 4).is_err());
}

fn write_rle_run(out: &mut Vec<u8>, val: u8, len: usize) {
    encode_varint((len as u64) << 1, out);
    out.push(val);
}

fn write_bitpacked_run(out: &mut Vec<u8>, bits: &[bool], pad_ones: bool) {
    let groups = bits.len().div_ceil(8);
    assert!(groups > 0);
    encode_varint(((groups as u64) << 1) | 1, out);
    let mut packed = vec![0u8; groups];
    for (i, &b) in bits.iter().enumerate() {
        if b {
            packed[i >> 3] |= 1u8 << (i & 7);
        }
    }
    if pad_ones {
        for i in bits.len()..groups * 8 {
            packed[i >> 3] |= 1u8 << (i & 7);
        }
    }
    out.extend_from_slice(&packed);
}

fn reference_decode_def_levels_1(
    data: &[u8],
    count: usize,
) -> exn::Result<(usize, Option<Bitmap>), IoError> {
    if count == 0 {
        return Ok((0, None));
    }
    let mut scratch = Vec::new();
    decode_rle_hybrid_u32(data, 1, count, &mut scratch)?;
    let non_null = scratch.iter().filter(|&&v| v != 0).count();
    if non_null == count {
        return Ok((count, None));
    }
    let mut words = MutableBuffer::<u64>::with_capacity(count.div_ceil(64));
    let full = count / 64;
    for wi in 0..full {
        let mut w = 0u64;
        for b in 0..64 {
            w |= u64::from(scratch[wi * 64 + b] != 0) << b;
        }
        words.push(w);
    }
    let rem = count % 64;
    if rem != 0 {
        let mut w = 0u64;
        for b in 0..rem {
            w |= u64::from(scratch[full * 64 + b] != 0) << b;
        }
        words.push(w);
    }
    Ok((
        non_null,
        Some(Bitmap::from_raw_words(words.freeze(), count)),
    ))
}

fn assert_def_levels_match_reference(data: &[u8], count: usize, expected_bits: &[bool]) {
    assert_eq!(expected_bits.len(), count);
    let (got_nn, got_bm) = decode_def_levels_1(data, count).unwrap();
    let (ref_nn, ref_bm) = reference_decode_def_levels_1(data, count).unwrap();
    let expected_nn = expected_bits.iter().filter(|&&b| b).count();
    assert_eq!(got_nn, expected_nn, "non_null mismatch for count={count}");
    assert_eq!(
        got_nn, ref_nn,
        "reference non_null mismatch for count={count}"
    );
    match (got_bm, ref_bm) {
        (None, None) => assert_eq!(expected_nn, count),
        (Some(g), Some(r)) => {
            assert_eq!(g.len(), count);
            assert_eq!(r.len(), count);
            assert_eq!(
                g.to_aligned_words().as_slice(),
                r.to_aligned_words().as_slice(),
                "raw u64 word mismatch (including tail padding bits) for count={count}"
            );
            for (row, &exp) in expected_bits.iter().enumerate() {
                assert_eq!(
                    g.is_set(row),
                    exp,
                    "bit mismatch at row={row} (count={count})"
                );
            }
        }
        (g, r) => panic!(
            "bitmap presence mismatch for count={count}: got={}, ref={}",
            g.is_some(),
            r.is_some()
        ),
    }

    // Also differentially verify `decode_rle_bool_values` on the exact same 1-bit stream.
    let mut bool_buf = Vec::with_capacity(4 + data.len());
    bool_buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
    bool_buf.extend_from_slice(data);
    let vec = decode_rle_bool_values(&bool_buf, count).unwrap();
    let Vector::Flat(FlatVector::Boolean { values, nulls }) = vec else {
        panic!("expected FlatVector::Boolean");
    };
    assert_eq!(values.len(), count);
    assert!(nulls.is_none());
    for (row, &exp) in expected_bits.iter().enumerate() {
        assert_eq!(values.is_set(row), exp, "bool mismatch at row={row}");
    }
}

#[test]
fn decode_def_levels_1_all_null_and_zero_null_pages() {
    let counts = [0, 1, 7, 8, 63, 64, 65, 127, 128, 129, 255, 256, 4096];
    for &count in &counts {
        if count == 0 {
            assert_def_levels_match_reference(&[], 0, &[]);
            continue;
        }
        let all_true = vec![true; count];
        let all_false = vec![false; count];

        // Single RLE run (fast path for both all-valid and all-null)
        let mut rle_all_1 = Vec::new();
        write_rle_run(&mut rle_all_1, 1, count);
        assert_def_levels_match_reference(&rle_all_1, count, &all_true);

        let mut rle_all_0 = Vec::new();
        write_rle_run(&mut rle_all_0, 0, count);
        assert_def_levels_match_reference(&rle_all_0, count, &all_false);

        // Split RLE runs (bypasses single-run fast path)
        if count >= 2 {
            let mid = count / 2;
            let mut split_1 = Vec::new();
            write_rle_run(&mut split_1, 1, mid);
            write_rle_run(&mut split_1, 1, count - mid);
            assert_def_levels_match_reference(&split_1, count, &all_true);

            let mut split_0 = Vec::new();
            write_rle_run(&mut split_0, 0, mid);
            write_rle_run(&mut split_0, 0, count - mid);
            assert_def_levels_match_reference(&split_0, count, &all_false);
        }

        // Pure bit-packed runs (with 1-bit padding garbage in trailing unused bits!)
        let mut bp_all_1 = Vec::new();
        write_bitpacked_run(&mut bp_all_1, &all_true, true);
        assert_def_levels_match_reference(&bp_all_1, count, &all_true);

        let mut bp_all_0 = Vec::new();
        write_bitpacked_run(&mut bp_all_0, &all_false, true);
        assert_def_levels_match_reference(&bp_all_0, count, &all_false);
    }
}

#[test]
fn decode_def_levels_1_word_and_page_boundary_nulls() {
    let counts = [
        1, 2, 7, 8, 63, 64, 65, 127, 128, 129, 191, 192, 193, 255, 256, 257,
    ];
    let probes = [
        0, 1, 7, 8, 62, 63, 64, 65, 126, 127, 128, 129, 191, 192, 255,
    ];

    for &count in &counts {
        let mut boundary_positions: Vec<usize> =
            probes.iter().copied().filter(|&p| p < count).collect();
        boundary_positions.push(count - 1);
        if count >= 2 {
            boundary_positions.push(count - 2);
        }
        boundary_positions.sort_unstable();
        boundary_positions.dedup();

        for &pos in &boundary_positions {
            for single_val in [false, true] {
                let mut bits = vec![!single_val; count];
                bits[pos] = single_val;

                // 1. Pure bit-packed (with pad_ones = true to catch unmasked tail bits)
                let mut bp = Vec::new();
                write_bitpacked_run(&mut bp, &bits, true);
                assert_def_levels_match_reference(&bp, count, &bits);

                // 2. Exact RLE prefix + 1-element RLE + RLE suffix
                let mut rle = Vec::new();
                if pos > 0 {
                    write_rle_run(&mut rle, u8::from(!single_val), pos);
                }
                write_rle_run(&mut rle, u8::from(single_val), 1);
                if pos + 1 < count {
                    write_rle_run(&mut rle, u8::from(!single_val), count - pos - 1);
                }
                assert_def_levels_match_reference(&rle, count, &bits);
            }
        }
    }
}

#[test]
fn decode_def_levels_1_mixed_rle_and_bitpack_all_bit_offsets() {
    // Exhaustively test every starting `bit_off` in 0..64 entering a bit-packed run of
    // varying lengths (covering <64, ==64, and >64 bits plus unaligned tail crossing 64).
    let mut seed = 0x9E37_79B9_7F4A_7C15u64;
    let mut next_bit = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        (seed & 1) != 0
    };

    for prefix_len in 0..=66usize {
        for bp_len in [1usize, 7, 8, 9, 31, 32, 63, 64, 65, 127, 128, 131] {
            for suffix_len in [0usize, 1, 5, 63, 64, 65] {
                let mut stream = Vec::new();
                let mut expected = Vec::with_capacity(prefix_len + bp_len + suffix_len);

                let prefix_val = (prefix_len & 1) == 0;
                if prefix_len > 0 {
                    write_rle_run(&mut stream, u8::from(prefix_val), prefix_len);
                    expected.resize(prefix_len, prefix_val);
                }

                let bp_bits: Vec<bool> = (0..bp_len).map(|_| next_bit()).collect();
                // Note: Parquet bit-packed runs always encode multiples of 8 values; when
                // followed by another run, pad to a multiple of 8 so the run boundary aligns.
                let bp_emit_len = if suffix_len > 0 {
                    bp_len.div_ceil(8) * 8
                } else {
                    bp_len
                };
                let mut bp_full = bp_bits;
                while bp_full.len() < bp_emit_len {
                    bp_full.push(next_bit());
                }
                write_bitpacked_run(&mut stream, &bp_full, true);
                expected.extend_from_slice(&bp_full);

                if suffix_len > 0 {
                    let suffix_val = !prefix_val;
                    write_rle_run(&mut stream, u8::from(suffix_val), suffix_len);
                    expected.resize(expected.len() + suffix_len, suffix_val);
                }

                let total = expected.len();
                assert_def_levels_match_reference(&stream, total, &expected);
            }
        }
    }

    // Realistic TPC-DS ~0.5% NULL page (122,880 rows) with mixed RLE + bit-packed runs.
    let total = 122_880usize;
    let mut stream = Vec::new();
    let mut expected = Vec::with_capacity(total);
    let mut pos = 0usize;
    while pos < total {
        let rem = total - pos;
        if (pos / 199).is_multiple_of(2) {
            let run = rem.min(187 + (pos % 29));
            write_rle_run(&mut stream, 1, run);
            expected.resize(expected.len() + run, true);
            pos += run;
        } else {
            let run = rem.min(16);
            let mut chunk = vec![true; run];
            chunk[0] = false;
            if run > 9 {
                chunk[9] = false;
            }
            let emit = if pos + run < total {
                run.div_ceil(8) * 8
            } else {
                run
            };
            chunk.resize(emit.min(rem), true);
            write_bitpacked_run(&mut stream, &chunk, true);
            expected.extend_from_slice(&chunk);
            pos += chunk.len();
        }
    }
    assert_def_levels_match_reference(&stream, total, &expected);
}

#[test]
fn decode_def_levels_1_error_handling_matches_reference() {
    // Empty input with non-zero count
    assert!(decode_def_levels_1(&[], 1).is_err());
    // Truncated RLE value byte
    assert!(decode_def_levels_1(&[4u8], 2).is_err());
    // Truncated bit-packed payload (header says 2 groups = 2 bytes, only 1 byte present)
    assert!(decode_def_levels_1(&[(2u8 << 1) | 1, 0xFF], 16).is_err());
    // Oversized count rejected with zero allocation on both def-levels and required RLE
    // BOOLEAN pages (e.g., malformed `num_values = i32::MAX` or `usize::MAX`).
    let huge = goose_parquet::decoder::test_utils::MAX_NATIVE_PAGE_BYTES / size_of::<u32>() + 1;
    let mut valid_rle = Vec::new();
    write_rle_run(&mut valid_rle, 1, huge);
    assert!(decode_def_levels_1(&valid_rle, huge).is_err());

    let malformed_bool_page = [2u8, 0, 0, 0, 2, 1];
    assert!(decode_rle_bool_values(&malformed_bool_page, huge).is_err());
    assert!(decode_rle_bool_values(&malformed_bool_page, i32::MAX as usize).is_err());
    assert!(decode_rle_bool_values(&malformed_bool_page, usize::MAX).is_err());
}

#[test]
fn append_dense_dict_ids_handles_subchunk_holes_across_32_row_blocks() {
    let count = 133usize;
    let expected_ids: Vec<u32> = (0..count).map(|i| ((i * 5 + 3) % 7) as u32).collect();
    let mut packed = Vec::new();
    encode_bitpacked_run(&expected_ids, 3, &mut packed);

    // Drop a few rows so 32-row blocks fail all-32 while most 8-row sub-chunks stay dense.
    let holes = [0usize, 11, 31, 40, 64, 95, 132];
    let rows: Vec<u32> = (0..count)
        .filter(|i| !holes.contains(i))
        .map(|i| (i + 10) as u32)
        .collect();
    let mut out = MutableBuffer::with_capacity(rows.len());
    append_dense_dict_ids(
        RleStream {
            data: &packed,
            bit_width: 3,
            non_null_count: count,
            dict_len: 7,
        },
        &rows,
        100,
        110,
        &mut out,
    )
    .unwrap();
    let expected: Vec<u32> = (0..count)
        .filter(|i| !holes.contains(i))
        .map(|i| expected_ids[i])
        .collect();
    assert_eq!(out.as_slice(), expected.as_slice());
}

#[test]
fn append_dense_dict_ids_specialized_widths_and_oob_validation() {
    use goose_ir::ErrorCode;
    for (bw, dict_len) in [
        (1u8, 2usize),
        (2, 3),
        (4, 9),
        (4, 11),
        (6, 50),
        (8, 200),
        (12, 2500),
    ] {
        let count = 141usize;
        let expected_ids: Vec<u32> = (0..count)
            .map(|i| ((i * 13 + 5) % dict_len) as u32)
            .collect();
        let mut packed = Vec::new();
        encode_bitpacked_run(&expected_ids, bw, &mut packed);

        // Mix full 32-row contiguous blocks, single-row holes, and partial tail.
        let holes = [33usize, 70, 140];
        let rows: Vec<u32> = (0..count)
            .filter(|i| !holes.contains(i))
            .map(|i| i as u32)
            .collect();
        let mut out = MutableBuffer::with_capacity(rows.len());
        append_dense_dict_ids(
            RleStream {
                data: &packed,
                bit_width: bw,
                non_null_count: count,
                dict_len,
            },
            &rows,
            0,
            0,
            &mut out,
        )
        .unwrap();
        let expected: Vec<u32> = (0..count)
            .filter(|i| !holes.contains(i))
            .map(|i| expected_ids[i])
            .collect();
        assert_eq!(
            out.as_slice(),
            expected.as_slice(),
            "bw={bw} dict={dict_len}"
        );

        // Verify unpack32_full matches unpack8_const for all 32 values.
        if count >= 32 {
            let mut ref32 = Vec::new();
            visit_dict_range(&packed, bw, count, 0, 32, dict_len, |b| match b {
                IdBlock::Values(v) => ref32.extend_from_slice(v),
                IdBlock::Repeated(id, n) => ref32.extend(std::iter::repeat_n(id, n)),
            })
            .unwrap();
            assert_eq!(ref32.as_slice(), &expected_ids[..32], "unpack32 bw={bw}");
        }
    }

    // BW=2 with dict_len=3 must reject code 3 even on a filtered-out row.
    let mut bad_ids = vec![0u32; 64];
    bad_ids[35] = 3; // inside block 1, which has a hole at row 35
    let mut packed = Vec::new();
    encode_bitpacked_run(&bad_ids, 2, &mut packed);
    let rows: Vec<u32> = (0..64).filter(|&i| i != 35).map(|i| i as u32).collect();
    let mut out = MutableBuffer::with_capacity(rows.len());
    assert!(
        append_dense_dict_ids(
            RleStream {
                data: &packed,
                bit_width: 2,
                non_null_count: 64,
                dict_len: 3,
            },
            &rows,
            0,
            0,
            &mut out,
        )
        .is_err()
    );

    // Also reject code 3 inside a fully kept 32-row contiguous block.
    let mut bad_full = vec![1u32; 64];
    bad_full[12] = 3;
    let mut packed_full = Vec::new();
    encode_bitpacked_run(&bad_full, 2, &mut packed_full);
    let all_rows: Vec<u32> = (0..64).map(|i| i as u32).collect();
    let mut out_full = MutableBuffer::with_capacity(64);
    assert!(
        append_dense_dict_ids(
            RleStream {
                data: &packed_full,
                bit_width: 2,
                non_null_count: 64,
                dict_len: 3,
            },
            &all_rows,
            0,
            0,
            &mut out_full,
        )
        .is_err()
    );

    // Truncated bit-packed runs for every specialized width (1, 2, 4, 6, 8, 12) must return
    // DataCorruption from both `append_dense_dict_ids` and `visit_dict_range` (never panic or
    // read OOB), while minimal unpadded tail runs of exact meaningful byte length succeed.
    for (bw, dict_len) in [
        (1u8, 2usize),
        (2, 3),
        (4, 11),
        (6, 50),
        (8, 200),
        (12, 2500),
    ] {
        // 1. Exact 64-row run truncated by 1 byte and by half the payload.
        let ids64: Vec<u32> = (0..64).map(|i| (i % dict_len) as u32).collect();
        let mut full_run = Vec::new();
        encode_bitpacked_run(&ids64, bw, &mut full_run);
        let rows64: Vec<u32> = (0..64).map(|i| i as u32).collect();
        for cut in [1usize, (4 * usize::from(bw)).min(full_run.len() - 1)] {
            let trunc = &full_run[..full_run.len() - cut];
            let mut out_t = MutableBuffer::with_capacity(64);
            let err = append_dense_dict_ids(
                RleStream {
                    data: trunc,
                    bit_width: bw,
                    non_null_count: 64,
                    dict_len,
                },
                &rows64,
                0,
                0,
                &mut out_t,
            )
            .expect_err("truncated run must error in append_dense_dict_ids");
            assert_eq!(err.code, ErrorCode::DataCorruption, "bw={bw} cut={cut}");
            let err_v = visit_dict_range(trunc, bw, 64, 0, 64, dict_len, |_| {})
                .expect_err("truncated run must error in visit_dict_range");
            assert_eq!(err_v.code, ErrorCode::DataCorruption, "bw={bw} cut={cut}");
        }

        // 2. Unpadded 35-row run (only meaningful bytes present, fewer than 5 full groups).
        let ids35: Vec<u32> = (0..35).map(|i| ((i * 7 + 1) % dict_len) as u32).collect();
        let mut run35 = Vec::new();
        encode_bitpacked_run(&ids35, bw, &mut run35);
        let header_len = run35.len() - 5 * usize::from(bw);
        let min_bytes = (35 * usize::from(bw)).div_ceil(8);
        let exact_tail = &run35[..header_len + min_bytes];
        let rows35: Vec<u32> = (0..35).map(|i| i as u32).collect();
        let mut out35 = MutableBuffer::with_capacity(35);
        append_dense_dict_ids(
            RleStream {
                data: exact_tail,
                bit_width: bw,
                non_null_count: 35,
                dict_len,
            },
            &rows35,
            0,
            0,
            &mut out35,
        )
        .unwrap();
        assert_eq!(out35.as_slice(), ids35.as_slice(), "exact tail bw={bw}");
        // Dropping 1 more byte below meaningful bits must fail cleanly.
        let mut out35_bad = MutableBuffer::with_capacity(35);
        let err35 = append_dense_dict_ids(
            RleStream {
                data: &exact_tail[..exact_tail.len() - 1],
                bit_width: bw,
                non_null_count: 35,
                dict_len,
            },
            &rows35,
            0,
            0,
            &mut out35_bad,
        )
        .expect_err("short tail must error");
        assert_eq!(err35.code, ErrorCode::DataCorruption, "short tail bw={bw}");
    }
}
