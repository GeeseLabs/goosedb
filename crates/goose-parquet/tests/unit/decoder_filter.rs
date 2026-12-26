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

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_parquet::decoder::test_utils::PageSlice;
use goose_parquet::decoder::test_utils::RleStream;
use goose_parquet::decoder::test_utils::compiled_pred::*;
use goose_parquet::decoder::test_utils::filter::*;
use goose_parquet::decoder::test_utils::rle_bitpack::*;
use goose_parquet::decoder::test_utils::sink::TypedSink;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;

#[test]
fn plain_bitset_probe_keeps_offsets_values_and_dense_fallback() {
    use goose_vector::runtime_filter::ExactBitset;

    for len in [255, 256, 257, 527] {
        for word in [0, 1 << 9, u64::MAX] {
            let bits = ExactBitset::from(vec![word]);
            let values: Vec<i64> = (0..len + 9).map(|i| (i % 68) as i64 - 34).collect();
            let expected: Vec<u32> = (0..len)
                .filter(|&i| {
                    let off = values[9 + i] + 32;
                    (0..64).contains(&off) && word & (1u64 << off) != 0
                })
                .map(|i| i as u32 + 23)
                .collect();
            for keep in [false, true] {
                let ints: Vec<_> = values
                    .iter()
                    .flat_map(|&x| (x as i32).to_le_bytes())
                    .collect();
                let longs: Vec<_> = values.iter().flat_map(|x| x.to_le_bytes()).collect();
                for (ty, raw, pred) in [
                    (
                        DataType::Int32,
                        ints,
                        CompiledPreds::I32(CompiledI32::SingleRfBitset {
                            min: -32,
                            span: 63,
                            bitset: &bits,
                        }),
                    ),
                    (
                        DataType::Int64,
                        longs,
                        CompiledPreds::I64(CompiledI64::SingleRfBitset {
                            min: -32,
                            span: 63,
                            bitset: &bits,
                        }),
                    ),
                ] {
                    let mut sink = TypedSink::with_capacity_or_discard(&ty, len, keep).unwrap();
                    let mut rows = vec![5];
                    filter_plain_page_in_place(
                        &pred,
                        &raw,
                        PageSlice {
                            morsel_start: 40,
                            page_row_base: 54,
                            local_start: 9,
                            local_end: 9 + len,
                            ov_start: 63,
                            ov_end: 63 + len,
                            active: None,
                        },
                        &mut rows,
                        &mut sink,
                    );
                    assert_eq!(&rows[1..], expected);
                    assert_eq!(sink.len(), if keep { expected.len() } else { 0 });
                    if keep {
                        let col = sink.finish(None, &ty);
                        for (i, &row) in expected.iter().enumerate() {
                            let value = values[row as usize - 14];
                            assert_eq!(
                                col.get_scalar(i),
                                if ty == DataType::Int32 {
                                    ScalarValue::Int32(value as i32)
                                } else {
                                    ScalarValue::Int64(value)
                                }
                            );
                        }
                    }
                }
            }
        }
    }
}

#[test]
fn sparse_and_dense_active_dictionary_stages_preserve_order_and_validate_ids() {
    let mut packed = vec![33]; // 16 bit-packed groups of 8 IDs.
    packed.extend([0b1110_0100; 32]); // 0, 1, 2, 3, repeatedly.
    for stride in [1, 2, 3, 8] {
        let active = (0..128).step_by(stride).collect::<Vec<u32>>();
        let mut rows = vec![11];
        let mut ids = vec![3];
        let slice = PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: 0,
            local_end: 128,
            ov_start: 0,
            ov_end: 128,
            active: Some(&active),
        };
        filter_rle_active_with(
            RleStream {
                data: &packed,
                bit_width: 2,
                non_null_count: 128,
                dict_len: 4,
            },
            slice,
            &active,
            &mut Vec::new(),
            &mut rows,
            Some(&mut ids),
            |id| id != 1,
        )
        .unwrap();
        let expected = active
            .iter()
            .copied()
            .filter(|row| row % 4 != 1)
            .collect::<Vec<_>>();
        assert_eq!(rows[1..], expected);
        assert_eq!(
            ids[1..],
            expected.iter().map(|row| row % 4).collect::<Vec<_>>()
        );
    }
    for step in [1, 4, 8] {
        let active = (3..128).step_by(step).collect::<Vec<_>>();
        assert!(
            filter_rle_active_with(
                RleStream {
                    data: &packed,
                    bit_width: 2,
                    non_null_count: 128,
                    dict_len: 3,
                },
                PageSlice {
                    morsel_start: 0,
                    page_row_base: 0,
                    local_start: 0,
                    local_end: 128,
                    ov_start: 0,
                    ov_end: 128,
                    active: Some(&active),
                },
                &active,
                &mut Vec::new(),
                &mut Vec::new(),
                None,
                |_| true
            )
            .is_err()
        );
    }
}

fn reference_nullable_filter(
    bm: &Bitmap,
    decoded: &[u32],
    local: std::ops::Range<usize>,
    base: u32,
    page_active: Option<&[u32]>,
    mut pass: impl FnMut(u32) -> bool,
) -> (Vec<u32>, Vec<u32>) {
    let valid = bm.slice(local.start, local.end - local.start);
    let mut dense = vec![u32::MAX; valid.len()];
    for (val_cursor, rel) in (bm.slice(0, local.start).count_ones()..).zip(valid.iter_set_bits()) {
        dense[rel] = decoded[val_cursor];
    }
    let mut out_rows = Vec::new();
    let mut out_ids = Vec::new();
    if let Some(rows) = page_active {
        for &r in rows {
            let id = dense[(r - base) as usize];
            if id != u32::MAX && pass(id) {
                out_rows.push(r);
                out_ids.push(id);
            }
        }
    } else {
        for (rel, &id) in dense.iter().enumerate() {
            if id != u32::MAX && pass(id) {
                out_rows.push(base + rel as u32);
                out_ids.push(id);
            }
        }
    }
    (out_rows, out_ids)
}

#[test]
fn word_wise_nullable_rle_filter_matches_reference_across_word_boundaries() {
    type Pattern = (&'static str, fn(usize) -> bool);
    let patterns: [Pattern; 4] = [
        ("all_null", |_| false),
        ("all_valid", |_| true),
        ("mixed_words", |i| match i / 64 {
            0 => true,
            1 => false,
            2 => i % 3 != 0,
            _ => i % 2 == 0,
        }),
        ("sparse_nulls", |i| i % 37 != 5 && i % 64 != 63),
    ];

    for (name, pred_valid) in patterns {
        let page_rows = 211usize;
        let mut mb = MutableBitmap::with_capacity(page_rows);
        let mut non_null = 0usize;
        for i in 0..page_rows {
            let v = pred_valid(i);
            mb.push(v);
            non_null += usize::from(v);
        }
        let bm = mb.freeze();

        let padded_len = non_null.next_multiple_of(8);
        let groups = padded_len / 8;
        let mut rle = Vec::new();
        if groups > 0 {
            rle.push(((groups << 1) | 1) as u8);
            for g in 0..groups {
                let mut acc = 0u16;
                for k in 0..8 {
                    let idx = g * 8 + k;
                    let val = ((idx * 3 + 1) % 4) as u16;
                    acc |= val << (k * 2);
                }
                rle.extend_from_slice(&acc.to_le_bytes());
            }
        }
        let mut decoded = Vec::new();
        decode_dict_ids(&rle, 2, non_null, 4, &mut decoded).unwrap();

        for (local_start, local_end) in [(0, page_rows), (13, 199), (64, 128), (67, 71)] {
            let morsel_start = 100usize;
            let page_row_base = 100usize;
            let ov_start = page_row_base + local_start;
            let ov_end = page_row_base + local_end;
            let base = (ov_start - morsel_start) as u32;
            let len = (local_end - local_start) as u32;

            let active_cases: Vec<Option<Vec<u32>>> = vec![
                None,
                Some(Vec::new()),
                Some((0..len).step_by(5).map(|d| base + d).collect()),
                Some((0..len).filter(|d| d % 7 != 2).map(|d| base + d).collect()),
            ];

            for act in &active_cases {
                let page_active = act.as_deref();
                let (exp_rows, exp_ids) = reference_nullable_filter(
                    &bm,
                    &decoded,
                    local_start..local_end,
                    base,
                    page_active,
                    |id| id == 0 || id == 3,
                );

                let stream = RleStream {
                    data: &rle,
                    bit_width: 2,
                    non_null_count: non_null,
                    dict_len: 4,
                };
                let slice = PageSlice {
                    morsel_start,
                    page_row_base,
                    local_start,
                    local_end,
                    ov_start,
                    ov_end,
                    active: page_active,
                };
                let mut out_rows = Vec::new();
                let mut out_ids = Vec::new();
                filter_rle_nullable_with(
                    &bm,
                    stream,
                    slice,
                    &mut Vec::new(),
                    &mut out_rows,
                    Some(&mut out_ids),
                    |id| id == 0 || id == 3,
                )
                .unwrap();
                assert_eq!(out_rows, exp_rows, "rows mismatch for {name}");
                assert_eq!(out_ids, exp_ids, "ids mismatch for {name}");

                let mut out_rows_only = Vec::new();
                filter_rle_nullable_with(
                    &bm,
                    stream,
                    slice,
                    &mut Vec::new(),
                    &mut out_rows_only,
                    None,
                    |id| id == 0 || id == 3,
                )
                .unwrap();
                assert_eq!(out_rows_only, exp_rows, "rows_only mismatch for {name}");

                let (exp_all_rows, exp_all_ids) = reference_nullable_filter(
                    &bm,
                    &decoded,
                    local_start..local_end,
                    base,
                    page_active,
                    |_| true,
                );
                let mut all_rows_no_ids = Vec::new();
                filter_rle_all_pass(
                    Some(&bm),
                    RleStream {
                        data: &[],
                        ..stream
                    },
                    slice,
                    &mut Vec::new(),
                    &mut all_rows_no_ids,
                    None,
                )
                .unwrap();
                assert_eq!(
                    all_rows_no_ids, exp_all_rows,
                    "all_pass no_ids mismatch for {name}"
                );

                let mut all_rows_with_ids = Vec::new();
                let mut all_ids = Vec::new();
                filter_rle_all_pass(
                    Some(&bm),
                    stream,
                    slice,
                    &mut Vec::new(),
                    &mut all_rows_with_ids,
                    Some(&mut all_ids),
                )
                .unwrap();
                assert_eq!(
                    all_rows_with_ids, exp_all_rows,
                    "all_pass rows mismatch for {name}"
                );
                assert_eq!(all_ids, exp_all_ids, "all_pass ids mismatch for {name}");
            }
        }
    }
}

#[test]
fn all_pass_non_null_fast_path_skips_rle_when_not_keeping_values() {
    let mut packed = vec![33];
    packed.extend([0b1110_0100; 32]);

    let slice = PageSlice {
        morsel_start: 200,
        page_row_base: 200,
        local_start: 10,
        local_end: 95,
        ov_start: 210,
        ov_end: 295,
        active: None,
    };
    let mut rows = Vec::new();
    filter_rle_all_pass(
        None,
        RleStream {
            data: &[],
            bit_width: 2,
            non_null_count: 128,
            dict_len: 4,
        },
        slice,
        &mut Vec::new(),
        &mut rows,
        None,
    )
    .unwrap();
    assert_eq!(rows, (10u32..95).collect::<Vec<_>>());

    let mut rows = Vec::new();
    let mut ids = Vec::new();
    filter_rle_all_pass(
        None,
        RleStream {
            data: &packed,
            bit_width: 2,
            non_null_count: 128,
            dict_len: 4,
        },
        slice,
        &mut Vec::new(),
        &mut rows,
        Some(&mut ids),
    )
    .unwrap();
    assert_eq!(rows, (10u32..95).collect::<Vec<_>>());
    assert_eq!(ids, (10u32..95).map(|r| r % 4).collect::<Vec<_>>());
}

#[test]
fn nullable_plain_positions_match_selected_rows_on_sliced_bitmaps() {
    for offset in [0, 1, 63, 64, 69] {
        for len in [0, 1, 63, 64, 65, 511, 1025] {
            let bm = Bitmap::from_bools(
                &(0..len + offset)
                    .map(|i| match i / 64 % 4 {
                        0 => true,
                        1 => false,
                        2 => i % 7 == 1,
                        _ => i % 3 != 0,
                    })
                    .collect::<Vec<_>>(),
            );
            let valid = bm.slice(offset, len);
            for step in [1, 2, 31, 130] {
                let mut hits = (0..valid.count_ones())
                    .step_by(step)
                    .map(|i| 37 + i as u32)
                    .collect::<Vec<_>>();
                let expected = (0..len)
                    .filter(|&i| valid.is_set(i))
                    .step_by(step)
                    .map(|i| 37 + i as u32)
                    .collect::<Vec<_>>();
                restore_packed_positions(&mut hits, &valid, 37);
                assert_eq!(hits, expected);
            }
        }
    }
}
