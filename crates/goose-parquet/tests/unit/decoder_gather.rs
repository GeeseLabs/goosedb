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

use goose_ir::ScalarValue;
use goose_parquet::decoder::test_utils::PageSlice;
use goose_parquet::decoder::test_utils::RleStream;
use goose_parquet::decoder::test_utils::gather::*;

fn encode_rle_bitpacked(ids: &[u32], bw: u8) -> Vec<u8> {
    let mut out = Vec::new();
    let groups = ids.len().div_ceil(8);
    let mut header = ((groups as u32) << 1) | 1;
    loop {
        let mut byte = (header & 0x7F) as u8;
        header >>= 7;
        if header != 0 {
            byte |= 0x80;
        }
        out.push(byte);
        if header == 0 {
            break;
        }
    }
    let mut bit_buf = 0u64;
    let mut bits = 0u32;
    for g in 0..groups {
        for j in 0..8 {
            let v = ids.get(g * 8 + j).copied().unwrap_or(0);
            bit_buf |= u64::from(v) << bits;
            bits += u32::from(bw);
            while bits >= 8 {
                out.push(bit_buf as u8);
                bit_buf >>= 8;
                bits -= 8;
            }
        }
    }
    if bits > 0 {
        out.push(bit_buf as u8);
    }
    out
}

#[test]
fn gather_rle_raw_decimal_page_dense_sparse_full_and_precision_bounds() {
    // i64 dict with 4 entries; entry 3 overflows DECIMAL(5, 2) (limit 100_000).
    let dict_vals: [i64; 4] = [-99_999, 0, 42_500, 100_000];
    let raw_i64: Vec<u8> = dict_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
    let count = 100usize;
    let ids: Vec<u32> = (0..count)
        .map(|i| if i == 50 { 3 } else { (i % 3) as u32 })
        .collect();
    let rle = encode_rle_bitpacked(&ids, 2);
    let mut rle_buf = Vec::new();

    // 1. Dense selection excluding overflowing row 50 must succeed and match exact i128 values.
    let dense_rows: Vec<u32> = (0..count).filter(|&i| i != 50).map(|i| i as u32).collect();
    let mut sink = DecimalSink::with_capacity(dense_rows.len(), 5, 2);
    let dict = RawDecimalDict {
        raw_buf: &raw_i64,
        is_i64: true,
        precision: 5,
        scale: 2,
    };
    let stream = RleStream {
        data: &rle,
        bit_width: 2,
        non_null_count: count,
        dict_len: dict_vals.len(),
    };
    let slice = |active| PageSlice {
        morsel_start: 0,
        page_row_base: 0,
        local_start: 0,
        local_end: count,
        ov_start: 0,
        ov_end: count,
        active,
    };
    gather_rle_raw_decimal_page(
        dict,
        stream,
        slice(Some(&dense_rows)),
        &mut rle_buf,
        &mut sink,
    )
    .unwrap();
    let vec = sink.finish();
    assert_eq!(vec.len(), dense_rows.len());
    for (pos, &row) in dense_rows.iter().enumerate() {
        assert_eq!(
            vec.get_scalar(pos),
            ScalarValue::Decimal128(i128::from(dict_vals[ids[row as usize] as usize]), 5, 2)
        );
    }

    // 2. Sparse selection (< 25%) excluding row 50 succeeds; including row 50 errors.
    let sparse_ok = vec![0u32, 7, 22, 99];
    let mut sink_ok = DecimalSink::with_capacity(sparse_ok.len(), 5, 2);
    gather_rle_raw_decimal_page(
        dict,
        stream,
        slice(Some(&sparse_ok)),
        &mut rle_buf,
        &mut sink_ok,
    )
    .unwrap();
    let v_ok = sink_ok.finish();
    for (pos, &row) in sparse_ok.iter().enumerate() {
        assert_eq!(
            v_ok.get_scalar(pos),
            ScalarValue::Decimal128(i128::from(dict_vals[ids[row as usize] as usize]), 5, 2)
        );
    }

    let sparse_bad = vec![0u32, 50, 99];
    let mut sink_bad = DecimalSink::with_capacity(sparse_bad.len(), 5, 2);
    assert!(
        gather_rle_raw_decimal_page(
            dict,
            stream,
            slice(Some(&sparse_bad)),
            &mut rle_buf,
            &mut sink_bad,
        )
        .is_err()
    );

    // 3. Safe precision (precision >= 19 for i64, >= 10 for i32) accepts full physical range.
    let extreme_i64 = [i64::MIN, 0, i64::MAX];
    let raw_ext: Vec<u8> = extreme_i64.iter().flat_map(|v| v.to_le_bytes()).collect();
    let rle_ext = encode_rle_bitpacked(&[0, 1, 2], 2);
    let mut sink_ext = DecimalSink::with_capacity(3, 19, 0);
    gather_rle_raw_decimal_page(
        RawDecimalDict {
            raw_buf: &raw_ext,
            is_i64: true,
            precision: 19,
            scale: 0,
        },
        RleStream {
            data: &rle_ext,
            bit_width: 2,
            non_null_count: 3,
            dict_len: extreme_i64.len(),
        },
        PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: 0,
            local_end: 3,
            ov_start: 0,
            ov_end: 3,
            active: None,
        },
        &mut rle_buf,
        &mut sink_ext,
    )
    .unwrap();
    let v_ext = sink_ext.finish();
    for (i, &v) in extreme_i64.iter().enumerate() {
        assert_eq!(
            v_ext.get_scalar(i),
            ScalarValue::Decimal128(i128::from(v), 19, 0)
        );
    }

    // 4. i32-backed decimal with medium selection (~50%) and precision check.
    let i32_vals: [i32; 3] = [-999, 0, 999];
    let raw_i32: Vec<u8> = i32_vals.iter().flat_map(|v| v.to_le_bytes()).collect();
    let i32_ids: Vec<u32> = (0..64).map(|i| (i % 3) as u32).collect();
    let rle_i32 = encode_rle_bitpacked(&i32_ids, 2);
    let med_rows: Vec<u32> = (0..64).step_by(2).map(|i| i as u32).collect();
    let mut sink_i32 = DecimalSink::with_capacity(med_rows.len(), 3, 1);
    gather_rle_raw_decimal_page(
        RawDecimalDict {
            raw_buf: &raw_i32,
            is_i64: false,
            precision: 3,
            scale: 1,
        },
        RleStream {
            data: &rle_i32,
            bit_width: 2,
            non_null_count: 64,
            dict_len: i32_vals.len(),
        },
        PageSlice {
            morsel_start: 0,
            page_row_base: 0,
            local_start: 0,
            local_end: 64,
            ov_start: 0,
            ov_end: 64,
            active: Some(&med_rows),
        },
        &mut rle_buf,
        &mut sink_i32,
    )
    .unwrap();
    let v_i32 = sink_i32.finish();
    for (pos, &row) in med_rows.iter().enumerate() {
        assert_eq!(
            v_i32.get_scalar(pos),
            ScalarValue::Decimal128(i128::from(i32_vals[i32_ids[row as usize] as usize]), 3, 1)
        );
    }
}
