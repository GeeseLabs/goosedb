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

mod tests {
    use goose_format::FormatError;
    use goose_format::test_utils::decode_alp_f32_into;
    use goose_format::test_utils::decode_alp_f32_selected_into;
    use goose_format::test_utils::decode_alp_f64_into;
    use goose_format::test_utils::decode_alp_f64_selected_into;
    use goose_format::test_utils::try_encode_alp_f32_body as raw_try_encode_alp_f32_body;
    use goose_format::test_utils::try_encode_alp_f64_body as raw_try_encode_alp_f64_body;

    struct Bitmap(Vec<bool>);

    impl Bitmap {
        fn from_bools(bools: &[bool]) -> Self {
            Self(bools.to_vec())
        }

        fn len(&self) -> usize {
            self.0.len()
        }

        fn is_set(&self, i: usize) -> bool {
            self.0[i]
        }
    }

    fn try_encode_alp_f64_body(
        vals: &[f64],
        nulls: Option<&Bitmap>,
        start: usize,
        out: &mut Vec<u8>,
    ) -> bool {
        if nulls.is_some_and(|b| start.checked_add(vals.len()).is_none_or(|e| b.len() < e)) {
            return false;
        }
        raw_try_encode_alp_f64_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out)
    }

    fn try_encode_alp_f32_body(
        vals: &[f32],
        nulls: Option<&Bitmap>,
        start: usize,
        out: &mut Vec<u8>,
    ) -> bool {
        if nulls.is_some_and(|b| start.checked_add(vals.len()).is_none_or(|e| b.len() < e)) {
            return false;
        }
        raw_try_encode_alp_f32_body(vals, |i| nulls.is_none_or(|b| b.is_set(start + i)), out)
    }

    fn decode_alp_f64_to_buffer(
        body: &[u8],
        num_rows: usize,
    ) -> exn::Result<Vec<f64>, FormatError> {
        let mut out = vec![0.0; num_rows];
        decode_alp_f64_into(body, &mut out)?;
        Ok(out)
    }

    fn decode_alp_f32_to_buffer(
        body: &[u8],
        num_rows: usize,
    ) -> exn::Result<Vec<f32>, FormatError> {
        let mut out = vec![0.0; num_rows];
        decode_alp_f32_into(body, &mut out)?;
        Ok(out)
    }

    fn decode_alp_f64_selected(
        body: &[u8],
        num_rows: usize,
        active_rows: &[u32],
    ) -> exn::Result<Vec<f64>, FormatError> {
        let mut out = vec![0.0; active_rows.len()];
        decode_alp_f64_selected_into(body, num_rows, active_rows, &mut out)?;
        Ok(out)
    }

    fn decode_alp_f32_selected(
        body: &[u8],
        num_rows: usize,
        active_rows: &[u32],
    ) -> exn::Result<Vec<f32>, FormatError> {
        let mut out = vec![0.0; active_rows.len()];
        decode_alp_f32_selected_into(body, num_rows, active_rows, &mut out)?;
        Ok(out)
    }

    const LANES: usize = 16;
    const LANE_ROW_BYTES: usize = LANES * 8;
    const MAX_PAGE_ROWS: usize = u16::MAX as usize;

    fn read_bits(src: &[u8], bit: usize, width: u8) -> u64 {
        (0..usize::from(width)).fold(0, |v, i| {
            let pos = bit + i;
            v | (u64::from((src[pos / 8] >> (pos % 8)) & 1) << i)
        })
    }

    const ROW_COUNTS: [usize; 8] = [0, 1, 15, 16, 17, 1023, 1024, 4096];

    struct SplitMix(u64);

    impl SplitMix {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        }

        fn range(&mut self, lo: i64, hi: i64) -> i64 {
            lo + (self.next_u64() % (hi - lo + 1) as u64) as i64
        }
    }

    fn cents_f64(rng: &mut SplitMix, n: usize, lo: i64, hi: i64) -> Vec<f64> {
        (0..n).map(|_| rng.range(lo, hi) as f64 / 100.0).collect()
    }

    fn cents_f32(rng: &mut SplitMix, n: usize, lo: i64, hi: i64) -> Vec<f32> {
        (0..n).map(|_| rng.range(lo, hi) as f32 / 100.0).collect()
    }

    fn is_valid(nulls: Option<&Bitmap>, start: usize, i: usize) -> bool {
        nulls.is_none_or(|b| b.is_set(start + i))
    }

    /// Encodes, then checks full and selected decode bit-exactly on every valid row.
    fn roundtrip_f64(vals: &[f64], nulls: Option<&Bitmap>, start: usize) -> Vec<u8> {
        let mut out = vec![0xAB; 3];
        assert!(try_encode_alp_f64_body(vals, nulls, start, &mut out));
        assert_eq!(&out[..3], &[0xAB; 3]);
        let body = out.split_off(3);
        let decoded = decode_alp_f64_to_buffer(&body, vals.len()).unwrap();
        assert_eq!(decoded.len(), vals.len());
        let all: Vec<u32> = (0..vals.len() as u32).collect();
        let selected = decode_alp_f64_selected(&body, vals.len(), &all).unwrap();
        for (i, &v) in vals.iter().enumerate() {
            if is_valid(nulls, start, i) {
                assert_eq!(decoded[i].to_bits(), v.to_bits(), "row {i}");
            }
            assert_eq!(selected[i].to_bits(), decoded[i].to_bits(), "row {i}");
        }
        body
    }

    fn roundtrip_f32(vals: &[f32], nulls: Option<&Bitmap>, start: usize) -> Vec<u8> {
        let mut out = vec![0xCD; 2];
        assert!(try_encode_alp_f32_body(vals, nulls, start, &mut out));
        let body = out.split_off(2);
        let decoded = decode_alp_f32_to_buffer(&body, vals.len()).unwrap();
        assert_eq!(decoded.len(), vals.len());
        let all: Vec<u32> = (0..vals.len() as u32).collect();
        let selected = decode_alp_f32_selected(&body, vals.len(), &all).unwrap();
        for (i, &v) in vals.iter().enumerate() {
            if is_valid(nulls, start, i) {
                assert_eq!(decoded[i].to_bits(), v.to_bits(), "row {i}");
            }
            assert_eq!(selected[i].to_bits(), decoded[i].to_bits(), "row {i}");
        }
        body
    }

    fn exc_count_f64(body: &[u8]) -> u16 {
        u16::from_le_bytes([body[12], body[13]])
    }

    fn exc_count_f32(body: &[u8]) -> u16 {
        u16::from_le_bytes([body[8], body[9]])
    }

    fn bytes_per_value(body: &[u8], n: usize) -> f64 {
        body.len() as f64 / n as f64
    }

    #[test]
    fn f64_discount_rates_compress_below_one_byte() {
        let mut rng = SplitMix(1);
        let vals = cents_f64(&mut rng, 4096, 0, 10);
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 1.0);
    }

    #[test]
    fn f64_tax_rates_compress() {
        let mut rng = SplitMix(2);
        let vals = cents_f64(&mut rng, 4096, 0, 8);
        let body = roundtrip_f64(&vals, None, 0);
        assert!(bytes_per_value(&body, vals.len()) < 1.0);
    }

    #[test]
    fn f64_prices_compress_below_two_and_a_half_bytes() {
        let mut rng = SplitMix(3);
        let vals = cents_f64(&mut rng, 4096, 10_000, 99_999);
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 2.5);
    }

    #[test]
    fn f64_wide_prices_need_three_bytes() {
        // 100.00..99999.99 spans ~10^7 cents, i.e. 24-bit deltas.
        let mut rng = SplitMix(4);
        let vals = cents_f64(&mut rng, 4096, 10_000, 9_999_999);
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 3.1);
    }

    #[test]
    fn f64_negative_decimals_roundtrip() {
        let mut rng = SplitMix(5);
        let vals = cents_f64(&mut rng, 4096, -50_000, 50_000);
        let body = roundtrip_f64(&vals, None, 0);
        assert!(bytes_per_value(&body, vals.len()) < 2.5);
        let min_enc = i64::from_le_bytes(body[4..12].try_into().unwrap());
        assert!(min_enc < 0);
    }

    #[test]
    fn f64_sequential_step_roundtrip() {
        let vals: Vec<f64> = (0..4096).map(|i| f64::from(i % 11) / 100.0).collect();
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 1.0);
    }

    #[test]
    fn f32_discount_rates_roundtrip() {
        let mut rng = SplitMix(6);
        let vals = cents_f32(&mut rng, 4096, 0, 10);
        let body = roundtrip_f32(&vals, None, 0);
        assert_eq!(exc_count_f32(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 1.0);
    }

    #[test]
    fn f32_prices_roundtrip() {
        let mut rng = SplitMix(7);
        let vals = cents_f32(&mut rng, 4096, 10_000, 99_999);
        let body = roundtrip_f32(&vals, None, 0);
        assert!(bytes_per_value(&body, vals.len()) < 2.5);
    }

    #[test]
    fn f32_negative_decimals_roundtrip() {
        let mut rng = SplitMix(8);
        let vals = cents_f32(&mut rng, 4096, -50_000, 50_000);
        let body = roundtrip_f32(&vals, None, 0);
        assert!(bytes_per_value(&body, vals.len()) < 2.5);
    }

    #[test]
    fn f64_edge_values_patched_bit_exact() {
        let edges = [
            -0.0,
            0.0,
            f64::NAN,
            f64::from_bits(0x7ff8_0000_1234_5678),
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::MIN_POSITIVE,
            f64::from_bits(1),
            std::f64::consts::PI,
            f64::MAX,
            f64::MIN,
            -1e300,
        ];
        let mut rng = SplitMix(9);
        let mut vals = cents_f64(&mut rng, 4096, 0, 99_999);
        for (k, &edge) in edges.iter().enumerate() {
            vals[k * 331 + 7] = edge;
        }
        vals[4095] = f64::NAN;
        let body = roundtrip_f64(&vals, None, 0);
        // +0.0 encodes exactly; every other edge value and the trailing NaN are patched.
        assert_eq!(usize::from(exc_count_f64(&body)), edges.len() - 1 + 1);
    }

    #[test]
    fn f32_edge_values_patched_bit_exact() {
        let edges = [
            -0.0f32,
            0.0,
            f32::NAN,
            f32::from_bits(0x7fc0_1234),
            f32::INFINITY,
            f32::NEG_INFINITY,
            f32::MIN_POSITIVE,
            f32::from_bits(1),
            std::f32::consts::PI,
            f32::MAX,
            f32::MIN,
        ];
        let mut rng = SplitMix(10);
        let mut vals = cents_f32(&mut rng, 4096, 0, 9_999);
        for (k, &edge) in edges.iter().enumerate() {
            vals[k * 307 + 3] = edge;
        }
        let body = roundtrip_f32(&vals, None, 0);
        assert_eq!(usize::from(exc_count_f32(&body)), edges.len() - 1);
    }

    #[test]
    fn negative_zero_is_never_folded_into_positive_zero() {
        let mut vals = vec![0.0f64; 64];
        vals[10] = -0.0;
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 1);
        let decoded = decode_alp_f64_to_buffer(&body, vals.len()).unwrap();
        assert!(decoded[10].is_sign_negative());
        assert!(decoded[11].is_sign_positive());
    }

    #[test]
    fn f64_row_counts_roundtrip_or_decline() {
        for n in ROW_COUNTS {
            let vals: Vec<f64> = (0..n).map(|i| 1.5 + (i % 29) as f64 * 0.25).collect();
            let mut out = vec![7u8; 5];
            let ok = try_encode_alp_f64_body(&vals, None, 0, &mut out);
            if n <= 1 {
                // The 14-byte header alone reaches the 6 bytes per row limit.
                assert!(!ok, "n={n}");
                assert_eq!(out, [7u8; 5]);
            } else {
                assert!(ok, "n={n}");
                roundtrip_f64(&vals, None, 0);
            }
        }
    }

    #[test]
    fn f32_row_counts_roundtrip_or_decline() {
        for n in ROW_COUNTS {
            let vals: Vec<f32> = (0..n).map(|i| (i % 23) as f32 / 4.0 - 2.0).collect();
            let mut out = Vec::new();
            let ok = try_encode_alp_f32_body(&vals, None, 0, &mut out);
            if n <= 1 {
                assert!(!ok, "n={n}");
                assert!(out.is_empty());
            } else {
                assert!(ok, "n={n}");
                roundtrip_f32(&vals, None, 0);
            }
        }
    }

    #[test]
    fn row_counts_with_exceptions_in_every_region() {
        for n in [16usize, 17, 31, 33, 1023, 1024, 4096] {
            let mut vals: Vec<f64> = (0..n).map(|i| (i % 100) as f64 / 10.0).collect();
            vals[0] = f64::NAN;
            vals[n - 1] = -0.0;
            if n > 20 {
                vals[n / 2] = std::f64::consts::E;
            }
            roundtrip_f64(&vals, None, 0);
        }
    }

    #[test]
    fn f64_nulls_with_garbage_values_are_ignored() {
        let mut rng = SplitMix(11);
        let mut vals = cents_f64(&mut rng, 4096, 0, 99_999);
        let valid: Vec<bool> = (0..vals.len()).map(|i| !i.is_multiple_of(3)).collect();
        for (v, &ok) in vals.iter_mut().zip(&valid) {
            if !ok {
                *v = f64::from_bits(rng.next_u64());
            }
        }
        vals[0] = f64::NAN;
        let nulls = Bitmap::from_bools(&valid);
        let body = roundtrip_f64(&vals, Some(&nulls), 0);
        assert_eq!(exc_count_f64(&body), 0);
        assert!(bytes_per_value(&body, vals.len()) < 2.5);
    }

    #[test]
    fn f32_nulls_with_nan_values_are_ignored() {
        let mut rng = SplitMix(12);
        let mut vals = cents_f32(&mut rng, 1024, -999, 999);
        let valid: Vec<bool> = (0..vals.len()).map(|i| i % 5 != 1).collect();
        for (v, &ok) in vals.iter_mut().zip(&valid) {
            if !ok {
                *v = f32::NAN;
            }
        }
        let nulls = Bitmap::from_bools(&valid);
        let body = roundtrip_f32(&vals, Some(&nulls), 0);
        assert_eq!(exc_count_f32(&body), 0);
    }

    #[test]
    fn nulls_bitmap_offset_by_start() {
        let mut rng = SplitMix(13);
        let vals = cents_f64(&mut rng, 1000, 0, 5_000);
        let start = 4096;
        let valid: Vec<bool> = (0..start + vals.len()).map(|i| i % 7 != 2).collect();
        let nulls = Bitmap::from_bools(&valid);
        roundtrip_f64(&vals, Some(&nulls), start);
        // A bitmap that does not cover the page declines instead of panicking.
        let mut out = Vec::new();
        assert!(!try_encode_alp_f64_body(
            &vals,
            Some(&nulls),
            start + 1,
            &mut out
        ));
        assert!(out.is_empty());
    }

    #[test]
    fn all_null_page_encodes_as_zero_width() {
        let vals = vec![f64::NAN; 512];
        let nulls = Bitmap::from_bools(&vec![false; 512]);
        let body = roundtrip_f64(&vals, Some(&nulls), 0);
        assert_eq!(body.len(), 14);
        assert_eq!(body[3], 0);
    }

    #[test]
    fn constant_column_uses_zero_bit_width() {
        let vals = vec![42.42f64; 4096];
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(body.len(), 14);
        let vals32 = vec![-3.75f32; 100];
        let body32 = roundtrip_f32(&vals32, None, 0);
        assert_eq!(body32.len(), 10);
    }

    #[test]
    fn high_entropy_f64_declines_and_leaves_out_unchanged() {
        let mut rng = SplitMix(14);
        let vals: Vec<f64> = (0..4096)
            .map(|_| f64::from_bits((rng.next_u64() >> 2) | 0x3000_0000_0000_0000))
            .collect();
        let mut out = vec![1, 2, 3];
        assert!(!try_encode_alp_f64_body(&vals, None, 0, &mut out));
        assert_eq!(out, [1, 2, 3]);
        let uniform: Vec<f64> = (0..4096)
            .map(|_| (rng.next_u64() >> 11) as f64 / (1u64 << 53) as f64)
            .collect();
        assert!(!try_encode_alp_f64_body(&uniform, None, 0, &mut out));
        assert_eq!(out, [1, 2, 3]);
    }

    #[test]
    fn high_entropy_f32_declines_and_leaves_out_unchanged() {
        let mut rng = SplitMix(15);
        let vals: Vec<f32> = (0..4096)
            .map(|_| (rng.next_u64() >> 40) as f32 / (1u32 << 24) as f32 * 1000.0)
            .collect();
        let mut out = vec![9];
        assert!(!try_encode_alp_f32_body(&vals, None, 0, &mut out));
        assert_eq!(out, [9]);
    }

    #[test]
    fn too_many_exceptions_declines() {
        // 4096 / 8 + 4 = 516 exceptions allowed; 600 NaNs exceed it.
        let mut vals: Vec<f64> = (0..4096).map(|i| f64::from(i % 50) / 10.0).collect();
        for v in vals.iter_mut().take(600) {
            *v = f64::NAN;
        }
        let mut out = Vec::new();
        assert!(!try_encode_alp_f64_body(&vals, None, 0, &mut out));
        assert!(out.is_empty());
    }

    #[test]
    fn oversized_page_declines() {
        let vals = vec![1.0f64; MAX_PAGE_ROWS + 1];
        let mut out = vec![5];
        assert!(!try_encode_alp_f64_body(&vals, None, 0, &mut out));
        assert_eq!(out, [5]);
        let vals = vec![1.0f64; MAX_PAGE_ROWS];
        assert!(try_encode_alp_f64_body(&vals, None, 0, &mut out));
        assert!(decode_alp_f64_to_buffer(&out[1..], MAX_PAGE_ROWS + 1).is_err());
    }

    #[test]
    fn header_fields_follow_wire_layout() {
        let vals: Vec<f64> = (0..64).map(|i| 10.0 + f64::from(i) * 0.5).collect();
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(body[0], 0);
        let (e, f) = (body[1], body[2]);
        assert!(f <= e && e <= 22);
        let min_enc = i64::from_le_bytes(body[4..12].try_into().unwrap());
        assert_eq!(i128::from(min_enc), 10_i128.pow(u32::from(e - f) + 1));
        assert_eq!(exc_count_f64(&body), 0);
        // Half steps scale by ten: deltas 0..=315 need 9 bits; 4 blocks give 36-bit lanes.
        assert_eq!(body[3], 9);
        assert_eq!(body.len(), 14 + 16 * 5);

        let vals32: Vec<f32> = (0..64).map(|i| i as f32 * 0.5).collect();
        let body32 = roundtrip_f32(&vals32, None, 0);
        assert_eq!(body32[0], 1);
        assert!(body32[2] <= body32[1] && body32[1] <= 10);
        assert_eq!(exc_count_f32(&body32), 0);
        assert_eq!(body32[3], 9);
        assert_eq!(body32.len(), 10 + 16 * 5);
    }

    #[test]
    fn transposed_lanes_match_reference_layout() {
        for (n, scale) in [(4096 + 5usize, 1u64), (37, 3), (1000, 7_919)] {
            let ints: Vec<u64> = (0..n as u64).map(|i| (i * scale) % 1_000_003).collect();
            let vals: Vec<f64> = ints.iter().map(|&i| i as f64).collect();
            let body = roundtrip_f64(&vals, None, 0);
            assert_eq!((body[1], body[2]), (0, 0));
            let min_enc = i64::from_le_bytes(body[4..12].try_into().unwrap()) as u64;
            let bw = body[3];
            let blocks = n / LANES;
            let lane_bytes = (blocks * usize::from(bw)).div_ceil(8);
            let tail_bytes = ((n % LANES) * usize::from(bw)).div_ceil(8);
            let packed = &body[14..14 + LANES * lane_bytes + tail_bytes];
            let (lanes, tail) = packed.split_at(LANES * lane_bytes);
            // Reassemble each lane stream from its interleaved words.
            let full = lane_bytes / 8;
            let partial = lane_bytes % 8;
            for lane in 0..LANES {
                let mut stream = Vec::new();
                for k in 0..full {
                    let at = (k * LANES + lane) * 8;
                    stream.extend_from_slice(&lanes[at..at + 8]);
                }
                let at = full * LANE_ROW_BYTES + lane * partial;
                stream.extend_from_slice(&lanes[at..at + partial]);
                for i in 0..blocks {
                    let got = read_bits(&stream, i * usize::from(bw), bw);
                    assert_eq!(got, ints[i * LANES + lane] - min_enc);
                }
            }
            for t in 0..n % LANES {
                let got = read_bits(tail, t * usize::from(bw), bw);
                assert_eq!(got, ints[blocks * LANES + t] - min_enc);
            }
        }
    }

    #[test]
    fn large_integers_near_exact_limit() {
        let base = 4_503_599_627_000_000.0f64;
        let vals: Vec<f64> = (0..256).map(|i| base + f64::from(i) * 1000.0).collect();
        roundtrip_f64(&vals, None, 0);
        let mut mixed = vals.clone();
        mixed[3] = 9.0e15; // beyond 2^52 -> exception
        mixed[4] = -9.0e15;
        let body = roundtrip_f64(&mixed, None, 0);
        assert_eq!(exc_count_f64(&body), 2);
    }

    fn selection_cases(n: u32) -> Vec<Vec<u32>> {
        vec![
            vec![],
            vec![0],
            vec![n - 1],
            vec![0, n - 1],
            (0..n).step_by(97).collect(),
            (0..n).filter(|r| r % 3 != 1).collect(),
            (0..n).collect(),
            vec![5, 5, 5, 6],
            vec![n - 1, 0, n / 2, 17, 17, 3],
        ]
    }

    #[test]
    fn f64_selected_matches_full_decode() {
        let mut rng = SplitMix(16);
        let mut vals = cents_f64(&mut rng, 4096 + 9, -20_000, 20_000);
        for &r in &[0usize, 5, 17, 97, 2048, 4095, 4096 + 8] {
            vals[r] = f64::from_bits(0x7ff8_0000_0000_0000 | r as u64);
        }
        vals[6] = -0.0;
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 8);
        let n = vals.len() as u32;
        for rows in selection_cases(n) {
            let got = decode_alp_f64_selected(&body, vals.len(), &rows).unwrap();
            assert_eq!(got.len(), rows.len());
            for (g, &r) in got.iter().zip(&rows) {
                assert_eq!(g.to_bits(), vals[r as usize].to_bits(), "row {r}");
            }
        }
    }

    #[test]
    fn f32_selected_matches_full_decode() {
        let mut rng = SplitMix(17);
        let mut vals = cents_f32(&mut rng, 1023, 0, 30_000);
        for &r in &[0usize, 15, 16, 1007, 1022] {
            vals[r] = f32::from_bits(0xffc0_0000 | r as u32);
        }
        let body = roundtrip_f32(&vals, None, 0);
        assert_eq!(exc_count_f32(&body), 5);
        for rows in selection_cases(vals.len() as u32) {
            let got = decode_alp_f32_selected(&body, vals.len(), &rows).unwrap();
            for (g, &r) in got.iter().zip(&rows) {
                assert_eq!(g.to_bits(), vals[r as usize].to_bits(), "row {r}");
            }
        }
    }

    #[test]
    fn selected_row_out_of_range_errors() {
        let vals: Vec<f64> = (0..100).map(|i| f64::from(i) / 4.0).collect();
        let body = roundtrip_f64(&vals, None, 0);
        assert!(decode_alp_f64_selected(&body, 100, &[3, 100]).is_err());
        assert!(decode_alp_f64_selected(&body, 100, &[u32::MAX]).is_err());
    }

    #[test]
    fn every_truncated_prefix_errors() {
        let mut rng = SplitMix(18);
        let mut vals = cents_f64(&mut rng, 1027, 0, 99_999);
        vals[3] = f64::NAN;
        let body = roundtrip_f64(&vals, None, 0);
        for len in 0..body.len() {
            assert!(decode_alp_f64_to_buffer(&body[..len], vals.len()).is_err());
            assert!(decode_alp_f64_selected(&body[..len], vals.len(), &[0, 3]).is_err());
        }
        let mut long = body.clone();
        long.push(0);
        assert!(decode_alp_f64_to_buffer(&long, vals.len()).is_err());
        assert!(decode_alp_f64_to_buffer(&body, vals.len() - 1).is_err());
        assert!(decode_alp_f64_to_buffer(&body, vals.len() + 1).is_err());

        let vals32 = cents_f32(&mut rng, 333, 0, 9_999);
        let body32 = roundtrip_f32(&vals32, None, 0);
        for len in 0..body32.len() {
            assert!(decode_alp_f32_to_buffer(&body32[..len], vals32.len()).is_err());
            assert!(decode_alp_f32_selected(&body32[..len], vals32.len(), &[1]).is_err());
        }
        // A body of one width never decodes as the other.
        assert!(decode_alp_f64_to_buffer(&body32, vals32.len()).is_err());
        assert!(decode_alp_f32_to_buffer(&body, vals.len()).is_err());
    }

    #[test]
    fn corrupt_header_fields_error() {
        let vals: Vec<f64> = (0..200).map(|i| f64::from(i) / 8.0).collect();
        let body = roundtrip_f64(&vals, None, 0);
        let mutate = |at: usize, v: u8| {
            let mut b = body.clone();
            b[at] = v;
            decode_alp_f64_to_buffer(&b, vals.len())
        };
        assert!(mutate(0, 2).is_err()); // reserved flag bit
        assert!(mutate(0, 1).is_err()); // f32 flag on an f64 body
        assert!(mutate(1, 23).is_err()); // e out of range
        assert!(mutate(2, body[1] + 1).is_err()); // f > e
        assert!(mutate(3, 65).is_err()); // bw out of range
        assert!(mutate(3, 255).is_err());
        assert!(mutate(3, body[3] + 1).is_err()); // length no longer matches
        assert!(mutate(12, 0xFF).is_err()); // exc_count > rows

        let vals32: Vec<f32> = (0..64).map(|i| i as f32 / 8.0).collect();
        let body32 = roundtrip_f32(&vals32, None, 0);
        let mut b = body32.clone();
        b[1] = 11;
        assert!(decode_alp_f32_to_buffer(&b, 64).is_err());
        let mut b = body32;
        b[3] = 33;
        assert!(decode_alp_f32_to_buffer(&b, 64).is_err());
    }

    #[test]
    fn corrupt_exception_rows_error() {
        let mut vals: Vec<f64> = (0..64).map(|i| f64::from(i) / 2.0).collect();
        vals[10] = f64::NAN;
        vals[20] = f64::INFINITY;
        let body = roundtrip_f64(&vals, None, 0);
        assert_eq!(exc_count_f64(&body), 2);
        let rows_at = body.len() - 2 * (2 + 8);
        let set_rows = |a: u16, b: u16| {
            let mut out = body.clone();
            out[rows_at..rows_at + 2].copy_from_slice(&a.to_le_bytes());
            out[rows_at + 2..rows_at + 4].copy_from_slice(&b.to_le_bytes());
            out
        };
        assert!(decode_alp_f64_to_buffer(&set_rows(10, 20), 64).is_ok());
        assert!(decode_alp_f64_to_buffer(&set_rows(20, 10), 64).is_err()); // unsorted
        assert!(decode_alp_f64_to_buffer(&set_rows(10, 10), 64).is_err()); // duplicate
        assert!(decode_alp_f64_to_buffer(&set_rows(10, 64), 64).is_err()); // out of bounds
        assert!(decode_alp_f64_selected(&set_rows(10, 999), 64, &[0]).is_err());
    }

    #[test]
    fn random_corruption_never_panics() {
        let mut rng = SplitMix(19);
        let mut vals = cents_f64(&mut rng, 777, -9_999, 9_999);
        vals[100] = f64::NAN;
        let body = roundtrip_f64(&vals, None, 0);
        let vals32 = cents_f32(&mut rng, 129, -999, 999);
        let body32 = roundtrip_f32(&vals32, None, 0);
        let rows: Vec<u32> = (0..129).step_by(4).collect();
        for _ in 0..3000 {
            let mut b = body.clone();
            let mut b32 = body32.clone();
            for _ in 0..1 + rng.next_u64() % 4 {
                let at = (rng.next_u64() as usize) % b.len();
                b[at] ^= 1 << (rng.next_u64() % 8);
                let at = (rng.next_u64() as usize) % b32.len();
                b32[at] = rng.next_u64() as u8;
            }
            if let Ok(decoded) = decode_alp_f64_to_buffer(&b, vals.len()) {
                assert_eq!(decoded.len(), vals.len());
            }
            let _ = decode_alp_f64_selected(&b, vals.len(), &rows);
            if let Ok(decoded) = decode_alp_f32_to_buffer(&b32, vals32.len()) {
                assert_eq!(decoded.len(), vals32.len());
            }
            let _ = decode_alp_f32_selected(&b32, vals32.len(), &rows);
        }
        let mut garbage = [0u8; 64];
        for _ in 0..2000 {
            for byte in &mut garbage {
                *byte = rng.next_u64() as u8;
            }
            garbage[0] &= 1;
            let len = (rng.next_u64() % 64) as usize;
            let rows = (rng.next_u64() % 200) as usize;
            let _ = decode_alp_f64_to_buffer(&garbage[..len], rows);
            let _ = decode_alp_f32_to_buffer(&garbage[..len], rows);
            let _ = decode_alp_f64_selected(&garbage[..len], rows, &[0]);
        }
    }

    #[test]
    fn empty_body_decodes_to_empty_buffer() {
        // The encoder never emits a zero-row body, but a well-formed one decodes cleanly.
        let mut body = vec![0u8, 0, 0, 0];
        body.extend_from_slice(&0i64.to_le_bytes());
        body.extend_from_slice(&0u16.to_le_bytes());
        assert_eq!(decode_alp_f64_to_buffer(&body, 0).unwrap().len(), 0);
        assert_eq!(decode_alp_f64_selected(&body, 0, &[]).unwrap().len(), 0);
        assert!(decode_alp_f64_selected(&body, 0, &[0]).is_err());
    }
}
