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
    use goose_format::test_utils::FL_BLOCK;
    use goose_format::test_utils::FlCmp;
    use goose_format::test_utils::FlPredicate;
    use goose_format::test_utils::PackedLanes;
    use goose_format::test_utils::decode_fastlanes_1024;
    use goose_format::test_utils::eval_fastlanes_1024_cmp_words;
    use goose_format::test_utils::fastlanes_packed_len;
    use goose_format::test_utils::low_bits_mask;
    use goose_format::test_utils::pack_fastlanes_1024;
    use goose_format::test_utils::unpack_fastlanes_1024_selected;

    const FL_LANES: usize = 16;
    fn add_base(base: i64, delta: u64) -> i64 {
        base.wrapping_add_unsigned(delta)
    }
    const ROW_COUNTS: [usize; 11] = [0, 1, 15, 16, 63, 64, 1023, 1024, 1025, 4096, 5000];

    /// Deterministic deltas of exactly `bw` bits, with the all-ones value at a few positions.
    fn deltas(n: usize, bw: u8, seed: u64) -> Vec<u64> {
        let mask = low_bits_mask(bw);
        let mut state = seed | 1;
        (0..n)
            .map(|i| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                if i % 97 == 3 { mask } else { state & mask }
            })
            .collect()
    }

    fn packed(vals: &[u64], bw: u8) -> Vec<u8> {
        let mut out = Vec::new();
        pack_fastlanes_1024(vals, bw, &mut out);
        assert_eq!(out.len(), fastlanes_packed_len(vals.len(), bw).unwrap());
        out
    }

    #[test]
    fn every_width_and_length_round_trips() {
        for bw in 0..=64u8 {
            for n in ROW_COUNTS {
                let vals = deltas(n, bw, u64::from(bw) * 31 + n as u64);
                let bytes = packed(&vals, bw);
                let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
                let mut out = vec![0i64; n];
                decode_fastlanes_1024(lanes, 0, &mut out, |v| v).unwrap();
                let got: Vec<u64> = out.iter().map(|&v| v as u64).collect();
                assert_eq!(got, vals, "bw {bw} n {n}");
                for (row, &want) in vals.iter().enumerate() {
                    assert_eq!(lanes.get(row), want, "bw {bw} n {n} row {row}");
                }
            }
        }
    }

    #[test]
    fn full_blocks_use_the_documented_transposed_layout() {
        let vals: Vec<u64> = (0..FL_BLOCK as u64).collect();
        let bytes = packed(&vals, 10);
        let words: Vec<u64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|w| u64::from_le_bytes(*w))
            .collect();
        assert_eq!(words.len(), 10 * FL_LANES);
        // Lane 3 holds values 3, 19, 35, ...; its first word packs rows 0..6 (60 bits) and the
        // low 4 bits of row 6.
        let lane3: u64 = (0..7).fold(0, |acc, r| acc | ((r * 16 + 3) << (r * 10)));
        assert_eq!(words[3], lane3);
        assert_eq!(words[FL_LANES + 3] & 0x3F, (6 * 16 + 3) >> 4);
        // Width 64 stores values in logical order.
        let wide = packed(&vals, 64);
        assert_eq!(&wide[8 * 5..8 * 6], &5u64.to_le_bytes());
    }

    #[test]
    fn decodes_with_base_into_every_output_width() {
        let n = 2_100;
        let vals = deltas(n, 7, 9);
        let bytes = packed(&vals, 7);
        let lanes = PackedLanes::new(&bytes, n, 7).unwrap();
        let base = -60i64;
        let want: Vec<i64> = vals.iter().map(|&d| base + d as i64).collect();
        let mut i8s = vec![0i8; n];
        decode_fastlanes_1024(lanes, base, &mut i8s, |v| v as i8).unwrap();
        assert!(i8s.iter().zip(&want).all(|(&a, &b)| i64::from(a) == b));
        let mut i128s = vec![0i128; n];
        decode_fastlanes_1024(lanes, base, &mut i128s, i128::from).unwrap();
        assert!(i128s.iter().zip(&want).all(|(&a, &b)| a == i128::from(b)));
        let mut u16s = vec![0u16; n];
        decode_fastlanes_1024(lanes, 1_000, &mut u16s, |v| v as u16).unwrap();
        assert!(
            u16s.iter()
                .zip(&vals)
                .all(|(&a, &d)| u64::from(a) == 1_000 + d)
        );
        let mut short = vec![0i64; n - 1];
        assert!(decode_fastlanes_1024(lanes, 0, &mut short, |v| v).is_err());
    }

    #[test]
    fn selected_rows_match_full_decode() {
        for bw in [0u8, 1, 13, 33, 63, 64] {
            let n = 5_000;
            let vals = deltas(n, bw, 5);
            let bytes = packed(&vals, bw);
            let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
            let rows: Vec<u32> = (0..n as u32)
                .filter(|r| r % 7 == 0 || *r >= 4_090)
                .collect();
            let mut out = vec![0i64; rows.len()];
            unpack_fastlanes_1024_selected(lanes, 11, &rows, &mut out, |v| v).unwrap();
            for (&r, &v) in rows.iter().zip(&out) {
                assert_eq!(v, add_base(11, vals[r as usize]), "bw {bw} row {r}");
            }
            let mut one = [0i64];
            assert!(
                unpack_fastlanes_1024_selected(lanes, 0, &[n as u32], &mut one, |v| v).is_err()
            );
        }
    }

    #[test]
    fn compressed_domain_predicates_match_decoded_values() {
        let set = [-5i64, 40, 41, 1_000_000];
        let preds = |threshold: i64| {
            [
                FlPredicate::Cmp(FlCmp::Eq, threshold),
                FlPredicate::Cmp(FlCmp::NotEq, threshold),
                FlPredicate::Cmp(FlCmp::Lt, threshold),
                FlPredicate::Cmp(FlCmp::LtEq, threshold),
                FlPredicate::Cmp(FlCmp::Gt, threshold),
                FlPredicate::Cmp(FlCmp::GtEq, threshold),
                FlPredicate::InSet(&set),
            ]
        };
        for (bw, base) in [(0u8, 40i64), (6, 10), (20, -3), (64, i64::MIN)] {
            for n in ROW_COUNTS {
                let vals = deltas(n, bw, 77);
                let bytes = packed(&vals, bw);
                let lanes = PackedLanes::new(&bytes, n, bw).unwrap();
                let decoded: Vec<i64> = vals.iter().map(|&d| add_base(base, d)).collect();
                for threshold in [
                    i64::MIN,
                    base.saturating_sub(1),
                    base,
                    base.saturating_add(25),
                    base.saturating_add(63),
                    -4,
                    i64::MAX,
                ] {
                    for pred in preds(threshold) {
                        let words = eval_fastlanes_1024_cmp_words(lanes, base, &pred);
                        assert_eq!(words.len(), n.div_ceil(64));
                        for (i, &v) in decoded.iter().enumerate() {
                            let set = (words[i / 64] >> (i % 64)) & 1 != 0;
                            assert_eq!(set, pred.matches(v), "{pred:?} bw {bw} n {n}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn rejects_truncated_payloads_and_invalid_widths() {
        let vals = deltas(1_500, 9, 1);
        let bytes = packed(&vals, 9);
        for cut in [0, 1, bytes.len() / 2, bytes.len() - 1] {
            assert!(
                PackedLanes::new(&bytes[..cut], 1_500, 9).is_err(),
                "cut {cut}"
            );
        }
        assert!(PackedLanes::new(&bytes, 1_500, 65).is_err());
        assert!(PackedLanes::new(&bytes, usize::MAX, 64).is_err());
        assert_eq!(
            PackedLanes::new(&bytes, 1_500, 9).unwrap().byte_len(),
            bytes.len()
        );
    }
}
