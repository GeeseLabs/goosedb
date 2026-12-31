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
    use std::sync::Arc;

    use exn::Result;
    use goose_format::paged::PageCodec;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageEntry;
    use goose_format::paged::PageLayout;
    use goose_format::paged::PageMinMax;
    use goose_format::test_utils::pack_u64_lanes;
    use goose_format::test_utils::unpack_u64_lanes;
    use goose_format::test_utils::unpack_u64_selected;
    use goose_io::IoError;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::ColumnDecodeContext;
    use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
    use goose_lakehouse::test_utils::goose_db::codec::SharedDict;
    use goose_lakehouse::test_utils::goose_db::codec::decode_dict_codes;
    use goose_lakehouse::test_utils::goose_db::codec::decode_dict_codes_selected;
    use goose_lakehouse::test_utils::goose_db::codec::decode_page;
    use goose_vector::AlignedBuffer;
    use goose_vector::StringViewBuilder;
    use goose_vector::Vector;

    fn page(codes: &[u64], bw: u8) -> Vec<u8> {
        let mut body = vec![bw];
        pack_u64_lanes(codes, bw, &mut body);
        body
    }

    #[test]
    fn dict_codes_unpack_every_width_into_indices() {
        let mut tmp = Vec::new();
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        for bw in (0..=17u8).chain([24, 31, 32]) {
            let dict_len = if bw == 32 { usize::MAX } else { 1usize << bw };
            for rows in [0usize, 1, 7, 64, 1_001] {
                let codes: Vec<u64> = (0..rows)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        if bw == 0 {
                            0
                        } else {
                            state & ((1u64 << bw) - 1)
                        }
                    })
                    .collect();
                let body = page(&codes, bw);
                let full = decode_dict_codes(&body, rows, dict_len).unwrap();
                let expected: Vec<u32> = codes.iter().map(|&c| c as u32).collect();
                assert_eq!(full.as_slice(), expected.as_slice(), "bw {bw} rows {rows}");

                // Selected rows, including positions past the page, match the lane unpacker.
                let active: Vec<u32> = (0..rows as u32 + 3).step_by(3).collect();
                let selected = decode_dict_codes_selected(&body, rows, dict_len, &active).unwrap();
                unpack_u64_selected(&body[1..], &active, bw, &mut tmp);
                let expected: Vec<u32> = tmp.iter().map(|&c| c as u32).collect();
                assert_eq!(
                    selected.as_slice(),
                    expected.as_slice(),
                    "bw {bw} rows {rows}"
                );
            }
        }
    }

    #[test]
    fn dict_codes_reject_corrupt_pages() {
        let corrupt = |r: Result<AlignedBuffer<u32>, IoError>| {
            assert_eq!(r.err().unwrap().code, goose_ir::ErrorCode::DataCorruption);
        };
        // Codes 0..=4 against a 4-entry dictionary, at a byte-aligned and an unaligned width.
        for bw in [3u8, 8, 16] {
            let body = page(&[0, 1, 2, 3, 4], bw);
            corrupt(decode_dict_codes(&body, 5, 4));
            corrupt(decode_dict_codes_selected(&body, 5, 4, &[4]));
            assert!(decode_dict_codes_selected(&body, 5, 4, &[0, 3]).is_ok());
            assert!(decode_dict_codes(&body, 5, 5).is_ok());
            // Truncated packed codes.
            corrupt(decode_dict_codes(&body[..body.len() - 1], 5, 5));
        }
        corrupt(decode_dict_codes(&[], 0, 1));
        corrupt(decode_dict_codes(&[33], 0, 1));
        corrupt(decode_dict_codes(&[0], 3, 0));
        assert_eq!(
            decode_dict_codes(&[0], 3, 1).unwrap().as_slice(),
            &[0, 0, 0]
        );
        // A 65,536-entry dictionary takes 16-bit codes.
        let body = page(&[0, 65_535, 300], 16);
        assert_eq!(
            decode_dict_codes(&body, 3, 65_536).unwrap().as_slice(),
            &[0, 65_535, 300]
        );
    }

    #[test]
    fn bitpack_unpack_all_widths_roundtrip() {
        let mut packed = Vec::new();
        let mut decoded = Vec::new();
        let mut state = 0xd1b5_4a32_d192_ed03u64;
        for bw in 0..=64u8 {
            let mask = match bw {
                0 => 0,
                64 => u64::MAX,
                _ => (1u64 << bw) - 1,
            };
            for len in [0usize, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 513] {
                let expected: Vec<u64> = (0..len)
                    .map(|_| {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;
                        state & mask
                    })
                    .collect();
                packed.clear();
                pack_u64_lanes(&expected, bw, &mut packed);
                unpack_u64_lanes(&packed, len, bw, &mut decoded);
                assert_eq!(decoded, expected, "bw={bw} len={len}");
            }
        }
    }

    #[test]
    fn shared_dict_reuses_single_arc_across_pages() {
        let mut builder = StringViewBuilder::with_capacity(4);
        for s in ["ALPHA", "BETA", "GAMMA", "DELTA"] {
            builder.append_str(s);
        }
        let shared = SharedDict::from_vector(Vector::Flat(builder.finish()));
        let field = Field::new("flag", DataType::Utf8, false);
        let codes_a: Vec<u64> = (0..256u64).map(|i| i % 4).collect();
        let codes_b: Vec<u64> = (0..256u64).map(|i| (i + 1) % 4).collect();
        let make_raw = |codes: &[u64]| {
            let mut raw = vec![0u8]; // null header: all valid
            raw.extend_from_slice(&page(codes, 2));
            raw
        };
        let raw_a = make_raw(&codes_a);
        let raw_b = make_raw(&codes_b);
        let entry = PageEntry {
            rel_offset: 0,
            compressed_len: raw_a.len() as u32,
            uncompressed_len: raw_a.len() as u32,
            num_rows: 256,
            null_count: 0,
            crc32: 0,
            layout: PageLayout::Single {
                encoding: PageEncoding::DictBitPack,
                codec: PageCodec::None,
            },
            min_max: PageMinMax::None,
            length_range: None,
        };
        let mut scratch = PageDecodeScratch::new();
        let ctx = ColumnDecodeContext {
            field: &field,
            physical_type: goose_format::schema::PhysicalType::Binary,
            emit_narrow_i64: false,
            dict: Some(&shared),
            fsst: None,
            page_offsets: None,
        };
        let vec_a = decode_page(&raw_a, &entry, ctx, &mut scratch).unwrap();
        let vec_b = decode_page(&raw_b, &entry, ctx, &mut scratch).unwrap();
        let (Vector::Dictionary(da), Vector::Dictionary(db)) = (&vec_a, &vec_b) else {
            panic!("expected DictionaryVector output for compact Utf8 dictionary");
        };
        assert!(Arc::ptr_eq(&da.values, &db.values));
        assert!(Arc::ptr_eq(&da.values, shared.utf8_values().unwrap()));
        assert_eq!(vec_a.get_scalar(0), ScalarValue::Utf8("ALPHA".into()));
        assert_eq!(vec_b.get_scalar(0), ScalarValue::Utf8("BETA".into()));
    }
}
