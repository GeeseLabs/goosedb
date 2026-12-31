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
    use goose_format::fsst::FsstTable;
    use goose_format::test_utils::encode_utf8_fsst_rows;
    use goose_lakehouse::test_utils::goose_db::codec::FsstPageRef;
    use goose_lakehouse::test_utils::goose_db::codec::PageDecodeScratch;
    use goose_lakehouse::test_utils::goose_db::codec::decode_utf8_fsst_selected_to_vector;
    use goose_lakehouse::test_utils::goose_db::codec::decode_utf8_fsst_to_vector;
    use goose_lakehouse::test_utils::goose_db::codec::eval_fsst_eq_page;
    use goose_lakehouse::test_utils::goose_db::codec::eval_fsst_like_page;
    use goose_lakehouse::test_utils::goose_db::codec::eval_fsst_prefix_page;
    use goose_vector::MutableBitmap;

    struct SplitMix64(u64);

    impl SplitMix64 {
        fn next_u64(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }
        fn next_usize(&mut self, bound: usize) -> usize {
            (self.next_u64() as usize) % bound.max(1)
        }
    }

    #[test]
    fn fsst_fuzz_malformed_tables_and_streams_never_panic() {
        let mut rng = SplitMix64(0xF557_F022_DEAD_BEEF);
        let mut buf = Vec::with_capacity(256);
        let mut tmp = Vec::new();

        for _ in 0..50_000 {
            let len = rng.next_usize(128);
            buf.clear();
            for _ in 0..len {
                buf.push(rng.next_u64() as u8);
            }
            let _ = FsstTable::deserialize(&buf);
        }

        let samples: Vec<String> = (0..128)
            .map(|i| {
                format!(
                    "https://service-{}.internal/api/v2/traces/{:08x}",
                    i % 11,
                    i
                )
            })
            .collect();
        let refs: Vec<&[u8]> = samples.iter().map(|s| s.as_bytes()).collect();
        let table = FsstTable::train(&refs).expect("train valid table");
        let mut dec_out = Vec::new();
        let mut scratch = PageDecodeScratch::new();

        for _ in 0..50_000 {
            let len = rng.next_usize(96);
            buf.clear();
            for _ in 0..len {
                buf.push(rng.next_u64() as u8);
            }
            dec_out.clear();
            let _ = goose_format::test_utils::decode_fsst(&table, &buf, &mut dec_out);
            let _ = table.decoded_starts_with(&buf, b"https://");
            let nrows = rng.next_usize(17);
            let _ = decode_utf8_fsst_to_vector(&buf, nrows, None, &table, &mut tmp);
            let active: Vec<u32> = (0..nrows as u32).step_by(3).collect();
            let _ =
                decode_utf8_fsst_selected_to_vector(&buf, nrows, None, &active, &table, &mut tmp);
            let page_ref = FsstPageRef {
                body: &buf,
                num_rows: nrows,
                nulls: None,
                initial_active: None,
                fsst: &table,
            };
            let _ = eval_fsst_like_page(page_ref, "%https%://%", false, &mut scratch);
            let _ = eval_fsst_eq_page(page_ref, b"https://", &mut tmp);
            let _ = eval_fsst_prefix_page(page_ref, b"https://", &mut tmp);
        }
    }

    #[test]
    fn fsst_property_roundtrip_eq_and_prefix_parity() {
        let mut rng = SplitMix64(0x1234_5678_9ABC_DEF0);
        let alphabet = b"abcdefghijklmnopqrstuvwxyz0123456789/-.:_";
        let mut tmp = Vec::new();
        for trial in 0..1_000 {
            let nrows = 1 + rng.next_usize(48);
            let mut rows: Vec<Option<String>> = Vec::with_capacity(nrows);
            for _ in 0..nrows {
                if rng.next_usize(7) == 0 {
                    rows.push(None);
                } else {
                    let prefix = match rng.next_usize(4) {
                        0 => "https://api.example.com/",
                        1 => "trace-00112233-",
                        2 => "us-east-1/",
                        _ => "",
                    };
                    let extra = rng.next_usize(24);
                    let mut s = String::from(prefix);
                    for _ in 0..extra {
                        s.push(alphabet[rng.next_usize(alphabet.len())] as char);
                    }
                    rows.push(Some(s));
                }
            }
            let train_samples: Vec<&[u8]> = (0..64)
                .filter_map(|k| rows[k % nrows].as_deref().map(str::as_bytes))
                .collect();
            let table = FsstTable::train(&train_samples).unwrap_or_else(|| {
                let fallback: Vec<&[u8]> = vec![b"https://api.example.com/v1/items/1234567890"; 32];
                FsstTable::train(&fallback).unwrap()
            });
            let ser = table.serialize();
            let table = FsstTable::deserialize(&ser).unwrap();

            let mut page = Vec::new();
            encode_utf8_fsst_rows(
                nrows,
                |i| rows[i].as_deref().map(str::as_bytes),
                &table,
                &mut page,
            );
            let mut null_bits = MutableBitmap::new_all_set(nrows);
            for (i, r) in rows.iter().enumerate() {
                if r.is_none() {
                    null_bits.unset(i);
                }
            }
            let nulls = null_bits.freeze();

            let decoded =
                decode_utf8_fsst_to_vector(&page, nrows, Some(nulls.clone()), &table, &mut tmp)
                    .unwrap();
            assert_eq!(decoded.len(), nrows);
            for (i, expected) in rows.iter().enumerate() {
                match expected {
                    None => assert!(decoded.is_null(i), "trial {trial} row {i}"),
                    Some(s) => assert_eq!(
                        decoded.get_scalar(i),
                        goose_ir::ScalarValue::Utf8(s.clone()),
                        "trial {trial} row {i}"
                    ),
                }
            }

            let target = rows
                .iter()
                .flatten()
                .next()
                .map_or("missing", String::as_str);
            let page_ref = FsstPageRef {
                body: &page,
                num_rows: nrows,
                nulls: Some(&nulls),
                initial_active: None,
                fsst: &table,
            };
            let eq_sel = eval_fsst_eq_page(page_ref, target.as_bytes(), &mut tmp).unwrap();
            for (i, r) in rows.iter().enumerate() {
                assert_eq!(
                    eq_sel.is_selected(i),
                    r.as_deref() == Some(target),
                    "eq mismatch trial {trial} row {i}"
                );
            }

            let prefix = b"https://api.example.com/";
            let pfx_sel = eval_fsst_prefix_page(page_ref, prefix, &mut tmp).unwrap();
            for (i, r) in rows.iter().enumerate() {
                assert_eq!(
                    pfx_sel.is_selected(i),
                    r.as_deref()
                        .is_some_and(|s| s.as_bytes().starts_with(prefix)),
                    "prefix mismatch trial {trial} row {i}"
                );
            }
        }
    }
}
