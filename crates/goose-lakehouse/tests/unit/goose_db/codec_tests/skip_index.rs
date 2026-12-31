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
    use goose_format::skip_index::build_page_dict_masks_with;
    use goose_format::skip_index::pages_with_selected_codes;
    use goose_format::test_utils::MAX_BLOOM_KEYS;
    use goose_format::test_utils::MAX_PAGE_DICT_MASK_CODES;
    use goose_format::test_utils::build_stripe_bloom;
    use goose_function::predicate::EarlyPredicate;
    use goose_ir::BinaryOp;
    use goose_ir::DataType;
    use goose_ir::ScalarValue;
    use goose_lakehouse::test_utils::goose_db::codec::bloom_can_prune;
    use goose_lakehouse::test_utils::goose_db::codec::bloom_excludes;
    use goose_lakehouse::test_utils::goose_db::codec::build_flat_bloom;
    use goose_lakehouse::test_utils::goose_db::codec::predicates_reject_nulls;
    use goose_vector::Bitmap;
    use goose_vector::FlatVector;
    use goose_vector::Vector;

    fn build_page_dict_masks(
        codes: &[u32],
        nulls: Option<&Bitmap>,
        page_rows: usize,
        dict_len: usize,
    ) -> Option<bytes::Bytes> {
        build_page_dict_masks_with(
            codes,
            |row| nulls.is_none_or(|b| b.is_set(row)),
            page_rows,
            dict_len,
        )
    }

    fn flat_of(data_type: &DataType, values: &[ScalarValue]) -> FlatVector {
        Vector::from_scalars(data_type, values).unwrap().to_flat()
    }

    fn eq(lit: ScalarValue) -> Vec<EarlyPredicate> {
        vec![EarlyPredicate::Cmp {
            op: BinaryOp::Eq,
            lit,
        }]
    }

    #[test]
    fn page_dict_masks_mark_pages_per_code_and_skip_null_rows() {
        // 3 pages of 4 rows; code 2 only in page 1; row 0 is NULL with placeholder code 1.
        let codes = [1, 0, 0, 0, 0, 2, 0, 0, 1, 1, 1, 1];
        let nulls = Bitmap::from_bools(&(0..12).map(|i| i != 0).collect::<Vec<_>>());
        let masks = build_page_dict_masks(&codes, Some(&nulls), 4, 3).unwrap();
        assert_eq!(masks.as_ref(), &[0b011, 0b100, 0b010]);
        let pages = pages_with_selected_codes(&masks, &[false, false, true], 3).unwrap();
        assert_eq!(pages, vec![false, true, false]);
        let pages = pages_with_selected_codes(&masks, &[false, true, false], 3).unwrap();
        assert_eq!(pages, vec![false, false, true]);

        // One page, empty, or out-of-range dictionaries produce no bitmap.
        assert!(build_page_dict_masks(&codes, None, 16, 3).is_none());
        assert!(build_page_dict_masks(&codes, None, 4, 0).is_none());
        assert!(build_page_dict_masks(&codes, None, 4, 2).is_none());

        // Lengths that disagree with the dictionary or page count are rejected.
        assert!(pages_with_selected_codes(&masks, &[true, true], 3).is_none());
        assert!(pages_with_selected_codes(&masks[..2], &[true, true, true], 3).is_none());
        assert!(pages_with_selected_codes(&masks, &[true, true, true], 9).is_none());
        assert!(pages_with_selected_codes(&masks, &[true, true, true], 0).is_none());
    }

    #[test]
    fn bucketed_page_dict_masks_over_select_without_false_negatives() {
        // 8 pages of 1,000 rows over 6,000 codes: row `r` holds code `r % 6,000`, so code `c`
        // sits in page `c / 1,000` and, for `c < 2,000`, also in page `6 + c / 1,000`.
        let (page_rows, dict_len) = (1_000, 6_000);
        let codes: Vec<u32> = (0..8_000u32).map(|r| r % 6_000).collect();
        let masks = build_page_dict_masks(&codes, None, page_rows, dict_len).unwrap();
        // One bitmap byte per bucket; 4,096 buckets is the largest power of two within the bound.
        assert_eq!(masks.len(), MAX_PAGE_DICT_MASK_CODES);
        let true_pages = |code: usize| -> Vec<usize> {
            let mut pages = vec![code / 1_000];
            if code < 2_000 {
                pages.push(6 + code / 1_000);
            }
            pages
        };
        let select = |selected: &[usize]| -> Vec<bool> {
            let mut mask = vec![false; dict_len];
            for &c in selected {
                mask[c] = true;
            }
            mask
        };
        for code in (0..dict_len).step_by(97) {
            let pages = pages_with_selected_codes(&masks, &select(&[code]), 8).unwrap();
            for p in true_pages(code) {
                assert!(pages[p], "code {code} page {p}");
            }
            // Each bucket holds at most two codes, so at most four of eight pages are read.
            assert!(pages.iter().filter(|&&p| p).count() <= 4, "code {code}");
        }
        // Code 10 shares bucket 10 with code 4,106 (page 4).
        let pages = pages_with_selected_codes(&masks, &select(&[10]), 8).unwrap();
        assert_eq!(pages, [true, false, false, false, true, false, true, false]);
        // NULL rows do not mark their placeholder code's page.
        let nulls = Bitmap::from_bools(&(0..8_000).map(|r| r != 4_106).collect::<Vec<_>>());
        let masks_nulls = build_page_dict_masks(&codes, Some(&nulls), page_rows, dict_len).unwrap();
        let pages = pages_with_selected_codes(&masks_nulls, &select(&[10]), 8).unwrap();
        assert_eq!(
            pages,
            [true, false, false, false, false, false, true, false]
        );

        // Lengths that are neither the exact nor a bucketed layout are rejected, as is a bucket
        // count that is not smaller than the dictionary.
        assert!(pages_with_selected_codes(&masks[..4_095], &select(&[10]), 8).is_none());
        assert!(pages_with_selected_codes(&masks[..32], &select(&[10]), 8).is_none());
        assert!(pages_with_selected_codes(&masks, &vec![true; 3_000], 8).is_none());
        // A reader that only knows the exact layout sees a length mismatch.
        assert_ne!(masks.len(), dict_len * 8usize.div_ceil(8));

        // 1,024 pages leave room for only 32 bucket rows, which is too coarse to write.
        let wide: Vec<u32> = (0..1_024).collect();
        assert!(build_page_dict_masks(&wide, None, 1, 5_000).is_none());
        // A dictionary over the exact-layout byte bound is bucketed even under 4,096 codes:
        // 16 pages need two bytes per row, so 3,000 codes use 2,048 buckets.
        let mid: Vec<u32> = (0..16_000u32).map(|r| r % 3_000).collect();
        let mid_masks = build_page_dict_masks(&mid, None, 1_000, 3_000).unwrap();
        assert_eq!(mid_masks.len(), 2_048 * 2);
    }

    #[test]
    fn null_selecting_predicates_disable_skipping() {
        let lit = ScalarValue::Int64(1);
        assert!(predicates_reject_nulls(&eq(lit.clone())));
        assert!(!predicates_reject_nulls(&[]));
        assert!(!predicates_reject_nulls(&[EarlyPredicate::IsNull]));
        assert!(!predicates_reject_nulls(&[
            EarlyPredicate::IsNull,
            EarlyPredicate::InSet(vec![lit.clone()]),
        ]));
        assert!(!predicates_reject_nulls(&[EarlyPredicate::Cmp {
            op: BinaryOp::IsNotDistinctFrom,
            lit,
        }]));
    }

    #[test]
    fn bloom_v1_int32_wire_bytes_and_conservative_probes() {
        // Version 1 widens Int32 to little-endian i64 before XXH3. The 32 distinct
        // even keys occupy two blocks, independent of row order and multiplicity.
        let expected = [
            1, 1, 0, 0, 2, 0, 0, 0, 147, 35, 32, 131, 0, 69, 36, 119, 192, 170, 141, 16, 4, 199,
            32, 65, 130, 96, 182, 0, 140, 0, 24, 83, 49, 65, 170, 40, 66, 136, 97, 10, 178, 181,
            151, 58, 141, 182, 69, 187, 200, 25, 147, 171, 232, 142, 154, 177, 0, 220, 63, 201,
            171, 48, 69, 210, 65, 42, 66, 219, 42, 110, 184, 89,
        ];
        let ty = DataType::Int32;
        let values: Vec<_> = (0..1024)
            .map(|i| ScalarValue::Int32(2 * (i % 32)))
            .collect();
        let bytes = build_flat_bloom(&ty, &flat_of(&ty, &values), None).unwrap();
        assert_eq!(&bytes[..], &expected);
        for v in &values[..32] {
            assert!(!bloom_excludes(&expected, &ty, &eq(v.clone())));
        }
        assert!(bloom_excludes(&expected, &ty, &eq(ScalarValue::Int32(1))));
        for invalid in [
            ScalarValue::Null(ty.clone()),
            ScalarValue::Float64(f64::NAN),
            ScalarValue::Int64(i64::MAX),
            ScalarValue::Utf8("1".into()),
        ] {
            let list = [EarlyPredicate::InSet(vec![ScalarValue::Int32(1), invalid])];
            assert!(!bloom_can_prune(&ty, &list));
            assert!(!bloom_excludes(&expected, &ty, &list));
        }
    }

    #[test]
    fn bloom_has_no_false_negatives_and_rejects_absent_keys() {
        let present: Vec<ScalarValue> = (0..4_096).map(|i| ScalarValue::Int64(i * 2)).collect();
        let flat = flat_of(&DataType::Int64, &present);
        let filter = build_flat_bloom(&DataType::Int64, &flat, None).unwrap();
        for v in &present {
            assert!(!bloom_excludes(&filter, &DataType::Int64, &eq(v.clone())));
        }
        let misses = (0..4_096)
            .filter(|i| {
                bloom_excludes(
                    &filter,
                    &DataType::Int64,
                    &eq(ScalarValue::Int64(i * 2 + 1)),
                )
            })
            .count();
        assert!(misses > 3_900, "too many false positives: {misses}");

        // An exact Int32 literal hashes like the Int64 value; NULL and lossy literals never prune.
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Int32(8))
        ));
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Null(DataType::Int64))
        ));
        assert!(!bloom_excludes(
            &filter,
            &DataType::Int64,
            &eq(ScalarValue::Float64(1.5))
        ));
        let in_set = vec![EarlyPredicate::InSet(vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(4),
        ])];
        assert!(!bloom_excludes(&filter, &DataType::Int64, &in_set));
        let mut with_null = eq(ScalarValue::Int64(1));
        with_null.push(EarlyPredicate::IsNull);
        assert!(!bloom_excludes(&filter, &DataType::Int64, &with_null));
    }

    #[test]
    fn int32_and_date32_blooms_probe_exact_literals() {
        type Make = fn(i32) -> ScalarValue;
        for (ty, make) in [
            (DataType::Int32, ScalarValue::Int32 as Make),
            (DataType::Date32, ScalarValue::Date32 as Make),
        ] {
            let present: Vec<ScalarValue> = (0..4_096).map(|i| make(i * 2)).collect();
            let filter = build_flat_bloom(&ty, &flat_of(&ty, &present), None).unwrap();
            for v in &present {
                assert!(!bloom_excludes(&filter, &ty, &eq(v.clone())), "{ty}");
            }
            let misses = (0..4_096)
                .filter(|i| bloom_excludes(&filter, &ty, &eq(make(i * 2 + 1))))
                .count();
            assert!(misses > 3_900, "{ty}: too many false positives: {misses}");
            assert!(bloom_can_prune(&ty, &eq(make(1))));
        }

        // An `Int64` literal that fits `Int32` probes the same hash; one that does not fit never
        // prunes.
        let present: Vec<ScalarValue> = (0..4_096).map(|i| ScalarValue::Int32(i * 2)).collect();
        let ty = DataType::Int32;
        let filter = build_flat_bloom(&ty, &flat_of(&ty, &present), None).unwrap();
        assert!(!bloom_excludes(&filter, &ty, &eq(ScalarValue::Int64(8))));
        assert!((0..64).any(|i| bloom_excludes(&filter, &ty, &eq(ScalarValue::Int64(i * 2 + 1)))));
        assert!(!bloom_excludes(
            &filter,
            &ty,
            &eq(ScalarValue::Int64(1 << 40))
        ));

        // Range predicates never read or probe a filter.
        let range = [EarlyPredicate::Cmp {
            op: BinaryOp::Lt,
            lit: ScalarValue::Int32(3),
        }];
        assert!(!bloom_can_prune(&ty, &range));
        assert!(!bloom_can_prune(
            &DataType::Float64,
            &eq(ScalarValue::Float64(1.0))
        ));
    }

    #[test]
    fn bloom_build_skips_small_dictionary_and_constant_chunks() {
        assert!(build_stripe_bloom(1_024, (0..31u32).map(u64::from)).is_none());
        assert!(build_stripe_bloom(1_023, (0..32u32).map(u64::from)).is_none());
        let strings: Vec<ScalarValue> = (0..2_048)
            .map(|i| ScalarValue::Utf8(format!("k{i}")))
            .collect();
        let flat = flat_of(&DataType::Utf8, &strings);
        assert!(build_flat_bloom(&DataType::Utf8, &flat, None).is_some());
        assert!(build_flat_bloom(&DataType::Binary, &flat, None).is_none());
        let small = flat_of(&DataType::Utf8, &strings[..100]);
        assert!(build_flat_bloom(&DataType::Utf8, &small, None).is_none());
        let constant = flat_of(&DataType::Utf8, &vec![ScalarValue::Utf8("x".into()); 2_048]);
        assert!(build_flat_bloom(&DataType::Utf8, &constant, None).is_none());
        let unique: Vec<ScalarValue> = (0..MAX_BLOOM_KEYS as i64 + 1)
            .map(ScalarValue::Int64)
            .collect();
        let wide = flat_of(&DataType::Int64, &unique);
        assert!(build_flat_bloom(&DataType::Int64, &wide, None).is_none());
    }

    #[test]
    fn malformed_bloom_bytes_fail_open() {
        let values: Vec<ScalarValue> = (0..2_048).map(|i| ScalarValue::Int64(i * 2)).collect();
        let flat = flat_of(&DataType::Int64, &values);
        let filter = build_flat_bloom(&DataType::Int64, &flat, None).unwrap();
        let absent = (0..64)
            .map(|i| ScalarValue::Int64(i * 2 + 1))
            .find(|v| bloom_excludes(&filter, &DataType::Int64, &eq(v.clone())))
            .unwrap();
        let mut bad_version = filter.to_vec();
        bad_version[0] = 9;
        let mut bad_blocks = filter.to_vec();
        bad_blocks[4..8].copy_from_slice(&u32::MAX.to_le_bytes());
        for bytes in [
            &filter[..filter.len() - 1],
            &filter[..4],
            &[][..],
            &bad_version[..],
            &bad_blocks[..],
        ] {
            assert!(!bloom_excludes(
                bytes,
                &DataType::Int64,
                &eq(absent.clone())
            ));
        }
        assert!(!bloom_excludes(&filter, &DataType::Float64, &eq(absent)));
    }
}
