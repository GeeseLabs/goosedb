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
    use goose_format::paged::PageCodec;
    use goose_format::paged::PageEncoding;
    use goose_format::paged::PageEntry;
    use goose_format::paged::PageLayout;
    use goose_format::paged::PageMinMax;
    use goose_function::predicate::EarlyPredicate;
    use goose_ir::DataType;
    use goose_ir::ScalarValue::Float32;
    use goose_ir::ScalarValue::Float64;
    use goose_lakehouse::test_utils::goose_db::codec::page_pruned_by_predicates;
    use goose_vector::RuntimeFilter;

    fn int_page(lo: i64, hi: i64) -> PageEntry {
        PageEntry {
            rel_offset: 0,
            compressed_len: 16,
            uncompressed_len: 16,
            crc32: 0,
            num_rows: 4096,
            null_count: 0,
            layout: PageLayout::Single {
                encoding: PageEncoding::ForBitPack,
                codec: PageCodec::None,
            },
            min_max: PageMinMax::I64(lo, hi),
            length_range: None,
        }
    }

    #[test]
    fn float_between_prunes_only_disjoint_closed_ranges() {
        let page = PageEntry {
            min_max: PageMinMax::F64(1.0, 2.0),
            ..int_page(1, 2)
        };
        for (low, high, pruned) in [
            (Float32(3.0), Float32(4.0), true),
            (Float64(-1.0), Float32(0.0), true),
            (Float32(2.0), Float64(3.0), false),
            (Float32(0.0), Float64(f64::NAN), false),
            // Under SQL total float ordering (NaN > +Inf) on a NaN-free page (`PageMinMax::F64`),
            // both [NaN, 0.0] (empty) and [3.0, NaN] (min > 2.0) are disjoint from [1.0, 2.0].
            (Float32(f32::NAN), Float32(0.0), true),
            (Float32(3.0), Float64(f64::NAN), true),
        ] {
            let pred = EarlyPredicate::Between { low, high };
            assert_eq!(
                page_pruned_by_predicates(&page, &DataType::Float32, &[pred]),
                pruned
            );
        }
        // Pages that may contain NaN omit `PageMinMax::F64` (`PageMinMax::None`) and never prune.
        let nan_page = PageEntry {
            min_max: PageMinMax::None,
            ..page
        };
        assert!(!page_pruned_by_predicates(
            &nan_page,
            &DataType::Float32,
            &[EarlyPredicate::Between {
                low: Float32(3.0),
                high: Float64(f64::NAN),
            }],
        ));
    }

    #[test]
    fn sparse_join_keys_prune_interior_gap_pages() {
        let keys = [-40_000_000i64, 5, 60_000_000, 90_000_000];
        let rf = RuntimeFilter::from_i64_keys("k", &keys);
        assert!(rf.sorted_integer_keys(&DataType::Int64).is_some());
        let prunes = |lo, hi| {
            page_pruned_by_predicates(
                &int_page(lo, hi),
                &DataType::Int64,
                &[EarlyPredicate::Runtime(rf.clone())],
            )
        };
        // Interior gaps lie inside the filter's [min, max] bounds but hold no key.
        assert!(prunes(1_000, 59_999_999));
        assert!(prunes(-39_999_999, 4));
        assert!(prunes(60_000_001, 89_999_999));
        // Pages holding a key, including pages bounded exactly by one, survive.
        assert!(!prunes(0, 10));
        assert!(!prunes(5, 5));
        assert!(!prunes(60_000_000, 60_000_100));
        assert!(!prunes(89_999_999, 90_000_000));
        // Outside the bounds the range check prunes as before.
        assert!(prunes(90_000_001, 100_000_000));

        let narrow = RuntimeFilter::from_i32_keys("k", &[-2_000_000_000, 7, 2_000_000_000]);
        assert!(narrow.sorted_integer_keys(&DataType::Int32).is_some());
        let pred = [EarlyPredicate::Runtime(narrow)];
        assert!(page_pruned_by_predicates(
            &int_page(8, 1_000_000),
            &DataType::Int32,
            &pred
        ));
        assert!(!page_pruned_by_predicates(
            &int_page(0, 7),
            &DataType::Int32,
            &pred
        ));
        // A key set typed for another logical column never prunes on its gaps.
        assert!(!page_pruned_by_predicates(
            &int_page(8, 1_000_000),
            &DataType::Date32,
            &pred
        ));
    }
}
