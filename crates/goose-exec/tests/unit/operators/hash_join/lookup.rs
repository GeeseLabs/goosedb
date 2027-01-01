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

use goose_exec::test_utils::operators::hash_join::lookup::*;
use goose_exec::test_utils::primitives::key_pack::NarrowDomain;
use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;

#[test]
fn packed_numeric_keys_follow_sql_equality() {
    let decimal = |values: &[i128], scale| FlatVector::Decimal128 {
        values: AlignedBuffer::from_slice(values),
        precision: 38,
        scale,
        nulls: None,
    };
    let float = |values: &[f64]| FlatVector::Float64 {
        values: AlignedBuffer::from_slice(values),
        nulls: None,
    };
    for (build, candidates, expected) in [
        (
            decimal(&[1, -1, 0], 1),
            decimal(&[10, -10, 11, i128::MAX, 0], 2),
            vec![true, true, false, false, true],
        ),
        (
            float(&[0.0, f64::NAN, f64::NEG_INFINITY]),
            float(&[-0.0, f64::from_bits(u64::MAX), f64::NEG_INFINITY, 1.0]),
            vec![true, true, true, false],
        ),
    ] {
        let index = Lookup::build(vec![build], 3, 1).unwrap();
        assert!(matches!(index.storage, Storage::Generic { .. }));
        let mut scratch = KeyScratch::default();
        let inputs = [candidates];
        let probe = index.probe(&inputs, expected.len(), scratch.buffers());
        assert_eq!(
            (0..expected.len())
                .map(|row| probe.contains(row))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[test]
fn short_text_layout_distinguishes_lengths_prefixes_nulls_and_outside_keys() {
    let column = |strings: &[Option<&str>]| {
        let mut builder = goose_vector::StringViewBuilder::with_capacity(strings.len());
        for &value in strings {
            match value {
                Some(s) => builder.append_str(s),
                None => builder.append_null(),
            }
        }
        builder.finish()
    };
    for strings in [
        vec![
            Some(""),
            Some("x"),
            Some("x\0"),
            None,
            Some("x"),
            Some("猫"),
        ],
        vec![
            Some("abcd0123456"),
            None,
            Some("abcd"),
            Some("abcd\0"),
            Some("abcd"),
        ],
    ] {
        let mut candidates = strings.clone();
        candidates.extend([
            Some("zzzz0123456"),
            Some("abcd01234567"),
            Some("much longer than inline"),
            None,
        ]);
        let index = Lookup::build(vec![column(&strings)], strings.len(), 2).unwrap();
        assert!(matches!(index.storage, Storage::Generic { .. }));
        let mut scratch = KeyScratch::default();
        let keys = [column(&candidates)];
        let probe = index.probe(&keys, candidates.len(), scratch.buffers());
        for (row, candidate) in candidates.iter().enumerate() {
            let mut matched = Vec::new();
            probe.visit(row, |id| {
                matched.push(id as usize);
                true
            });
            matched.sort_unstable();
            let expected = strings
                .iter()
                .enumerate()
                .filter_map(|(i, v)| (v.is_some() && v == candidate).then_some(i))
                .collect::<Vec<_>>();
            assert_eq!(matched, expected);
        }
    }
}

#[test]
fn parallel_lookup_preserves_duplicates_nulls_and_high_bits() {
    let n = 131_072 + 17;
    let ids: Vec<_> = (0..n).map(|r| (r % 32_771) as i32).collect();
    let valid = Bitmap::from_bools(&(0..n).map(|r| r % 7 != 0).collect::<Vec<_>>());
    for kind in [64, 128, 0] {
        let key = FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&ids),
            nulls: Some(valid.clone()),
        };
        let second = match kind {
            64 => FlatVector::Date32 {
                values: AlignedBuffer::new_filled(-17, n),
                nulls: None,
            },
            128 => FlatVector::TimestampMicros {
                values: AlignedBuffer::new_filled(i64::MIN + 5, n),
                nulls: None,
            },
            _ => FlatVector::Decimal128 {
                values: AlignedBuffer::new_filled(-12345678901234567890123, n),
                precision: 26,
                scale: 4,
                nulls: None,
            },
        };
        let index = Lookup::build(vec![key, second], n, 5).unwrap();
        assert!(matches!(
            (&index.storage, kind),
            (Storage::DomainU64 { .. }, 64 | 128) | (Storage::Generic { .. }, 0)
        ));
        let mut scratch = KeyScratch::default();
        let probe = index.probe(&index.keys, n, scratch.buffers());
        for r in [0, 1, 32_772, 65_543, n - 1] {
            let mut result = vec![];
            probe.visit(r, |id| {
                result.push(id as usize);
                true
            });
            result.sort_unstable();
            let expected = (0..n)
                .filter(|&b| valid.is_set(r) && valid.is_set(b) && ids[b] == ids[r])
                .collect::<Vec<_>>();
            assert_eq!(result, expected);
        }
    }
}

#[test]
fn domain_bit_packing_handles_three_i64_keys_constants_extremes_and_oob() {
    // 3 Int64 keys (192 static bits > 128): constant year (0 bits) + item (18 bits)
    // + customer (21 bits) = 39 bits -> packs into DomainU64.
    let n = 64;
    let k0 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&vec![2000i64; n]),
        nulls: None,
    };
    let k1 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&(0..n as i64).map(|i| 1 + i * 1000).collect::<Vec<_>>()),
        nulls: None,
    };
    let k2 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(
            &(0..n as i64).map(|i| 10 + i * 20_000).collect::<Vec<_>>(),
        ),
        nulls: None,
    };
    let index = Lookup::build(vec![k0, k1, k2], n, 4).unwrap();
    assert!(matches!(index.storage, Storage::DomainU64 { .. }));

    // Probe with: exact match, wrong constant column, out-of-range low/high on k1/k2, and
    // match.
    let p0 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[2000, 2001, 2000, 2000, 2000]),
        nulls: None,
    };
    let p1 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1 + 5 * 1000, 1 + 5 * 1000, 0, 999_999, 1 + 63 * 1000]),
        nulls: None,
    };
    let p2 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[
            10 + 5 * 20_000,
            10 + 5 * 20_000,
            10,
            10,
            10 + 63 * 20_000,
        ]),
        nulls: None,
    };
    let mut scratch = KeyScratch::default();
    let p_keys = [p0, p1, p2];
    let probe = index.probe(&p_keys, 5, scratch.buffers());
    let mut hits = Vec::new();
    for r in 0..5 {
        let mut m = Vec::new();
        probe.visit(r, |id| {
            m.push(id);
            true
        });
        hits.push(m);
    }
    assert_eq!(hits, vec![vec![5], vec![], vec![], vec![], vec![63]]);

    // Wide 2-column Int64 spanning i64::MIN..=i64::MAX (64 + 64 = 128 bits -> DomainU128).
    let w0 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[i64::MIN, 0, i64::MAX]),
        nulls: None,
    };
    let w1 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[i64::MAX, -1, i64::MIN]),
        nulls: None,
    };
    let wide_idx = Lookup::build(vec![w0.clone(), w1.clone()], 3, 2).unwrap();
    assert!(matches!(wide_idx.storage, Storage::DomainU128 { .. }));
    let w_keys = [w0, w1];
    let wp = wide_idx.probe(&w_keys, 3, scratch.buffers());
    for r in 0..3 {
        let mut m = Vec::new();
        wp.visit(r, |id| {
            m.push(id);
            true
        });
        assert_eq!(m, vec![r as u32]);
    }

    // All-null build keys -> Storage::Empty, zero matches.
    let all_null = Bitmap::from_bools(&[false, false]);
    let n0 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[1, 2]),
        nulls: Some(all_null),
    };
    let n1 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[3, 4]),
        nulls: None,
    };
    let empty_idx = Lookup::build(vec![n0, n1], 2, 1).unwrap();
    assert!(matches!(empty_idx.storage, Storage::Empty));
    let e_keys = [
        FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[1]),
            nulls: None,
        },
        FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[3]),
            nulls: None,
        },
    ];
    let ep = empty_idx.probe(&e_keys, 1, scratch.buffers());
    assert!(!ep.contains(0));
}

#[test]
fn parallel_direct_slots_preserve_duplicate_links_and_ignored_nulls() {
    let mut keys = (0..65536).collect::<Vec<i32>>();
    let valid = Bitmap::from_bools(&(0..keys.len()).map(|i| i != 3).collect::<Vec<_>>());
    for duplicate in [false, true] {
        if duplicate {
            keys[32768] = keys[4];
        }
        let build =
            |workers| build_direct(&keys, Some(&valid), 0, keys.len(), workers, keys.len() - 1);
        assert_eq!(build(4), build(1));
    }
}

#[test]
fn direct_links_are_needed_only_for_duplicate_non_null_keys() {
    for (ids, expected, linked) in [
        ([0, 2, 1, 4, 3], vec![1], false),
        ([0, 2, 1, 4, 2], vec![4, 1], true),
    ] {
        let key = FlatVector::Int32 {
            values: AlignedBuffer::from_slice(&ids),
            nulls: Some(Bitmap::from_bools(&[true, true, true, false, true])),
        };
        let index = Lookup::build(vec![key], ids.len(), 4).unwrap();
        let (lo, hi, distinct) = index.direct_domain().unwrap();
        assert_eq!(
            (lo, hi, distinct),
            if linked { (0, 2, 3) } else { (0, 3, 4) }
        );
        assert_eq!(index.has_direct_links(), linked);
        let probe_key = [FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&[2, 4, i64::MIN]),
            nulls: None,
        }];
        let mut scratch = KeyScratch::default();
        let probe = index.probe(&probe_key, 3, scratch.buffers());
        let mut matches = Vec::new();
        probe.visit(0, |id| {
            matches.push(id);
            true
        });
        assert_eq!(matches, expected);
        assert!(!probe.contains(1) && !probe.contains(2));
    }
}

#[test]
fn wide_i64_extremes_do_not_overflow_direct_slots() {
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[0, -1, i64::MIN, i64::MAX]),
        nulls: None,
    };
    let index = Lookup::build(vec![key], 4, 1).unwrap();
    assert!(matches!(
        index.storage,
        Storage::DomainU64 {
            layout: NarrowDomain::SingleInt,
            ..
        }
    ));
}

#[test]
fn direct_layout_can_fall_back_after_pricing_payload_and_links() {
    let vals = (0..1024).map(|i| i * 8_i64).collect::<Vec<_>>();
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&vals),
        nulls: None,
    };
    let hashed = Lookup::build_with_budget(vec![key.clone()], vals.len(), 1, 0).unwrap();
    let payload = 4096;
    let pool = goose_exec::MemoryPool::new(payload + hashed.approx_memory_bytes());
    let mut charge =
        goose_exec::memory_pool::MemoryReservation::new(Some(pool.clone()), "HashJoinBuild");
    let mut attempts = 0;
    let actual = Lookup::build_reserved(
        vec![key],
        vals.len(),
        1,
        usize::MAX,
        &[],
        |layout| {
            attempts += 1;
            charge.try_resize(payload + layout)
        },
        &goose_exec::FastPathSwitches::default(),
    )
    .unwrap();
    assert_eq!(attempts, 2);
    assert!(!actual.is_direct_int());
    assert_eq!(charge.bytes(), payload + actual.approx_memory_bytes());
}

#[test]
fn direct_int_index_respects_memory_budget() {
    let vals: Vec<i64> = (0..100_000).collect();
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&vals),
        nulls: None,
    };
    // Unbounded budget -> dense 100k keys use direct array (400 KiB).
    let direct = Lookup::build_with_budget(vec![key.clone()], vals.len(), 2, 1024 * 1024).unwrap();
    assert!(direct.is_direct_int());
    // Tight budget (128 KiB < 400 KiB) -> falls back cleanly to hashed lookup.
    let hashed = Lookup::build_with_budget(vec![key], vals.len(), 2, 128 * 1024).unwrap();
    assert!(!hashed.is_direct_int());
}

#[test]
fn direct_int_index_excess_scales_with_memory_budget() {
    // 10k slots take 40 KiB against a 10 KiB salted table, within the 8x density rule.
    let vals: Vec<i64> = (0..500).map(|i| i * 20).collect();
    let key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&vals),
        nulls: None,
    };
    let roomy = Lookup::build_with_budget(vec![key.clone()], vals.len(), 1, 16 << 20).unwrap();
    assert!(roomy.is_direct_int());
    let salted = Lookup::build_with_budget(vec![key.clone()], vals.len(), 1, 0).unwrap();
    assert!(roomy.approx_memory_bytes() > 2 * salted.approx_memory_bytes());
    // The slots fit this budget, but their excess is a large share of it.
    let tight = Lookup::build_with_budget(vec![key], vals.len(), 1, 256 << 10).unwrap();
    assert!(!tight.is_direct_int());
}

#[test]
fn single_integer_type_is_o1_and_unique_integer_type_caches_result() {
    // Sparse Int64 keys force Storage::DomainU64 { layout: NarrowDomain::SingleInt }.
    let unique_vals: Vec<i64> = (0..64).map(|i| i * 1_000_000_000_i64).collect();
    let unique_key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&unique_vals),
        nulls: None,
    };
    let unique_lookup =
        Lookup::build_with_budget(vec![unique_key], unique_vals.len(), 1, 0).unwrap();
    assert!(!unique_lookup.is_direct_int());
    assert_eq!(unique_lookup.single_integer_type(), Some(DataType::Int64));
    assert!(!unique_lookup.unique_single_int_checked());
    assert_eq!(unique_lookup.unique_integer_type(), Some(DataType::Int64));
    assert!(unique_lookup.unique_single_int_checked());
    assert_eq!(unique_lookup.unique_integer_type(), Some(DataType::Int64));

    let mut dup_vals = unique_vals;
    dup_vals[31] = dup_vals[7];
    let dup_key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&dup_vals),
        nulls: None,
    };
    let dup_lookup = Lookup::build_with_budget(vec![dup_key], dup_vals.len(), 1, 0).unwrap();
    assert_eq!(dup_lookup.single_integer_type(), Some(DataType::Int64));
    assert!(!dup_lookup.unique_single_int_checked());
    assert_eq!(dup_lookup.unique_integer_type(), None);
    assert!(dup_lookup.unique_single_int_checked());
    assert_eq!(dup_lookup.unique_integer_type(), None);
}

#[test]
fn parallel_unique_integer_type_handles_large_unique_and_duplicate_tables() {
    // Above PARALLEL_INIT_MIN_ELEMS (65_536) with sparse Int64 keys so DomainU64 runs the
    // parallel uniqueness verifier.
    let n = goose_exec::test_utils::operators::hash_join::PARALLEL_INIT_MIN_ELEMS + 4_096;
    let unique_vals: Vec<i64> = (0..n as i64).map(|i| i * 1_000_000_i64).collect();
    let unique_key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&unique_vals),
        nulls: None,
    };
    let unique_lookup = Lookup::build_with_budget(vec![unique_key], n, 4, 0).unwrap();
    assert!(!unique_lookup.is_direct_int());
    assert_eq!(unique_lookup.unique_integer_type(), Some(DataType::Int64));

    let mut dup_vals = unique_vals;
    dup_vals[n - 17] = dup_vals[13];
    let dup_key = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&dup_vals),
        nulls: None,
    };
    let dup_lookup = Lookup::build_with_budget(vec![dup_key], n, 4, 0).unwrap();
    assert_eq!(dup_lookup.unique_integer_type(), None);
}

#[test]
fn sharded_lookup_matches_serial_probe_for_unique_and_duplicate_keys() {
    let rows = 200_000;
    let key = |values: Vec<i64>| FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&values),
        nulls: None,
    };
    let unique: Vec<i64> = (0..rows as i64).map(|i| i * 1_000_003).collect();
    let duplicate: Vec<i64> = (0..rows as i64).map(|i| (i % 40_000) * 1_000_003).collect();
    let probe: Vec<i64> = (0..4_096_i64).map(|i| i * 61 * 1_000_003 + i % 2).collect();
    let probe = [key(probe)];
    for values in [unique, duplicate] {
        // 2^19 slots give multiple cache-sized shards across parallel workers.
        let hits = |workers| {
            let lookup =
                Lookup::build_with_budget(vec![key(values.clone())], rows, workers, 0).unwrap();
            assert!(!lookup.is_direct_int());
            let (mut wide, mut wider) = (Vec::new(), Vec::new());
            let matched = lookup.probe(&probe, 4_096, (&mut wide, &mut wider));
            (0..4_096)
                .map(|row| {
                    let mut found = Vec::new();
                    matched.visit(row, |hit| {
                        found.push(hit);
                        true
                    });
                    found
                })
                .collect::<Vec<_>>()
        };
        let expected = hits(1);
        assert!(expected.iter().any(|found| !found.is_empty()));
        assert!(expected.iter().any(Vec::is_empty));
        for workers in [2, 4] {
            assert_eq!(hits(workers), expected, "workers={workers}");
        }
    }
}

#[test]
fn cross_width_integer_keys_use_direct_hash_probe_without_fallback() {
    let build_i64 = FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&[-128, -1, 0, 42, 127, 255, 32_767, 65_535, 100_000]),
        nulls: None,
    };
    let mut index = Lookup::build(vec![build_i64], 9, 1).unwrap();
    // Prove every i64-embeddable integer probe width is directly compatible and can drop raw keys.
    assert!(index.release_redundant_keys(&[DataType::Int8]));
    let mut scratch = KeyScratch::default();

    let cases: Vec<(FlatVector, Vec<Vec<u32>>)> = vec![
        (
            FlatVector::Int8 {
                values: AlignedBuffer::from_slice(&[i8::MIN, -1, 0, 42, i8::MAX, 13]),
                nulls: None,
            },
            vec![vec![0], vec![1], vec![2], vec![3], vec![4], vec![]],
        ),
        (
            FlatVector::Int16 {
                values: AlignedBuffer::from_slice(&[-128, 42, i16::MAX, 999]),
                nulls: None,
            },
            vec![vec![0], vec![3], vec![6], vec![]],
        ),
        (
            FlatVector::UInt8 {
                values: AlignedBuffer::from_slice(&[0, 42, u8::MAX, 7]),
                nulls: None,
            },
            vec![vec![2], vec![3], vec![5], vec![]],
        ),
        (
            FlatVector::UInt16 {
                values: AlignedBuffer::from_slice(&[42, u16::MAX, 1234]),
                nulls: None,
            },
            vec![vec![3], vec![7], vec![]],
        ),
        (
            FlatVector::UInt32 {
                values: AlignedBuffer::from_slice(&[0, 100_000, u32::MAX]),
                nulls: None,
            },
            vec![vec![2], vec![8], vec![]],
        ),
    ];
    for (probe_col, expected) in cases {
        let len = probe_col.len();
        let keys = [probe_col];
        let probe = index.probe(&keys, len, scratch.buffers());
        for (row, want) in expected.iter().enumerate() {
            let mut got = Vec::new();
            probe.visit(row, |id| {
                got.push(id);
                true
            });
            assert_eq!(&got, want, "row={row}");
        }
    }

    // Narrow build (Int8) probed by wider Int16/Int32/Int64/UInt8 must also match cleanly.
    let build_i8 = FlatVector::Int8 {
        values: AlignedBuffer::from_slice(&[-100, 0, 42, 127]),
        nulls: None,
    };
    let mut narrow_index = Lookup::build(vec![build_i8], 4, 1).unwrap();
    assert!(narrow_index.release_redundant_keys(&[DataType::Int16]));
    let probe_i16 = [FlatVector::Int16 {
        values: AlignedBuffer::from_slice(&[-1000, -100, 0, 42, 127, 200]),
        nulls: None,
    }];
    let probe = narrow_index.probe(&probe_i16, 6, scratch.buffers());
    let hits: Vec<Vec<u32>> = (0..6)
        .map(|row| {
            let mut got = Vec::new();
            probe.visit(row, |id| {
                got.push(id);
                true
            });
            got
        })
        .collect();
    assert_eq!(
        hits,
        vec![vec![], vec![0], vec![1], vec![2], vec![3], vec![]]
    );
}

#[test]
fn salted_layouts_size_their_table_and_sharded_workspace() {
    use goose_exec::FastPath;
    let rows = 200_000_usize;
    let ints = |step: i64| {
        let values: Vec<i64> = (0..rows as i64).map(|i| i * step).collect();
        FlatVector::Int64 {
            values: AlignedBuffer::from_slice(&values),
            nulls: None,
        }
    };
    let floats = FlatVector::Float64 {
        values: AlignedBuffer::from_slice(&(0..rows).map(|i| i as f64).collect::<Vec<_>>()),
        nulls: None,
    };
    let wide = i64::MAX / rows as i64;
    // The 2^18 directory slots split into eight shards across four workers.
    let (workers, shards) = (4, 8);
    let mut retained_by_layout = Vec::new();
    for (keys, item_bytes, packed) in [
        (vec![ints(1_000_003)], 20, 0),
        (vec![ints(1), ints(1)], 20, 1),
        (vec![ints(wide), ints(wide)], 28, 1),
        (vec![floats], 20, 0),
    ] {
        for admit in [true, false] {
            let fast_paths = goose_exec::FastPathSwitches::default();
            let mut requests = Vec::new();
            let lookup = Lookup::build_reserved(
                keys.clone(),
                rows,
                workers,
                0,
                &[],
                |bytes| {
                    requests.push(bytes);
                    if admit || requests.len() != 2 {
                        return Ok(());
                    }
                    Err(exn::Exn::new(goose_exec::ExecError::memory_limit_exceeded(
                        "no scatter workspace",
                    )))
                },
                &fast_paths,
            )
            .unwrap();
            assert!(!lookup.is_direct_int());
            let retained = requests[0];
            let workspace = (rows + workers * shards * 64) * item_bytes
                + workers * (shards + 1) * 4 * size_of::<usize>();
            assert_eq!(requests[1], retained + workspace);
            assert_eq!(requests.len(), if admit { 3 } else { 2 });
            let selections = fast_paths.selections();
            assert_eq!(
                selections.count(FastPath::JoinShardedBuild),
                u64::from(admit)
            );
            assert_eq!(selections.count(FastPath::JoinPackedKeys), packed);
            if admit {
                retained_by_layout.push(retained);
            }
        }
    }
    // Two-key layouts hold identical key columns; only the entry width differs.
    assert_eq!(
        retained_by_layout[2] - retained_by_layout[1],
        rows * (20 - 12)
    );
}

#[test]
fn duplicate_bucket_cursors_resume_without_revisiting_rows() {
    let ints = |values: Vec<i64>| FlatVector::Int64 {
        values: AlignedBuffer::from_slice(&values),
        nulls: None,
    };
    let n = 311;
    for (build, keys) in [
        (
            vec![ints((0..n).map(|i| i % 2).collect())],
            vec![ints(vec![0, 1, 2])],
        ),
        (
            vec![ints((0..n).map(|i| (i % 2) * i64::MAX).collect())],
            vec![ints(vec![0, i64::MAX, 2])],
        ),
        (
            vec![
                ints((0..n).map(|i| i % 2).collect()),
                ints(vec![7; n as usize]),
            ],
            vec![ints(vec![0, 1, 1]), ints(vec![7, 7, 6])],
        ),
        (
            vec![FlatVector::Float64 {
                values: AlignedBuffer::from_slice(
                    &(0..n).map(|i| (i % 2) as f64).collect::<Vec<_>>(),
                ),
                nulls: None,
            }],
            vec![FlatVector::Float64 {
                values: AlignedBuffer::from_slice(&[-0.0, 1.0, 2.0]),
                nulls: None,
            }],
        ),
    ] {
        let index = Lookup::build(build, n as usize, 1).unwrap();
        let mut scratch = KeyScratch::default();
        let probe = index.probe(&keys, 3, scratch.buffers());
        let mut cursors = [probe.cursor(0), probe.cursor(1), probe.cursor(2)];
        let mut rows = [vec![], vec![], vec![]];
        for batch in [1, 63, 64, 3, 1024] {
            for i in [1, 2, 0] {
                rows[i].extend(cursors[i].by_ref().take(batch));
            }
        }
        for (i, (cursor, result)) in cursors.iter_mut().zip(&mut rows).enumerate() {
            assert_eq!(cursor.next(), None);
            result.sort_unstable();
            let expected = (0..n as u32)
                .filter(|r| r % 2 == i as u32)
                .collect::<Vec<_>>();
            assert_eq!(*result, expected);
        }
    }
}
