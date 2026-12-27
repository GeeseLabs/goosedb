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

use goose_exec::test_utils::operators::hash_join::PARALLEL_INIT_MIN_ELEMS;
use goose_exec::test_utils::operators::hash_join::filter::*;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::Vector;
use goose_vector::runtime_filter::CompressedBitsetPlan;

#[test]
fn parallel_bitmap_keeps_shared_words_and_rejects_cross_chunk_duplicates() {
    let last = PARALLEL_INIT_MIN_ELEMS as i64 * 64;
    let keys = FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(vec![0, last, 63, last - 1, 0]),
        nulls: None,
    };
    let fill = |end, unique| {
        let chunk = |rows| IntKeyChunk::new(IntKeySource::Flat(&keys), None, rows);
        let chunks = [chunk(0..2), chunk(2..end)];
        fill_exact_bitset_chunks(&chunks, (0, last), false, unique, true, None)
    };
    let mut expected = vec![0u64; PARALLEL_INIT_MIN_ELEMS + 1];
    expected[0] = 1 | (1 << 63);
    expected[PARALLEL_INIT_MIN_ELEMS - 1] = 1 << 63;
    expected[PARALLEL_INIT_MIN_ELEMS] = 1;
    assert_eq!(fill(4, true).unwrap(), expected);
    assert_eq!(fill(5, false).unwrap(), expected);
    assert!(fill(5, true).is_none());
}

#[test]
fn parallel_compressed_bitset_matches_serial_with_nulls_duplicates_and_narrow() {
    // Span covers > PARALLEL_INIT_MIN_ELEMS blocks so parallel fill_chunks executes.
    let lo = -1_000i64;
    let span = (PARALLEL_INIT_MIN_ELEMS as i64) * 4096 + 500;
    let hi = lo + span;
    let mut vals = Vec::with_capacity(20_000);
    let mut valid = Vec::with_capacity(20_000);
    for i in 0..20_000usize {
        let is_null = i % 19 == 0;
        valid.push(!is_null);
        let v = if i % 23 == 0 {
            // Out-of-i32 value, ignored when narrow=true.
            i64::from(i32::MAX) + 77
        } else {
            // Mix shared words across chunks and far blocks.
            lo + ((i as i64 * 17_389) % (span + 1))
        };
        vals.push(v);
    }
    // Include explicit boundary hits at lo and hi across chunks.
    vals[0] = lo;
    valid[0] = true;
    vals[19_999] = hi;
    valid[19_999] = true;

    let keys = FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(vals.clone()),
        nulls: Some(goose_vector::Bitmap::from_bools(&valid)),
    };
    let make_chunks = || {
        (0..8)
            .map(|w| IntKeyChunk::new(IntKeySource::Flat(&keys), None, w * 2_500..(w + 1) * 2_500))
            .collect::<Vec<_>>()
    };

    // narrow=true skips out-of-i32 values and matches reference CompressedBitsetPlan::build.
    let plan_par =
        CompressedBitsetPlan::new(i128::from(span), vals.len(), 250_000, usize::MAX).unwrap();
    let plan_ser =
        CompressedBitsetPlan::new(i128::from(span), vals.len(), 250_000, usize::MAX).unwrap();
    let plan_ref =
        CompressedBitsetPlan::new(i128::from(span), vals.len(), 250_000, usize::MAX).unwrap();
    let chunks = make_chunks();
    let par = fill_compressed_bitset_chunks(plan_par, &chunks, (lo, hi), true, true).unwrap();
    let ser = fill_compressed_bitset_chunks(plan_ser, &chunks, (lo, hi), true, false).unwrap();
    let expected = plan_ref
        .build(
            vals.iter()
                .zip(&valid)
                .filter(|&(&v, &ok)| ok && i32::try_from(v).is_ok())
                .map(|(&v, _)| (v as u64).wrapping_sub(lo as u64)),
        )
        .unwrap();
    assert_eq!(par, expected);
    assert_eq!(ser, expected);

    // narrow=false rejects the out-of-bounds value (> hi) cleanly in both modes.
    let plan_oob_par =
        CompressedBitsetPlan::new(i128::from(span), vals.len(), 250_000, usize::MAX).unwrap();
    let plan_oob_ser =
        CompressedBitsetPlan::new(i128::from(span), vals.len(), 250_000, usize::MAX).unwrap();
    assert!(fill_compressed_bitset_chunks(plan_oob_par, &chunks, (lo, hi), false, true).is_none());
    assert!(fill_compressed_bitset_chunks(plan_oob_ser, &chunks, (lo, hi), false, false).is_none());
}

#[test]
fn parallel_distinct_sketch_matches_sequential_exact_mixed_and_hll() {
    for total_unique in [0usize, 1, 16, 32, 33, 64, 5_000] {
        let hashes: Vec<u64> = (0..total_unique * 3)
            .map(|i| goose_ir::hash::hash_u64((i % total_unique.max(1)) as u64))
            .collect();
        let mut seq = DistinctSketch::new();
        for &h in &hashes {
            seq.add(h);
        }
        for parts in [2usize, 3, 7] {
            let mut merged = DistinctSketch::new();
            let chunk = hashes.len().div_ceil(parts).max(1);
            for slice in hashes.chunks(chunk) {
                let mut local = DistinctSketch::new();
                for &h in slice {
                    local.add(h);
                }
                merged.merge(&local);
            }
            assert_eq!(
                merged.count(),
                seq.count(),
                "unique={total_unique} parts={parts}"
            );
        }
    }
}

#[test]
fn parallel_sketch_domains_match_serial_int_and_utf8() {
    // Large Int64 vector (> 65,536 rows so effective_workers > 1) with NULLs and duplicates.
    let n = 80_000usize;
    let vals: Vec<i64> = (0..n).map(|i| ((i * 37) % 12_345) as i64 - 500).collect();
    let nulls = goose_vector::Bitmap::from_bools(&(0..n).map(|i| i % 13 != 0).collect::<Vec<_>>());
    let key = FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(vals),
        nulls: Some(nulls),
    };
    for narrow in [false, true] {
        assert_eq!(
            sketch_int_domain(&key, narrow, 4),
            sketch_int_domain(&key, narrow, 1),
            "narrow={narrow}"
        );
    }

    // Large Utf8 vector (> 65,536 rows) with NULLs and duplicates.
    let strs: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 11 == 0 {
                ScalarValue::Null(DataType::Utf8)
            } else {
                ScalarValue::Utf8(format!("k-{:05}", (i * 19) % 4_000))
            }
        })
        .collect();
    let utf8 = Vector::from_scalars(&DataType::Utf8, &strs)
        .unwrap()
        .to_flat();
    let FlatVector::Utf8 {
        views,
        buffers,
        nulls,
        ..
    } = &utf8
    else {
        unreachable!()
    };
    assert_eq!(
        sketch_utf8_domain(views, buffers, nulls.as_ref(), 4),
        sketch_utf8_domain(views, buffers, nulls.as_ref(), 1)
    );
}

#[test]
fn parallel_int_bloom_uses_range_blocks_for_uniform_keys_and_falls_back_on_skew() {
    // 1. Uniform 64K keys across [1, 4_000_000]: 16,384 blocks (128 KiB >= 32 KiB).
    let n = 64_000usize;
    let uniform_vals: Vec<i64> = (0..n).map(|i| 1 + (i as i64) * 60).collect();
    let uniform_key = FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(uniform_vals.clone()),
        nulls: None,
    };
    let bounds = (1_i64, *uniform_vals.last().unwrap());
    let serial_chunks = vec![IntKeyChunk::new(
        IntKeySource::Flat(&uniform_key),
        None,
        0..n,
    )];
    let chunk_sz = n / 4;
    let par_chunks: Vec<_> = (0..4)
        .map(|w| {
            IntKeyChunk::new(
                IntKeySource::Flat(&uniform_key),
                None,
                w * chunk_sz..(w + 1) * chunk_sz,
            )
        })
        .collect();
    let bf_ser = fill_int_bloom_chunks(&serial_chunks, bounds, false, n, false).unwrap();
    let bf_par = fill_int_bloom_chunks(&par_chunks, bounds, false, n, true).unwrap();
    assert_eq!(bf_ser, bf_par);
    assert!(bf_par.range_block().is_some());
    for &v in &uniform_vals {
        assert!(bf_par.might_contain_i64(v));
    }
    assert!(!bf_par.might_contain_i64(0));
    assert!(!bf_par.might_contain_i64(bounds.1 + 1));
    let fps: usize = (0..n)
        .filter(|&i| bf_par.might_contain_i64(2 + (i as i64) * 60))
        .count();
    assert!(fps < n * 2 / 100, "unexpected uniform FP count: {fps}/{n}");

    // 2. Skewed keys (64K keys packed in [0, 64K) plus one distant outlier at 1e9):
    // skew guard must reject range blocking and fall back to hashed blocks cleanly.
    let mut skewed_vals: Vec<i64> = (0..n as i64).collect();
    skewed_vals[n - 1] = 1_000_000_000;
    let skewed_key = FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(skewed_vals.clone()),
        nulls: None,
    };
    let skewed_chunks: Vec<_> = (0..4)
        .map(|w| {
            IntKeyChunk::new(
                IntKeySource::Flat(&skewed_key),
                None,
                w * chunk_sz..(w + 1) * chunk_sz,
            )
        })
        .collect();
    let bf_skew =
        fill_int_bloom_chunks(&skewed_chunks, (0, 1_000_000_000), false, n, true).unwrap();
    assert!(bf_skew.range_block().is_none());
    for &v in &skewed_vals {
        assert!(bf_skew.might_contain_i64(v));
    }
    let skew_fps: usize = (n as i64..(2 * n) as i64)
        .filter(|&v| bf_skew.might_contain_i64(v))
        .count();
    assert!(
        skew_fps < n * 2 / 100,
        "unexpected skewed FP count: {skew_fps}/{n}"
    );
}
