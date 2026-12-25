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

use goose_vector::runtime_filter::*;

#[test]
fn missing_words_do_not_borrow_a_bit_from_the_next_occupied_word() {
    let plan = CompressedBitsetPlan::new(499999, 1400, 1400, 65536).unwrap();
    let keys = [64 + 3, 3 * 64 + 3, 4096 * 2 + 3];
    let set = plan.build(keys.into_iter()).unwrap();
    for offset in 0..=499999 {
        assert_eq!(set.might_contain_offset(offset), keys.contains(&offset));
    }
    assert!(set.might_contain_offset(u64::MAX));
}

#[test]
fn budget_precedes_allocation_and_extreme_spans_decline() {
    let plan = |span, budget| CompressedBitsetPlan::new(span, 1400, 1400, budget);
    assert!(plan(-1, usize::MAX).is_none());
    assert!(plan(i128::from(u64::MAX), usize::MAX).is_none());
    assert!(plan(64, usize::MAX).is_none());
    let bytes = plan(499999, usize::MAX).unwrap().max_bytes();
    assert!(plan(499999, bytes - 1).is_none());
    assert!(
        plan(499999, bytes)
            .unwrap()
            .build([u64::MAX].into_iter())
            .is_none()
    );
    let partial = ExactBitset::from(vec![1]);
    assert!(!RuntimeFilter::from_exact_i64_bitset("k", 0, 64, partial.clone(), 0.5).is_exact());
    assert!(partial.might_contain_offset(64));
    assert!(!partial.might_contain_offset(63));
}

#[test]
fn two_phase_directory_rejects_mismatched_lengths_and_matches_build() {
    let plan = CompressedBitsetPlan::new(499_999, 1_400, 1_400, 65_536).unwrap();
    let blocks = plan.blocks();
    assert!(plan.seal_present(vec![0; blocks - 1]).is_none());

    let plan = CompressedBitsetPlan::new(499_999, 1_400, 1_400, 65_536).unwrap();
    let mut overfull = vec![0u64; blocks];
    for b in overfull.iter_mut().take(25) {
        *b = u64::MAX; // 25 * 64 = 1600 > max_nonempty (1400)
    }
    assert!(plan.seal_present(overfull).is_none());

    let keys = [0u64, 63, 64 + 5, 4096 * 7 + 19, 499_999];
    let plan = CompressedBitsetPlan::new(499_999, 1_400, 1_400, 65_536).unwrap();
    let mut present = vec![0u64; blocks];
    for k in keys {
        let w = (k >> 6) as usize;
        present[w / 64] |= 1u64 << (w % 64);
    }
    let dir = plan.seal_present(present).unwrap();
    assert!(dir.word_rank(128).is_none());
    let expected_words = dir.nonempty_words();
    assert!(dir.finish(vec![0u64; expected_words + 1]).is_none());

    let plan = CompressedBitsetPlan::new(499_999, 1_400, 1_400, 65_536).unwrap();
    let mut present = vec![0u64; blocks];
    for k in keys {
        let w = (k >> 6) as usize;
        present[w / 64] |= 1u64 << (w % 64);
    }
    let dir = plan.seal_present(present).unwrap();
    let mut words = vec![0u64; dir.nonempty_words()];
    for k in keys {
        words[dir.word_rank(k).unwrap()] |= 1u64 << (k & 63);
    }
    let two_phase = dir.finish(words).unwrap();
    let single = CompressedBitsetPlan::new(499_999, 1_400, 1_400, 65_536)
        .unwrap()
        .build(keys.into_iter())
        .unwrap();
    assert_eq!(two_phase, single);
}
