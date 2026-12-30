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

use goose_ir::hash::hash_u64;
use goose_vector::runtime_filter::RangeBlock;
use goose_vector::runtime_filter::Sbbf256;
use goose_vector::*;
const RANGE_BLOCK_MIN_BLOCKS: usize = 4096;

#[test]
fn large_filters_keep_the_block_selector_independent_of_the_probes() {
    // With 262144 blocks, low-bit probes overlap the 18-bit block selector.
    // Insert even integer keys and probe the disjoint odd half of the same domain.
    const KEYS: u64 = 1_000_000;
    let mut blocks = vec![0u64; BloomFilter::block_count_for(KEYS as usize)];
    for key in 0..KEYS {
        BloomFilter::insert_block_hash(&mut blocks, hash_u64(2 * key));
    }
    let filter = BloomFilter::from_built_blocks(blocks, None);
    let mut false_positives = 0;
    for key in 0..KEYS {
        assert!(filter.might_contain_hash(hash_u64(2 * key)));
        false_positives += usize::from(filter.might_contain_hash(hash_u64(2 * key + 1)));
    }
    // A three-probe blocked filter at this load admits about one percent.
    assert!(
        false_positives < KEYS as usize * 15 / 1000,
        "{false_positives}"
    );
}

#[test]
fn range_block_maps_endpoints_and_extremes_within_bounds() {
    assert!(RangeBlock::try_new(0, 1_000_000, 1024).is_none());
    assert!(RangeBlock::try_new(100, 50, RANGE_BLOCK_MIN_BLOCKS).is_none());
    assert!(RangeBlock::try_new(0, 100, RANGE_BLOCK_MIN_BLOCKS).is_none());

    for (min, max, blocks) in [
        (1_i64, 600_000_000_i64, 1 << 21),
        (-1_000_000_i64, 1_000_000_i64, RANGE_BLOCK_MIN_BLOCKS),
        (i64::MIN, i64::MAX, 1 << 16),
    ] {
        let rb = RangeBlock::try_new(min, max, blocks).unwrap();
        let lo_idx = rb.block_index(min).unwrap();
        let hi_idx = rb.block_index(max).unwrap();
        assert_eq!(lo_idx, 0);
        assert!(hi_idx < blocks);
        assert!(hi_idx >= blocks - 2, "hi_idx={hi_idx} blocks={blocks}");
        let mid = min.midpoint(max);
        let mid_idx = rb.block_index(mid).unwrap();
        assert!(lo_idx <= mid_idx && mid_idx <= hi_idx);
        if min > i64::MIN {
            assert!(rb.block_index(min - 1).is_none());
        }
        if max < i64::MAX {
            assert!(rb.block_index(max + 1).is_none());
        }
    }
}

#[test]
fn range_blocks_healthy_accepts_uniform_and_rejects_skewed() {
    let uniform = vec![0x0000_0FFF_u64; RANGE_BLOCK_MIN_BLOCKS];
    assert!(BloomFilter::range_blocks_healthy(&uniform));

    let mut skewed = vec![0u64; RANGE_BLOCK_MIN_BLOCKS];
    skewed[0] = u64::MAX;
    skewed[RANGE_BLOCK_MIN_BLOCKS - 1] = 0x7;
    assert!(!BloomFilter::range_blocks_healthy(&skewed));
}

#[test]
fn split_blocks_require_complete_nonempty_storage() {
    for len in [0, 1, 31, 33, 63, 65] {
        assert!(Sbbf256::new(vec![0; len]).is_none());
    }
    let mut bytes = [0; 97];
    let mut filter = Sbbf256::new(&mut bytes[1..]).unwrap();
    for hash in [0, 1 << 63, u64::MAX] {
        assert!(!filter.might_contain(hash));
        filter.insert(hash);
        assert!(filter.might_contain(hash));
    }
    assert_eq!(bytes[0], 0);
}
