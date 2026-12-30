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

use super::*;

#[test]
fn shuffle_bucket_count_is_a_multiple_of_consumers() {
    let hash = Partitioning::Hash(vec![], 64);
    for (targets, want) in [
        (1, 64),
        (2, 64),
        (4, 64),
        (8, 64),
        (16, 64),
        (24, 72),
        (32, 64),
        (48, 96),
        (63, 63 * 2),
        (64, 64),
        (100, 100),
    ] {
        assert_eq!(shuffle_bucket_count(&hash, targets, 64), want, "{targets}");
    }
    assert_eq!(
        shuffle_bucket_count(&Partitioning::Hash(vec![], 1), 1, 64),
        1
    );
    assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 1, 64), 1);
    assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 0, 64), 1);
    assert_eq!(shuffle_bucket_count(&Partitioning::Broadcast, 24, 64), 72);
}

#[test]
fn adaptive_buckets_scale_for_wide_clusters_and_respect_overrides() {
    let hash = Partitioning::Hash(vec![], 64);
    for object_store in [false, true] {
        for (targets, buckets, want) in [
            (4, 64, 64),
            (8, 64, 64),
            (16, 64, 64),
            (17, 64, 68),
            (32, 64, 128),
            (64, 64, 256),
            (128, 64, 512),
            (256, 64, 512),
            (32, 32, 32),
            (64, 128, 128),
        ] {
            assert_eq!(
                shuffle_bucket_count_for_mode(&hash, targets, buckets, object_store),
                want,
                "object_store={object_store} targets={targets} buckets={buckets}"
            );
        }
    }
}

#[test]
fn object_store_coalesce_groups_scales_as_sqrt_n_with_cell_size_guard() {
    // Below min_producers or consumer threshold -> disabled.
    assert_eq!(
        object_store_coalesce_groups(8, 8, 1 << 20, 16, 4 << 20),
        None
    );
    assert_eq!(
        object_store_coalesce_groups(16, 2, 1 << 20, 16, 4 << 20),
        None
    );
    assert_eq!(
        object_store_coalesce_groups(16, 16, 1 << 20, 0, 4 << 20),
        None
    );
    // Standard wide clusters: 16 -> 4, 32 -> 6, 64 -> 8.
    assert_eq!(
        object_store_coalesce_groups(16, 16, 16 << 20, 16, 4 << 20),
        Some(4)
    );
    assert_eq!(
        object_store_coalesce_groups(32, 32, 64 << 20, 16, 4 << 20),
        Some(6)
    );
    assert_eq!(
        object_store_coalesce_groups(64, 64, 256 << 20, 16, 4 << 20),
        Some(8)
    );
    // Large cells (> 4 MiB average per producer-consumer cell) skip coalescing to avoid
    // doubling S3 bandwidth when range GETs are already large.
    let huge_bytes = 16u64 * 16 * (8 << 20);
    assert_eq!(
        object_store_coalesce_groups(16, 16, huge_bytes, 16, 4 << 20),
        None
    );
}
