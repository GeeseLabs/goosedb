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

use bytes::Bytes;
use goose_io::object_store::ByteRange;
use goose_lakehouse::test_utils::goose_db::scan::coalesce::*;

#[test]
fn coalescer_bridges_small_gaps_enforces_amplification_and_scatters_unsorted_overlaps() {
    let policy = CoalescePolicy::remote_object_store(1 << 20);
    // Unsorted, zero-length, duplicate, overlapping, and gap-separated spans.
    let spans = vec![
        (500_000, 0),
        (120_000, 32_768),
        (10_000, 32_768),
        (20_000, 32_768),    // overlaps with [10_000..42_768) -> [10_000..52_768)
        (120_000, 32_768),   // duplicate
        (5_000_000, 16_384), // > 1 MiB gap -> must split into 2nd physical range
    ];
    let plan = CoalescedReadPlan::build(&spans, policy).unwrap();
    assert_eq!(plan.physical_ranges().len(), 2);
    assert_eq!(plan.physical_ranges()[0].start, 10_000);
    assert_eq!(plan.physical_ranges()[0].len, 152_768 - 10_000);
    assert_eq!(plan.physical_ranges()[1].start, 5_000_000);
    assert_eq!(plan.physical_ranges()[1].len, 16_384);
    assert_eq!(
        plan.total_useful_bytes(),
        (52_768 - 10_000) + 32_768 + 16_384
    );

    // Synthesize backing bytes deterministically from file offset and verify scatter.
    let make_buf = |pr: &ByteRange| -> Bytes {
        let v: Vec<u8> = (0..pr.len)
            .map(|i| ((pr.start + i as u64) % 251) as u8)
            .collect();
        Bytes::from(v)
    };
    let fetched: Vec<Bytes> = plan.physical_ranges().iter().map(make_buf).collect();
    let scattered = plan.scatter(&fetched).unwrap();
    assert_eq!(scattered.len(), spans.len());
    for ((off, len), got) in spans.iter().zip(scattered.iter()) {
        assert_eq!(got.len(), *len);
        for (k, &b) in got.iter().enumerate() {
            assert_eq!(b, ((*off + k as u64) % 251) as u8);
        }
    }
}

#[test]
fn coalescer_respects_amplification_cap_above_free_floor_and_max_run_split() {
    let policy = CoalescePolicy {
        max_gap_bytes: 1 << 20,
        max_run_bytes: 1 << 20,
        max_amplification_num: 1,
        max_amplification_den: 2,
        free_gap_floor_bytes: 64 << 10,
    };
    // Two 32 KiB spans separated by 512 KiB (> 64 KiB free floor and > 50% of 64 KiB useful).
    let spans = vec![(0, 32 << 10), (544 << 10, 32 << 10)];
    let plan = CoalescedReadPlan::build(&spans, policy).unwrap();
    assert_eq!(plan.physical_ranges().len(), 2);

    // Two 600 KiB spans separated by 16 KiB: combined 1216 KiB > 1 MiB max_run_bytes -> splits.
    let big_spans = vec![(0, 600 << 10), (616 << 10, 600 << 10)];
    let big_plan = CoalescedReadPlan::build(&big_spans, policy).unwrap();
    assert_eq!(big_plan.physical_ranges().len(), 2);
}
