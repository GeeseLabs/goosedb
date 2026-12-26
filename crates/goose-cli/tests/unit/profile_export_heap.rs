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

use api::profile::export::heap::*;
use goose_cli::test_utils as api;

#[test]
fn parses_heap_v2_and_builds_root_to_leaf_flamegraph() {
    let sample = "\
heap_v2/524288
  t*: 3: 3145728 [10: 10485760]
  t0: 3: 3145728 [10: 10485760]
@ 0x555555556200 0x555555556100
  t*: 2: 2097152 [5: 5242880]
  t0: 2: 2097152 [5: 5242880]
@ 0x555555556300 0x555555556100
  t*: 1: 1048576 [5: 5242880]
  t0: 1: 1048576 [5: 5242880]
@ 0x555555556400 0x555555556100
  t*: 0: 0 [1: 524288]

MAPPED_LIBRARIES:
555555554000-555555556000 r--p 00000000 08:01 123 /nonexistent/goose
555555556000-555555558000 r-xp 00002000 08:01 123 /nonexistent/goose
";
    let chart = flame_from_str(sample).unwrap();
    assert_eq!(chart.title, "Sampled heap stacks (peak in-use)");
    assert_eq!(chart.unit, "bytes");
    // Root frame combines both live stacks (`0x2100` offset from `0x555555554000` load bias),
    // with jemalloc geometric sampling unbiasing applied (`sample_period = 524288`).
    let expected_a = unbias_sampled_bytes(2, 2_097_152, Some(524_288));
    let expected_b = unbias_sampled_bytes(1, 1_048_576, Some(524_288));
    assert!(expected_a > 2_097_152 && expected_b > 1_048_576);
    assert_eq!(chart.extent, (expected_a + expected_b) as f64);
    assert_eq!(chart.lanes.len(), 2);
    assert_eq!(chart.lanes[0].bars.len(), 1);
    assert_eq!(chart.lanes[0].bars[0].label, "goose · 0x2100");
    assert_eq!(
        chart.lanes[0].bars[0].width,
        (expected_a + expected_b) as f64
    );
    // Leaf frame has the two live allocations (zero in-use stack omitted).
    assert_eq!(chart.lanes[1].bars.len(), 2);
    assert_eq!(chart.lanes[1].bars[0].label, "goose · 0x2200");
    assert_eq!(chart.lanes[1].bars[0].width, expected_a as f64);
    assert_eq!(chart.lanes[1].bars[1].label, "goose · 0x2300");
    assert_eq!(chart.lanes[1].bars[1].width, expected_b as f64);

    // Small allocations (64 KiB << 512 KiB sample period) are unbiased by ~8.5x.
    let small = unbias_sampled_bytes(10, 640 * 1024, Some(524_288));
    assert!(small > 5_000_000 && small < 6_000_000, "got {small}");
}

#[cfg(unix)]
#[test]
fn run_symbolizer_handles_large_input_without_pipe_deadlock_and_reaps_failures() {
    // >200 KiB of hex offsets exceeds the typical 64 KiB OS pipe buffer; staging stdin
    // through an anonymous tempfile prevents writer/reader pipe deadlock.
    let offsets: Vec<u64> = (0u64..20_000).map(|i| 0x1000 + i * 16).collect();
    let out = run_symbolizer("/bin/cat", &[], &offsets).expect("cat symbolizer output");
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines.len(), offsets.len());
    assert_eq!(lines.first().copied(), Some("0x1000"));
    assert_eq!(
        lines.last().copied(),
        Some(format!("0x{:x}", offsets[offsets.len() - 1]).as_str())
    );

    assert!(run_symbolizer("/bin/sh", &["-c", "exit 1"], &[0x1]).is_none());
}
