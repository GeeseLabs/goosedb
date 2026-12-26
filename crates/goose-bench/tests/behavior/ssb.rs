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

use std::process::Command;

use goose_bench::ssb::shard_row_range;
use goose_test_utils::fixtures::TestDir;

#[test]
fn shard_ranges_cover_the_rows_once() {
    for (rows, shards) in [(19, 4), (4, 7), (600_000_000, 50)] {
        let bounds: Vec<_> = (0..shards)
            .map(|s| shard_row_range(s, shards, rows))
            .collect();
        assert_eq!(bounds[0].0, 0);
        assert_eq!(bounds.last().unwrap().1, rows);
        assert!(bounds.windows(2).all(|pair| pair[0].1 == pair[1].0));
        assert!(
            bounds
                .iter()
                .all(|(start, end)| (end - start).abs_diff(rows / shards) <= 1)
        );
    }
}

#[test]
fn interrupted_generation_is_not_reused() {
    let dir = TestDir::new("ssb-marker");
    std::fs::write(dir.path().join(".ssb-incomplete"), "").unwrap();
    let output = Command::new(env!("CARGO_BIN_EXE_ssb"))
        .args(["--gen-only", "--sf", "1", "--data-dir"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("is incomplete"), "{stderr}");
}
