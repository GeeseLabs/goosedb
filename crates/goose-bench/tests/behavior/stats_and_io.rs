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

use std::path::Path;
use std::process::Command;

use goose_bench::stats::median_f64;
use goose_bench::stats::median_u64;
use goose_bench::stats::percentile_sorted;
use goose_bench::write_json_pretty;
use goose_test_utils::fixtures::TestDir;

#[test]
fn median_f64_handles_empty_odd_even_and_nan_without_panicking() {
    assert_eq!(median_f64(&[]).to_bits(), 0.0_f64.to_bits());
    assert_eq!(median_f64(&[9.0, 1.0, 5.0]).to_bits(), 5.0_f64.to_bits());
    // True median of [1.0, 2.0, 6.0, 10.0] is (2.0 + 6.0) / 2.0 = 4.0, not the upper element 6.0.
    assert_eq!(
        median_f64(&[10.0, 1.0, 6.0, 2.0]).to_bits(),
        4.0_f64.to_bits()
    );
    // NaN sorts last under f64::total_cmp instead of panicking in partial_cmp().unwrap().
    assert_eq!(
        median_f64(&[f64::NAN, 1.0, 3.0]).to_bits(),
        3.0_f64.to_bits()
    );
    assert!(median_f64(&[f64::NAN]).is_nan());
}

#[test]
fn median_u64_and_percentile_sorted_cover_boundaries() {
    assert_eq!(median_u64(&[]), 0);
    assert_eq!(median_u64(&[9, 1, 5]), 5);
    assert_eq!(median_u64(&[10, 1, 6, 2]), 4);
    assert_eq!(median_u64(&[u64::MAX, u64::MAX]), u64::MAX);

    assert_eq!(percentile_sorted(&[], 0.95).to_bits(), 0.0_f64.to_bits());
    assert_eq!(percentile_sorted(&[7.0], 0.95).to_bits(), 7.0_f64.to_bits());
    assert_eq!(
        percentile_sorted(&[1.0, 2.0, 3.0, 4.0, 5.0], 0.5).to_bits(),
        3.0_f64.to_bits()
    );
}

#[test]
fn write_json_pretty_handles_nested_and_bare_paths() {
    let dir = TestDir::new("bench-json-out");
    let nested = dir.path().join("a/b/report.json");
    write_json_pretty(&nested, &serde_json::json!({"ok": true})).unwrap();
    let body: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&nested).unwrap()).unwrap();
    assert_eq!(body["ok"], true);

    // Exercise a bare relative filename (parent() == Some("")) in an isolated working directory.
    let child_env = "GOOSE_BENCH_TEST_BARE_JSON";
    if goose_ir::GlobalContext::current()
        .env_var_os(child_env)
        .is_some()
    {
        write_json_pretty(Path::new("bare.json"), &serde_json::json!({"bare": 1})).unwrap();
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let status = Command::new(exe)
        .args([
            "--exact",
            "stats_and_io::write_json_pretty_handles_nested_and_bare_paths",
            "--test-threads=1",
        ])
        .current_dir(dir.path())
        .env(child_env, "1")
        .status()
        .unwrap();
    assert!(status.success());
    let bare: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.path().join("bare.json")).unwrap())
            .unwrap();
    assert_eq!(bare["bare"], 1);
}
