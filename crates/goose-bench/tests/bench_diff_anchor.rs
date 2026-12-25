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

use serde_json::Value;

fn run() -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_adaptive_bench"))
        .args(["--quick", "--json"])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let report: Value = serde_json::from_slice(&output.stdout).unwrap();
    let anchor = report["anchor_median_ns"].as_u64().unwrap();
    assert!(anchor > 0);
    let pmu = report["pmu_available"].as_bool().unwrap();
    let cases = report["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 32);
    for c in cases {
        let cost = c["anchor_normalized_cost"].as_f64().unwrap();
        assert!(cost.is_finite() && cost > 0.0);
        let expected = c["median_ns"].as_f64().unwrap() / anchor as f64;
        assert_eq!(cost.to_bits(), expected.to_bits());
        for key in [
            "owned_arena_pages",
            "pool_peak_bytes",
            "retained_output_bytes",
            "output_groups",
        ] {
            assert!(c["work"][key].is_u64());
        }
        if pmu {
            assert!(c["retired_instructions"].as_u64().unwrap() > 0);
            assert!(c["cache_misses"].is_u64() || c["cache_misses"].is_null());
        } else {
            assert_eq!(c.get("retired_instructions"), Some(&Value::Null));
            assert_eq!(c.get("cache_misses"), Some(&Value::Null));
        }
    }
    report
}

#[test]
fn repeatable_work_and_anchor() {
    let a = run();
    let b = run();
    assert_eq!(
        a["anchor_checksum"].as_u64().unwrap(),
        b["anchor_checksum"].as_u64().unwrap()
    );
    for (i, case) in a["cases"].as_array().unwrap().iter().enumerate() {
        let other = &b["cases"][i];
        for key in ["id", "regime", "rows", "work"] {
            assert_eq!(case[key], other[key]);
        }
    }
    // Compare the same low-cardinality, single-partition case on both runs.
    if a["pmu_available"] == true && b["pmu_available"] == true {
        let instructions = |r: &Value| r["cases"][0]["retired_instructions"].as_u64().unwrap();
        let (x, y) = (instructions(&a), instructions(&b));
        assert!(x.abs_diff(y) as f64 / (x as f64) < 0.01, "{x} vs {y}");
    }
}
