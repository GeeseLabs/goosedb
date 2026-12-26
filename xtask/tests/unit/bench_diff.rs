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

use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use x::bench_diff::Case;
use x::bench_diff::Run;
use x::bench_diff::Work;
use x::bench_diff::collect_pairs;
use x::bench_diff::compare;
use x::bench_diff::write_json_report;

fn run_with(ns: u64, instructions: u64, pages: u64) -> Run {
    Run {
        pmu_available: true,
        anchor_checksum: 7,
        cases: vec![Case {
            id: "test".into(),
            regime: "low".into(),
            rows: 10,
            work: Work {
                owned_arena_pages: pages,
                pool_peak_bytes: 4096,
                output_groups: 1,
            },
            retired_instructions: Some(instructions),
            median_ns: ns,
            anchor_normalized_cost: ns as f64 / 100.0,
        }],
    }
}

#[test]
fn self_comparison_and_gate_boundaries() {
    for (ns, inst, pages, fail) in [
        (100, 100, 1, false),
        (105, 101, 1, false),
        (106, 100, 1, true),
        (100, 102, 1, true),
        (100, 100, 2, true),
    ] {
        let pairs = [100, 200].map(|base| {
            (
                run_with(base, 100, 1),
                run_with(base * ns / 100, inst, pages),
            )
        });
        let d = &compare(&pairs, 1.0, 5.0).unwrap()[0];
        assert_eq!(d.regression, fail);
        assert!((d.ratio_pct - (ns as f64 - 100.0)).abs() < 1e-12);
        assert_eq!(d.instructions_pct, Some(inst as f64 - 100.0));
    }
}

#[test]
fn pairs_before_median_without_pmu() {
    let mut pairs = [(100, 105), (500, 500), (200, 240)]
        .map(|(a, b)| (run_with(a, 100, 1), run_with(b, 200, 1)));
    pairs[0].0.pmu_available = false;
    let d = &compare(&pairs, 1.0, 5.0).unwrap()[0];
    assert_eq!(d.instructions_pct, None);
    assert!((d.ratio_pct - 5.0).abs() < 1e-12);
    assert!(!d.regression);
    pairs[1].1.cases.clear();
    assert!(compare(&pairs, 1.0, 5.0).is_err());
}

#[test]
fn abba_schedule_balances_run_order() {
    let order = std::cell::RefCell::new(Vec::new());
    let pairs = collect_pairs(
        4,
        || {
            let mut log = order.borrow_mut();
            log.push('A');
            Ok(log.len())
        },
        || {
            let mut log = order.borrow_mut();
            log.push('B');
            Ok(log.len())
        },
    )
    .unwrap();
    assert_eq!(
        *order.borrow(),
        vec!['A', 'B', 'B', 'A', 'A', 'B', 'B', 'A']
    );
    assert_eq!(pairs, vec![(1, 2), (4, 3), (5, 6), (8, 7)]);
}

#[test]
fn write_json_report_creates_nested_parents_and_handles_bare_relative_paths() {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "goose-xtask-bench-diff-{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir_all(&dir).unwrap();

    let payload = serde_json::json!({ "ok": true, "rounds": 4 });
    let nested = dir.join("nested").join("deep").join("report.json");
    write_json_report(&nested, &payload).unwrap();
    let read_back: serde_json::Value = serde_json::from_slice(&fs::read(&nested).unwrap()).unwrap();
    assert_eq!(read_back, payload);

    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "bench_diff::write_json_report_bare_relative_child",
            "--ignored",
        ])
        .current_dir(&dir)
        .status()
        .unwrap();
    assert!(status.success(), "bare relative report child failed");
    let bare_read: serde_json::Value =
        serde_json::from_slice(&fs::read(dir.join("report.json")).unwrap()).unwrap();
    assert_eq!(bare_read, payload);

    let _ = fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "invoked by write_json_report_creates_nested_parents_and_handles_bare_relative_paths"]
fn write_json_report_bare_relative_child() {
    let payload = serde_json::json!({ "ok": true, "rounds": 4 });
    write_json_report(Path::new("report.json"), &payload).unwrap();
}
