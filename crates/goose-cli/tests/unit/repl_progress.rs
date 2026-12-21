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

use std::time::Duration;

use api::repl::progress::*;
use goose_cli::test_utils as api;
use goose_dataframe::ExecutionProgressSnapshot;

fn snapshot(bytes: u64, total: Option<u64>) -> ExecutionProgressSnapshot {
    let mut s = ExecutionProgressSnapshot::new("running".into());
    s.current_stage = 2;
    s.total_stages = 3;
    s.splits_done = 1;
    s.splits_total = 4;
    s.rows_scanned = bytes / 1_000;
    s.bytes_scanned = bytes;
    s.completed_scan_bytes = bytes / 100;
    s.planned_scan_bytes = total;
    s
}

#[test]
fn cold_pool_reports_capacity_instead_of_read_throughput() {
    let mut state = DisplayState::default();
    state.requested_workers = 2;
    let mut p = snapshot(0, None);
    p.phase = "provisioning".into();
    let line = state
        .line(Duration::from_secs(3), &p, false, false, 70)
        .unwrap();
    assert!(line.contains("provisioning 2 workers"), "{line}");
    p.phase = "queued".into();
    let line = state
        .line(Duration::from_secs(4), &p, false, false, 70)
        .unwrap();
    assert!(line.contains("waiting for worker slots"), "{line}");
}

#[test]
fn uses_storage_bytes_for_percent_and_last_second_of_decoded_output_for_rates() {
    let mut state = DisplayState::default();
    let total = Some(100_000);
    let line = |state: &mut DisplayState, ms, bytes, finished| {
        state.line(
            Duration::from_millis(ms),
            &snapshot(bytes, total),
            finished,
            false,
            120,
        )
    };
    assert!(line(&mut state, 2000, 2_000_000, false).is_none());
    let first = line(&mut state, 3000, 5_000_000, false).unwrap();
    assert!(
        first.contains("scan  50%")
            && first.contains("stage 2  ")
            && first.contains("3.00 MB/s")
            && first.contains("3.00k rows/s"),
        "{first}"
    );
    assert!(
        line(&mut state, 4000, 4_000_000, false)
            .unwrap()
            .contains("40%")
    );
    assert!(
        line(&mut state, 5000, 10_000_000, false)
            .unwrap()
            .contains("finishing")
    );
    assert!(
        line(&mut state, 5000, 10_000_000, true)
            .unwrap()
            .contains("avg 2.00 MB/s")
    );
}

#[test]
fn cpu_history_tracks_time_and_capacity_across_scan_stalls() {
    let mut window = CpuWindow::default();
    for i in 0..=18 {
        window.observe(CPU_STEP * i, Some((u64::from(i) * 1_000_000_000, 4)));
    }
    assert_eq!(window.dots(), "⣤".repeat(8));
    assert_eq!(window.reading().as_deref(), Some("2.0/4"));
    window.observe(CPU_STEP * 19, None);
    assert!(window.reading().unwrap().ends_with("—"));
    window.observe(CPU_STEP * 20, Some((30, 2)));
    window.observe(CPU_STEP * 21, Some((30, 2)));
    window.observe(CPU_STEP * 22, Some((30, 2)));
    assert_eq!(window.reading().as_deref(), Some("0.0/2"));
    window.observe(CPU_STEP * 43, Some((30, 2)));
    assert!(window.dots().trim().is_empty());
}

#[test]
fn finishing_starts_with_the_last_range_and_success_stops_the_pulse() {
    let mut state = DisplayState::default();
    let mut p = snapshot(9_990_000, Some(100_000));
    let first = state
        .line(Duration::from_secs(3), &p, false, true, 120)
        .unwrap();
    assert!(first.contains("99%") && !first.contains("finishing"));
    p.completed_scan_bytes = 100_000;
    let tail = state
        .line(Duration::from_secs(4), &p, false, true, 120)
        .unwrap();
    assert!(tail.contains("finishing") && !tail.contains("MB/s"));
    let done = state
        .line(Duration::from_secs(5), &p, true, true, 120)
        .unwrap();
    assert!(done.contains("✓") && done.contains("avg ") && !done.contains('%'));
    assert!(!done.contains("finishing"));
}

#[test]
fn narrow_terminals_drop_optional_fields_before_clipping() {
    let line = |width| {
        LineFields {
            position: " 0:12  scan  57%",
            stage: "stage 3",
            cpu: Some("cpu 6.4/8"),
            dots: None,
            speed: "86.7 MB/s",
            rows: Some("1.20M rows/s"),
        }
        .render(width, false, false)
    };
    assert!(line(120).contains("rows/s"));
    assert!(!line(55).contains("rows/s"));
    assert!(line(29).contains("cpu 6.4/8"));
    for w in 1..80 {
        assert!(line(w).chars().count() <= w);
    }
}

#[test]
fn only_finished_queries_show_the_final_stage_count() {
    let mut state = DisplayState::default();
    let mut p = snapshot(0, None);
    for (n, seconds) in [(1, 4), (2, 5)] {
        p.current_stage = n;
        p.total_stages = n;
        let line = state
            .line(Duration::from_secs(seconds), &p, false, false, 120)
            .unwrap();
        assert!(line.contains(&format!("stage {n}  ")));
        assert!(!line.contains(&format!("stage {n}/")));
    }
    assert!(
        state
            .line(Duration::from_secs(6), &p, true, false, 120)
            .unwrap()
            .contains("stage 2/2")
    );
}

#[test]
fn unknown_and_empty_inputs_show_counts_and_successful_average() {
    for total in [None, Some(0)] {
        let mut state = DisplayState::default();
        let final_line = state
            .line(
                Duration::from_secs(3),
                &snapshot(0, total),
                true,
                false,
                120,
            )
            .unwrap();
        assert_eq!(final_line, "✓  0:03  scanned 0 B  avg 0.00 MB/s  stage 2/3");
    }
}
