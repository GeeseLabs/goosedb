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

use api::profile::*;
use goose_cli::test_utils as api;

#[test]
fn successful_capture_keeps_raw_paths_and_attempts_svg_when_html_fails() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path();
    fs::write(
        out.join("profile.json"),
        r#"{"pid":1,"query_id":"1-test","query_wall_ns":0,"groups":[]}"#,
    )
    .unwrap();
    fs::write(out.join("trace.json"), r#"{"traceEvents":[],"dropped":0}"#).unwrap();
    fs::write(out.join("cpu.json"), r#"{"libs":[],"threads":[]}"#).unwrap();
    fs::create_dir(out.join("profile.html")).unwrap();
    let mut log = Vec::new();
    finish_reports(out, true, true, &mut log).unwrap();
    let log = String::from_utf8(log).unwrap();
    for part in [
        "trace.json",
        "samply load",
        "cpu.json",
        "warning: could not export",
        "profile.html",
        "profile.svg",
    ] {
        assert!(log.contains(part), "{log}");
    }
    assert!(out.join("profile.svg").is_file());
}

#[test]
fn finish_reports_mentions_raw_perf_data_when_cpu_json_was_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path();
    fs::write(
        out.join("profile.json"),
        r#"{"pid":1,"query_id":"1-test","query_wall_ns":0,"groups":[]}"#,
    )
    .unwrap();
    fs::write(out.join("trace.json"), r#"{"traceEvents":[],"dropped":0}"#).unwrap();
    fs::write(out.join("cpu.data"), b"perfdata").unwrap();
    let mut log = Vec::new();
    finish_reports(out, true, false, &mut log).unwrap();
    let log = String::from_utf8(log).unwrap();
    assert!(log.contains("Raw perf data:"), "{log}");
    assert!(log.contains("cpu.data"), "{log}");
    assert!(!log.contains("samply load"), "{log}");
    assert!(out.join("profile.html").is_file());
    assert!(log.contains("HTML report:"), "{log}");
}

#[test]
fn finish_reports_distinguishes_html_and_svg_report_labels() {
    let dir = tempfile::tempdir().unwrap();
    let out = dir.path();
    fs::write(
        out.join("profile.json"),
        r#"{"pid":1,"query_id":"1-test","query_wall_ns":0,"groups":[]}"#,
    )
    .unwrap();
    fs::write(out.join("trace.json"), r#"{"traceEvents":[],"dropped":0}"#).unwrap();
    let mut log = Vec::new();
    finish_reports(out, true, true, &mut log).unwrap();
    let log = String::from_utf8(log).unwrap();
    assert!(log.contains("HTML report:"), "{log}");
    assert!(log.contains("SVG report:"), "{log}");
    assert!(!log.contains("Offline report:"), "{log}");
    assert!(log.contains("CPU flame graph: skipped"), "{log}");
    assert!(!log.contains("samply load"), "{log}");
}

#[test]
fn memory_sampler_drop_stops_and_joins_background_thread() {
    let ctx = goose_ir::GlobalContext::isolated()
        .env("GOOSE_PROFILE_MEMORY", "1")
        .env("GOOSE_PROFILE_MEMORY_INTERVAL_MS", "5")
        .build();
    let _guard = ctx.enter();
    let origin_ns = ctx.monotonic_ns();
    let sampler = api::profile::memory::Sampler::start(origin_ns)
        .unwrap()
        .expect("sampler enabled");
    let probe = sampler.thread_probe();
    assert!(probe.is_alive(), "sampler thread should be running");
    // Dropping without `finish()` must signal the condvar and join the sampler thread.
    drop(sampler);
    assert!(
        !probe.is_alive(),
        "sampler thread should be stopped and joined before Drop returns"
    );
}
