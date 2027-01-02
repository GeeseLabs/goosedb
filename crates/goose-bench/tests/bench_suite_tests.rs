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

//! Integration tests for the reproducible `goose-bench` 8-workload suite, deterministic dataset
//! caching, checksum verification, `--save-baseline`, and `--compare-baseline` regression gate.

use std::path::PathBuf;
use std::process::Command;
use std::process::Stdio;

use goose_bench::suite::BenchConfig;
use goose_bench::suite::BenchSuiteKind;
use goose_bench::suite::ComparisonVerdict;
use goose_bench::suite::DEFAULT_BENCH_SEED;
use goose_bench::suite::FloatCell;
use goose_bench::suite::compare_reports;
use goose_bench::suite::fast_paths::run_fast_path_matrix;
use goose_bench::suite::generate_or_load_dataset;
use goose_bench::suite::load_baseline;
use goose_bench::suite::run_benchmark;
use goose_bench::suite::save_baseline;
use goose_exec::FastPath;

fn temp_bench_dir(tag: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "goose_bench_test_{tag}_{}_{}",
        std::process::id(),
        goose_io::new_run_id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

#[test]
fn deterministic_dataset_manifest_caching_and_eight_workloads_verify_checksums() {
    assert_eq!(BenchConfig::default().threads, 1);
    let configured_host = goose_ir::GlobalContext::isolated().parallelism(6).build();
    assert_eq!(BenchConfig::for_host(&configured_host).threads, 6);

    let dir = temp_bench_dir("det_cache");
    let data_dir = dir.join("dataset");

    // 1. First call generates; second call with same (seed, rows, rg) reuses cached files.
    let ds1 = generate_or_load_dataset(&data_dir, DEFAULT_BENCH_SEED, 4_000, 512).unwrap();
    assert!(!ds1.cache_reused);
    assert!(ds1.total_bytes > 0);
    let ds2 = generate_or_load_dataset(&data_dir, DEFAULT_BENCH_SEED, 4_000, 512).unwrap();
    assert!(ds2.cache_reused);
    assert_eq!(ds1.total_bytes, ds2.total_bytes);

    // 2. Run all 8 workloads twice and verify typed answers and spill execution.
    let cfg = BenchConfig {
        seed: DEFAULT_BENCH_SEED,
        rows: 4_000,
        row_group_size: 512,
        threads: 8,
        warmup: 0,
        iterations: 2,
        data_dir: Some(data_dir),
        ..Default::default()
    };
    let (r1, reused1) = run_benchmark(&cfg).unwrap();
    let (r2, reused2) = run_benchmark(&cfg).unwrap();
    assert!(reused1 && reused2);
    assert_eq!(r1.workloads.len(), 8);
    assert_eq!(r2.workloads.len(), 8);

    for (w1, w2) in r1.workloads.iter().zip(r2.workloads.iter()) {
        assert_eq!(w1.name, w2.name);
        assert_eq!(w1.rows_out, w2.rows_out);
        assert_eq!(w1.exact_checksum, w2.exact_checksum, "{}", w1.name);
        assert!(w1.rows_out > 0, "workload {} produced 0 rows", w1.name);
    }

    for row in compare_reports(&r1, &r2, 15.0).rows {
        assert_ne!(row.verdict, ComparisonVerdict::ChecksumMismatch, "{row:?}");
    }

    let q1 = r1
        .workloads
        .iter()
        .find(|w| w.name == "q01_scan_filter_prune")
        .unwrap();
    assert!(
        q1.pruned_row_groups > 0,
        "q01_scan_filter_prune should prune Parquet row groups via ZoneMaps"
    );

    let q8 = r1
        .workloads
        .iter()
        .find(|w| w.name == "q08_external_lz4_spill")
        .unwrap();
    assert_eq!(q1.drivers, cfg.threads);
    assert_eq!(q8.drivers, 4);
    assert!(
        q8.spilled_bytes > 0,
        "q08_external_lz4_spill must exercise DiskSpillRuntime"
    );

    // 3. Baseline save/load + comparison pass, regression fail, and checksum mismatch fail.
    let base_path = dir.join("baseline.json");
    save_baseline(&base_path, &r1).unwrap();
    let loaded = load_baseline(&base_path).unwrap();

    // Exact match passes cleanly
    let ok_cmp = compare_reports(&loaded, &r1, 15.0);
    assert!(ok_cmp.passed);
    assert!(ok_cmp.checksum_enforced);

    let mut changed = r1.clone();
    changed.rows += 1;
    changed.threads += 1;
    changed.seed += 1;
    changed.row_group_size += 1;
    let report = compare_reports(&loaded, &changed, 15.0);
    assert!(!report.passed);
    assert_eq!(report.config_mismatches.len(), 4);
    let allowed = |base: &_, current: &_| {
        goose_bench::suite::compare_reports_with_options(base, current, 15.0, true).passed
    };
    assert!(allowed(&loaded, &changed));
    let mut partial = loaded.clone();
    partial.workloads.pop();
    assert!(!compare_reports(&partial, &r1, 15.0).passed);
    assert!(allowed(&partial, &r1));
    assert!(compare_reports(&r1, &partial, 15.0).has_hard_failure(false));
    let mut duplicate = r1.clone();
    duplicate.workloads.push(r1.workloads[0].clone());
    assert!(compare_reports(&r1, &duplicate, 15.0).has_hard_failure(true));
    for filter in ["", ", ", "q09_no_match"] {
        let invalid = BenchConfig {
            filter: Some(filter.into()),
            ..cfg.clone()
        };
        assert!(
            run_benchmark(&invalid)
                .unwrap_err()
                .to_string()
                .contains("No queries matched")
        );
    }
    let mut subset = loaded.clone();
    subset.retain_matching("q01, q03");
    assert_eq!(subset.workloads.len(), 2);
    assert!(compare_reports(&subset, &subset, 15.0).passed);

    // The simulated timing and noise are independent of CI runner load.
    let mut quiet = loaded.clone();
    quiet.workloads[0].median_ms = 100.0;
    quiet.workloads[0].mad_ms = 1.0;
    let mut regressed = quiet.clone();
    regressed.workloads[0].median_ms = 150.0;
    let reg_cmp = compare_reports(&quiet, &regressed, 15.0);
    assert!(!reg_cmp.passed);
    assert_eq!(reg_cmp.rows[0].verdict, ComparisonVerdict::Regression);

    // A changed exact fingerprint fails even when the current run is faster.
    let mut bad_hash = r1.clone();
    bad_hash.workloads[1].median_ms = loaded.workloads[1].median_ms * 0.5;
    bad_hash.workloads[1].exact_checksum = "0xdeadbeef00000000".to_owned();
    let hash_cmp = compare_reports(&loaded, &bad_hash, 15.0);
    assert!(!hash_cmp.passed);
    assert_eq!(
        hash_cmp.rows[1].verdict,
        ComparisonVerdict::ChecksumMismatch
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn bench_cli_save_and_compare_baseline_exit_codes() {
    let dir = temp_bench_dir("cli_gate");
    let data_dir = dir.join("data");
    let base_path = dir.join("baseline.json");
    let bin = env!("CARGO_BIN_EXE_goose-bench");

    // 1. Save a baseline with one bounded workload.
    let save_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--save-baseline",
            base_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        save_out.status.success(),
        "save-baseline failed: {}",
        String::from_utf8_lossy(&save_out.stderr)
    );
    assert!(base_path.exists());

    // The reporting job sends saved results to the same comparator. Allow
    // adjacent values in Q01's bounded SUM, but reject a different answer.
    let mut base = load_baseline(&base_path).unwrap();
    let FloatCell::Float64 { f64: sum } = base.workloads[0].float_values.as_ref().unwrap()[0]
    else {
        panic!("expected a Float64 SUM");
    };
    for (value, agrees) in [(sum.next_up(), true), (sum * 2.0, false)] {
        let mut current = base.clone();
        current.workloads[0].checksum = "0x0000000000000001".to_owned();
        current.workloads[0].float_values.as_mut().unwrap()[0] = FloatCell::Float64 { f64: value };
        assert_eq!(compare_reports(&base, &current, 15.0).passed, agrees);
        let mut child = Command::new(bin)
            .arg("--check-results")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        serde_json::to_writer(child.stdin.take().unwrap(), &[&base, &current]).unwrap();
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.success(), agrees);
        let changed: Vec<String> = serde_json::from_slice(&output.stdout).unwrap();
        let expected: Vec<_> = (!agrees)
            .then_some("q01_scan_filter_prune")
            .into_iter()
            .collect();
        assert_eq!(changed, expected);
    }

    // 2. Compare against generous threshold -> exits 0
    let pass_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--compare-baseline",
            base_path.to_str().unwrap(),
            "--max-regression-pct",
            "500",
        ])
        .output()
        .unwrap();
    assert!(
        pass_out.status.success(),
        "compare-baseline pass run failed: stdout={} stderr={}",
        String::from_utf8_lossy(&pass_out.stdout),
        String::from_utf8_lossy(&pass_out.stderr)
    );

    // 3. Rewrite baseline median to tiny 0.0001 ms so current run must fail with exit code 1
    base.workloads[0].median_ms = 0.0001;
    save_baseline(&base_path, &base).unwrap();

    let fail_out = Command::new(bin)
        .args([
            "--rows",
            "3000",
            "--row-group-size",
            "512",
            "--threads",
            "2",
            "--warmup",
            "0",
            "--iterations",
            "1",
            "--filter",
            "q01_scan_filter_prune",
            "--data-dir",
            data_dir.to_str().unwrap(),
            "--compare-baseline",
            base_path.to_str().unwrap(),
            "--max-regression-pct",
            "15",
        ])
        .output()
        .unwrap();
    assert_eq!(
        fail_out.status.code(),
        Some(1),
        "expected exit code 1 on regression, got {:?}",
        fail_out.status.code()
    );
    assert!(String::from_utf8_lossy(&fail_out.stdout).contains("REGRESSION"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn local_query_manifest_validates_input_identity_results_and_regression_limit() {
    use goose_bench::suite::DEFAULT_MAX_REGRESSION_PCT;
    let dir = temp_bench_dir("manifest");
    let ds = generate_or_load_dataset(&dir, DEFAULT_BENCH_SEED, 1024, 256).unwrap();
    let path = dir.join("suite.json");
    let mut suite = serde_json::json!({
        "dataset": "fixture-v1", "input_rows": 1024, "input_bytes": ds.total_bytes,
        "memory_limit_bytes": 64 << 20,
        "tables": {"events": {"format": "parquet", "files": ["fact_events.parquet"]}},
        "queries": {"all": "SELECT COUNT(*) FROM events"}
    });
    std::fs::write(&path, suite.to_string()).unwrap();
    let cfg = BenchConfig {
        query_suite: Some(path.clone()),
        threads: 1,
        iterations: 1,
        warmup: 0,
        ..Default::default()
    };
    let (mut base, _) = run_benchmark(&cfg).unwrap();
    assert_eq!(base.rows, 1024);
    assert_eq!(base.workloads[0].rows_out, 1);
    assert_eq!(base.workloads[0].name, "all");
    base.workloads[0].median_ms = 100.0;
    let mut current = base.clone();
    current.workloads[0].median_ms = 110.0;
    assert!(compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT).passed);
    current.workloads[0].median_ms = 110.001;
    assert!(!compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT).passed);
    let clear = compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT);
    assert!(clear.repeats_regression(&clear));
    current.workloads[0].mad_ms = 4.0;
    let noisy = compare_reports(&base, &current, DEFAULT_MAX_REGRESSION_PCT);
    assert_eq!(noisy.rows[0].verdict, ComparisonVerdict::WithinNoise);
    assert!(noisy.passed);
    assert!(!noisy.repeats_regression(&clear));
    current.workloads[0].rows_out += 1;
    assert!(compare_reports(&base, &current, 10.0).has_hard_failure(false));

    suite["tables"]["events"]["file_sizes"] = serde_json::json!({"fact_events.parquet":1});
    std::fs::write(&path, suite.to_string()).unwrap();
    assert!(run_benchmark(&cfg).is_err());
    suite["tables"]["events"]["file_sizes"]["fact_events.parquet"] =
        std::fs::metadata(dir.join("fact_events.parquet"))
            .unwrap()
            .len()
            .into();
    suite["dataset"] = "fixture-v2".into();
    std::fs::write(&path, suite.to_string()).unwrap();
    let (other, _) = run_benchmark(&cfg).unwrap();
    assert!(
        !compare_reports(&base, &other, 1000.0)
            .config_mismatches
            .is_empty()
    );
    assert!(
        run_benchmark(&BenchConfig {
            filter: Some("missing".into()),
            ..cfg
        })
        .is_err()
    );
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_query_manifest_declares_float_tolerances_explicitly() {
    let dir = temp_bench_dir("manifest_tolerance");
    let ds = generate_or_load_dataset(&dir, DEFAULT_BENCH_SEED, 1024, 256).unwrap();
    let path = dir.join("suite.json");
    let suite = |tolerances: serde_json::Value| {
        serde_json::json!({
            "dataset": "fixture-v1", "input_rows": 1024, "input_bytes": ds.total_bytes,
            "memory_limit_bytes": 64 << 20,
            "tables": {"events": {"format": "parquet", "files": ["fact_events.parquet"]}},
            "queries": {"numeric": "SELECT COUNT(*), SUM(LN(price)) FROM events"},
            "float_tolerances": tolerances,
        })
    };
    let cfg = BenchConfig {
        query_suite: Some(path.clone()),
        threads: 4,
        iterations: 2,
        warmup: 1,
        ..Default::default()
    };
    let justification = "parallel drivers add positive LN terms in arbitrary order";
    let valid = serde_json::json!({"numeric": {
        "columns": [1], "relative": 1e-9, "justification": justification,
    }});
    std::fs::write(&path, suite(valid).to_string()).unwrap();
    let (report, _) = run_benchmark(&cfg).unwrap();
    assert_eq!(report.workloads[0].rows_out, 1);
    for invalid in [
        // Unknown query, both bounds, no bound, a short justification, an out-of-range
        // relative bound, and a bound on the exact COUNT column.
        serde_json::json!({"other": {"columns": [1], "ulp": 4, "justification": justification}}),
        serde_json::json!({"numeric": {
            "columns": [1], "ulp": 4, "relative": 1e-9, "justification": justification,
        }}),
        serde_json::json!({"numeric": {"columns": [1], "justification": justification}}),
        serde_json::json!({"numeric": {"columns": [1], "ulp": 4, "justification": "order"}}),
        serde_json::json!({"numeric": {
            "columns": [1], "relative": 1.5, "justification": justification,
        }}),
        serde_json::json!({"numeric": {"columns": [0], "ulp": 4, "justification": justification}}),
    ] {
        std::fs::write(&path, suite(invalid.clone()).to_string()).unwrap();
        assert!(run_benchmark(&cfg).is_err(), "{invalid}");
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn local_query_manifest_runs_goose_format_and_verifies_file_size() {
    use std::sync::Arc;

    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::Schema;
    use goose_lakehouse::GooseFileWriter;
    use goose_lakehouse::GooseSortKey;
    use goose_lakehouse::GooseWriteOptions;
    use goose_vector::AlignedBuffer;
    use goose_vector::FlatVector;
    use goose_vector::RowVector;
    use goose_vector::Vector;

    let dir = temp_bench_dir("goose_manifest");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RowVector::new(
        Arc::clone(&schema),
        vec![
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[1, 2, 3, 4]),
                nulls: None,
            }),
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_slice(&[10, 20, 30, 40]),
                nulls: None,
            }),
        ],
    )
    .unwrap();
    let goose_path = dir.join("events.goose");
    let mut writer = GooseFileWriter::create_with_options(
        &goose_path,
        &schema,
        GooseWriteOptions::default(),
        &[GooseSortKey::asc("id")],
        goose_lakehouse::sink::SinkWriteMode::Overwrite,
    )
    .unwrap();
    writer.write_batch(&batch).unwrap();
    let summary = writer.finish().unwrap();

    let path = dir.join("suite.json");
    let mut suite = serde_json::json!({
        "dataset": "goose-fixture-v1",
        "input_rows": 4,
        "input_bytes": summary.file_bytes,
        "memory_limit_bytes": 64 << 20,
        "tables": {
            "events": {
                "format": "goose",
                "file": "events.goose",
                "table": "events",
                "file_size": summary.file_bytes
            }
        },
        "queries": {"sum_val": "SELECT SUM(val) FROM events WHERE id >= 2"}
    });
    std::fs::write(&path, suite.to_string()).unwrap();
    let cfg = BenchConfig {
        query_suite: Some(path.clone()),
        threads: 1,
        iterations: 1,
        warmup: 0,
        ..Default::default()
    };
    let (report, _) = run_benchmark(&cfg).unwrap();
    assert_eq!(report.rows, 4);
    assert_eq!(report.workloads.len(), 1);
    assert_eq!(report.workloads[0].rows_out, 1);

    suite["tables"]["events"]["file_size"] = serde_json::json!(1);
    std::fs::write(&path, suite.to_string()).unwrap();
    assert!(run_benchmark(&cfg).is_err());

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn blindspot_suite_executes_all_workloads_with_deterministic_checksums() {
    let dir = temp_bench_dir("blindspot_suite");
    let data_dir = dir.join("data");
    let cfg = BenchConfig {
        suite: BenchSuiteKind::Blindspot,
        seed: DEFAULT_BENCH_SEED,
        rows: 2_000,
        row_group_size: 512,
        threads: 2,
        warmup: 0,
        iterations: 1,
        data_dir: Some(data_dir),
        ..Default::default()
    };
    let (r1, reused1) = run_benchmark(&cfg).unwrap();
    let (r2, reused2) = run_benchmark(&cfg).unwrap();
    assert!(!reused1);
    assert!(reused2);
    assert_eq!(r1.suite_kind.as_deref(), Some("blindspot"));
    assert_eq!(r1.workloads.len(), 38);
    assert_eq!(r2.workloads.len(), 38);

    let cmp = compare_reports(&r1, &r2, 50.0);
    assert!(
        cmp.config_mismatches.is_empty(),
        "{:?}",
        cmp.config_mismatches
    );
    for row in &cmp.rows {
        assert_ne!(row.verdict, ComparisonVerdict::ChecksumMismatch, "{row:?}");
    }

    // Changing the probe path can change the reduction order for Z09's SUM.
    let matrix = run_fast_path_matrix(
        &BenchConfig {
            filter: Some("z09_".into()),
            threads: 1,
            ..cfg
        },
        [FastPath::JoinDirectLookup].into_iter().collect(),
    )
    .unwrap();
    assert_eq!(matrix.rows[0].queries.len(), 1);
    assert!(matrix.results_match());

    let base_path = dir.join("blindspot-base.json");
    save_baseline(&base_path, &r1).unwrap();
    let loaded = load_baseline(&base_path).unwrap();
    assert_eq!(loaded.suite_kind.as_deref(), Some("blindspot"));

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn fast_paths_suite_verifies_required_kernels_and_detects_dropped_paths() {
    assert_eq!(
        BenchSuiteKind::parse("fast-paths").unwrap(),
        BenchSuiteKind::FastPaths
    );
    let dir = temp_bench_dir("fast_paths_suite");
    let data_dir = dir.join("data");
    let cfg = BenchConfig {
        suite: BenchSuiteKind::FastPaths,
        seed: DEFAULT_BENCH_SEED,
        rows: 4_000,
        row_group_size: 512,
        threads: 2,
        warmup: 0,
        iterations: 1,
        data_dir: Some(data_dir),
        ..Default::default()
    };
    let (r1, reused1) = run_benchmark(&cfg).unwrap();
    let (r2, reused2) = run_benchmark(&cfg).unwrap();
    assert!(!reused1);
    assert!(reused2);
    assert_eq!(r1.suite_kind.as_deref(), Some("fast-paths"));
    assert_eq!(r1.workloads.len(), 10);
    assert_eq!(r2.workloads.len(), 10);
    for (w1, w2) in r1.workloads.iter().zip(r2.workloads.iter()) {
        assert_eq!(w1.name, w2.name);
        assert_eq!(w1.exact_checksum, w2.exact_checksum, "{}", w1.name);
        assert!(w1.rows_out > 0, "workload {} produced 0 rows", w1.name);
        assert!(
            w1.ns_per_row > 0.0,
            "workload {} missing ns_per_row",
            w1.name
        );
    }

    let cmp = compare_reports(&r1, &r2, 50.0);
    assert!(
        cmp.config_mismatches.is_empty(),
        "{:?}",
        cmp.config_mismatches
    );
    for row in &cmp.rows {
        assert_ne!(row.verdict, ComparisonVerdict::ChecksumMismatch, "{row:?}");
        assert_ne!(row.verdict, ComparisonVerdict::FastPathMissing, "{row:?}");
    }

    // Dropping any required fast path from a fast-paths baseline is a deterministic hard failure,
    // even if timing improves.
    let mut regressed = r1.clone();
    let idx = regressed
        .workloads
        .iter()
        .position(|w| !w.required_fast_paths.is_empty())
        .expect("fast-paths suite records required fast paths");
    regressed.workloads[idx].median_ms *= 0.5;
    regressed.workloads[idx].fast_paths.clear();
    let dropped = compare_reports(&r1, &regressed, 50.0);
    assert!(!dropped.passed);
    assert!(dropped.has_hard_failure(false));
    assert_eq!(
        dropped.rows[idx].verdict,
        ComparisonVerdict::FastPathMissing
    );

    // Incidental non-required fast-path differences (e.g. concurrent multi-driver opportunistic
    // hits alongside a required path) are recorded for visibility without failing the comparison.
    let mut base_with_incidental = r1.clone();
    let mut curr_without_incidental = r1.clone();
    let dict_idx = base_with_incidental
        .workloads
        .iter()
        .position(|w| w.name == "fp03_goose_dict_pair_agg")
        .expect("fp03 workload present");
    base_with_incidental.workloads[dict_idx]
        .fast_paths
        .push("agg-dictionary-pairs".to_owned());
    curr_without_incidental.workloads[dict_idx]
        .fast_paths
        .retain(|p| p != "agg-dictionary-pairs");
    let incidental_cmp = compare_reports(&base_with_incidental, &curr_without_incidental, 50.0);
    assert!(incidental_cmp.passed, "{incidental_cmp:?}");
    assert_ne!(
        incidental_cmp.rows[dict_idx].verdict,
        ComparisonVerdict::FastPathMissing
    );
    assert_eq!(
        incidental_cmp.rows[dict_idx]
            .incidental_fast_path_diff
            .as_deref(),
        Some("-agg-dictionary-pairs")
    );

    let _ = std::fs::remove_dir_all(&dir);
}
