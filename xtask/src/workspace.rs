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

use serde::Deserialize;

#[derive(Deserialize)]
pub struct Metadata {
    pub packages: Vec<Package>,
}

#[derive(Deserialize)]
pub struct Package {
    pub name: String,
    pub manifest_path: String,
    pub targets: Vec<Target>,
    pub dependencies: Vec<Dependency>,
}

#[derive(Deserialize)]
pub struct Dependency {
    pub name: String,
    pub kind: Option<String>,
}

#[derive(Deserialize)]
pub struct Target {
    pub name: String,
    pub kind: Vec<String>,
    pub test: bool,
}

pub fn metadata() -> Result<Metadata, String> {
    let output = Command::new("cargo")
        .args([
            "metadata",
            "--format-version",
            "1",
            "--all-features",
            "--no-deps",
        ])
        .output()
        .map_err(|e| e.to_string())?;
    if !output.status.success() {
        return Err(String::from_utf8_lossy(&output.stderr).into_owned());
    }
    serde_json::from_slice(&output.stdout).map_err(|e| e.to_string())
}

// Cargo calls every external harness a test target. The it suites and the
// standalone storage, protocol and execution matrices exercise integration.
pub fn external_test_layer(name: &str) -> &'static str {
    match name {
        "unit" => "unit",
        "it"
        | "asof_join"
        | "bench_suite_tests"
        | "distributed_parity_tests"
        | "goose_db_corrupt_adversarial"
        | "goose_scan_ceiling"
        | "iceberg_dml"
        | "iceberg_dml_optimize_retry"
        | "iceberg_merge_dml"
        | "iceberg_time_travel_clone"
        | "iceberg_update_dml"
        | "o2_pruning_matrix"
        | "opendal_client"
        | "optimization_toggle_differential"
        | "optimizer_and_cte_tests"
        | "physical_differential"
        | "recursive_cte"
        | "scale_longtail_invariants"
        | "spill_oracle"
        | "sql_differential_correctness" => "integration",
        _ => "behavior",
    }
}
