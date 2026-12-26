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

mod bench_diff;
mod policy;
mod workspace;

use std::collections::BTreeSet;
use std::env;
use std::process::Command;
use std::process::ExitCode;

fn run(program: &str, args: &[&str]) -> Result<(), String> {
    eprintln!("> {program} {}", args.join(" "));
    let status = Command::new(program)
        .args(args)
        .status()
        .map_err(|e| format!("{program}: {e}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("{program} exited with {status}"))
    }
}

fn lint(fix: bool) -> Result<(), String> {
    let mut clippy = vec!["clippy", "--workspace", "--all-targets", "--all-features"];
    if fix {
        clippy.extend(["--fix", "--allow-dirty", "--allow-staged", "--allow-no-vcs"]);
    }
    clippy.extend(["--", "-D", "warnings"]);
    run("cargo", &clippy)?;
    let mut fmt = vec!["+nightly", "fmt", "--all"];
    if !fix {
        fmt.extend(["--", "--check"]);
    }
    run("cargo", &fmt)?;
    run(
        "taplo",
        if fix {
            &["format"]
        } else {
            &["format", "--check"]
        },
    )?;
    run("typos", &[])?;
    run("hawkeye", &[if fix { "format" } else { "check" }])?;
    run(
        "cargo",
        &[
            "deny",
            "--all-features",
            "check",
            "advisories",
            "licenses",
            "bans",
            "sources",
        ],
    )?;
    policy::check()
}

// Cargo calls every external harness a test target. The it suites and the
// standalone storage, protocol and execution matrices exercise integration.
fn external_test_layer(name: &str) -> &'static str {
    match name {
        "unit" => "unit",
        "it"
        | "asof_join"
        | "bench_suite_tests"
        | "binder_and_typed_params_it"
        | "distributed_parity_tests"
        | "goose_db_corrupt_adversarial"
        | "goose_scan_ceiling"
        | "iceberg_dml"
        | "iceberg_dml_optimize_retry"
        | "iceberg_lineage_fastpath_it"
        | "iceberg_merge_dml"
        | "iceberg_time_travel_clone"
        | "iceberg_update_dml"
        | "o2_pruning_matrix"
        | "opendal_client"
        | "optimization_toggle_differential"
        | "optimizer_and_cte_tests"
        | "optimizer_failure_differential"
        | "physical_differential"
        | "recursive_cte"
        | "scale_longtail_invariants"
        | "spill_oracle"
        | "sql_differential_correctness" => "integration",
        _ => "behavior",
    }
}

fn test_layer(layer: &str, args: &[&str]) -> Result<(), String> {
    let mut cmd = vec!["test", "--workspace"];
    match layer {
        "unit" => cmd.extend(["--lib", "--bins"]),
        "behavior" | "integration" => {}
        _ => {
            return Err(format!(
                "Unknown test layer {layer:?}. Expected unit, behavior or integration."
            ));
        }
    }
    let workspace = workspace::metadata()?;
    let mut targets = BTreeSet::new();
    for target in workspace.packages.iter().flat_map(|pkg| &pkg.targets) {
        if !target.test {
            continue;
        }
        match target.kind.first().map(String::as_str) {
            Some("example") if layer == "unit" => {
                targets.insert(["--example", target.name.as_str()]);
            }
            Some("test") if external_test_layer(&target.name) == layer => {
                targets.insert(["--test", target.name.as_str()]);
            }
            _ => {}
        }
    }
    if !targets.iter().any(|[flag, _]| *flag == "--test") {
        return Err(format!("No external {layer} test targets found"));
    }
    cmd.extend(targets.into_iter().flatten());
    cmd.extend_from_slice(args);
    run("cargo", &cmd)
}

fn execute() -> Result<(), String> {
    env::set_current_dir(env!("CARGO_WORKSPACE_DIR")).map_err(|e| e.to_string())?;
    let args: Vec<String> = env::args().skip(1).collect();
    let args: Vec<_> = args.iter().map(String::as_str).collect();
    match args.as_slice() {
        ["check", rest @ ..] => {
            let mut cmd = vec!["check", "--workspace", "--all-targets"];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["test", "--layer"] => Err(USAGE.into()),
        ["test", "--layer", layer, rest @ ..] => test_layer(layer, rest),
        ["test", rest @ ..] => {
            let mut cmd = vec!["test", "--workspace"];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["lint"] => lint(false),
        ["lint", "--fix"] => lint(true),
        ["policy"] => policy::check(),
        ["tpchgen", rest @ ..] => {
            let mut cmd = vec![
                "run",
                "--release",
                "-p",
                "goose-io",
                "--example",
                "tpchgen",
                "--",
            ];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["bench-diff", rest @ ..] => bench_diff::run(rest).map_err(|e| e.to_string()),
        ["bench", rest @ ..] => {
            let mut cmd = vec![
                "run",
                "--release",
                "-p",
                "goose-bench",
                "--bin",
                "goose-bench",
                "--",
            ];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["trace-opt", rest @ ..] => {
            let mut cmd = vec![
                "run",
                "-p",
                "goose-dataframe",
                "--example",
                "trace-opt",
                "--",
            ];
            cmd.extend_from_slice(rest);
            run("cargo", &cmd)
        }
        ["-h" | "--help"] => {
            println!("{USAGE}");
            Ok(())
        }
        _ => Err(USAGE.into()),
    }
}

const USAGE: &str = "Usage: cargo x check [args...] | test [--layer unit|behavior|integration] [args...] | lint [--fix] | policy | bench [args...] | bench-diff [args...] | tpchgen [args...] | trace-opt [args...]";

fn main() -> ExitCode {
    match execute() {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("{e}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn external_harnesses_belong_to_one_layer() {
        for (target, expected) in [
            ("unit", "unit"),
            ("it", "integration"),
            ("bench_suite_tests", "integration"),
            ("behavior", "behavior"),
            ("custom_contract", "behavior"),
        ] {
            assert_eq!(super::external_test_layer(target), expected, "{target}");
        }
    }
}
