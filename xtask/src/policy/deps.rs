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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::process::Command;

use crate::workspace::Package;

const FORBIDDEN_SHIPPING_FEATURES: [&str; 3] =
    ["bench-internals", "credential-test-fixtures", "test-utils"];

const NON_SHIPPING_CRATES: [&str; 4] = ["goose-test-kit", "goose-test-s3", "goose-test-utils", "x"];

const IO_ONLY: [&str; 10] = [
    "arrow-ipc",
    "cache2",
    "crc32fast",
    "flate2",
    "lz4_flex",
    "opendal",
    "opendal-http-transport-reqwest",
    "roaring",
    "snap",
    "zstd",
];

// Cargo metadata already resolves inherited versions. Inspect the manifest to
// check where they were declared, including platform-specific dependencies.
pub fn check_inheritance(source: &str) -> Result<(), String> {
    let manifest = source
        .parse::<toml::Table>()
        .map_err(|err| err.to_string())?;
    let targets = manifest
        .get("target")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(|targets| targets.values().filter_map(toml::Value::as_table));
    for table in std::iter::once(&manifest).chain(targets) {
        for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
            let Some(deps) = table.get(kind).and_then(toml::Value::as_table) else {
                continue;
            };
            for (name, spec) in deps {
                if spec.get("workspace").and_then(toml::Value::as_bool) != Some(true) {
                    return Err(format!(
                        "declare {name} in [workspace.dependencies] and inherit it in [{kind}] with workspace = true"
                    ));
                }
            }
        }
    }
    Ok(())
}

/// Exact normal direct dependency allowlist for every workspace package.
///
/// `cargo metadata --no-deps` reports target-specific normal dependencies uniformly across
/// all host platforms, so platform-gated normal dependencies (`io-uring`, `libc`,
/// `tikv-jemalloc-sys`, `tikv-jemallocator`) belong in these lists.
pub fn expected_normal_dependencies(package_name: &str) -> Option<&'static [&'static str]> {
    match package_name {
        "goose-bench" => Some(&[
            "exn",
            "fastant",
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-session",
            "goose-test-utils",
            "goose-vector",
            "parking_lot",
            "serde",
            "serde_json",
        ]),
        "goose-buffer" => Some(&[]),
        "goose-cli" => Some(&[
            "annotate-snippets",
            "asyncband",
            "clap",
            "crossterm",
            "exn",
            "goose-control",
            "goose-dataframe",
            "goose-distributed",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-session",
            "goose-vector",
            "libc",
            "log",
            "logforth",
            "parking_lot",
            "ratatui",
            "reqwest",
            "serde",
            "serde_json",
            "tempfile",
            "tikv-jemalloc-sys",
            "tokio",
            "toml",
            "unicode-width",
        ]),
        "goose-common" => Some(&["hashcrew", "rkyv"]),
        "goose-control" => Some(&[
            "asyncband",
            "blake3",
            "bytes",
            "exn",
            "fastant",
            "goose-distributed",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-optimizer",
            "goose-sample",
            "goose-session",
            "goose-sql",
            "goose-vector",
            "libc",
            "log",
            "parking_lot",
            "serde",
            "serde_json",
            "tokio",
        ]),
        "goose-dataframe" => Some(&[
            "exn",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-session",
            "goose-sql",
            "goose-vector",
            "parking_lot",
            "tikv-jemallocator",
        ]),
        "goose-distributed" => Some(&[
            "exn",
            "fastant",
            "goose-exec",
            "goose-function",
            "goose-ir",
            "goose-vector",
            "lz4_flex",
            "parking_lot",
            "rkyv",
            "stacksafe",
        ]),
        "goose-exec" => Some(&[
            "crossbeam-deque",
            "datasketches",
            "exn",
            "fastant",
            "goose-function",
            "goose-ir",
            "goose-vector",
            "parking_lot",
            "rkyv",
            "stacksafe",
        ]),
        "goose-format" => Some(&[
            "bytes",
            "crc32fast",
            "exn",
            "hashcrew",
            "lz4_flex",
            "rkyv",
            "zstd",
        ]),
        "goose-function" => Some(&[
            "base64",
            "exn",
            "goose-ir",
            "goose-vector",
            "hashcrew",
            "jiff",
            "macroweave",
            "regex",
            "stacksafe",
        ]),
        "goose-io" => Some(&[
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "asyncband",
            "aws-lc-rs",
            "base64",
            "blake3",
            "bytes",
            "cache2",
            "crc32fast",
            "exn",
            "fastant",
            "flate2",
            "futures-core",
            "goose-format",
            "goose-function",
            "goose-ir",
            "goose-parquet",
            "goose-sample",
            "goose-vector",
            "http",
            "io-uring",
            "jiff",
            "libc",
            "log",
            "lz4_flex",
            "opendal",
            "opendal-http-transport-reqwest",
            "parking_lot",
            "parquet",
            "quick-xml",
            "reqsign-aliyun-oss",
            "reqsign-aws-v4",
            "reqsign-core",
            "reqwest",
            "serde",
            "serde_json",
            "snap",
            "tokio",
            "zstd",
        ]),
        "goose-ir" => Some(&[
            "goose-common",
            "goose-types",
            "goose-value",
            "goose-variant",
            "rkyv",
            "stacksafe",
        ]),
        "goose-lakehouse" => Some(&[
            "arrow-array",
            "arrow-buffer",
            "arrow-schema",
            "asyncband",
            "aws-lc-rs",
            "base64",
            "blake3",
            "bytes",
            "crc32fast",
            "datasketches",
            "exn",
            "fastant",
            "flate2",
            "goose-function",
            "goose-iceberg-catalog",
            "goose-iceberg-spec",
            "goose-iceberg-workspace",
            "goose-io",
            "goose-ir",
            "goose-parquet",
            "goose-sample",
            "goose-vector",
            "http",
            "jiff",
            "libc",
            "log",
            "lz4_flex",
            "parking_lot",
            "parquet",
            "quick-xml",
            "reqsign-aws-v4",
            "reqsign-core",
            "reqwest",
            "roaring",
            "schemars",
            "serde",
            "serde_json",
            "tempfile",
            "toml",
            "zstd",
        ]),
        "goose-optimizer" => Some(&["goose-function", "goose-ir", "stacksafe"]),
        "goose-parquet" => Some(&[
            "arrow-array",
            "arrow-schema",
            "bytes",
            "exn",
            "goose-function",
            "goose-ir",
            "goose-vector",
            "lz4_flex",
            "parking_lot",
            "parquet",
            "snap",
            "zstd",
        ]),
        "goose-parser" => Some(&["exn", "goose-common", "nom", "nom-rule", "stacksafe"]),
        "goose-sample" => Some(&["exn", "goose-ir", "goose-vector", "serde", "serde_json"]),
        "goose-session" => Some(&[
            "exn",
            "goose-distributed",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "parking_lot",
        ]),
        "goose-sql" => Some(&[
            "exn",
            "goose-function",
            "goose-ir",
            "goose-parser",
            "stacksafe",
        ]),
        "goose-test-kit" => Some(&["exn", "goose-ir", "goose-vector", "tempfile"]),
        "goose-test-s3" => Some(&[]),
        "goose-test-utils" => Some(&[
            "exn",
            "goose-dataframe",
            "goose-distributed",
            "goose-exec",
            "goose-function",
            "goose-io",
            "goose-ir",
            "goose-lakehouse",
            "goose-session",
            "goose-sql",
            "goose-test-kit",
            "goose-vector",
            "stacksafe",
        ]),
        "goose-types" => Some(&["goose-common", "rkyv"]),
        "goose-value" => Some(&["goose-common", "goose-types", "goose-variant", "rkyv"]),
        "goose-variant" => Some(&["goose-common", "goose-types", "rkyv", "stacksafe"]),
        "goose-vector" => Some(&["exn", "goose-buffer", "goose-ir", "macroweave", "rkyv"]),
        "goosedb" => Some(&["exn", "goose-dataframe"]),
        "x" => Some(&["serde", "serde_json", "toml"]),
        _ => None,
    }
}

pub fn check_normal_dependencies(
    package_name: &str,
    normal: &BTreeSet<&str>,
) -> Result<(), String> {
    let Some(allowed) = expected_normal_dependencies(package_name) else {
        return Err(format!(
            "{package_name} has no exact normal dependency allowlist in xtask/src/policy/deps.rs; add an explicit entry"
        ));
    };
    let expected: BTreeSet<&str> = allowed.iter().copied().collect();
    if normal != &expected {
        return Err(format!(
            "{package_name} requires normal direct dependencies {allowed:?}, found {normal:?}"
        ));
    }

    if matches!(
        package_name,
        "goose-buffer"
            | "goose-common"
            | "goose-types"
            | "goose-variant"
            | "goose-value"
            | "goose-ir"
            | "goose-vector"
            | "goose-function"
            | "goose-optimizer"
            | "goose-parser"
            | "goose-exec"
    ) {
        for forbidden in [
            "goose-distributed",
            "goose-format",
            "goose-io",
            "goose-lakehouse",
            "goose-parquet",
            "goose-sample",
            "tokio",
            "serde",
            "arrow-array",
            "arrow-buffer",
            "arrow-schema",
            "parquet",
        ]
        .into_iter()
        .chain(IO_ONLY)
        {
            if normal.contains(forbidden) {
                return Err(format!(
                    "{package_name} must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package_name == "goose-distributed" {
        for forbidden in [
            "goose-format",
            "goose-io",
            "goose-lakehouse",
            "goose-parquet",
            "goose-sample",
            "goose-session",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "tokio",
            "serde",
            "arrow-array",
            "arrow-buffer",
            "arrow-schema",
            "parquet",
        ]
        .into_iter()
        .chain(IO_ONLY.into_iter().filter(|&dep| dep != "lz4_flex"))
        {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-distributed must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package_name == "goose-io" {
        for forbidden in [
            "datasketches",
            "goose-iceberg-catalog",
            "goose-iceberg-spec",
            "goose-iceberg-workspace",
            "goose-lakehouse",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-distributed",
            "goose-session",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "roaring",
            "schemars",
            "toml",
        ] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-io must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package_name == "goose-lakehouse" {
        for forbidden in [
            "arrow-ipc",
            "cache2",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-distributed",
            "goose-session",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "io-uring",
            "opendal",
            "opendal-http-transport-reqwest",
            "snap",
            "tokio",
        ] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-lakehouse must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package_name == "goose-session" {
        for forbidden in ["goose-dataframe", "goose-control", "goose-cli"] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-session must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    if package_name == "goose-dataframe" {
        for forbidden in ["goose-control", "goose-cli"] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-dataframe must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    let wall: &[&str] = match package_name {
        "goose-control" => &["goose-cli", "goose-dataframe"],
        "goose-format" => &[
            "goose-common",
            "goose-types",
            "goose-variant",
            "goose-value",
            "goose-ir",
            "goose-vector",
            "goose-function",
            "goose-io",
            "goose-lakehouse",
            "goose-parquet",
            "goose-sample",
            "parquet",
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "flatbuffers",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-distributed",
            "goose-session",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "tokio",
            "opendal",
            "opendal-http-transport-reqwest",
            "cache2",
            "roaring",
            "snap",
            "flate2",
            "reqwest",
            "io-uring",
            "aws-lc-rs",
        ],
        "goose-parquet" => &[
            "goose-io",
            "goose-lakehouse",
            "goose-format",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-distributed",
            "goose-session",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "tokio",
            "reqwest",
            "io-uring",
            "flatbuffers",
            "iceberg",
            "aws-lc-rs",
        ],
        "goose-cli" => &[
            "goose-format",
            "goose-parquet",
            "goose-sample",
            "arrow-array",
            "arrow-buffer",
            "arrow-ipc",
            "arrow-schema",
            "parquet",
        ],
        _ => &[],
    };
    for forbidden in wall {
        if normal.contains(forbidden) {
            return Err(format!(
                "{package_name} must not have normal dependency on {forbidden}"
            ));
        }
    }

    if package_name != "goose-io" {
        for io_only in IO_ONLY {
            if package_name == "goose-distributed" && io_only == "lz4_flex" {
                continue;
            }
            if package_name == "goose-format"
                && matches!(io_only, "crc32fast" | "lz4_flex" | "zstd")
            {
                continue;
            }
            if package_name == "goose-lakehouse"
                && matches!(
                    io_only,
                    "crc32fast" | "flate2" | "lz4_flex" | "roaring" | "zstd"
                )
            {
                continue;
            }
            if package_name == "goose-parquet" && matches!(io_only, "lz4_flex" | "snap" | "zstd") {
                continue;
            }
            if normal.contains(io_only) {
                return Err(format!("{package_name} uses {io_only} outside goose-io"));
            }
        }
    }

    Ok(())
}

fn is_forbidden_shipping_feature_for_dep(dep_pkg: &str, feature: &str) -> bool {
    FORBIDDEN_SHIPPING_FEATURES.contains(&feature)
        || (dep_pkg == "goose-test-utils" && feature == "fuzz")
}

/// Checks `cargo tree -e features,normal --prefix none` output for shipping workspace builds.
///
/// Relying on Cargo's own resolver guarantees exact handling of workspace feature unification,
/// `default-features = false`, optional/weak dependency features, renamed packages, and
/// target-specific dependency tables.
pub fn check_resolved_shipping_tree(
    tree_output: &str,
    allow_test_utils_crate: bool,
) -> Result<(), String> {
    for raw_line in tree_output.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        let (node, features_part) = line.split_once('|').unwrap_or((line, ""));
        let Some((pkg, rest)) = node.trim().split_once(' ') else {
            continue;
        };
        if !allow_test_utils_crate && pkg == "goose-test-utils" {
            return Err(
                "shipping libraries and goose-cli must not depend on goose-test-utils in normal builds"
                    .to_string(),
            );
        }
        if let Some(after_feature) = rest.strip_prefix("feature \"")
            && let Some((feature, _)) = after_feature.split_once('"')
            && is_forbidden_shipping_feature_for_dep(pkg, feature)
        {
            return Err(format!(
                "shipping build must not activate forbidden feature {feature:?} on {pkg}; enable test/bench features only in [dev-dependencies] or behind an opt-in feature"
            ));
        }
        let features_part = features_part
            .trim()
            .strip_suffix("(*)")
            .unwrap_or(features_part)
            .trim();
        for feature in features_part
            .split(',')
            .map(str::trim)
            .filter(|f| !f.is_empty())
        {
            if is_forbidden_shipping_feature_for_dep(pkg, feature) {
                return Err(format!(
                    "shipping build must not activate forbidden feature {feature:?} on {pkg}; enable test/bench features only in [dev-dependencies] or behind an opt-in feature"
                ));
            }
        }
    }
    Ok(())
}

fn run_shipping_tree_check(excludes: &[&str], allow_test_utils_crate: bool) -> Result<(), String> {
    let mut cmd = Command::new("cargo");
    cmd.args(["tree", "--workspace"]);
    for pkg in excludes {
        cmd.args(["--exclude", pkg]);
    }
    cmd.args([
        "-e",
        "features,normal",
        "--locked",
        "--prefix",
        "none",
        "--format",
        "{p}|{f}",
    ]);
    let output = cmd.output().map_err(|err| format!("cargo tree: {err}"))?;
    if !output.status.success() {
        return Err(format!(
            "cargo tree failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    let stdout = String::from_utf8(output.stdout).map_err(|err| format!("cargo tree: {err}"))?;
    check_resolved_shipping_tree(&stdout, allow_test_utils_crate)
}

pub fn dependencies(package: &Package) -> Result<(), String> {
    let path = &package.manifest_path;
    let source = std::fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))?;
    check_inheritance(&source).map_err(|err| format!("{path}: {err}"))?;
    for dep in &package.dependencies {
        if dep.name == "chrono" {
            return Err(format!(
                "{} must not directly depend on chrono; use jiff or goose_ir temporal helpers instead",
                package.name
            ));
        }
    }

    // Only normal (non-dev, non-build) dependencies define runtime crate boundaries.
    // Cargo reports the package name even for renamed, optional, and target-specific dependencies.
    let normal: BTreeSet<_> = package
        .dependencies
        .iter()
        .filter(|d| d.kind.is_none())
        .map(|d| d.name.as_str())
        .collect();

    check_normal_dependencies(&package.name, &normal)
}

fn reaches_via_normal(
    start: &str,
    target: &str,
    normal_adj: &BTreeMap<&str, BTreeSet<&str>>,
) -> bool {
    let mut visited = BTreeSet::new();
    let mut stack = vec![start];
    while let Some(node) = stack.pop() {
        let Some(neighbors) = normal_adj.get(node) else {
            continue;
        };
        for &next in neighbors {
            if next == target {
                return true;
            }
            if visited.insert(next) {
                stack.push(next);
            }
        }
    }
    false
}

/// Checks every workspace dev-dependency cycle `(crate_a, crate_b)` where `crate_a`
/// dev-depends on `crate_b` (`crate_a != crate_b`) and `crate_b` transitively reaches
/// `crate_a` via normal workspace dependencies.
///
/// Enforces an exact shrinking ratchet against `allowlist`: both new cycles and stale
/// entries that are no longer cyclic return an error.
pub fn check_dev_dep_cycles(
    packages: &[Package],
    allowlist: &[(&str, &str)],
) -> Result<(), String> {
    let workspace_names: BTreeSet<&str> = packages.iter().map(|pkg| pkg.name.as_str()).collect();
    let mut normal_adj: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for pkg in packages {
        let deps = pkg
            .dependencies
            .iter()
            .filter(|d| d.kind.is_none())
            .map(|d| d.name.as_str())
            .filter(|name| workspace_names.contains(name))
            .collect();
        normal_adj.insert(pkg.name.as_str(), deps);
    }

    let mut found = BTreeSet::new();
    for pkg in packages {
        let crate_a = pkg.name.as_str();
        for dep in &pkg.dependencies {
            if dep.kind.as_deref() != Some("dev") {
                continue;
            }
            let crate_b = dep.name.as_str();
            if crate_a != crate_b
                && workspace_names.contains(crate_b)
                && reaches_via_normal(crate_b, crate_a, &normal_adj)
            {
                found.insert((crate_a, crate_b));
            }
        }
    }

    let mut allowed = BTreeSet::new();
    for &entry in allowlist {
        if !allowed.insert(entry) {
            return Err(format!(
                "DEV_DEP_CYCLE_ALLOWLIST in xtask/src/policy/allowlists.rs contains duplicate entry {entry:?}; remove the duplicate"
            ));
        }
    }

    let unexpected: Vec<_> = found.difference(&allowed).copied().collect();
    if !unexpected.is_empty() {
        return Err(format!(
            "new workspace dev-dependency cycles found: {unexpected:?} (crate_a dev-depends on crate_b while crate_b transitively reaches crate_a via normal dependencies; break the cycle instead of raising DEV_DEP_CYCLE_ALLOWLIST in xtask/src/policy/allowlists.rs)"
        ));
    }

    let stale: Vec<_> = allowed.difference(&found).copied().collect();
    if !stale.is_empty() {
        return Err(format!(
            "DEV_DEP_CYCLE_ALLOWLIST in xtask/src/policy/allowlists.rs contains entries that are no longer cyclic: {stale:?}; remove them to tighten the ratchet"
        ));
    }

    Ok(())
}

/// Validates root `[workspace.dependencies]` against all workspace member manifests:
/// rejects forbidden `chrono` and rejects any workspace dependency not inherited by at
/// least one member manifest (across normal, dev, build, and target-specific tables).
pub fn check_workspace_manifest_sources(
    root_source: &str,
    member_sources: &[(&str, &str)],
) -> Result<(), String> {
    let manifest = root_source
        .parse::<toml::Table>()
        .map_err(|err| format!("Cargo.toml: {err}"))?;
    let Some(ws_deps) = manifest
        .get("workspace")
        .and_then(toml::Value::as_table)
        .and_then(|w| w.get("dependencies"))
        .and_then(toml::Value::as_table)
    else {
        return Ok(());
    };
    if ws_deps.contains_key("chrono") {
        return Err(
            "Cargo.toml: chrono is forbidden in [workspace.dependencies]; use jiff or goose_ir temporal helpers instead"
                .to_string(),
        );
    }
    for (name, spec) in ws_deps {
        let pkg = spec
            .get("package")
            .and_then(toml::Value::as_str)
            .unwrap_or(name.as_str());
        let Some(features) = spec.get("features").and_then(toml::Value::as_array) else {
            continue;
        };
        for feature in features.iter().filter_map(toml::Value::as_str) {
            if is_forbidden_shipping_feature_for_dep(pkg, feature) {
                return Err(format!(
                    "Cargo.toml: [workspace.dependencies].{name} must not enable forbidden shipping feature {feature:?}; enable test/bench features only in member [dev-dependencies] or opt-in features"
                ));
            }
        }
    }

    let mut used = BTreeSet::new();
    for &(path, source) in member_sources {
        let member = source
            .parse::<toml::Table>()
            .map_err(|err| format!("{path}: {err}"))?;
        let targets = member
            .get("target")
            .and_then(toml::Value::as_table)
            .into_iter()
            .flat_map(|targets| targets.values().filter_map(toml::Value::as_table));
        for table in std::iter::once(&member).chain(targets) {
            for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
                let Some(deps) = table.get(kind).and_then(toml::Value::as_table) else {
                    continue;
                };
                for (name, spec) in deps {
                    if spec.get("workspace").and_then(toml::Value::as_bool) == Some(true) {
                        used.insert(name.clone());
                        if let Some(pkg) = spec.get("package").and_then(toml::Value::as_str) {
                            used.insert(pkg.to_owned());
                        }
                    }
                }
            }
        }
    }

    let unused: Vec<&str> = ws_deps
        .keys()
        .filter(|name| !used.contains(name.as_str()))
        .map(String::as_str)
        .collect();
    if !unused.is_empty() {
        return Err(format!(
            "Cargo.toml: unused entries in [workspace.dependencies]: {unused:?}; remove dead workspace dependencies"
        ));
    }

    Ok(())
}

pub fn check_workspace_manifest(packages: &[Package]) -> Result<(), String> {
    let root_source =
        std::fs::read_to_string("Cargo.toml").map_err(|err| format!("Cargo.toml: {err}"))?;
    let mut member_sources = Vec::with_capacity(packages.len());
    for pkg in packages {
        let path = pkg.manifest_path.as_str();
        let source = std::fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))?;
        member_sources.push((pkg.name.as_str(), path, source));
    }
    let path_refs: Vec<(&str, &str)> = member_sources
        .iter()
        .map(|(_, path, source)| (*path, source.as_str()))
        .collect();
    check_workspace_manifest_sources(&root_source, &path_refs)?;
    // Check shipping libraries + CLI (must not pull in `goose-test-utils` or any forbidden
    // feature), then check with `goose-bench` included (may pull `goose-test-utils` default
    // features, but must still never activate `test-utils`, `bench-internals`,
    // `credential-test-fixtures`, or `goose-test-utils/fuzz`).
    let mut shipping_excludes = Vec::with_capacity(NON_SHIPPING_CRATES.len() + 1);
    shipping_excludes.extend_from_slice(&NON_SHIPPING_CRATES);
    shipping_excludes.push("goose-bench");
    run_shipping_tree_check(&shipping_excludes, false)?;
    run_shipping_tree_check(&NON_SHIPPING_CRATES, true)
}
