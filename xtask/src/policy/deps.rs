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
use std::collections::VecDeque;

use super::allowlists::LIBRARIES;
use crate::workspace::Package;

const FORBIDDEN_SHIPPING_FEATURES: [&str; 3] =
    ["bench-internals", "credential-test-fixtures", "test-utils"];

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
            "goose-test-utils",
            "goose-vector",
            "parking_lot",
            "serde",
            "serde_json",
        ]),
        "goose-cli" => Some(&[
            "annotate-snippets",
            "asyncband",
            "clap",
            "crossterm",
            "exn",
            "goose-control",
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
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
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sample",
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
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "parking_lot",
            "tikv-jemallocator",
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
            "goose-function",
            "goose-ir",
            "goose-vector",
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
            "anyhow",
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
            "datasketches",
            "exn",
            "fastant",
            "flate2",
            "futures-core",
            "goose-format",
            "goose-function",
            "goose-iceberg-catalog",
            "goose-iceberg-spec",
            "goose-iceberg-workspace",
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
            "roaring",
            "schemars",
            "serde",
            "serde_json",
            "snap",
            "tempfile",
            "tokio",
            "toml",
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
        "goose-parser" => Some(&["exn", "nom", "nom-rule", "stacksafe"]),
        "goose-sample" => Some(&["exn", "goose-ir", "goose-vector", "serde", "serde_json"]),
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
            "goose-exec",
            "goose-function",
            "goose-io",
            "goose-ir",
            "goose-sql",
            "goose-test-kit",
            "goose-vector",
            "stacksafe",
        ]),
        "goose-types" => Some(&["goose-common", "rkyv"]),
        "goose-value" => Some(&["goose-common", "goose-types", "goose-variant", "rkyv"]),
        "goose-variant" => Some(&["goose-common", "goose-types", "rkyv", "stacksafe"]),
        "goose-vector" => Some(&["exn", "goose-ir", "macroweave", "rkyv"]),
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
        "goose-common"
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
            "goose-io",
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
        // `goose-format` is pure in-memory encoding with no I/O or async runtime, so
        // `goose-exec` may depend on it directly while lower core crates keep it out.
        if package_name != "goose-exec" && normal.contains("goose-format") {
            return Err(format!(
                "{package_name} must not have normal dependency on goose-format"
            ));
        }
    }

    if package_name == "goose-io" {
        for forbidden in [
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
        ] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-io must not have normal dependency on {forbidden}"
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
        "goose-control" => &["goose-cli"],
        "goose-format" => &[
            "goose-io",
            "goose-parquet",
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
            "goose-format",
            "goose-parser",
            "goose-sql",
            "goose-optimizer",
            "goose-exec",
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
            if package_name == "goose-format"
                && matches!(io_only, "crc32fast" | "lz4_flex" | "zstd")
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

fn is_shipping_crate(package_name: &str) -> bool {
    LIBRARIES.contains(&package_name) || matches!(package_name, "goose-cli" | "goose-bench")
}

fn is_forbidden_shipping_feature_for_dep(dep_pkg: &str, feature: &str) -> bool {
    FORBIDDEN_SHIPPING_FEATURES.contains(&feature)
        || (dep_pkg == "goose-test-utils" && feature == "fuzz")
}

fn is_forbidden_shipping_feature(feature: &str) -> bool {
    match feature.split_once('/') {
        Some((raw_dep, sub)) => {
            let dep = raw_dep.trim_end_matches('?');
            FORBIDDEN_SHIPPING_FEATURES.contains(&sub) || dep == "goose-test-utils"
        }
        None => FORBIDDEN_SHIPPING_FEATURES.contains(&feature),
    }
}

struct ParsedNormalDep {
    alias: String,
    package: String,
    optional: bool,
    default_features: bool,
    features: Vec<String>,
}

struct ParsedManifest {
    features: BTreeMap<String, Vec<String>>,
    normal_deps: Vec<ParsedNormalDep>,
}

struct WorkspaceDepSpec {
    package: String,
    default_features: bool,
    features: Vec<String>,
}

fn parse_workspace_deps(root_source: &str) -> Result<BTreeMap<String, WorkspaceDepSpec>, String> {
    let manifest = root_source
        .parse::<toml::Table>()
        .map_err(|err| format!("Cargo.toml: {err}"))?;
    let mut specs = BTreeMap::new();
    let Some(ws_deps) = manifest
        .get("workspace")
        .and_then(toml::Value::as_table)
        .and_then(|w| w.get("dependencies"))
        .and_then(toml::Value::as_table)
    else {
        return Ok(specs);
    };
    for (name, spec) in ws_deps {
        let package = spec
            .get("package")
            .and_then(toml::Value::as_str)
            .unwrap_or(name)
            .to_owned();
        let default_features = spec
            .get("default-features")
            .and_then(toml::Value::as_bool)
            .unwrap_or(true);
        let features = spec
            .get("features")
            .and_then(toml::Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(toml::Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        specs.insert(
            name.clone(),
            WorkspaceDepSpec {
                package,
                default_features,
                features,
            },
        );
    }
    Ok(specs)
}

fn parse_member_manifest(
    source: &str,
    ws_deps: &BTreeMap<String, WorkspaceDepSpec>,
) -> Result<ParsedManifest, String> {
    let manifest = source
        .parse::<toml::Table>()
        .map_err(|err| err.to_string())?;
    let mut features = BTreeMap::new();
    if let Some(features_table) = manifest.get("features").and_then(toml::Value::as_table) {
        for (name, list) in features_table {
            let entries = list
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(toml::Value::as_str)
                        .map(str::to_owned)
                        .collect()
                })
                .unwrap_or_default();
            features.insert(name.clone(), entries);
        }
    }

    let mut normal_deps = Vec::new();
    let targets = manifest
        .get("target")
        .and_then(toml::Value::as_table)
        .into_iter()
        .flat_map(|targets| targets.values().filter_map(toml::Value::as_table));
    for table in std::iter::once(&manifest).chain(targets) {
        let Some(deps) = table.get("dependencies").and_then(toml::Value::as_table) else {
            continue;
        };
        for (dep_name, spec) in deps {
            let inherited = spec.get("workspace").and_then(toml::Value::as_bool) == Some(true);
            let ws_key = spec
                .get("package")
                .and_then(toml::Value::as_str)
                .unwrap_or(dep_name);
            let ws_spec = if inherited { ws_deps.get(ws_key) } else { None };
            let package = spec
                .get("package")
                .and_then(toml::Value::as_str)
                .map(str::to_owned)
                .or_else(|| ws_spec.map(|ws| ws.package.clone()))
                .unwrap_or_else(|| dep_name.clone());
            let optional = spec
                .get("optional")
                .and_then(toml::Value::as_bool)
                .unwrap_or(false);
            let default_features = match spec.get("default-features").and_then(toml::Value::as_bool)
            {
                Some(explicit) => explicit,
                None => ws_spec.map(|ws| ws.default_features).unwrap_or(true),
            };
            let mut dep_features = Vec::new();
            if let Some(ws) = ws_spec {
                dep_features.extend(ws.features.iter().cloned());
            }
            if let Some(arr) = spec.get("features").and_then(toml::Value::as_array) {
                dep_features.extend(
                    arr.iter()
                        .filter_map(toml::Value::as_str)
                        .map(str::to_owned),
                );
            }
            normal_deps.push(ParsedNormalDep {
                alias: dep_name.clone(),
                package,
                optional,
                default_features,
                features: dep_features,
            });
        }
    }

    Ok(ParsedManifest {
        features,
        normal_deps,
    })
}

/// Rejects libraries (`LIBRARIES`), `goose-cli`, and `goose-bench` that activate test-only
/// or benchmark-only features (`test-utils`, `bench-internals`, `credential-test-fixtures`)
/// in normal `[dependencies]` (including target-specific tables) or transitively reachable
/// from `[features].default`.
pub fn check_shipping_features(package_name: &str, source: &str) -> Result<(), String> {
    if !is_shipping_crate(package_name) {
        return Ok(());
    }
    check_workspace_shipping_features("", &[(package_name, source)])
}

struct ShippingSearch<'a> {
    root_crate: &'a str,
    manifests: &'a BTreeMap<&'a str, ParsedManifest>,
    queue: VecDeque<(&'a str, Option<&'a str>)>,
    seen: BTreeSet<(&'a str, Option<&'a str>)>,
    activated_deps: BTreeSet<(&'a str, &'a str)>,
    pending_weak: BTreeMap<(&'a str, &'a str), Vec<&'a str>>,
}

impl<'a> ShippingSearch<'a> {
    fn activate_dep(&mut self, owner: &'a str, dep: &'a ParsedNormalDep) -> Result<(), String> {
        for feature in &dep.features {
            if is_forbidden_shipping_feature(feature)
                || is_forbidden_shipping_feature_for_dep(&dep.package, feature)
            {
                return Err(format!(
                    "shipping crate {} must not enable forbidden feature {feature:?} on normal dependency {} (via {owner}); enable test/bench features only in [dev-dependencies] or behind an opt-in feature",
                    self.root_crate, dep.package
                ));
            }
            if let Some((&dep_pkg, _)) = self.manifests.get_key_value(dep.package.as_str())
                && self.seen.insert((dep_pkg, Some(feature.as_str())))
            {
                self.queue.push_back((dep_pkg, Some(feature.as_str())));
            }
        }
        if self.activated_deps.insert((owner, dep.alias.as_str())) {
            if dep.default_features
                && let Some((&dep_pkg, _)) = self.manifests.get_key_value(dep.package.as_str())
                && self.seen.insert((dep_pkg, None))
            {
                self.queue.push_back((dep_pkg, None));
            }
            if let Some(sub_feats) = self.pending_weak.remove(&(owner, dep.alias.as_str()))
                && let Some((&dep_pkg, _)) = self.manifests.get_key_value(dep.package.as_str())
            {
                for sub_feat in sub_feats {
                    if self.seen.insert((dep_pkg, Some(sub_feat))) {
                        self.queue.push_back((dep_pkg, Some(sub_feat)));
                    }
                }
            }
        }
        Ok(())
    }
}

/// Validates default-feature reachability across the full workspace dependency graph
/// (including inherited `[workspace.dependencies]` features and cross-crate default/normal
/// dependency edges) so no shipping crate can transitively pull in `test-utils`,
/// `bench-internals`, `credential-test-fixtures`, or `goose-test-utils/fuzz`.
pub fn check_workspace_shipping_features(
    root_source: &str,
    member_sources: &[(&str, &str)],
) -> Result<(), String> {
    let ws_deps = if root_source.is_empty() {
        BTreeMap::new()
    } else {
        parse_workspace_deps(root_source)?
    };
    let mut manifests = BTreeMap::new();
    for &(package_name, source) in member_sources {
        let parsed = parse_member_manifest(source, &ws_deps)
            .map_err(|err| format!("{package_name}: {err}"))?;
        manifests.insert(package_name, parsed);
    }

    for &root_crate in manifests.keys().filter(|name| is_shipping_crate(name)) {
        // Queue items: `(pkg_name, None)` activates the crate's non-optional normal deps
        // and `[features].default`; `(pkg_name, Some(feat))` activates one named feature.
        let mut search = ShippingSearch {
            root_crate,
            manifests: &manifests,
            queue: VecDeque::new(),
            seen: BTreeSet::new(),
            activated_deps: BTreeSet::new(),
            pending_weak: BTreeMap::new(),
        };
        search.seen.insert((root_crate, None));
        search.queue.push_back((root_crate, None));

        while let Some((pkg_name, active_feature)) = search.queue.pop_front() {
            let Some((&pkg_key, parsed)) = manifests.get_key_value(pkg_name) else {
                continue;
            };
            match active_feature {
                None => {
                    for dep in &parsed.normal_deps {
                        if !dep.optional {
                            search.activate_dep(pkg_key, dep)?;
                        }
                    }
                    if let Some((default_key, _)) = parsed.features.get_key_value("default")
                        && search.seen.insert((pkg_key, Some(default_key.as_str())))
                    {
                        search
                            .queue
                            .push_back((pkg_key, Some(default_key.as_str())));
                    }
                }
                Some(feature_name) => {
                    if is_forbidden_shipping_feature_for_dep(pkg_key, feature_name) {
                        return Err(format!(
                            "shipping crate {root_crate} must not transitively enable forbidden feature {feature_name:?} on {pkg_key}"
                        ));
                    }
                    let Some(entries) = parsed.features.get(feature_name) else {
                        continue;
                    };
                    for entry in entries {
                        if is_forbidden_shipping_feature(entry) {
                            return Err(format!(
                                "shipping crate {root_crate} must not enable {entry:?} transitively from default features (via {pkg_key}/{feature_name})"
                            ));
                        }
                        if let Some(alias) = entry.strip_prefix("dep:") {
                            for dep in parsed.normal_deps.iter().filter(|d| d.alias == alias) {
                                search.activate_dep(pkg_key, dep)?;
                            }
                            continue;
                        }
                        if let Some((raw_alias, sub_feat)) = entry.split_once('/') {
                            let weak = raw_alias.ends_with('?');
                            let alias = raw_alias.trim_end_matches('?');
                            for dep in parsed.normal_deps.iter().filter(|d| d.alias == alias) {
                                if is_forbidden_shipping_feature_for_dep(&dep.package, sub_feat) {
                                    return Err(format!(
                                        "shipping crate {root_crate} must not enable forbidden feature {sub_feat:?} on {} (via {pkg_key}/{feature_name})",
                                        dep.package
                                    ));
                                }
                                if !weak && dep.optional {
                                    search.activate_dep(pkg_key, dep)?;
                                }
                                if weak
                                    && dep.optional
                                    && !search
                                        .activated_deps
                                        .contains(&(pkg_key, dep.alias.as_str()))
                                {
                                    search
                                        .pending_weak
                                        .entry((pkg_key, dep.alias.as_str()))
                                        .or_default()
                                        .push(sub_feat);
                                } else if let Some((&dep_pkg, _)) =
                                    manifests.get_key_value(dep.package.as_str())
                                    && search.seen.insert((dep_pkg, Some(sub_feat)))
                                {
                                    search.queue.push_back((dep_pkg, Some(sub_feat)));
                                }
                            }
                            continue;
                        }
                        if let Some((next_feat, _)) = parsed.features.get_key_value(entry.as_str())
                            && search.seen.insert((pkg_key, Some(next_feat.as_str())))
                        {
                            search.queue.push_back((pkg_key, Some(next_feat.as_str())));
                            continue;
                        }
                        for dep in parsed
                            .normal_deps
                            .iter()
                            .filter(|d| d.optional && d.alias == entry.as_str())
                        {
                            search.activate_dep(pkg_key, dep)?;
                        }
                    }
                }
            }
        }
    }

    Ok(())
}

pub fn dependencies(package: &Package) -> Result<(), String> {
    let path = &package.manifest_path;
    let source = std::fs::read_to_string(path).map_err(|err| format!("{path}: {err}"))?;
    check_inheritance(&source).map_err(|err| format!("{path}: {err}"))?;
    check_shipping_features(&package.name, &source).map_err(|err| format!("{path}: {err}"))?;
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
            if is_forbidden_shipping_feature(feature)
                || is_forbidden_shipping_feature_for_dep(pkg, feature)
            {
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
    let pkg_refs: Vec<(&str, &str)> = member_sources
        .iter()
        .map(|(name, _, source)| (*name, source.as_str()))
        .collect();
    check_workspace_shipping_features(&root_source, &pkg_refs)
}
