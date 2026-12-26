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

use std::collections::BTreeSet;

use crate::workspace::Package;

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

    let expected: Option<&[&str]> = match package.name.as_str() {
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
        "goose-sample" => Some(&["exn", "goose-ir", "goose-vector", "serde", "serde_json"]),
        "goose-common" => Some(&["hashcrew", "rkyv"]),
        "goose-types" => Some(&["goose-common", "rkyv"]),
        "goose-variant" => Some(&["goose-common", "goose-types", "rkyv", "stacksafe"]),
        "goose-value" => Some(&["goose-common", "goose-types", "goose-variant", "rkyv"]),
        "goose-ir" => Some(&[
            "goose-common",
            "goose-types",
            "goose-value",
            "goose-variant",
            "rkyv",
            "stacksafe",
        ]),
        "goose-vector" => Some(&["goose-ir", "exn", "macroweave", "rkyv"]),
        "goose-function" => Some(&[
            "base64",
            "goose-ir",
            "goose-vector",
            "hashcrew",
            "jiff",
            "exn",
            "macroweave",
            "regex",
            "stacksafe",
        ]),
        "goose-optimizer" => Some(&["goose-function", "goose-ir", "goose-vector", "stacksafe"]),
        "goose-parser" => Some(&["exn", "nom", "nom-rule", "stacksafe"]),
        "goose-sql" => Some(&[
            "goose-function",
            "goose-ir",
            "goose-parser",
            "exn",
            "stacksafe",
        ]),
        "goose-exec" => Some(&[
            "goose-function",
            "goose-ir",
            "goose-vector",
            "crossbeam-deque",
            "datasketches",
            "exn",
            "fastant",
            "parking_lot",
            "rkyv",
            "stacksafe",
        ]),
        "goose-dataframe" => Some(&[
            "goose-exec",
            "goose-function",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "exn",
            "parking_lot",
            "tikv-jemallocator",
        ]),
        "goosedb" => Some(&["exn", "goose-dataframe"]),
        "goose-control" => Some(&[
            "asyncband",
            "blake3",
            "goose-dataframe",
            "goose-exec",
            "goose-io",
            "goose-ir",
            "goose-optimizer",
            "goose-sample",
            "goose-sql",
            "goose-vector",
            "bytes",
            "exn",
            "fastant",
            "fastrace",
            "libc",
            "log",
            "parking_lot",
            "serde",
            "serde_json",
            "tokio",
        ]),
        _ => None,
    };
    if let Some(allowed) = expected
        && normal != allowed.iter().copied().collect()
    {
        return Err(format!(
            "{} requires normal direct dependencies {allowed:?}, found {normal:?}",
            package.name
        ));
    }

    if matches!(
        package.name.as_str(),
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
            "goose-format",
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
                    "{} must not have normal dependency on {forbidden}",
                    package.name
                ));
            }
        }
    }

    if package.name == "goose-io" {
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

    if package.name == "goose-dataframe" {
        for forbidden in ["goose-control", "goose-cli"] {
            if normal.contains(forbidden) {
                return Err(format!(
                    "goose-dataframe must not have normal dependency on {forbidden}"
                ));
            }
        }
    }

    let wall: &[&str] = match package.name.as_str() {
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
                "{} must not have normal dependency on {forbidden}",
                package.name
            ));
        }
    }

    if package.name != "goose-io" {
        for io_only in IO_ONLY {
            if package.name == "goose-format"
                && matches!(io_only, "crc32fast" | "lz4_flex" | "zstd")
            {
                continue;
            }
            if package.name == "goose-parquet" && matches!(io_only, "lz4_flex" | "snap" | "zstd") {
                continue;
            }
            if normal.contains(io_only) {
                return Err(format!("{} uses {io_only} outside goose-io", package.name));
            }
        }
    }

    Ok(())
}

pub fn check_workspace_manifest() -> Result<(), String> {
    let source =
        std::fs::read_to_string("Cargo.toml").map_err(|err| format!("Cargo.toml: {err}"))?;
    let manifest = source
        .parse::<toml::Table>()
        .map_err(|err| format!("Cargo.toml: {err}"))?;
    if manifest
        .get("workspace")
        .and_then(toml::Value::as_table)
        .and_then(|w| w.get("dependencies"))
        .and_then(toml::Value::as_table)
        .is_some_and(|deps| deps.contains_key("chrono"))
    {
        return Err(
            "Cargo.toml: chrono is forbidden in [workspace.dependencies]; use jiff or goose_ir temporal helpers instead"
                .to_string(),
        );
    }
    Ok(())
}
