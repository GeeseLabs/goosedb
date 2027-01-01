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

use x::policy::deps::check_dev_dep_cycles;
use x::policy::deps::check_inheritance;
use x::policy::deps::check_normal_dependencies;
use x::policy::deps::check_resolved_shipping_tree;
use x::policy::deps::check_workspace_manifest_sources;
use x::policy::deps::expected_normal_dependencies;
use x::workspace::Dependency;
use x::workspace::Package;

fn pkg(name: &str, normal: &[&str], dev: &[&str]) -> Package {
    let mut dependencies = Vec::with_capacity(normal.len() + dev.len());
    for &dep in normal {
        dependencies.push(Dependency {
            name: dep.to_owned(),
            kind: None,
        });
    }
    for &dep in dev {
        dependencies.push(Dependency {
            name: dep.to_owned(),
            kind: Some("dev".to_owned()),
        });
    }
    Package {
        name: name.to_owned(),
        manifest_path: format!("crates/{name}/Cargo.toml"),
        targets: Vec::new(),
        dependencies,
    }
}

#[test]
fn members_inherit_all_dependency_kinds() {
    for kind in ["dependencies", "dev-dependencies", "build-dependencies"] {
        for prefix in ["", "target.'cfg(unix)'."] {
            let section = format!("[{prefix}{kind}]");
            check_inheritance(&format!(
                "{section}\na.workspace = true\nb = {{ workspace = true, features = ['extra'] }}"
            ))
            .unwrap();
            for spec in ["'1'", "{ version = '1' }", "{ path = '../local' }"] {
                let err = check_inheritance(&format!("{section}\na = {spec}")).unwrap_err();
                assert!(err.contains(kind) && err.contains("declare a "));
            }
        }
    }
}

#[test]
fn exact_normal_dependency_pinning_covers_all_crates_and_rejects_drift() {
    for name in [
        "goose-exec",
        "goose-distributed",
        "goose-parquet",
        "goose-io",
        "goose-lakehouse",
        "goose-cli",
        "goose-test-kit",
        "goose-test-utils",
        "goose-bench",
        "goose-test-s3",
        "x",
    ] {
        let allowed = expected_normal_dependencies(name)
            .unwrap_or_else(|| panic!("{name} must have an exact normal dependency allowlist"));
        let exact: BTreeSet<&str> = allowed.iter().copied().collect();
        check_normal_dependencies(name, &exact).unwrap();

        let mut extra = exact.clone();
        extra.insert("unexpected-crate");
        let err = check_normal_dependencies(name, &extra).unwrap_err();
        assert!(
            err.contains(name) && err.contains("unexpected-crate"),
            "{err}"
        );
    }

    let mut missing = expected_normal_dependencies("x")
        .unwrap()
        .iter()
        .copied()
        .collect::<BTreeSet<_>>();
    missing.remove("toml");
    let err = check_normal_dependencies("x", &missing).unwrap_err();
    assert!(
        err.contains("x requires normal direct dependencies"),
        "{err}"
    );

    let err = check_normal_dependencies("goose-unregistered", &BTreeSet::new()).unwrap_err();
    assert!(
        err.contains("goose-unregistered") && err.contains("no exact normal dependency allowlist"),
        "{err}"
    );

    let mut dist_with_format: BTreeSet<&str> = expected_normal_dependencies("goose-distributed")
        .unwrap()
        .iter()
        .copied()
        .collect();
    assert!(
        !dist_with_format.contains("goose-format"),
        "goose-distributed allowlist must not include goose-format"
    );
    dist_with_format.insert("goose-format");
    let err = check_normal_dependencies("goose-distributed", &dist_with_format).unwrap_err();
    assert!(err.contains("goose-distributed"), "{err}");

    let format_allowed = expected_normal_dependencies("goose-format").unwrap();
    assert!(
        format_allowed.iter().all(|dep| !dep.starts_with("goose-")),
        "goose-format must have zero internal goose-* dependencies: {format_allowed:?}"
    );
    for forbidden in ["goose-common", "goose-ir", "goose-vector", "goose-function"] {
        let mut with_internal: BTreeSet<&str> = format_allowed.iter().copied().collect();
        with_internal.insert(forbidden);
        let err = check_normal_dependencies("goose-format", &with_internal).unwrap_err();
        assert!(err.contains("goose-format"), "{err}");
    }

    let io_allowed = expected_normal_dependencies("goose-io").unwrap();
    for forbidden in [
        "goose-iceberg-catalog",
        "goose-iceberg-spec",
        "goose-iceberg-workspace",
        "goose-lakehouse",
        "roaring",
        "datasketches",
        "schemars",
        "toml",
    ] {
        assert!(
            !io_allowed.contains(&forbidden),
            "goose-io must not depend on {forbidden}"
        );
    }
    let lh_allowed = expected_normal_dependencies("goose-lakehouse").unwrap();
    for forbidden in [
        "goose-format",
        "opendal",
        "cache2",
        "arrow-ipc",
        "io-uring",
        "tokio",
    ] {
        assert!(
            !lh_allowed.contains(&forbidden),
            "goose-lakehouse must not depend on {forbidden}"
        );
    }
}

#[test]
fn dev_dep_cycle_ratchet_rejects_new_and_stale_cycles() {
    // a <-normal- b <-normal- c, and a -dev-> c forms a transitive cycle (a, c).
    // Self-dev-deps (a -dev-> a) and downward/acyclic dev-deps (c -dev-> b) are not cycles.
    let packages = vec![
        pkg("a", &[], &["a", "c"]),
        pkg("b", &["a"], &[]),
        pkg("c", &["b"], &["b"]),
        pkg("d", &[], &["external"]),
    ];

    check_dev_dep_cycles(&packages, &[("a", "c")]).unwrap();

    // New unreviewed cycle fails.
    let err = check_dev_dep_cycles(&packages, &[]).unwrap_err();
    assert!(
        err.contains("new workspace dev-dependency cycles") && err.contains("(\"a\", \"c\")"),
        "{err}"
    );

    // Stale allowlist entry fails once the cycle is gone.
    let err = check_dev_dep_cycles(&packages, &[("a", "c"), ("b", "c")]).unwrap_err();
    assert!(
        err.contains("no longer cyclic") && err.contains("(\"b\", \"c\")"),
        "{err}"
    );

    // Duplicate allowlist entries fail.
    let err = check_dev_dep_cycles(&packages, &[("a", "c"), ("a", "c")]).unwrap_err();
    assert!(err.contains("duplicate entry"), "{err}");
}

#[test]
fn workspace_manifest_rejects_unused_workspace_dependencies_and_chrono() {
    let root = r#"
[workspace.dependencies]
used-normal = "1"
used-dev = "1"
used-target-dev = "1"
used-build = "1"
dead-crate = "1"
"#;
    let member = r#"
[dependencies]
used-normal = { workspace = true }

[dev-dependencies]
used-dev.workspace = true

[target.'cfg(target_os = "linux")'.dev-dependencies]
used-target-dev = { workspace = true }

[build-dependencies]
used-build = { workspace = true }
"#;
    let err = check_workspace_manifest_sources(root, &[("crates/example/Cargo.toml", member)])
        .unwrap_err();
    assert!(
        err.contains("unused entries in [workspace.dependencies]") && err.contains("dead-crate"),
        "{err}"
    );

    let clean_root = r#"
[workspace.dependencies]
used-normal = "1"
used-dev = "1"
used-target-dev = "1"
used-build = "1"
"#;
    check_workspace_manifest_sources(clean_root, &[("crates/example/Cargo.toml", member)]).unwrap();

    let chrono_root = "[workspace.dependencies]\nchrono = '0.4'\n";
    let err = check_workspace_manifest_sources(chrono_root, &[]).unwrap_err();
    assert!(err.contains("chrono is forbidden"), "{err}");
}

#[test]
fn shipping_tree_forbids_test_and_bench_features_in_resolved_builds() {
    for feature in ["test-utils", "bench-internals", "credential-test-fixtures"] {
        let tree = format!(
            "goose-cli v0.1.0 (/work/goosedb/crates/goose-cli)|\n\
             goose-io feature \"{feature}\"|\n\
             goose-io v0.1.0 (/work/goosedb/crates/goose-io)|default,{feature}\n"
        );
        let err = check_resolved_shipping_tree(&tree, false).unwrap_err();
        assert!(err.contains("goose-io") && err.contains(feature), "{err}");
        let err = check_resolved_shipping_tree(&tree, true).unwrap_err();
        assert!(err.contains("goose-io") && err.contains(feature), "{err}");

        // Workspace root packages omit a `feature "..."` child line for their own default
        // features, and deduplicated package lines append `(*)`, so `{p}|{f}` must catch both.
        let root_default_tree =
            format!("goose-exec v0.1.0 (/work/goosedb/crates/goose-exec)|default,{feature} (*)\n");
        let err = check_resolved_shipping_tree(&root_default_tree, false).unwrap_err();
        assert!(err.contains("goose-exec") && err.contains(feature), "{err}");
    }

    let bench_fuzz_tree = "\
goose-bench v0.1.0 (/work/goosedb/crates/goose-bench)
goose-test-utils feature \"fuzz\"
goose-test-utils v0.1.0 (/work/goosedb/crates/goose-test-utils)
";
    let err = check_resolved_shipping_tree(bench_fuzz_tree, true).unwrap_err();
    assert!(
        err.contains("goose-test-utils") && err.contains("fuzz"),
        "{err}"
    );

    let cli_pulls_test_utils = "\
goose-cli v0.1.0 (/work/goosedb/crates/goose-cli)
goose-test-utils feature \"default\"
goose-test-utils v0.1.0 (/work/goosedb/crates/goose-test-utils)
";
    let err = check_resolved_shipping_tree(cli_pulls_test_utils, false).unwrap_err();
    assert!(err.contains("goose-test-utils"), "{err}");
    check_resolved_shipping_tree(cli_pulls_test_utils, true).unwrap();

    // Inherited [workspace.dependencies] must not enable forbidden shipping features.
    let ws_root_forbidden = r#"
[workspace.dependencies]
goose-exec = { path = "crates/goose-exec", features = ["test-utils"] }
"#;
    let member_inherited = "[dependencies]\ngoose-exec = { workspace = true }\n";
    let err = check_workspace_manifest_sources(
        ws_root_forbidden,
        &[("crates/goose-cli/Cargo.toml", member_inherited)],
    )
    .unwrap_err();
    assert!(err.contains("test-utils"), "{err}");

    let clean_tree = "\
goose-cli v0.1.0 (/work/goosedb/crates/goose-cli)
goose-io feature \"workspace-schema\"
goose-io feature \"default\" (command-line)
goose-io v0.1.0 (/work/goosedb/crates/goose-io)
";
    check_resolved_shipping_tree(clean_tree, false).unwrap();
}
