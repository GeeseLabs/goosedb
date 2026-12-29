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
use x::policy::deps::check_shipping_features;
use x::policy::deps::check_workspace_manifest_sources;
use x::policy::deps::check_workspace_shipping_features;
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
        "goose-parquet",
        "goose-io",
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
fn shipping_crates_forbid_test_and_bench_features_in_normal_deps() {
    for feature in ["test-utils", "bench-internals", "credential-test-fixtures"] {
        for crate_name in [
            "goose-io",
            "goose-dataframe",
            "goose-control",
            "goose-cli",
            "goose-bench",
        ] {
            let manifest = format!(
                "[dependencies]\ngoose-exec = {{ workspace = true, features = [\"{feature}\"] }}\n"
            );
            let err = check_shipping_features(crate_name, &manifest).unwrap_err();
            assert!(
                err.contains(crate_name) && err.contains(feature),
                "{crate_name} / {feature}: {err}"
            );

            let target_manifest = format!(
                "[target.'cfg(unix)'.dependencies]\ngoose-io = {{ workspace = true, features = [\"{feature}\"] }}\n"
            );
            let err = check_shipping_features(crate_name, &target_manifest).unwrap_err();
            assert!(
                err.contains(crate_name) && err.contains(feature),
                "target {crate_name} / {feature}: {err}"
            );

            let default_manifest = format!("[features]\ndefault = [\"goose-io/{feature}\"]\n");
            let err = check_shipping_features(crate_name, &default_manifest).unwrap_err();
            assert!(
                err.contains(crate_name) && err.contains(feature),
                "default {crate_name} / {feature}: {err}"
            );

            let transitive_default =
                format!("[features]\ndefault = [\"sim\"]\nsim = [\"goose-io/{feature}\"]\n");
            let err = check_shipping_features(crate_name, &transitive_default).unwrap_err();
            assert!(
                err.contains(crate_name) && err.contains(feature),
                "transitive default {crate_name} / {feature}: {err}"
            );
        }
    }

    let fuzz_dep =
        "[dependencies]\ngoose-test-utils = { workspace = true, features = [\"fuzz\"] }\n";
    let err = check_shipping_features("goose-cli", fuzz_dep).unwrap_err();
    assert!(err.contains("goose-cli") && err.contains("fuzz"), "{err}");

    let weak_fuzz_default = "[features]\ndefault = [\"goose-test-utils?/fuzz\"]\n";
    let err = check_shipping_features("goose-cli", weak_fuzz_default).unwrap_err();
    assert!(
        err.contains("goose-cli") && err.contains("goose-test-utils?/fuzz"),
        "{err}"
    );

    let renamed_fuzz = "[dependencies]\ntu = { package = \"goose-test-utils\", workspace = true, features = [\"fuzz\"] }\n";
    let err = check_shipping_features("goose-cli", renamed_fuzz).unwrap_err();
    assert!(err.contains("goose-cli") && err.contains("fuzz"), "{err}");

    // Inherited [workspace.dependencies] features must not smuggle forbidden features.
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
    let err =
        check_workspace_shipping_features(ws_root_forbidden, &[("goose-cli", member_inherited)])
            .unwrap_err();
    assert!(
        err.contains("goose-cli") && err.contains("test-utils"),
        "{err}"
    );

    // Cross-crate transitive default feature activation (e.g., goose-bench -> goose-test-utils).
    let bench_manifest = "[dependencies]\ngoose-test-utils = { workspace = true }\n";
    let bad_test_utils = "[features]\ndefault = [\"fuzz\"]\nfuzz = [\"goose-exec/test-utils\"]\n";
    let err = check_workspace_shipping_features(
        "",
        &[
            ("goose-bench", bench_manifest),
            ("goose-test-utils", bad_test_utils),
        ],
    )
    .unwrap_err();
    assert!(err.contains("goose-bench") && err.contains("fuzz"), "{err}");

    let clean_test_utils = "[features]\nfuzz = [\"goose-exec/test-utils\"]\n";
    check_workspace_shipping_features(
        "",
        &[
            ("goose-bench", bench_manifest),
            ("goose-test-utils", clean_test_utils),
        ],
    )
    .unwrap();

    // Opt-in features, [dev-dependencies], and test-only support crates remain permitted.
    let dev_and_opt_in = r#"
[features]
workspace-schema = ["dep:schemars"]
test-utils = ["goose-vector/test-utils"]

[dependencies]
goose-io = { workspace = true, features = ["workspace-schema"] }

[dev-dependencies]
goose-exec = { workspace = true, features = ["test-utils"] }
goose-io = { workspace = true, features = ["credential-test-fixtures", "test-utils"] }
"#;
    check_shipping_features("goose-cli", dev_and_opt_in).unwrap();
    check_shipping_features("goose-io", dev_and_opt_in).unwrap();
    check_shipping_features("goose-bench", dev_and_opt_in).unwrap();

    let non_shipping = r#"
[dependencies]
goose-io = { workspace = true, features = ["test-utils"] }
"#;
    check_shipping_features("goose-test-utils", non_shipping).unwrap();
}
