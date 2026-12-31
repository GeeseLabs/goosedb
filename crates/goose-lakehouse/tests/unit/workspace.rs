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
use std::path::Path;

use goose_lakehouse::workspace::TrustPosture::*;
use goose_lakehouse::workspace::WorkspaceFormat::*;
use goose_lakehouse::workspace::*;
use serde_json::Value;
use serde_json::json;
use tempfile::tempdir;

const WORKSPACE: &str = r#"version = 1

[defaults]
catalog = "lake"
read_only = true

[limits]
max_scan = "50 GiB"
timeout = "1000ms"

[auth.store]
type = "s3"
access_key_id = { env = "ID" }
secret_access_key = { file = "keys/secret" }
session_token = { literal = "private-token" }

[auth.ambient]
type = "aws_chain"
profile = "demo"

[auth.role]
type = "oidc_sts"
role_arn = "arn"
region = "us-east-1"

[auth.google]
type = "gcs"
credential_file = "keys/creds"

[auth.blob]
type = "azure"
account_name = "user"
sas_token = { literal = "private-sas" }

[auth.api]
type = "bearer"
token = { literal = "private-bearer" }

[auth.oauth]
type = "oauth2"
client_id = { literal = "private-id" }
client_secret = { env = "SECRET" }
token_url = "https://id.example/token"

[auth.pass]
type = "passthrough"

[catalogs.lake]
type = "iceberg_rest"
uri = "https://lake.example"
auth = "api"
limits = { max_scan = "512 MiB" }

[catalogs.local]
type = "directory"
uri = "data"

[catalogs.demo]
type = "sample"
dataset = "market"
sf = 0.5
seed = 22

[tables.events]
uri = ["a.csv", "b.csv"]
format = { type = "csv", delimiter = ",", header = false, compression = "gzip" }
description = "true"

[tables.parts]
uri = "s3://bucket/*"
auth = "store"
format = { type = "parquet", hive_partitioning = true }

[tables.texts]
uri = "data.tsv"
format = "tsv"

[tables.lines]
uri = "data.jsonl"
format = "jsonl"

[tables.rows]
uri = "records"
format = "avro"

[tables.snapshots]
uri = "log"
format = { type = "iceberg", snapshot_id = 12 }

[tables.db]
uri = "b.goose"
format = "goose"

[tables.custom]
uri = "some"
format = { type = "plugin", driver = "test", options = { nested = { k = "v" } } }

[views.report]
sql = '''
SELECT *
FROM events
'''
description = "example view"

[profiles.dev.auth.api]
token = { literal = "private-profile" }

[profiles.dev.views.report]
remove = true
"#;

fn parse(src: &str) -> WorkspaceSpec {
    parse_str(src, Toml).unwrap()
}

#[test]
fn all_codecs_preserve_resources_and_scalar_types() {
    let spec = parse(WORKSPACE);
    assert_eq!(spec.limits.max_scan_bytes, Some(50 << 30));
    assert_eq!(spec.views["report"].sql, "SELECT *\nFROM events\n");
    assert_eq!(
        spec.views["report"].description.as_deref(),
        Some("example view")
    );
    assert!(spec.tables["events"].read_only);
    assert_eq!(spec.tables["events"].description.as_deref(), Some("true"));
    assert_eq!(spec.defaults.catalog.as_deref(), Some("lake"));
    spec.validate(TrustedHost).unwrap();
    for format in [Toml, Json] {
        let text = to_string(&spec, format).unwrap();
        assert_eq!(parse_str(&text, format).unwrap(), spec, "{format:?}");
    }
}

#[test]
fn tagged_secret_maps_and_normalized_bytes_have_a_single_digest() {
    let toml = r#"version = 1
[auth.key]
type = "bearer"
token = {env = "TOKEN"}
[limits]
max_scan = "512 MiB"
"#;
    let json = r#"{"version":1,"auth":{"key":{"token":{"env":"TOKEN"},"type":"bearer"}},"limits":{"max_scan":"512MiB"}}"#;
    let json_bytes = r#"{"version":1,"auth":{"key":{"token":{"env":"TOKEN"},"type":"bearer"}},"limits":{"max_scan":536870912}}"#;
    let spec = parse(toml);
    for (text, format) in [(json, Json), (json_bytes, Json)] {
        let other = parse_str(text, format).unwrap();
        assert_eq!(spec, other);
        assert_eq!(spec.canonical_digest(), other.canonical_digest());
    }
    assert_eq!(spec.canonical_digest().len(), 64);
    assert_ne!(
        spec.canonical_digest(),
        parse(&toml.replace("TOKEN", "KEY")).canonical_digest()
    );
}

#[test]
fn rejects_unknown_keys_versions_and_invalid_values() {
    for key in [
        "tenant",
        "tenant_id",
        "tenant_weight",
        "threads",
        "memory_limit",
        "scratch_dir",
        "cache_other",
        "timezone",
        "stage_execution_mode",
    ] {
        assert!(
            parse_str(&format!("version = 1\n[defaults]\n{key} = \"x\"\n"), Toml).is_err(),
            "defaults.{key}"
        );
        assert!(
            parse_str(
                &format!("version = 1\n[profiles.dev.defaults]\n{key} = \"x\"\n"),
                Toml
            )
            .is_err(),
            "profiles.dev.defaults.{key}"
        );
    }
    for key in [
        "max_inflight_reads",
        "max_cell_input_rows",
        "max_cell_input",
        "max_recursion_depth",
    ] {
        assert!(
            parse_str(&format!("version = 1\n[limits]\n{key} = 4\n"), Toml).is_err(),
            "limits.{key}"
        );
        assert!(
            parse_str(
                &format!("version = 1\n[profiles.dev.limits]\n{key} = 4\n"),
                Toml
            )
            .is_err(),
            "profiles.dev.limits.{key}"
        );
        assert!(
            parse_str(
                &format!("version = 1\n[catalogs.c]\ntype = \"directory\"\nuri = \"p\"\nlimits = {{ {key} = 4 }}\n"),
                Toml
            )
            .is_err(),
            "catalogs.c.limits.{key}"
        );
    }
    for src in ["version = 2", "version = 3", r#"{"version": null}"#] {
        assert!(
            WorkspaceSpec::parse(src)
                .unwrap_err()
                .message
                .contains("version 1")
        );
    }
    for body in [
        "[limits]\nmax_scan = \"18446744073709551615 GiB\"",
        "[defaults]\nuse = \"x\"",
        "[defaults]\ndatabase = \"y\"",
        "[auth.k]\ntype = \"aws_chain\"\nsources = []",
        "[auth.k]\ntype = \"bearer\"\ntoken = { file = \"x\", env = \"X\" }",
        "[catalogs.s]\ntype = \"sample\"\ndataset = \"imaginary\"",
        "[tables.t]\nuri = \"p\"\nformat = { type = \"auto\", typo = 0 }",
        "[profiles.p]\nprofiles = {}",
        "[profiles.p.tables.t]\nremove = true\nuri = \"x\"",
    ] {
        assert!(
            parse_str(&format!("version = 1\n{body}\n"), Toml).is_err(),
            "{body}"
        );
    }
    for body in [
        "[limits]\ntimeout = \"0ms\"",
        "[tables.t]\nuri = \"p\"\nlimits = { max_scan = 0 }",
        "[catalogs.c]\ntype = \"directory\"\nuri = \"p\"\nlimits = { max_scan = 0 }",
        "[tables.t]\nuri = \"p\"\nauth = \"missing\"",
        "[tables.t]\nuri = []",
        "[catalogs.c]\ntype = \"directory\"\nuri = \"a\"\nauth = \"missing\"",
        "[views.\"\"]\nsql = \"select 1\"",
        "[catalogs.s]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = -1.0",
    ] {
        assert!(
            parse(&format!("version = 1\n{body}\n"))
                .validate(TrustedHost)
                .is_err(),
            "{body}"
        );
    }
}

#[test]
fn discovery_and_file_format_enforce_toml_only() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    assert_eq!(discover_in_dir(root).unwrap(), None);

    // Non-TOML files are ignored by discovery and rejected by from_path / load_from_path.
    for ignored in ["Goosefile.yaml", "Goosefile.yml", "Goosefile.json"] {
        let p = root.join(ignored);
        fs::write(&p, r#"{"version": 1}"#).unwrap();
        let err = WorkspaceFormat::from_path(&p).unwrap_err();
        assert!(err.message.contains("Goosefile.toml"), "{ignored}: {err}");
        assert!(
            load_from_path(&p, None, TrustedHost)
                .unwrap_err()
                .message
                .contains("Goosefile.toml"),
            "{ignored}"
        );
    }
    assert_eq!(discover_in_dir(root).unwrap(), None);
    assert!(
        WorkspaceFormat::from_path(root.join("workspace.txt"))
            .unwrap_err()
            .message
            .contains("Goosefile.toml")
    );

    // Extensionless Goosefile is always TOML (even before it exists on disk) and rejects YAML/JSON.
    let bare = root.join("Goosefile");
    assert_eq!(WorkspaceFormat::from_path(&bare).unwrap(), Toml);
    assert_eq!(
        WorkspaceFormat::from_path(root.join("CUSTOM.TOML")).unwrap(),
        Toml
    );
    fs::write(&bare, " # hi\nversion = 1\n").unwrap();
    assert_eq!(discover_in_dir(root).unwrap().unwrap(), bare);
    load_from_path(&bare, None, TrustedHost).unwrap();

    for non_toml in ["version: 1\n", r#"{"version": 1}"#] {
        fs::write(&bare, non_toml).unwrap();
        assert!(
            load_from_path(&bare, None, TrustedHost).is_err(),
            "extensionless Goosefile on disk must reject non-TOML: {non_toml}"
        );
    }

    // Simultaneous Goosefile + Goosefile.toml fails discovery.
    fs::write(root.join("Goosefile.toml"), "version = 1\n").unwrap();
    assert!(
        discover_in_dir(root)
            .unwrap_err()
            .message
            .contains("Multiple")
    );
    fs::remove_file(&bare).unwrap();
    assert_eq!(
        discover_in_dir(root).unwrap().unwrap(),
        root.join("Goosefile.toml")
    );
}

#[test]
fn includes_anchor_declared_paths_before_overlay() {
    let dir = tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let sub = root.join("config");
    fs::create_dir(&sub).unwrap();
    fs::write(
        sub.join("base.toml"),
        r#"version = 1
[defaults]
catalog = "b"
read_only = true

[auth.api]
type = "bearer"
token = { file = "api.key" }

[auth.g]
type = "gcs"
credential_file = "account.json"

[catalogs.local]
type = "directory"
uri = "data"
auth = "api"

[tables.t]
uri = ["one", "two"]
auth = "api"

[views.v]
sql = "select 1"

[profiles.dev.tables.t]
auth = "none"

[profiles.dev.tables.x]
uri = "added"

[profiles.dev.catalogs.local]
auth = "none"

[profiles.dev.views.v]
remove = true

[profiles.dev.auth.api]
remove = true

[profiles.dev.limits]
timeout = "10ms"
"#,
    )
    .unwrap();
    let file = root.join("Goosefile.toml");
    fs::write(
        &file,
        r#"version = 1
include = ["config/base.toml"]
defaults = { catalog = "a" }
catalogs.a = { type = "sample", dataset = "tpch" }
limits = { max_scan = "1 GiB" }
tables.main = { uri = "data.csv", auth = "g" }
profiles.prod.auth.api.token = { file = "override" }
"#,
    )
    .unwrap();
    let base = load_from_path(&file, None, TrustedHost).unwrap().spec;
    assert!(
        matches!(&base.auth["api"],AuthSpec::Bearer{token:SecretValue::File(p)} if *p==sub.join("api.key"))
    );
    assert!(
        matches!(&base.auth["g"],AuthSpec::Gcs{credential_file:Some(p),..} if *p==sub.join("account.json"))
    );
    let prod = load_from_path(&file, Some("prod"), TrustedHost)
        .unwrap()
        .spec;
    assert!(
        matches!(&prod.auth["api"],AuthSpec::Bearer{token:SecretValue::File(p)} if *p==root.join("override"))
    );
    let dev = load_from_path(&file, Some("dev"), TrustedHost)
        .unwrap()
        .spec;
    assert!(dev.include.is_empty() && dev.profiles.is_empty());
    assert!(dev.views.is_empty() && !dev.auth.contains_key("api"));
    assert_eq!(dev.tables["t"].auth, None);
    assert!(
        matches!(&dev.catalogs["local"],CatalogSpec::Directory{auth:None,uri,..} if Path::new(uri)==sub.join("data"))
    );
    for (key, index, path) in [
        ("t", 0, sub.join("one")),
        ("t", 1, sub.join("two")),
        ("x", 0, sub.join("added")),
        ("main", 0, root.join("data.csv")),
    ] {
        assert_eq!(Path::new(&dev.tables[key].uri.as_ref()[index]), path);
    }
    assert_eq!(dev.limits.timeout_ms, Some(10));
    assert_eq!(dev.limits.max_scan_bytes, Some(1 << 30));
    assert_eq!(dev.defaults.read_only, Some(true));
    assert_eq!(dev.defaults.catalog.as_deref(), Some("a"));
    assert!(load_from_path(&file, Some("missing"), TrustedHost).is_err());

    // Including a YAML or JSON file must be rejected.
    fs::write(sub.join("bad.yaml"), "version: 1\n").unwrap();
    let bad_inc = root.join("bad_inc.toml");
    fs::write(&bad_inc, "include = [\"config/bad.yaml\"]\n").unwrap();
    assert!(
        load_from_path(&bad_inc, None, TrustedHost)
            .unwrap_err()
            .message
            .contains("Goosefile.toml")
    );
}

#[test]
fn includes_reject_cycles_and_duplicate_names_in_every_section() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("root.toml");
    let other = dir.path().join("other.toml");
    fs::write(&root, "version = 1\ninclude = [\"other.toml\"]\n").unwrap();
    fs::write(&other, "version = 1\ninclude = [\"./root.toml\"]\n").unwrap();
    assert!(
        load_from_path(&root, None, TrustedHost)
            .unwrap_err()
            .message
            .contains("cycle")
    );
    let spec = parse(WORKSPACE);
    for key in ["auth", "catalogs", "tables", "views", "profiles"] {
        let mut partial = WorkspaceSpec::default();
        match key {
            "auth" => partial.auth = spec.auth.clone(),
            "catalogs" => partial.catalogs = spec.catalogs.clone(),
            "tables" => partial.tables = spec.tables.clone(),
            "views" => partial.views = spec.views.clone(),
            "profiles" => partial.profiles = spec.profiles.clone(),
            _ => unreachable!(),
        }
        let body = to_string(&partial, Toml).unwrap();
        fs::write(&other, &body).unwrap();
        partial.include.push("other.toml".into());
        fs::write(&root, to_string(&partial, Toml).unwrap()).unwrap();
        let err = load_from_path(&root, None, TrustedHost).unwrap_err();
        assert!(err.message.contains(&format!("Duplicate {key}.")), "{err}");
    }
}

#[test]
fn project_confines_read_only_files_and_checks_includes_before_reading() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("project");
    fs::create_dir(&root).unwrap();
    let file = root.join("Goosefile.toml");
    let posture = UntrustedProject { root: root.clone() };
    let run = |body: &str| {
        fs::write(&file, format!("version = 1\n{body}\n")).unwrap();
        load_from_path(&file, None, posture.clone())
    };
    run(
        "[catalogs.s]\ntype = \"sample\"\ndataset = \"telemetry\"\n[tables.t]\nuri = \"data/p\"\n[views.v]\nsql = \"select 1\"",
    )
    .unwrap();
    for body in [
        "include = [\"../missing.toml\"]",
        "[tables.t]\nuri = [\"data\", \"../secret\"]",
        "[tables.t]\nuri = \"sub/../data\"",
        "[tables.t]\nuri = \"file:///outside\"",
        "[catalogs.c]\ntype = \"directory\"\nuri = \"../outside\"",
        "[catalogs.c]\ntype = \"iceberg_rest\"\nuri = \"https://lake.example\"\nauth = \"x\"",
        "[auth.a]\ntype = \"passthrough\"",
    ] {
        let err = run(body).unwrap_err();
        assert!(
            err.message.contains("Review the Goosefile") && err.message.contains("-w"),
            "{err}"
        );
    }
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(dir.path(), root.join("escape")).unwrap();
        for body in [
            "include = [\"escape/missing.toml\"]",
            "[tables.t]\nuri = \"escape/missing\"",
            "[tables.t]\nuri = \"escape/*.csv\"",
        ] {
            assert!(
                run(body)
                    .unwrap_err()
                    .message
                    .contains("Review the Goosefile")
            );
        }
    }
}

#[test]
fn host_credential_sources_are_inert_until_explicitly_trusted() {
    for item in [
        "type = \"bearer\"\ntoken = { env = \"TOKEN\" }",
        "type = \"bearer\"\ntoken = { file = \"key\" }",
        "type = \"aws_chain\"",
        "type = \"gcs\"\ncredential_file = \"key.json\"",
        "type = \"azure\"\naccount_name = \"x\"\naccess_key = { file = \"secret\" }",
        "type = \"oauth2\"\nclient_id = { literal = \"id\" }\nclient_secret = { env = \"KEY\" }\ntoken_url = \"https://id.example\"",
    ] {
        let spec = parse(&format!("version = 1\n[auth.k]\n{item}\n"));
        spec.validate(TrustedHost).unwrap();
        assert!(spec.validate(RemoteUntrusted).is_err());
        let err = spec
            .validate(UntrustedProject { root: ".".into() })
            .unwrap_err();
        assert!(err.message.contains("Review the Goosefile"));
    }
}

#[test]
fn remote_accepts_ephemeral_and_delegated_auth_and_checks_all_endpoints() {
    let good = r#"version = 1
[auth.token]
type = "bearer"
token = { literal = "ephemeral" }
[auth.user]
type = "passthrough"
token_exchange_uri = "https://exchange.example"
[auth.role]
type = "oidc_sts"
role_arn = "arn"
region = "us-east-1"
sts_endpoint = "https://identity.example"
[catalogs.c]
type = "iceberg_rest"
uri = "https://lake.example"
auth = "user"
[tables.t]
uri = ["https://data.example/x", "s3://store/obj"]
auth = "role"
"#;
    assert!(parse(good).validate(RemoteUntrusted).unwrap().is_empty());
    for bad in [
        "http://public.example",
        "https://127.0.0.1",
        "https://10.0.0.1",
        "https://172.16.0.1",
        "https://192.168.1.1",
        "https://100.64.0.1",
        "https://169.254.169.254",
        "https://metadata.google.internal",
        "https://[::1]",
        "https://[fc00::1]",
        "https://[fe80::1]",
        "https://[::ffff:127.0.0.1]",
    ] {
        for target in ["exchange", "identity", "lake", "data"] {
            let src = good.replace(&format!("https://{target}.example"), bad);
            assert!(
                parse(&src).validate(RemoteUntrusted).is_err(),
                "{target} {bad}"
            );
        }
    }
    for body in [
        "[tables.t]\nuri = \"/local\"",
        "[catalogs.c]\ntype = \"directory\"\nuri = \"file:///etc\"",
        "[auth.k]\ntype = \"azure\"\naccount_name = \"x\"\nendpoint = \"https://localhost\"",
        "[auth.k]\ntype = \"s3\"\naccess_key_id = { literal = \"id\" }\nsecret_access_key = { literal = \"key\" }\nendpoint = \"https://localhost\"",
        "[auth.k]\ntype = \"oauth2\"\nclient_id = { literal = \"id\" }\nclient_secret = { literal = \"key\" }\ntoken_url = \"https://localhost\"",
    ] {
        assert!(
            parse(&format!("version = 1\n{body}\n"))
                .validate(RemoteUntrusted)
                .is_err(),
            "{body}"
        );
    }
    let dir = tempdir().unwrap();
    let file = dir.path().join("Goosefile");
    fs::write(&file, "version = 1\ninclude = [\"missing.toml\"]\n").unwrap();
    assert_eq!(
        load_from_path(&file, None, RemoteUntrusted)
            .unwrap_err()
            .code,
        goose_ir::ErrorCode::AccessDenied
    );
}

#[test]
fn literal_warnings_redaction_and_diffs_do_not_disclose_values() {
    let spec = parse(WORKSPACE);
    let warnings = spec.validate(TrustedHost).unwrap();
    assert!(
        warnings
            .iter()
            .any(|w| w.path == "auth.api" && w.message.contains("Plaintext"))
    );
    let redacted = spec.redacted();
    let rendered = to_string(&redacted, Json).unwrap();
    assert!(!rendered.contains("private-"));
    assert!(!format!("{spec:?} {warnings:?}").contains("private-"));
    assert!(
        rendered.contains("***") && rendered.contains("keys/secret") && rendered.contains("SECRET")
    );
    let mut next = parse(&WORKSPACE.replace("private-token", "private-replacement"));
    next.defaults.read_only = None;
    next.limits.timeout_ms = Some(99);
    next.views.clear();
    next.catalogs.clear();
    next.tables
        .insert("extra".into(), spec.tables["db"].clone());
    let changes = diff(&spec, &next);
    let display = changes.to_string();
    for line in [
        "- defaults.read_only",
        "~ limits.timeout",
        "~ auth.store",
        "- catalogs.demo",
        "+ tables.extra",
        "- views.report",
    ] {
        assert!(display.lines().any(|l| l == line), "{display}");
    }
    assert!(!display.contains("private-"));
    assert!(diff(&spec, &spec).changes.is_empty());
    let malformed = "version = 1\n[auth.x]\ntype = \"bearer\"\ntoken = \"private-bearer\"\n";
    assert!(
        !parse_str(malformed, Toml)
            .unwrap_err()
            .message
            .contains("private-bearer")
    );
}

#[test]
fn draft_schema_is_closed_and_all_references_resolve() {
    fn check(root: &Value, v: &Value) {
        match v {
            Value::Object(obj) => {
                if let Some(reference) = obj.get("$ref") {
                    let path = reference.as_str().unwrap().strip_prefix('#').unwrap();
                    assert!(root.pointer(path).is_some(), "{path}");
                }
                for child in obj.values() {
                    check(root, child);
                }
            }
            Value::Array(items) => {
                for child in items {
                    check(root, child);
                }
            }
            _ => {}
        }
    }
    let schema = json_schema();
    assert_eq!(
        schema["$schema"],
        "https://json-schema.org/draft/2020-12/schema"
    );
    assert_eq!(schema["properties"]["version"]["const"], 1);
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["$defs"]["AuthSpec"]["oneOf"]
            .as_array()
            .unwrap()
            .len(),
        8
    );
    let catalog_variants = schema["$defs"]["CatalogSpec"]["oneOf"].as_array().unwrap();
    assert_eq!(catalog_variants.len(), 6);
    assert!(
        catalog_variants
            .iter()
            .all(|v| v["properties"]["type"]["const"].as_str() != Some("plugin")),
        "unimplemented plugin catalog variant must not be exported in schema"
    );
    let err = parse_str(
        "version = 1\n[catalogs.ext]\ntype = \"plugin\"\ndriver = \"foo\"\n",
        Toml,
    )
    .unwrap_err()
    .to_string();
    assert!(
        err.contains("catalogs.ext.type") && err.contains("invalid field type or variant"),
        "{err}"
    );
    assert_eq!(
        schema["$defs"]["ProfileOverlay"]["additionalProperties"],
        false
    );
    let default_keys: std::collections::BTreeSet<&str> =
        schema["$defs"]["WorkspaceDefaults"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
    assert_eq!(
        default_keys,
        std::collections::BTreeSet::from(["catalog", "read_only"])
    );
    let limit_keys: std::collections::BTreeSet<&str> =
        schema["$defs"]["WorkspaceLimits"]["properties"]
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
    assert_eq!(
        limit_keys,
        std::collections::BTreeSet::from(["max_scan", "timeout"])
    );
    check(&schema, &schema);
}

#[test]
fn rejects_duplicate_keys_non_finite_floats_and_inactive_profile_typos() {
    // Nested duplicate keys in JSON must fail rather than silently overwrite.
    let dup_json = r#"{"version":1,"limits":{"timeout":"10ms","timeout":"20ms"}}"#;
    assert!(parse_str(dup_json, Json).is_err());

    // Non-finite TOML floats must fail rather than turning into JSON null (None).
    let nan_toml =
        "version = 1\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = nan\n";
    assert!(parse_str(nan_toml, Toml).is_err());
    let inf_toml =
        "version = 1\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\nsf = inf\n";
    assert!(parse_str(inf_toml, Toml).is_err());

    // Unknown fields in inactive profile patches must fail at parse time.
    let typo_profile = "version = 1\n[profiles.unused.views.v]\nsql = \"SELECT 1\"\nbogus = 1\n";
    assert!(parse_str(typo_profile, Toml).is_err());

    // `auth = "none"` must not be accepted on resources without an `auth` field.
    let view_auth_none =
        "version = 1\n[views.v]\nsql = \"SELECT 1\"\n[profiles.p.views.v]\nauth = \"none\"\n";
    assert!(parse_str(view_auth_none, Toml).is_err());
    let sample_auth_none = "version = 1\n[catalogs.s]\ntype = \"sample\"\ndataset = \"tpch\"\n[profiles.p.catalogs.s]\nauth = \"none\"\n";
    assert!(
        parse_str(sample_auth_none, Toml)
            .unwrap()
            .resolve_profile(Some("p"))
            .is_err()
    );
}

#[test]
fn wire_sniffing_toml_multiline_views_large_bytes_and_diff_includes_profiles() {
    // In-memory wire sniffing distinguishes JSON objects `{...}` from TOML text and rejects YAML.
    assert_eq!(WorkspaceFormat::sniff(r#"{"version": 1}"#), Json);
    assert_eq!(WorkspaceFormat::sniff("\u{feff}  {\"version\": 1}"), Json);
    assert_eq!(WorkspaceFormat::sniff("version = 1"), Toml);
    assert_eq!(WorkspaceFormat::sniff("# comment\nversion = 1"), Toml);
    for yaml in [
        "version: 1\nlimits:\n  timeout: 10s\n",
        "{version: 1}",
        "---\nversion: 1\n",
    ] {
        assert!(
            WorkspaceSpec::parse(yaml).is_err(),
            "YAML must fail: {yaml}"
        );
    }
    // In-memory JSON wire objects and parse_embedded payloads continue to work.
    assert_eq!(
        WorkspaceSpec::parse_embedded(
            r#"{"defaults":{"catalog":"lake"},"limits":{"timeout":"5s"}}"#,
            &TrustedHost,
        )
        .unwrap()
        .limits
        .timeout_ms,
        Some(5_000)
    );
    let dir = tempdir().unwrap();
    let root = dir.path().canonicalize().unwrap();
    let embedded = json!({
        "dsl": "[catalogs.raw]\nuri = \"./data\"\n",
        "base_dir": root,
    });
    let anchored = WorkspaceSpec::parse_embedded(&embedded.to_string(), &TrustedHost).unwrap();
    assert!(
        matches!(&anchored.catalogs["raw"], CatalogSpec::Directory { uri, .. } if Path::new(uri) == root.join("data"))
    );

    // Multi-line views.*.sql without ''' renders as clean TOML multiline literal strings and
    // preserves exact round-trip across tricky edge cases.
    let cases = [
        (
            "trailing_nl",
            "SELECT 'a'\nFROM \"events\"\nWHERE k ~ '\\d+'\n",
            true,
        ),
        ("no_trailing_nl", "SELECT 1\nFROM t", true),
        ("leading_nl", "\nSELECT 1\nFROM t", true),
        ("ends_single_quote", "SELECT *\nFROM t\nWHERE a = 'x'", true),
        ("ends_two_quotes", "SELECT *\nFROM t\nWHERE a = ''", true),
        (
            "sentinel_collision",
            "SELECT '__GOOSE_VIEW_SQL_LITERAL_0__'\nFROM t\n",
            true,
        ),
        ("triple_quote_fallback", "SELECT '''x'''\nFROM t\n", false),
        ("crlf_fallback", "SELECT 1\r\nFROM t\r\n", false),
        ("ctrl_fallback", "SELECT '\x07'\nFROM t\n", false),
        ("single_line", "SELECT 1 FROM t", false),
    ];
    let mut multiline_spec = WorkspaceSpec::default();
    for (name, sql, _) in cases {
        multiline_spec.views.insert(
            name.into(),
            ViewSpec {
                sql: sql.into(),
                description: None,
            },
        );
    }
    multiline_spec.profiles.insert(
        "dev".into(),
        serde_json::from_value(json!({
            "views": {
                "override_v": { "sql": "SELECT 1\nFROM dev_tbl\n" }
            }
        }))
        .unwrap(),
    );
    let rendered = to_string(&multiline_spec, Toml).unwrap();
    assert!(
        rendered
            .contains("[profiles.dev.views.override_v]\nsql = '''\nSELECT 1\nFROM dev_tbl\n'''"),
        "{rendered}"
    );
    let reparsed_all = parse_str(&rendered, Toml).unwrap();
    assert_eq!(reparsed_all, multiline_spec);
    for (name, sql, expect_literal) in cases {
        let header = format!("[views.{name}]\n");
        let start = rendered.find(&header).unwrap();
        let section = &rendered[start..];
        let next = section[header.len()..]
            .find("\n[")
            .map_or(section.len(), |i| header.len() + i);
        let block = &section[..next];
        assert_eq!(
            block.contains("sql = '''\n"),
            expect_literal,
            "{name}: {block}"
        );
        assert_eq!(reparsed_all.views[name].sql, sql, "{name}");
    }

    // Cross-view sentinel collision regression: view `a` containing the quoted sentinel
    // `__GOOSE_VIEW_SQL_LITERAL_1__` must not collide with view `b`'s assigned sentinel.
    let mut cross_spec = WorkspaceSpec::default();
    let sql_a = "SELECT \"__GOOSE_VIEW_SQL_LITERAL_1__\" AS c1, '__GOOSE_VIEW_SQL_LITERAL_1__' AS c2\nFROM t\n";
    let sql_b = "SELECT 2\nFROM other\n";
    cross_spec.views.insert(
        "a".into(),
        ViewSpec {
            sql: sql_a.into(),
            description: None,
        },
    );
    cross_spec.views.insert(
        "b".into(),
        ViewSpec {
            sql: sql_b.into(),
            description: None,
        },
    );
    let cross_rendered = to_string(&cross_spec, Toml).unwrap();
    assert_eq!(
        cross_rendered.matches("sql = '''\n").count(),
        2,
        "{cross_rendered}"
    );
    let cross_reparsed = parse_str(&cross_rendered, Toml).unwrap();
    assert_eq!(cross_reparsed.views["a"].sql, sql_a);
    assert_eq!(cross_reparsed.views["b"].sql, sql_b);

    // Byte sizes above i64::MAX must round-trip cleanly through TOML and JSON.
    let mut big = WorkspaceSpec::default();
    big.limits.max_scan_bytes = Some(u64::MAX);
    for fmt in [Toml, Json] {
        let rendered = to_string(&big, fmt).unwrap();
        let reparsed = parse_str(&rendered, fmt).unwrap();
        assert_eq!(reparsed.limits.max_scan_bytes, Some(u64::MAX), "{fmt:?}");
    }

    // Diff must capture both `include` and `profiles` changes.
    let mut a = WorkspaceSpec::default();
    a.include.push("a.toml".into());
    let mut b = a.clone();
    b.include[0] = "b.toml".into();
    b.include.push("c.toml".into());
    b.profiles.insert("prod".into(), ProfileOverlay::default());
    let d = diff(&a, &b).to_string();
    assert!(d.lines().any(|l| l == "~ include.0"), "{d}");
    assert!(d.lines().any(|l| l == "+ include.1"), "{d}");
    assert!(d.lines().any(|l| l == "+ profiles.prod"), "{d}");
}

#[test]
fn structural_errors_identify_the_invalid_view_field_without_values() {
    for (view, field) in [
        ("sql = 42", "sql"),
        ("description = \"private-value\"", "sql"),
        (
            "sql = \"SELECT 1\"\ndescription = [\"private-value\"]",
            "description",
        ),
    ] {
        let src =
            format!("version = 1\n[views.good]\nsql = \"SELECT 1\"\n[views.\"报表\"]\n{view}\n");
        let error = parse_str(&src, Toml).unwrap_err();
        assert!(
            error.message.contains(&format!("views.报表.{field}")),
            "{error}"
        );
        assert!(!error.message.contains("private-value"));
        assert!(!error.message.contains("42"));
    }
    let error = parse_str(r#"{"version":1,"views":{"report":{"sql":false}}}"#, Json).unwrap_err();
    assert!(error.message.contains("views.report.sql"), "{error}");
}

#[test]
fn profile_view_errors_include_the_active_declaration_path() {
    for base in ["", "[views.report]\nsql = \"SELECT 1\""] {
        let src = format!("version = 1\n{base}\n[profiles.prod.views.report]\nsql = 42\n");
        let error = parse_str(&src, Toml)
            .unwrap()
            .resolve_profile(Some("prod"))
            .unwrap_err();
        assert!(
            error.message.contains("profiles.prod.views.report.sql"),
            "{error}"
        );
        assert!(!error.message.contains("42"));
    }
}

#[test]
fn parquet_format_defaults_hive_partitioning_to_true() {
    let spec = parse(
        r#"
version = 1
[tables.shorthand]
uri = "data/*.parquet"
format = "parquet"

[tables.explicit_default]
uri = "data/*.parquet"
format = { type = "parquet" }

[tables.explicit_off]
uri = "data/*.parquet"
format = { type = "parquet", hive_partitioning = false }
"#,
    );
    assert_eq!(
        spec.tables["shorthand"].format,
        TableFormatSpec::Parquet {
            hive_partitioning: true
        }
    );
    assert_eq!(
        spec.tables["explicit_default"].format,
        TableFormatSpec::Parquet {
            hive_partitioning: true
        }
    );
    assert_eq!(
        spec.tables["explicit_off"].format,
        TableFormatSpec::Parquet {
            hive_partitioning: false
        }
    );
}

#[test]
fn catalog_roles_are_rejected_in_goosefile_and_remote_enforces_trust_posture() {
    for field in [
        "allow_roles = [\"analyst\"]",
        "write_roles = [\"accountant\"]",
    ] {
        let err = parse_str(
            &format!(
                "version = 1\n[catalogs.finance]\ntype = \"directory\"\nuri = \"s3://bucket/finance\"\n{field}\n"
            ),
            Toml,
        )
        .unwrap_err();
        assert!(err.to_string().contains("unknown field"), "{err}");
    }

    let remote_spec = parse(
        r#"
version = 1
[auth.sg_token]
type = "bearer"
token = { env = "SG_TOKEN" }
[catalogs.prod]
type = "remote"
endpoint = "https://sg.example.com/"
auth = "sg_token"
[defaults]
catalog = "prod.sales"
"#,
    );
    remote_spec.validate(TrustedHost).unwrap();
    assert_eq!(
        remote_spec.catalogs["prod"].remote_target(),
        Some(("https://sg.example.com", Some("sg_token")))
    );
    assert!(remote_spec.validate(RemoteUntrusted).is_err());
    assert!(
        remote_spec
            .validate(TrustPosture::UntrustedProject {
                root: std::path::PathBuf::from("."),
            })
            .is_err()
    );

    let bad_remote =
        parse("version = 1\n[catalogs.prod]\ntype = \"remote\"\nendpoint = \"not-a-url\"\n");
    assert!(bad_remote.validate(TrustedHost).is_err());

    let bad_auth_type = parse(
        r#"
version = 1
[auth.s3_only]
type = "aws_chain"
[catalogs.prod]
type = "remote"
endpoint = "https://sg.example.com"
auth = "s3_only"
"#,
    );
    assert!(bad_auth_type.validate(TrustedHost).is_err());
}

#[test]
fn optional_version_and_catalog_inference() {
    let spec = parse_str(
        r#"[catalogs.lake]
uri="./lake"
"#,
        Toml,
    )
    .unwrap();
    assert_eq!(spec.version, 1);
    assert!(matches!(
        spec.catalogs["lake"],
        goose_lakehouse::workspace::CatalogSpec::Directory { .. }
    ));
    assert!(parse_str("[catalogs.db]\nuri='data.goose'", Toml).is_err());
    assert!(parse_str("[catalogs.lake]\nuri='s3://bucket/path'", Toml).is_err());
}

#[test]
fn local_file_extensions_require_an_explicit_catalog_type() {
    for uri in [
        "./orders.parquet",
        "data.csv",
        "events.json",
        "dir.x/report.csv",
    ] {
        let input = format!("[catalogs.data]\nuri = '{uri}'");
        assert!(parse_str(&input, Toml).is_err(), "{uri}");
    }
    for uri in ["./orders.parquet/", "dir.x/data", "./lake", ".hidden"] {
        let input = format!("[catalogs.data]\nuri = '{uri}'");
        assert!(matches!(
            parse_str(&input, Toml).unwrap().catalogs["data"],
            CatalogSpec::Directory { .. }
        ));
    }
}

#[test]
fn origins_follow_include_order_and_only_the_active_profile() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("base.toml"),
        r#"
[defaults]
catalog="lake"
read_only=true
[catalogs.lake]
uri="./lake"
description="historical"
[auth.storage]
type="bearer"
token.env="SOURCE_TOKEN"
[profiles.dev.catalogs.lake]
description="testing"
[profiles.dev.auth.storage]
token.file="token.txt"
[views.removed]
sql="select 1"
[profiles.dev.views.removed]
remove=true
"#,
    )
    .unwrap();
    let file = dir.path().join("main.toml");
    fs::write(&file, "include=['base.toml']\n[defaults]\nread_only=false").unwrap();
    let (loaded, sources) = load_with_sources(&file, Some("dev"), TrustedHost).unwrap();
    assert_eq!(sources["/version"], "default");
    assert!(sources["/defaults/catalog"].ends_with("base.toml"));
    assert!(sources["/defaults/read_only"].ends_with("main.toml"));
    assert_eq!(sources["/catalogs/lake/type"], "inferred from uri");
    assert!(sources["/catalogs/lake/description"].ends_with("base.toml (profile dev)"));
    assert!(sources["/auth/storage/token/file"].ends_with("base.toml (profile dev)"));
    assert!(!sources.contains_key("/auth/storage/token/env"));
    assert!(!sources.contains_key("/views/removed/sql"));
    assert_eq!(
        json!(loaded.spec)["catalogs"]["lake"]["description"],
        "testing"
    );
    assert!(loaded.spec.profiles.is_empty());
}

#[test]
fn remote_catalog_writes_require_explicit_opt_in() {
    let config = r#"version = 1
[defaults]
read_only = true
[catalogs.prod]
type = "remote"
endpoint = "https://sg.example.com"
[profiles.writer.catalogs.prod]
type = "remote"
endpoint = "https://sg.example.com"
read_only = false
"#;
    let spec = parse(config);
    assert!(spec.catalogs["prod"].is_read_only());
    let writer = spec.resolve_profile(Some("writer")).unwrap();
    writer.validate(TrustedHost).unwrap();
    assert!(!writer.catalogs["prod"].is_read_only());
    assert_eq!(
        writer
            .remote_route("https://sg.example.com", None)
            .workspace
            .defaults
            .read_only,
        Some(true)
    );
    assert!(
        parse_str(
            &config.replace("read_only = false", "writable = true"),
            Toml
        )
        .is_err()
    );
}

#[test]
fn legacy_mount_spellings_serialize_to_the_canonical_names() {
    for kind in ["iceberg-s3", "iceberg_s3", "iceberg"] {
        let spec = parse_str(
            &format!(
                "version = 1\n[catalogs.lake]\ntype = \"{kind}\"\nuri = \"s3://bucket/wh\"\n[catalogs.other]\ntype = \"remote\"\nendpoint = \"https://sg.example.com\"\n"
            ),
            Toml,
        )
        .unwrap();
        let v = serde_json::to_value(spec.catalogs).unwrap();
        assert_eq!(v["lake"]["type"], "iceberg");
        assert_eq!(v["other"]["endpoint"], "https://sg.example.com");
        assert!(v["other"].get("compute").is_none());
        assert!(v["other"].get("connection").is_none());
    }
}

#[test]
fn profile_catalog_patch_rejects_server_role_fields() {
    let err = parse_str(
        r#"
version = 1

[catalogs.mart]
type = "iceberg"
uri = "./warehouse"
read_only = false

[profiles.prod.catalogs.mart]
type = "iceberg"
uri = "s3://corp/mart"
allow_roles = ["analyst", "etl"]
read_only = false
"#,
        Toml,
    )
    .unwrap_err();
    assert_eq!(err.code, goose_ir::ErrorCode::InvalidRequest);
    assert!(
        err.to_string().contains("allow_roles")
            && err.to_string().contains("goose.toml ([auth.catalogs.*])"),
        "{err}"
    );
    let access_err = parse_str("[access]\ndefault_deny = true\n", Toml).unwrap_err();
    assert_eq!(access_err.code, goose_ir::ErrorCode::InvalidRequest);
    assert!(
        access_err
            .to_string()
            .contains("goose.toml ([auth.catalogs.*])"),
        "{access_err}"
    );
}

#[test]
fn validate_all_auth_skips_dormant_profile_auth_and_validates_standalone() {
    let spec = parse_str(
        r#"
version = 1

[auth.prod_token]
type = "bearer"
token.env = "MISSING_DORMANT_PROFILE_TOKEN"

[catalogs.raw]
uri = "./raw"

[profiles.prod.catalogs.raw]
type = "remote"
endpoint = "http://127.0.0.1:8080"
auth = "prod_token"
"#,
        Toml,
    )
    .unwrap();
    let _guard = goose_ir::GlobalContext::isolated().build().enter();
    let local = spec.clone().resolve_profile(None).unwrap();
    local.validate_all_auth(TrustedHost).unwrap();
    let prod = spec.resolve_profile(Some("prod")).unwrap();
    let err = prod.validate_all_auth(TrustedHost).unwrap_err();
    assert!(
        err.message.contains("MISSING_DORMANT_PROFILE_TOKEN"),
        "{err}"
    );
}

#[test]
fn unused_auth_is_inactive_and_missing_env_names_variable_and_block() {
    let spec = parse_str(
        r#"
version = 1

[auth.s3_prod]
type = "s3"
region = "us-east-1"
access_key_id.env = "MISSING_UX_TEST_KEY"
secret_access_key.env = "MISSING_UX_TEST_SECRET"

[auth.ambient_default]
type = "s3"
region = "us-east-1"
access_key_id.env = "AMBIENT_KEY"
secret_access_key.env = "AMBIENT_SECRET"

[auth.ambient_scoped]
type = "s3"
region = "us-east-1"
scope = "s3://scoped-bucket/"
access_key_id.env = "MISSING_SCOPED_KEY"
secret_access_key.env = "MISSING_SCOPED_SECRET"

[catalogs.mart]
type = "iceberg"
uri = "./warehouse"

[profiles.prod.catalogs.mart]
type = "iceberg"
uri = "s3://corp/mart"
auth = "s3_prod"
"#,
        Toml,
    )
    .unwrap();
    let local = spec.clone().resolve_profile(None).unwrap();
    assert!(!local.is_auth_active("s3_prod", &local.auth["s3_prod"]));
    assert!(local.is_auth_active("ambient_default", &local.auth["ambient_default"]));
    assert!(local.is_auth_active("ambient_scoped", &local.auth["ambient_scoped"]));

    let prod = spec.resolve_profile(Some("prod")).unwrap();
    assert!(prod.is_auth_active("s3_prod", &prod.auth["s3_prod"]));

    let _guard = goose_ir::GlobalContext::isolated().build().enter();
    let err =
        goose_lakehouse::workspace::compile_auth("s3_prod", &prod.auth["s3_prod"], &TrustedHost)
            .unwrap_err();
    assert!(
        err.message.contains("MISSING_UX_TEST_KEY") && err.message.contains("[auth.s3_prod]"),
        "expected env var and auth block name in error, got: {}",
        err.message
    );
}

#[test]
fn limits_use_bsize64_si_vs_iec_and_duration_spec() {
    let si = parse_str(
        "version = 1\n[limits]\nmax_scan = \"100 KB\"\ntimeout = \"30s\"\n",
        Toml,
    )
    .unwrap();
    assert_eq!(si.limits.max_scan_bytes, Some(100_000));
    assert_eq!(si.limits.timeout_ms, Some(30_000));

    let iec = parse_str(
        "version = 1\n[limits]\nmax_scan = \"1.5 GiB\"\ntimeout = \"5m\"\n",
        Toml,
    )
    .unwrap();
    assert_eq!(iec.limits.max_scan_bytes, Some(1536 << 20));
    assert_eq!(iec.limits.timeout_ms, Some(300_000));

    let ms_and_hours = parse_str(
        r#"{"version":1,"limits":{"max_scan":4096,"timeout":"500ms"}}"#,
        Json,
    )
    .unwrap();
    assert_eq!(ms_and_hours.limits.max_scan_bytes, Some(4096));
    assert_eq!(ms_and_hours.limits.timeout_ms, Some(500));

    let day = parse_str("version = 1\n[limits]\ntimeout = \"24h\"\n", Toml).unwrap();
    assert_eq!(day.limits.timeout_ms, Some(86_400_000));

    for timeout in ["30", "'30'", "'18446744073709551615d'"] {
        let err = parse_str(&format!("[limits]\ntimeout = {timeout}"), Toml).unwrap_err();
        assert!(err.message.contains("unit suffix"), "{err}");
    }
    for bad in [
        "version = 1\n[limits]\nmax_scan = \"-5 MiB\"\n",
        "version = 1\n[limits]\ntimeout = \"-10s\"\n",
        "version = 1\n[limits]\ntimeout = \"10ns\"\n",
        "version = 1\n[limits]\nmax_scan_bytes = 100\n",
        "version = 1\n[limits]\ntimeout_ms = 100\n",
    ] {
        assert!(parse_str(bad, Toml).is_err(), "expected error for: {bad}");
    }
}

#[test]
fn untrusted_project_downgrades_writable_mounts_with_warnings() {
    let dir = tempdir().unwrap();
    let root = dir.path().join("project");
    fs::create_dir(&root).unwrap();
    let file = root.join("Goosefile.toml");
    fs::write(
        &file,
        r#"
[defaults]
catalog = "lake"
read_only = false

[catalogs.lake]
type = "directory"
uri = "./data"
read_only = false

[tables.events]
uri = "./events.parquet"
read_only = false
"#,
    )
    .unwrap();

    let loaded = load_from_path(&file, None, UntrustedProject { root: root.clone() }).unwrap();
    assert_eq!(loaded.spec.defaults.read_only, Some(true));
    assert!(loaded.spec.catalogs["lake"].is_read_only());
    assert!(loaded.spec.tables["events"].read_only);
    assert!(
        loaded
            .warnings
            .iter()
            .any(|w| w.path == "catalogs.lake" && w.message.contains("-w")),
        "{:?}",
        loaded.warnings
    );
    assert!(
        loaded
            .warnings
            .iter()
            .any(|w| w.path == "tables.events" && w.message.contains("read-only")),
        "{:?}",
        loaded.warnings
    );
    assert!(
        loaded
            .warnings
            .iter()
            .any(|w| w.path == "defaults.read_only"),
        "{:?}",
        loaded.warnings
    );

    // Explicit trust preserves writable declarations without downgrade warnings.
    let trusted = load_from_path(&file, None, TrustedHost).unwrap();
    assert_eq!(trusted.spec.defaults.read_only, Some(false));
    assert!(!trusted.spec.catalogs["lake"].is_read_only());
    assert!(!trusted.spec.tables["events"].read_only);
    assert!(trusted.warnings.is_empty(), "{:?}", trusted.warnings);
}

#[test]
fn aws_chain_supports_internal_operator_only_flag() {
    use goose_lakehouse::test_utils::secrets::SecretSpecTestExt;

    let spec = parse_str(
        r#"
[auth.state_role]
type = "aws_chain"
internal = true
region = "us-west-2"
scope = "s3://internal-state/prefix"

[profiles.prod.auth.shuffle_role]
type = "aws_chain"
internal = true
region = "us-east-1"
"#,
        Toml,
    )
    .unwrap()
    .resolve_profile(Some("prod"))
    .unwrap();
    spec.validate(TrustedHost).unwrap();
    assert!(spec.validate(RemoteUntrusted).is_err());
    assert!(
        spec.validate(UntrustedProject { root: ".".into() })
            .is_err()
    );

    for name in ["state_role", "shuffle_role"] {
        let secret = goose_lakehouse::workspace::compile_auth(name, &spec.auth[name], &TrustedHost)
            .unwrap()
            .expect("aws_chain compiles to SecretSpec");
        assert!(secret.is_internal(), "{name} should be internal");
        assert!(secret.aws_workload_chain().is_some());
        assert!(secret.confined().is_err());
    }

    let rendered = to_string(&spec, Toml).unwrap();
    assert!(rendered.contains("internal = true"), "{rendered}");
    let reparsed = parse_str(&rendered, Toml).unwrap();
    assert_eq!(reparsed, spec);
}

#[test]
fn toml_parse_error_reports_file_line_column_and_redacted_snippet() {
    let dir = tempdir().unwrap();
    let bad_file = dir.path().join("Goosefile.toml");
    fs::write(
        &bad_file,
        "[defaults]\ncatalog = \"lake\"\n[catalogs.lake]\nuri: \"./data\"\n",
    )
    .unwrap();
    let err = load_from_path(&bad_file, None, TrustedHost).unwrap_err();
    assert!(
        err.message.contains("Goosefile.toml")
            && err.message.contains("line 4, column 6")
            && err.message.contains("uri: \"./data\"")
            && !err.message.contains("at byte "),
        "{}",
        err.message
    );

    let secret_bad =
        "[auth.s3]\ntype = \"s3\"\nsecret_access_key = \"super-secret-value\" broken\n";
    let err = parse_str(secret_bad, Toml).unwrap_err();
    assert!(
        err.message.contains("line 3")
            && err.message.contains("[redacted]")
            && !err.message.contains("super-secret-value"),
        "{}",
        err.message
    );
}

#[test]
fn iceberg_rest_catalogs_accept_sigv4_with_aws_auth_only() {
    let document = |auth: &str| {
        format!(
            r#"
[auth.catalog]
{auth}

[catalogs.lake]
type = "iceberg_rest"
uri = "https://catalog.example/iceberg"
auth = "catalog"
sigv4_region = "us-east-1"
sigv4_service = "glue"

[profiles.west.catalogs.lake]
sigv4_region = "us-west-2"
"#
        )
    };
    let role = "type = 'oidc_sts'\nrole_arn = 'arn'\nregion = 'us-east-1'";
    let keys = "type = 's3'\naccess_key_id.literal = 'a'\nsecret_access_key.literal = 'b'";
    for auth in ["type = 'aws_chain'", role, keys] {
        let spec = parse_str(&document(auth), Toml).unwrap();
        spec.validate(TrustedHost).unwrap();
    }
    let spec = parse_str(&document(role), Toml).unwrap();
    spec.validate(RemoteUntrusted).unwrap();
    assert_eq!(
        parse_str(&to_string(&spec, Toml).unwrap(), Toml).unwrap(),
        spec
    );
    let bearer = "type = 'bearer'\ntoken.literal = 'x'";
    let error = parse_str(&document(bearer), Toml)
        .unwrap()
        .validate(TrustedHost)
        .unwrap_err();
    assert!(error.message.contains("SigV4 signing of catalog 'lake'"));
    let invalid = document(role).replace("\"glue\"", "\"glue/x\"");
    let error = parse_str(&invalid, Toml).unwrap().validate(TrustedHost);
    assert!(error.unwrap_err().message.contains("sigv4_service"));
}

#[test]
fn untrusted_project_downgrades_omitted_read_only_and_policy_blocks_denied_roots() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let file = root.join("Goosefile.toml");
    // Deliberately omit `defaults.read_only` (`None` before downgrade).
    fs::write(
        &file,
        r#"
[catalogs.lake]
type = "directory"
uri = "./data"
"#,
    )
    .unwrap();
    let loaded = load_from_path(&file, None, UntrustedProject { root: root.clone() }).unwrap();
    assert_eq!(
        loaded.spec.defaults.read_only,
        Some(true),
        "UntrustedProject must unconditionally set defaults.read_only = Some(true)"
    );
    assert!(loaded.spec.catalogs["lake"].is_read_only());

    // LocationPolicy denied local/remote internal prefixes block reads and writes even inside
    // an otherwise-allowed mount root or via `..` path traversal.
    let mount = root.join("mount");
    let internal = mount.join("_goose_state");
    fs::create_dir_all(&internal).unwrap();
    let canon_mount = goose_io::LocalPathPolicy::resolve_path(&mount).unwrap();
    let canon_internal = goose_io::LocalPathPolicy::resolve_path(&internal).unwrap();
    let policy = goose_io::LocationPolicy::confined(vec![canon_mount])
        .with_denied_local_roots(vec![canon_internal])
        .with_denied_remote_prefixes(vec!["s3://bucket/_goose_state".into()]);

    assert!(
        policy
            .check_read_path(&mount.join("ok.parquet").to_string_lossy())
            .is_ok()
    );
    assert!(
        policy
            .check_read_path(&internal.join("results/job.parquet").to_string_lossy())
            .is_err()
    );
    assert!(
        policy
            .check_write_path(&internal.join("results/job.parquet").to_string_lossy())
            .is_err()
    );
    assert!(
        policy
            .check_read_path("s3://bucket/public/a.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_read_path("s3://bucket/_goose_state2/a.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_read_path("s3://bucket/_goose_state/results/j.parquet")
            .is_err()
    );
    assert!(
        policy
            .check_read_path("S3://BUCKET/public/../_goose_state/results/j.parquet")
            .is_err()
    );
    assert!(
        policy
            .check_write_path("s3://bucket/_goose_state/x.parquet")
            .is_err()
    );
}

#[test]
fn cas_catalog_label_survives_includes_profiles_and_wire_serde() {
    let dir = tempdir().unwrap();
    fs::write(
        dir.path().join("base.toml"),
        r#"
[catalogs.cas_lake]
type = "cas"
uri = "./cas_wh"

[catalogs.ice_lake]
type = "iceberg"
uri = "./ice_wh"
"#,
    )
    .unwrap();
    let main_path = dir.path().join("Goosefile.toml");
    fs::write(
        &main_path,
        r#"
include = ["base.toml"]

[profiles.prod.catalogs.cas_lake]
read_only = false

[profiles.swap.catalogs.cas_lake]
type = "iceberg"

[profiles.swap.catalogs.ice_lake]
type = "cas"
"#,
    )
    .unwrap();

    let prod = load_from_path(&main_path, Some("prod"), TrustedHost)
        .unwrap()
        .spec;
    assert!(prod.is_cas_catalog("cas_lake"));
    assert!(!prod.is_cas_catalog("ice_lake"));

    let wire = serde_json::to_string(&prod).unwrap();
    let decoded: WorkspaceSpec = serde_json::from_str(&wire).unwrap();
    assert!(decoded.is_cas_catalog("cas_lake"));
    assert!(!decoded.is_cas_catalog("ice_lake"));

    let toml_out = goose_lakehouse::workspace::to_string(&prod.redacted(), Toml).unwrap();
    let reparsed_toml = parse_str(&toml_out, Toml).unwrap();
    assert!(reparsed_toml.is_cas_catalog("cas_lake"), "{toml_out}");
    assert!(!reparsed_toml.is_cas_catalog("ice_lake"), "{toml_out}");

    let swapped = load_from_path(&main_path, Some("swap"), TrustedHost)
        .unwrap()
        .spec;
    assert!(!swapped.is_cas_catalog("cas_lake"));
    assert!(swapped.is_cas_catalog("ice_lake"));
}
