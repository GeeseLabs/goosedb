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

use api::workspace::*;
use goose_cli::test_utils as api;
use goose_io::workspace::TrustPosture as WorkspacePosture;
use goose_io::workspace::WorkspaceSpec;

#[test]
fn dot_commands_match_without_regard_to_case() {
    let posture = WorkspacePosture::TrustedHost;
    let current = parse_text(
        "[defaults]\ncatalog = \"demo\"\nread_only = true\n[catalogs.demo]\ntype = \"sample\"\ndataset = \"tpch\"\n",
        posture.clone(),
    )
    .unwrap();
    let host = goose_ir::GlobalContext::isolated().build();
    let baseline = WorkspaceSpec::default();
    let run = |command: &str| {
        let mut layers = SessionSettings::default();
        let mut out = Vec::new();
        let mut applied = false;
        let handled = edit(
            &host,
            command,
            WorkspaceEditState {
                current: &current,
                baseline: &baseline,
                layers: &mut layers,
                posture: posture.clone(),
            },
            &mut out,
            |_| {
                applied = true;
                Ok(())
            },
        );
        handled.map(|handled| (handled, String::from_utf8(out).unwrap(), applied))
    };
    for command in [".SETTINGS", ".Settings catalog", ".settings;"] {
        let (handled, out, applied) = run(command).unwrap();
        assert!(handled && !applied, "{command}");
        assert!(out.contains("catalog = \"demo\""), "{command}: {out}");
    }
    for command in [".WORKSPACE", ".Workspace SHOW", ".workspace show;"] {
        let (handled, out, applied) = run(command).unwrap();
        assert!(handled && !applied, "{command}");
        assert!(out.contains("catalog = \"demo\""), "{command}: {out}");
    }
    let (handled, out, applied) = run(".workspace RESET").unwrap();
    assert!(handled && applied && out.is_empty());
    for command in [
        ".workspace load",
        ".workspace reset now",
        ".workspace show all",
    ] {
        let error = run(command).unwrap_err();
        assert!(
            error.message.starts_with("Expected .workspace"),
            "{command}"
        );
    }
    assert!(!run(".settingsx").unwrap().0);
}

#[test]
fn bootstrap_credentials_are_scoped_to_a_trusted_remote_workspace() {
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_WORKSPACE_AUTH_FILE", "/etc/goose/bootstrap.goose")
        .host_file(
            "/etc/goose/bootstrap.goose",
            r#"[auth.bootstrap]
type="s3"
scope="s3://config/workspaces"
access_key_id={literal="fixture-id"}
secret_access_key={literal="fixture-key"}"#,
        )
        .build();
    let _guard = host.enter();
    let uri = "s3://config/workspaces/production";
    let credentials = remote_script_credentials(&host, uri, WorkspacePosture::TrustedHost).unwrap();
    assert_eq!(
        credentials.for_location_now(uri).unwrap().config["s3.access-key-id"],
        "fixture-id"
    );
    assert!(
        remote_script_credentials(
            &host,
            "s3://other/workspaces/file",
            WorkspacePosture::TrustedHost
        )
        .is_err()
    );
    assert!(
        remote_script_credentials(&host, uri, WorkspacePosture::RemoteUntrusted)
            .unwrap()
            .for_location_now(uri)
            .is_none()
    );
}

#[tokio::test]
async fn load_with_profile_applies_flag_and_env_overlay() {
    let content = r#"[defaults]
catalog = "curated"

[catalogs.curated]
type = "iceberg"
uri = "./local-curated"
read_only = false

[profiles.prod.catalogs.curated]
type = "iceberg"
uri = "s3://lakehouse/curated"
read_only = false

[profiles.staging.catalogs.curated]
type = "iceberg"
uri = "s3://staging/curated"
read_only = false
"#;
    let loc = "/etc/goose/Goosefile.toml";
    let curated_uri = |spec: &WorkspaceSpec| match &spec.catalogs["curated"] {
        goose_io::workspace::CatalogSpec::Iceberg { uri, .. } => uri.clone(),
        other => panic!("expected iceberg catalog, got {other:?}"),
    };

    // Explicit flag applies overlay; omitted flag uses base workspace.
    {
        let host = goose_ir::GlobalContext::isolated()
            .host_file(loc, content)
            .build();
        let _guard = host.enter();
        let spec = load_with_profile(
            &host,
            Some(loc),
            Some("prod"),
            WorkspacePosture::TrustedHost,
        )
        .await
        .unwrap();
        assert_eq!(curated_uri(&spec), "s3://lakehouse/curated");
    }

    // GOOSE_PROFILE env applies when flag is omitted; explicit flag overrides env.
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_PROFILE", "prod")
        .host_file(loc, content)
        .build();
    let _guard = host.enter();
    let env_spec = load_with_profile(&host, Some(loc), None, WorkspacePosture::TrustedHost)
        .await
        .unwrap();
    assert_eq!(curated_uri(&env_spec), "s3://lakehouse/curated");

    let override_spec = load_with_profile(
        &host,
        Some(loc),
        Some("staging"),
        WorkspacePosture::TrustedHost,
    )
    .await
    .unwrap();
    assert_eq!(curated_uri(&override_spec), "s3://staging/curated");

    // GOOSE_PROFILE without a workspace succeeds (e.g., --no-workspace), whereas an explicit
    // --profile flag without a workspace fails closed.
    let empty = load_with_profile(&host, None, None, WorkspacePosture::TrustedHost)
        .await
        .unwrap();
    assert!(empty.catalogs.is_empty());
    let err = load_with_profile(&host, None, Some("prod"), WorkspacePosture::TrustedHost)
        .await
        .unwrap_err();
    assert!(
        err.message.contains("requires a Goosefile"),
        "{}",
        err.message
    );
}

#[test]
fn writable_default_routes_create_view_to_sql() {
    let host = goose_ir::GlobalContext::isolated().build();
    let posture = WorkspacePosture::TrustedHost;
    let current = parse_text(
        "[defaults]\ncatalog = 'lake.default'\n[catalogs.lake]\ntype = 'iceberg'\nuri = './warehouse'\nread_only = false",
        posture.clone(),
    ).unwrap();
    assert!(
        !edit(
            &host,
            "CREATE VIEW v AS SELECT 1 AS i",
            WorkspaceEditState {
                current: &current,
                baseline: &current,
                layers: &mut SessionSettings::default(),
                posture: posture.clone(),
            },
            &mut Vec::new(),
            |_| panic!("catalog view became a session view"),
        )
        .unwrap()
    );

    let directory = parse_text(
        "[defaults]\ncatalog = 'files.default'\n[catalogs.files]\ntype = 'directory'\nuri = './data'\nread_only = false",
        posture.clone(),
    )
    .unwrap();
    let mut saved = false;
    assert!(
        edit(
            &host,
            "CREATE VIEW v AS SELECT 1 AS i",
            WorkspaceEditState {
                current: &directory,
                baseline: &directory,
                layers: &mut SessionSettings::default(),
                posture,
            },
            &mut Vec::new(),
            |spec| {
                saved = spec.views.contains_key("v");
                Ok(())
            },
        )
        .unwrap()
    );
    assert!(saved);
}

#[test]
fn drop_view_if_exists_removes_workspace_view_and_falls_through_when_absent() {
    let posture = WorkspacePosture::TrustedHost;
    let mut current = WorkspaceSpec::default();
    current.views.insert(
        "existing".into(),
        goose_io::workspace::ViewSpec {
            sql: "SELECT 1".into(),
            description: None,
        },
    );
    let host = goose_ir::GlobalContext::isolated().build();
    let baseline = WorkspaceSpec::default();
    let mut layers = SessionSettings::default();
    let mut out = Vec::new();
    let mut saved = None;
    let handled = edit(
        &host,
        "DROP VIEW IF EXISTS existing",
        WorkspaceEditState {
            current: &current,
            baseline: &baseline,
            layers: &mut layers,
            posture: posture.clone(),
        },
        &mut out,
        |next| {
            saved = Some(next);
            Ok(())
        },
    )
    .unwrap();
    assert!(handled);
    assert!(saved.unwrap().views.is_empty());

    let mut applied = false;
    let handled_missing = edit(
        &host,
        "DROP VIEW IF EXISTS nonexistent_v",
        WorkspaceEditState {
            current: &current,
            baseline: &baseline,
            layers: &mut layers,
            posture,
        },
        &mut out,
        |_| {
            applied = true;
            Ok(())
        },
    )
    .unwrap();
    assert!(!handled_missing && !applied);
}

#[test]
fn location_honors_fallback_precedence() {
    let dir = tempfile::tempdir().unwrap();
    let discovered = dir.path().join("Goosefile.toml");
    std::fs::write(&discovered, "[defaults]\n").unwrap();
    let host = goose_ir::GlobalContext::isolated()
        .env("GOOSE_WORKSPACE", "/env/Goosefile.toml")
        .build();

    assert_eq!(
        location(
            &host,
            Some("/flag.toml".into()),
            Some("/cfg.toml".into()),
            Fallback::Nothing,
        )
        .unwrap()
        .as_deref(),
        Some("/flag.toml")
    );
    assert_eq!(
        location(&host, None, Some("/cfg.toml".into()), Fallback::Nothing).unwrap(),
        None
    );
    assert_eq!(
        location(&host, None, Some("/cfg.toml".into()), Fallback::Configured)
            .unwrap()
            .as_deref(),
        Some("/env/Goosefile.toml")
    );

    let no_env = goose_ir::GlobalContext::isolated().build();
    assert_eq!(
        location(
            &no_env,
            None,
            Some("/cfg.toml".into()),
            Fallback::Configured
        )
        .unwrap()
        .as_deref(),
        Some("/cfg.toml")
    );
    assert_eq!(
        location(&no_env, None, None, Fallback::Configured).unwrap(),
        None
    );
    assert_eq!(
        location(&no_env, None, None, Fallback::Nothing).unwrap(),
        None
    );
}
