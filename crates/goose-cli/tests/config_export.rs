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

use goose_cli::test_utils as api;
use goose_cli::test_utils::cli::*;
use goose_cli::test_utils::config::ServerConfigFile;
use goose_cli::test_utils::config::export;
use goose_cli::test_utils::repl::ReplSettings;

#[test]
fn cli_parses_config_export_without_adding_top_level_verbs() {
    let cli = parse_cli_from([
        "goose",
        "--no-config",
        "config",
        "export",
        "--format",
        "json",
        "--server",
        "--grant",
        "rw:s3://bucket/prefix/*",
    ])
    .unwrap();
    let Command::Config(ConfigCommand::Export(args)) = cli.command else {
        panic!("expected ConfigCommand::Export");
    };
    assert!(args.files.no_config);
    assert_eq!(args.format, ConfigExportFormat::Json);
    assert!(args.server);
    assert_eq!(args.grants, vec!["rw:s3://bucket/prefix/*"]);

    let root_cmd = <Cli as clap::CommandFactory>::command();
    let top_level: Vec<&str> = root_cmd
        .get_subcommands()
        .map(clap::Command::get_name)
        .collect();
    assert!(!top_level.contains(&"export"), "{top_level:?}");
    assert!(!top_level.contains(&"grant"), "{top_level:?}");
    assert!(top_level.contains(&"config"), "{top_level:?}");
}

#[test]
fn config_export_redacts_inline_secrets_and_auth_uris_and_round_trips() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let cfg_path = dir.join("server.toml");
    std::fs::write(
        &cfg_path,
        r#"
[client]
catalog = "https://user:supersecret@catalog.example.com/wh?sig=leak"

[connection.prod]
endpoint = "https://alice:pw123@coord.example.com:8443"

[server]
catalog = "s3://lake-bucket/main"
grants = ["r:s3://lake-bucket/raw/*"]
read_only = true
shuffle_uri = "https://suser:spass@shuffle.example.com/root?token=abc"

[auth]
token = "inline-secret-token-must-never-leak"
hmac_secret = "hmac-secret-must-never-leak"
hmac_issuer = "https://huser:hpass@issuer.example.com/hmac?k=secret"
oidc_issuer = "https://ouser:opass@idp.example.com/oidc?key=secret"
oidc_jwks_uri = "https://juser:jpass@idp.example.com/jwks.json?api_key=secret"

[[auth.tokens]]
token = "static-tok-must-never-leak"
subject = "ops"
tenant = "default"
"#,
    )
    .unwrap();

    let args = ConfigExportArgs {
        files: ConfigFiles {
            config: Some(cfg_path.clone()),
            no_config: true,
        },
        format: ConfigExportFormat::Toml,
        output: None,
        server: true,
        grants: vec![
            "rw:s3://lake-bucket/out/*".to_owned(),
            "r:https://guser:gpass@data.example.com/public/*".to_owned(),
            "m:abfs://mycontainer@myacct.dfs.core.windows.net/lake/*".to_owned(),
        ],
    };
    let exported_toml = export::render_cli_export(&args).unwrap();
    for forbidden in [
        "inline-secret-token-must-never-leak",
        "hmac-secret-must-never-leak",
        "static-tok-must-never-leak",
        "supersecret",
        "pw123",
        "sig=leak",
        "spass",
        "token=abc",
        "hpass",
        "k=secret",
        "opass",
        "key=secret",
        "jpass",
        "api_key=secret",
        "gpass",
    ] {
        assert!(
            !exported_toml.contains(forbidden),
            "exported TOML leaked secret '{forbidden}':\n{exported_toml}"
        );
    }

    let reparsed: ServerConfigFile = toml::from_str(&exported_toml).unwrap();
    assert_eq!(reparsed.server.read_only, Some(true));
    assert_eq!(reparsed.server.grants[0], "rw:s3://lake-bucket/out/*");
    assert!(!reparsed.server.grants[1].contains("gpass"));
    assert_eq!(
        reparsed.server.grants[2],
        "m:az://mycontainer@myacct/lake/*"
    );
    assert!(reparsed.auth.token.is_none());
    assert!(reparsed.auth.hmac_secret.is_none());
    assert!(reparsed.auth.tokens.is_empty());

    // JSON export also round-trips cleanly.
    let json_args = ConfigExportArgs {
        format: ConfigExportFormat::Json,
        ..args
    };
    let exported_json = export::render_cli_export(&json_args).unwrap();
    let reparsed_json: ServerConfigFile = serde_json::from_str(&exported_json).unwrap();
    assert_eq!(reparsed_json.server.grants, reparsed.server.grants);

    // Client-only export omits server/auth/access/pool sections and empty arrays entirely,
    // so layering it over a server config never clears host grants and `./goose.toml` loads
    // cleanly.
    let client_args = ConfigExportArgs {
        files: ConfigFiles {
            config: Some(cfg_path.clone()),
            no_config: true,
        },
        format: ConfigExportFormat::Toml,
        output: None,
        server: false,
        grants: Vec::new(),
    };
    let client_toml = export::render_cli_export(&client_args).unwrap();
    for forbidden_section in [
        "[server]",
        "[auth]",
        "[access]",
        "[pool]",
        "grants = []",
        "cors_allow_origins = []",
        "token_file",
    ] {
        assert!(
            !client_toml.contains(forbidden_section),
            "client export must omit '{forbidden_section}':\n{client_toml}"
        );
    }
    let client_json = export::render_cli_export(&ConfigExportArgs {
        format: ConfigExportFormat::Json,
        ..client_args
    })
    .unwrap();
    let client_json_val: serde_json::Value = serde_json::from_str(&client_json).unwrap();
    for key in ["server", "auth", "access", "pool"] {
        assert!(
            client_json_val.get(key).is_none(),
            "client JSON export must omit '{key}': {client_json}"
        );
    }
    let client_parsed: ServerConfigFile = toml::from_str(&client_toml).unwrap();
    assert!(client_parsed.server.grants.is_empty());
    assert!(client_parsed.server.catalog.is_none());
    assert!(client_parsed.auth.oidc_jwks_uri.is_none());

    // Client-only export also strips `[auth].token_file` (server/explicit-only auth section).
    let tf_path = dir.join("token_file.toml");
    std::fs::write(
        &tf_path,
        "[client]\nformat = \"json\"\n[auth]\ntoken_file = \"/etc/goose/client.tok\"\n",
    )
    .unwrap();
    let tf_client_toml = export::render_cli_export(&ConfigExportArgs {
        files: ConfigFiles {
            config: Some(tf_path),
            no_config: true,
        },
        format: ConfigExportFormat::Toml,
        output: None,
        server: false,
        grants: Vec::new(),
    })
    .unwrap();
    assert!(!tf_client_toml.contains("[auth]"), "{tf_client_toml}");
    assert!(!tf_client_toml.contains("token_file"), "{tf_client_toml}");

    // Layering the exported client TOML as a user config over a host system config must preserve
    // host `[server].grants` without overwriting them with `[]`.
    let host_sys = dir.join("host_system.toml");
    std::fs::write(
        &host_sys,
        "[server]\ngrants = [\"r:s3://lake-bucket/raw/*\"]\n",
    )
    .unwrap();
    let overlay_path = dir.join("user_config.toml");
    std::fs::write(&overlay_path, &client_toml).unwrap();
    let layered = api::config::layers::Settings::from_paths(vec![
        (api::config::layers::Layer::System, host_sys),
        (api::config::layers::Layer::User, overlay_path),
    ])
    .unwrap();
    assert_eq!(
        layered.file.server.grants,
        vec!["r:s3://lake-bucket/raw/*".to_owned()]
    );

    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn repl_dot_config_export_writes_round_trippable_toml_and_json() {
    let dir = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&dir).unwrap();
    let out_toml = dir.join("exported.toml");
    let out_json = dir.join("exported.json");

    let mut settings = ReplSettings::new(OutputFormat::Markdown, false, false, false);
    settings.render.show_types = false;

    let script = format!(
        ".timer on\n.config show\n.config export \"{}\"\n.config export --format json \"{}\"\n",
        out_toml.display(),
        out_json.display()
    );
    let mut repl_out = Vec::new();
    api::repl::run(
        script.as_bytes(),
        &mut repl_out,
        settings.clone(),
        |_, _, _| Ok(None),
    )
    .unwrap();
    let repl_text = String::from_utf8(repl_out).unwrap();
    assert!(
        repl_text.contains("Exported configuration to"),
        "{repl_text}"
    );

    let disk_toml = std::fs::read_to_string(&out_toml).unwrap();
    for forbidden in ["[server]", "[auth]", "[access]", "[pool]", "grants = []"] {
        assert!(
            !disk_toml.contains(forbidden),
            "REPL export must omit '{forbidden}':\n{disk_toml}"
        );
    }
    let disk_parsed: ServerConfigFile = toml::from_str(&disk_toml).unwrap();
    assert_eq!(disk_parsed.repl.format, Some(OutputFormat::Markdown));
    assert_eq!(disk_parsed.output.timing, Some(true));
    assert_eq!(disk_parsed.repl.show_types, Some(false));

    // REPL export placed at `./goose.toml` loads cleanly as an implicit Project layer and never
    // clears host `[server].grants`.
    let base_sys = dir.join("system.toml");
    std::fs::write(&base_sys, "[server]\ngrants = [\"r:s3://restricted/*\"]\n").unwrap();
    let layered = api::config::layers::Settings::from_paths(vec![
        (api::config::layers::Layer::System, base_sys),
        (api::config::layers::Layer::Project, out_toml.clone()),
    ])
    .unwrap();
    assert_eq!(
        layered.file.server.grants,
        vec!["r:s3://restricted/*".to_owned()]
    );

    let disk_json = std::fs::read_to_string(&out_json).unwrap();
    let json_parsed: ServerConfigFile = serde_json::from_str(&disk_json).unwrap();
    assert_eq!(json_parsed.output.timing, Some(true));
    assert_eq!(json_parsed.repl.format, Some(OutputFormat::Markdown));

    assert!(export::dispatch_repl_config(&settings, "unknown").is_err());
    assert!(export::dispatch_repl_config(&settings, "export --format yaml").is_err());

    std::fs::remove_dir_all(dir).unwrap();
}
