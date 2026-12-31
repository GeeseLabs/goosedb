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

use api::cli::ConfigFiles;
use api::cli::OutputFormat;
use api::cli::parse_cli_from;
use api::config::client::ClientSettings;
use api::config::layers::*;
use goose_cli::test_utils as api;
use goose_control::TableAccess;
use goose_io::auth::Principal;
use goose_ir::GlobalContext;

#[test]
fn service_and_client_load_independent_settings() {
    let context = GlobalContext::isolated()
        .home_dir("/home/test".into())
        .host_file(
            "/home/test/.config/goose/goose.toml",
            b"[client]\ntiming=true\n[server]\ncatalog='deployment'".to_vec(),
        )
        .host_file("relative/goose/goose.toml", b"invalid".to_vec())
        .host_file("goose.toml", b"[client]\nformat='json'".to_vec())
        .host_file("/common", b"[execution]\nthreads=2".to_vec())
        .host_file("/service", b"[execution]\nthreads=3".to_vec())
        .env("XDG_CONFIG_HOME", "relative")
        .env("GOOSE_CONFIG", "/common")
        .env("GOOSE_SERVER_CONFIG", "/service")
        .build();
    let _scope = context.enter();
    let flags = ConfigFiles::default();
    let client = Settings::load_in(&context, &flags, false).unwrap();
    assert_eq!(client.file.client.catalog, None);
    // Project-local `./goose.toml` is not implicitly loaded; user config is.
    assert_eq!(client.file.client.format, None);
    assert_eq!(client.file.client.timing, Some(true));
    assert_eq!(client.file.execution.threads, Some(2));
    let server = Settings::load_in(&context, &flags, true).unwrap();
    assert_eq!(server.file.server.catalog.as_deref(), Some("deployment"));
    assert_eq!(server.file.client.timing, Some(true));
    assert_eq!(server.file.execution.threads, Some(3));
    let flags = ConfigFiles {
        config: Some("/common".into()),
        no_config: true,
    };
    let server = Settings::load_in(&context, &flags, true).unwrap();
    assert_eq!(server.file.server.catalog, None);
    assert_eq!(server.file.execution.threads, Some(2));
}

#[test]
fn relative_history_file_resolves_against_the_starting_directory() {
    #[cfg(windows)]
    let (home_dir, start_dir, etc_cfg, expected_start, expected_etc) = (
        r"C:\home\test",
        r"C:\work\start",
        r"C:\etc\goose-test.toml",
        r"C:\work\start\history.sql",
        r"C:\etc\history.sql",
    );
    #[cfg(not(windows))]
    let (home_dir, start_dir, etc_cfg, expected_start, expected_etc) = (
        "/home/test",
        "/work/start",
        "/etc/goose-test.toml",
        "/work/start/history.sql",
        "/etc/history.sql",
    );
    // A configuration file anchors relative paths at its own directory.
    for (env, config, expected) in [
        (Some("history.sql"), None, expected_start),
        (None, Some("history.sql"), expected_etc),
    ] {
        let mut host = GlobalContext::isolated()
            .home_dir(home_dir.into())
            .working_dir(start_dir.into());
        for path in [
            &format!("{home_dir}/.config/goose/goose.toml"),
            &format!("{home_dir}/.config/goose/config.toml"),
        ] {
            host = host.host_file(path, Vec::new());
        }
        if let Some(config) = config {
            host = host
                .host_file(
                    etc_cfg,
                    format!("[client]\nhistory_file = '{config}'").into_bytes(),
                )
                .env("GOOSE_CONFIG", etc_cfg);
        }
        if let Some(env) = env {
            host = host.env("GOOSE_HISTORY", env);
        }
        let host = host.build();
        let _scope = host.enter();
        let cli = parse_cli_from(["goose"]).unwrap();
        assert!(cli.command.is_none());
        let settings =
            ClientSettings::resolve(&host, &cli.sql.options, &cli.files, true, false).unwrap();
        assert_eq!(
            settings.editor.history_file.as_deref(),
            Some(std::path::Path::new(expected)),
            "{env:?} {config:?}"
        );
    }
}

#[test]
fn configuration_reports_each_winning_layer() {
    // 4 clean layers: defaults < user goose.toml < --config < env/CLI.
    let files = [
        ("/home/test/.config/goose/goose.toml", 2),
        ("/chosen/settings.toml", 4),
    ];
    for (last, args, env, expected) in [
        (0, vec![], None, "2\"  (user)"),
        (
            1,
            vec!["--config", "/chosen/settings.toml"],
            None,
            "4\"  (explicit)",
        ),
        (
            1,
            vec!["--config", "/chosen/settings.toml"],
            Some("5"),
            "5\"  (environment)",
        ),
        (
            1,
            vec!["--config", "/chosen/settings.toml", "--threads", "6"],
            Some("5"),
            "6\"  (command line)",
        ),
        (
            1,
            vec!["--no-config", "--config", "/chosen/settings.toml"],
            None,
            "4\"  (explicit)",
        ),
    ] {
        let mut host = GlobalContext::isolated().home_dir("/home/test".into());
        for (index, (path, threads)) in files.iter().enumerate() {
            let content = if index <= last {
                format!("[execution]\nthreads={threads}")
            } else {
                String::new()
            };
            host = host.host_file(path, content.into_bytes());
        }
        if let Some(value) = env {
            host = host.env("GOOSE_THREADS", value);
        }
        let host = host.build();
        let _scope = host.enter();
        let cli = parse_cli_from(["goose"].into_iter().chain(args)).unwrap();
        assert!(cli.command.is_none());
        let mut output = Vec::new();
        ClientSettings::resolve(&host, &cli.sql.options, &cli.files, false, true)
            .unwrap()
            .show(&mut output)
            .unwrap();
        assert!(
            String::from_utf8(output)
                .unwrap()
                .contains(&format!("threads = \"{expected}"))
        );
    }

    // Unix pipe defaults: TTY -> table with headers; non-TTY without format -> headerless TSV;
    // `--header` enables headers on piped TSV; explicit `--format csv/tsv` enables headers unless
    // `--no-header` is set; ambient AI_AGENT env vars never alter output format.
    let host = GlobalContext::isolated()
        .home_dir("/home/test".into())
        .host_file("/home/test/.config/goose/goose.toml", Vec::new())
        .env("AI_AGENT", "1")
        .env("CLAUDECODE", "1")
        .build();
    let _scope = host.enter();

    let bare = parse_cli_from(["goose", "-c", "SELECT 1"]).unwrap();
    let tty = ClientSettings::resolve(&host, &bare.sql.options, &bare.files, true, false).unwrap();
    assert_eq!(tty.format, OutputFormat::Table);
    assert!(tty.headers);
    assert!(!tty.explicit_format);

    let piped =
        ClientSettings::resolve(&host, &bare.sql.options, &bare.files, false, false).unwrap();
    assert_eq!(piped.format, OutputFormat::Tsv);
    assert!(!piped.headers);
    assert!(!piped.explicit_format);

    let piped_hdr = parse_cli_from(["goose", "--header", "-c", "SELECT 1"]).unwrap();
    let piped_hdr_settings = ClientSettings::resolve(
        &host,
        &piped_hdr.sql.options,
        &piped_hdr.files,
        false,
        false,
    )
    .unwrap();
    assert_eq!(piped_hdr_settings.format, OutputFormat::Tsv);
    assert!(piped_hdr_settings.headers);

    let explicit_tsv = parse_cli_from(["goose", "--format", "tsv", "-c", "SELECT 1"]).unwrap();
    let explicit_tsv_settings = ClientSettings::resolve(
        &host,
        &explicit_tsv.sql.options,
        &explicit_tsv.files,
        false,
        false,
    )
    .unwrap();
    assert_eq!(explicit_tsv_settings.format, OutputFormat::Tsv);
    assert!(explicit_tsv_settings.headers);
    assert!(explicit_tsv_settings.explicit_format);

    let explicit_tsv_no_hdr =
        parse_cli_from(["goose", "--format", "tsv", "--no-header", "-c", "SELECT 1"]).unwrap();
    let explicit_tsv_no_hdr_settings = ClientSettings::resolve(
        &host,
        &explicit_tsv_no_hdr.sql.options,
        &explicit_tsv_no_hdr.files,
        false,
        false,
    )
    .unwrap();
    assert_eq!(explicit_tsv_no_hdr_settings.format, OutputFormat::Tsv);
    assert!(!explicit_tsv_no_hdr_settings.headers);
    assert!(explicit_tsv_no_hdr_settings.explicit_format);
}

#[test]
fn catalog_writers_inherit_readers_only_when_omitted() {
    let mut reader = Principal::operator();
    reader.scopes.remove("cluster:admin");
    reader.roles = vec!["reader".into()];
    for (setting, can_write) in [
        ("", true),
        ("write_roles = []", false),
        ("write_roles = ['writer']", false),
        ("write_roles = ['reader']", true),
    ] {
        let text = format!("[auth.catalogs.data]\nallow_roles = ['reader']\n{setting}");
        let file: api::config::ServerConfigFile = toml::from_str(&text).unwrap();
        let policy = api::config::load_access_policy(&file.auth)
            .unwrap()
            .unwrap();
        assert!(policy.allows("data", &reader, TableAccess::Select));
        assert_eq!(
            policy.allows("data", &reader, TableAccess::Write),
            can_write,
            "{setting}"
        );
    }
}
