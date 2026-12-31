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

use api::cli::*;
use api::config::resolve_grants;
use goose_cli::test_utils as api;
use goose_io::policy::GrantMode;

#[test]
fn cli_parses_serve_and_worker_grants_without_adding_top_level_verbs() {
    let Some(Command::Serve(serve_args)) = parse_cli_from([
        "goose",
        "serve",
        "--grant",
        "r:s3://raw/*",
        "--grant",
        "m:s3://lake/*",
        "--grant",
        "rw:s3://out/*",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Serve command");
    };
    assert_eq!(
        serve_args.grants,
        vec!["r:s3://raw/*", "m:s3://lake/*", "rw:s3://out/*"]
    );

    let Some(Command::Worker(worker_args)) = parse_cli_from([
        "goose",
        "worker",
        "--join",
        "http://127.0.0.1:8080",
        "--grant",
        "r:s3://raw/*",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Worker command");
    };
    assert_eq!(worker_args.grants, vec!["r:s3://raw/*"]);

    let root_cmd = <Cli as clap::CommandFactory>::command();
    let top_level: Vec<&str> = root_cmd
        .get_subcommands()
        .map(clap::Command::get_name)
        .collect();
    assert!(!top_level.contains(&"grant"), "{top_level:?}");
}

#[test]
fn resolve_grants_enforces_precedence_and_rejects_malformed_specs() {
    let clean = goose_ir::GlobalContext::isolated().build();
    let from_file = resolve_grants(&clean, &[], &["r:s3://bucket/raw/*".to_owned()]).unwrap();
    assert_eq!(from_file.len(), 1);
    assert_eq!(from_file[0].mode, GrantMode::Read);

    // Explicit CLI grants override config file grants.
    let from_cli = resolve_grants(
        &clean,
        &["rw:s3://bucket/out/*".to_owned()],
        &["r:s3://bucket/raw/*".to_owned()],
    )
    .unwrap();
    assert_eq!(from_cli.len(), 1);
    assert_eq!(from_cli[0].mode, GrantMode::ReadWrite);

    // Malformed grant spec fails fast.
    assert!(resolve_grants(&clean, &["bad-grant".to_owned()], &[]).is_err());
    assert!(resolve_grants(&clean, &["x:s3://bucket/*".to_owned()], &[]).is_err());

    // P1-1: Separator-only GOOSE_GRANTS must fail closed instead of silently clearing file grants.
    let bad_env = goose_ir::GlobalContext::isolated()
        .env("GOOSE_GRANTS", " , \n , ")
        .build();
    assert!(resolve_grants(&bad_env, &[], &["r:s3://restricted/*".to_owned()]).is_err());

    // P1-2: worker_location_policy blocks user query access to scratch_dir and remote_spill_uri
    // while honoring explicit --grant prefixes.
    let scratch = std::env::temp_dir().join(goose_io::new_run_id());
    std::fs::create_dir_all(&scratch).unwrap();
    let Some(Command::Worker(worker_args)) = parse_cli_from([
        "goose",
        "worker",
        "--scratch-dir",
        scratch.to_str().unwrap(),
        "--remote-spill-uri",
        "s3://spill-bucket/_goose_spill",
        "--grant",
        "r:s3://data-bucket/raw/*",
    ])
    .unwrap()
    .command
    else {
        panic!("expected Worker command");
    };
    let resolved = api::worker::resolve_worker_config(
        &clean,
        &worker_args,
        &api::config::ServerConfigFile::default(),
    )
    .unwrap();
    let policy = api::worker::worker_location_policy(&resolved);
    assert!(
        policy
            .check_read_path("s3://data-bucket/raw/a.parquet")
            .is_ok()
    );
    assert!(
        policy
            .check_read_path("s3://spill-bucket/_goose_spill/x")
            .is_err()
    );
    assert!(
        policy
            .check_write_path("s3://spill-bucket/_goose_spill/x")
            .is_err()
    );
    assert!(
        policy
            .check_read_path(&scratch.join("leak.parquet").to_string_lossy())
            .is_err()
    );
    std::fs::remove_dir_all(&scratch).unwrap();
}
