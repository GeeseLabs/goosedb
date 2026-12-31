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

use api::cli::ShuffleCompressionArg;
use api::serve::*;
use goose_cli::test_utils as api;

#[test]
fn parse_shuffle_compression_env_accepts_aliases_and_rejects_invalid() {
    assert_eq!(
        parse_shuffle_compression_env("auto").unwrap(),
        ShuffleCompressionArg::Auto
    );
    assert_eq!(
        parse_shuffle_compression_env(" ON ").unwrap(),
        ShuffleCompressionArg::Always
    );
    assert_eq!(
        parse_shuffle_compression_env("always").unwrap(),
        ShuffleCompressionArg::Always
    );
    assert_eq!(
        parse_shuffle_compression_env("1").unwrap(),
        ShuffleCompressionArg::Always
    );
    assert_eq!(
        parse_shuffle_compression_env("off").unwrap(),
        ShuffleCompressionArg::Never
    );
    assert_eq!(
        parse_shuffle_compression_env("NEVER").unwrap(),
        ShuffleCompressionArg::Never
    );
    assert_eq!(
        parse_shuffle_compression_env("0").unwrap(),
        ShuffleCompressionArg::Never
    );
    assert!(parse_shuffle_compression_env("lz4").is_err());
}

#[test]
fn resolve_serve_config_requires_explicit_shuffle_uri_for_object_store_mode() {
    use api::cli::Command;
    use api::cli::parse_cli_from;
    use api::config::ServerConfigFile;

    // 1. `--shuffle-mode object-store` with a remote `--catalog` but no `--shuffle-uri` fails fast
    //    without deriving `<warehouse>/_goose_shuffle`.
    let cli = parse_cli_from([
        "goose",
        "serve",
        "--insecure-no-auth",
        "--catalog",
        "s3://prod-lake/warehouse",
        "--shuffle-mode",
        "object-store",
    ])
    .unwrap();
    let Some(Command::Serve(args)) = cli.command else {
        panic!("expected Serve command");
    };
    let host = goose_ir::GlobalContext::isolated().build();
    let err = match resolve_serve_config(&host, &args, &ServerConfigFile::default()) {
        Ok(_) => panic!("expected --shuffle-mode object-store without --shuffle-uri to fail"),
        Err(err) => err,
    };
    let rendered = format!("{err}");
    assert!(
        rendered.contains("--shuffle-uri") && rendered.contains("direct-tcp"),
        "expected actionable --shuffle-uri error, got: {rendered}"
    );

    // 2. `--shuffle-mode auto` with a remote `--catalog` succeeds and leaves `shuffle_uri` unset.
    let auto_cli = parse_cli_from([
        "goose",
        "serve",
        "--insecure-no-auth",
        "--catalog",
        "s3://prod-lake/warehouse",
        "--shuffle-mode",
        "auto",
    ])
    .unwrap();
    let Some(Command::Serve(auto_args)) = auto_cli.command else {
        panic!("expected Serve command");
    };
    let auto_resolved =
        resolve_serve_config(&host, &auto_args, &ServerConfigFile::default()).unwrap();
    assert!(auto_resolved.bearer.is_none());

    // 3. `--shuffle-mode object-store --shuffle-uri s3://...` succeeds cleanly.
    let ok_cli = parse_cli_from([
        "goose",
        "serve",
        "--insecure-no-auth",
        "--catalog",
        "s3://prod-lake/warehouse",
        "--shuffle-mode",
        "object-store",
        "--shuffle-uri",
        "s3://prod-lake/shuffle-scratch",
    ])
    .unwrap();
    let Some(Command::Serve(ok_args)) = ok_cli.command else {
        panic!("expected Serve command");
    };
    assert!(resolve_serve_config(&host, &ok_args, &ServerConfigFile::default()).is_ok());
}
