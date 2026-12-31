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

use goose_cli::test_utils::cli::Command;
use goose_cli::test_utils::cli::parse_cli_from;
use goose_cli::test_utils::config::ServerConfigFile;

#[test]
fn serve_and_worker_cli_flags_parse_remote_spill_slow_query_and_concurrency() {
    let cli = parse_cli_from([
        "goose",
        "serve",
        "--remote-spill-uri",
        "s3://my-bucket/_goose_spill",
        "--slow-query-ms",
        "250",
        "--max-concurrent-jobs",
        "8",
        "--max-queued-jobs",
        "32",
    ])
    .unwrap();
    let Some(Command::Serve(serve_args)) = cli.command else {
        panic!("expected Serve command");
    };
    let host = goose_ir::GlobalContext::isolated().build();
    let resolved = goose_cli::test_utils::serve::resolve_serve_config(
        &host,
        &serve_args,
        &ServerConfigFile::default(),
    )
    .unwrap();
    assert_eq!(
        resolved.remote_spill_uri.as_deref(),
        Some("s3://my-bucket/_goose_spill")
    );
    assert_eq!(resolved.slow_query_ms, Some(250));
    assert_eq!(resolved.max_concurrent_jobs, Some(8));
    assert_eq!(resolved.max_queued_jobs, Some(32));

    // Reject non-remote --remote-spill-uri and zero --max-concurrent-jobs.
    let bad_spill = parse_cli_from(["goose", "serve", "--remote-spill-uri", "/tmp/local"]).unwrap();
    let Some(Command::Serve(bad_spill_args)) = bad_spill.command else {
        panic!("expected Serve");
    };
    assert!(
        goose_cli::test_utils::serve::resolve_serve_config(
            &host,
            &bad_spill_args,
            &ServerConfigFile::default()
        )
        .is_err()
    );

    let bad_conc = parse_cli_from(["goose", "serve", "--max-concurrent-jobs", "0"]).unwrap();
    let Some(Command::Serve(bad_conc_args)) = bad_conc.command else {
        panic!("expected Serve");
    };
    assert!(
        goose_cli::test_utils::serve::resolve_serve_config(
            &host,
            &bad_conc_args,
            &ServerConfigFile::default()
        )
        .is_err()
    );

    // Worker also parses and validates --remote-spill-uri.
    let worker_cli = parse_cli_from([
        "goose",
        "worker",
        "--remote-spill-uri",
        "gs://my-bucket/spill",
    ])
    .unwrap();
    let Some(Command::Worker(worker_args)) = worker_cli.command else {
        panic!("expected Worker");
    };
    let worker_cfg = goose_cli::test_utils::worker::resolve_worker_config(
        &host,
        &worker_args,
        &ServerConfigFile::default(),
    )
    .unwrap();
    assert_eq!(
        worker_cfg.remote_spill_uri.as_deref(),
        Some("gs://my-bucket/spill")
    );

    let bad_worker =
        parse_cli_from(["goose", "worker", "--remote-spill-uri", "/tmp/local"]).unwrap();
    let Some(Command::Worker(bad_worker_args)) = bad_worker.command else {
        panic!("expected Worker");
    };
    assert!(
        goose_cli::test_utils::worker::resolve_worker_config(
            &host,
            &bad_worker_args,
            &ServerConfigFile::default()
        )
        .is_err()
    );
}
