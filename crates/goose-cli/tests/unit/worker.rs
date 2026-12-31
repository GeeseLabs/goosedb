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

use api::worker::connect_tunnel_seeds;
use asyncband::shutdown as async_shutdown;
use goose_cli::test_utils as api;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_distributed::WorkerNode;
use goose_exec::ExecutionConfig;

#[tokio::test]
async fn connect_tunnel_seeds_uses_explicit_seed_and_ignores_private_bootstrap_url() {
    let control = ControlPlane::new(ControlPlaneConfig {
        mode: "serve".into(),
        num_threads: 1,
        ..Default::default()
    });
    // Simulate a container-private IP advertised via /api/v1/internal/worker/bootstrap
    // behind an L7 proxy or serverless edge endpoint.
    control.set_coordinator_http_url("http://10.255.255.1:8080".into());
    let http_server = HttpControlServer::bind("127.0.0.1:0", control.clone())
        .await
        .unwrap();
    let seed_url = format!("http://{}", http_server.local_addr());
    let (shutdown, guard) = async_shutdown::new();
    let watch_http = guard.watch();
    let server_task = tokio::spawn(async move {
        let _ = http_server.serve(watch_http).await;
    });

    let dead_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_url = format!("http://{}", dead_listener.local_addr().unwrap());
    drop(dead_listener);

    let mut worker = WorkerNode::start_tunnel_only(
        ExecutionConfig::default(),
        goose_lakehouse::io_storage_provider_with_spill_dir(None),
        None,
        None,
    )
    .unwrap();
    let seeds = vec![dead_url, seed_url.clone()];
    let mut coord_url = seeds[0].clone();
    let channel = connect_tunnel_seeds(&worker, "w-tunnel-seed", &seeds, &mut coord_url, None)
        .await
        .unwrap();

    assert_eq!(coord_url, seed_url);
    assert!(channel.rpc_addr().starts_with("tunnel://w-tunnel-seed#"));
    assert!(
        control
            .cluster
            .list_workers()
            .iter()
            .any(|w| w.worker_id == "w-tunnel-seed")
    );

    channel.close().await;
    worker.stop();
    shutdown.request_shutdown();
    let _ = server_task.await;
}

#[test]
fn worker_daemon_flock_subcommands_and_global_logging_flags_parse() {
    // Existing daemon syntax stays fully compatible.
    let daemon = api::cli::parse_cli_from([
        "goose",
        "worker",
        "--join",
        "http://127.0.0.1:8080",
        "--id",
        "w1",
        "--threads",
        "4",
    ])
    .unwrap();
    match daemon.command {
        Some(api::cli::Command::Worker(args)) => {
            assert_eq!(args.join.as_deref(), Some("http://127.0.0.1:8080"));
            assert_eq!(args.id.as_deref(), Some("w1"));
            assert_eq!(args.threads, Some(4));
        }
        other => panic!("expected Worker daemon, got {other:?}"),
    }

    // Removed `goose worker {list, ls, drain, undrain}` subcommands are rejected.
    for removed in [
        &["goose", "worker", "list"][..],
        &["goose", "worker", "ls"][..],
        &["goose", "worker", "drain", "node-1"][..],
        &["goose", "worker", "undrain", "node-1"][..],
    ] {
        assert!(
            api::cli::parse_cli_from(removed.iter().copied()).is_err(),
            "expected removed worker subcommand to fail: {removed:?}"
        );
    }

    // `goose flock workers` & alias `ls`, including global logging flags before subcommand.
    let list = api::cli::parse_cli_from([
        "goose",
        "--log-level",
        "info",
        "--log-format",
        "json",
        "flock",
        "workers",
        "--connect",
        "http://127.0.0.1:8080",
        "--format",
        "json",
    ])
    .unwrap();
    assert_eq!(list.log_level, Some(api::cli::LogLevelArg::Info));
    assert_eq!(list.log_format, Some(api::cli::LogFormatArg::Json));
    match list.command {
        Some(api::cli::Command::Flock(args)) => {
            assert_eq!(
                args.remote.connect.as_deref(),
                Some("http://127.0.0.1:8080")
            );
            assert!(matches!(
                args.command,
                api::cli::FlockCommand::Workers {
                    format: api::cli::TableJsonFormat::Json
                }
            ));
        }
        other => panic!("expected Flock, got {other:?}"),
    }

    // `goose flock status`
    let status = api::cli::parse_cli_from([
        "goose",
        "flock",
        "status",
        "--connect",
        "http://127.0.0.1:8080",
        "--format",
        "json",
    ])
    .unwrap();
    match status.command {
        Some(api::cli::Command::Flock(args)) => {
            assert_eq!(
                args.remote.connect.as_deref(),
                Some("http://127.0.0.1:8080")
            );
            assert!(matches!(
                args.command,
                api::cli::FlockCommand::Status {
                    format: api::cli::TableJsonFormat::Json
                }
            ));
        }
        other => panic!("expected Flock, got {other:?}"),
    }

    // `goose flock drain <id> --wait --timeout 15s`
    let drain = api::cli::parse_cli_from([
        "goose",
        "flock",
        "drain",
        "node-1",
        "--connect",
        "http://127.0.0.1:8080",
        "--wait",
        "--timeout",
        "15s",
        "--format",
        "json",
    ])
    .unwrap();
    match drain.command {
        Some(api::cli::Command::Flock(args)) => match args.command {
            api::cli::FlockCommand::Drain {
                id,
                wait,
                timeout,
                format,
            } => {
                assert_eq!(id, "node-1");
                assert!(wait);
                assert_eq!(timeout.unwrap().as_secs(), 15);
                assert_eq!(format, api::cli::TableJsonFormat::Json);
            }
            other => panic!("expected FlockCommand::Drain, got {other:?}"),
        },
        other => panic!("expected Flock, got {other:?}"),
    }

    // `goose flock undrain <id>`
    let undrain = api::cli::parse_cli_from([
        "goose",
        "flock",
        "undrain",
        "node-1",
        "--connect",
        "http://127.0.0.1:8080",
    ])
    .unwrap();
    match undrain.command {
        Some(api::cli::Command::Flock(args)) => match args.command {
            api::cli::FlockCommand::Undrain { id, format } => {
                assert_eq!(id, "node-1");
                assert_eq!(format, api::cli::TableJsonFormat::Table);
            }
            other => panic!("expected FlockCommand::Undrain, got {other:?}"),
        },
        other => panic!("expected Flock, got {other:?}"),
    }

    // `goose flock reload`
    let reload = api::cli::parse_cli_from([
        "goose",
        "flock",
        "reload",
        "--connect",
        "http://127.0.0.1:8080",
        "--format",
        "json",
    ])
    .unwrap();
    match reload.command {
        Some(api::cli::Command::Flock(args)) => {
            assert!(matches!(
                args.command,
                api::cli::FlockCommand::Reload {
                    format: api::cli::TableJsonFormat::Json
                }
            ));
        }
        other => panic!("expected Flock, got {other:?}"),
    }

    // `--version` outputs `0.1.0 (<git_sha>)`.
    let version = api::cli::parse_cli_from(["goose", "--version"])
        .unwrap_err()
        .to_string();
    assert!(
        version.contains(goose_control::BUILD_VERSION),
        "version output missing BUILD_VERSION: {version}"
    );
    assert!(
        version.contains(goose_control::GIT_SHA),
        "version output missing GIT_SHA: {version}"
    );
}

#[test]
fn log_config_precedence_and_json_layout() {
    let ctx = goose_ir::GlobalContext::isolated()
        .env("GOOSE_LOG_LEVEL", "debug")
        .env("GOOSE_LOG_FORMAT", "json")
        .build();
    let (lvl, fmt) = api::execution_log::resolve_log_config(&ctx, None, None).unwrap();
    assert_eq!(lvl, Some(api::cli::LogLevelArg::Debug));
    assert_eq!(fmt, api::cli::LogFormatArg::Json);

    // Explicit CLI flags override env vars.
    let (lvl, fmt) = api::execution_log::resolve_log_config(
        &ctx,
        Some(api::cli::LogLevelArg::Error),
        Some(api::cli::LogFormatArg::Text),
    )
    .unwrap();
    assert_eq!(lvl, Some(api::cli::LogLevelArg::Error));
    assert_eq!(fmt, api::cli::LogFormatArg::Text);

    let bad_ctx = goose_ir::GlobalContext::isolated()
        .env("GOOSE_LOG_LEVEL", "verbose")
        .build();
    assert!(api::execution_log::resolve_log_config(&bad_ctx, None, None).is_err());

    let formatted = api::execution_log::format_log_record_json(
        "WARN",
        "goose_control::http",
        "auth denied",
        42,
    );
    let parsed: serde_json::Value = serde_json::from_slice(&formatted).unwrap();
    assert_eq!(parsed["timestamp_ms"], 42);
    assert_eq!(parsed["level"], "WARN");
    assert_eq!(parsed["target"], "goose_control::http");
    assert_eq!(parsed["message"], "auth denied");
}

#[test]
fn standalone_worker_defaults_to_confined_empty_local_roots() {
    let host = goose_ir::GlobalContext::isolated().build();
    let parsed =
        api::cli::parse_cli_from(["goose", "worker", "--join", "http://127.0.0.1:8080"]).unwrap();
    let Some(api::cli::Command::Worker(args)) = parsed.command else {
        panic!("expected Worker command");
    };
    let resolved = api::worker::resolve_worker_config(&host, &args, &Default::default()).unwrap();
    assert!(
        !resolved.allow_local_paths,
        "standalone worker must deny host local paths by default"
    );

    // Confined worker storage provider rejects decoding a local Parquet stage scan.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("host_secret.parquet");
    let schema = goose_ir::Schema::new(vec![goose_ir::Field::new(
        "id",
        goose_ir::DataType::Int64,
        false,
    )]);
    let batch = goose_vector::RowVector::new(
        std::sync::Arc::new(schema.clone()),
        vec![
            goose_vector::Vector::from_scalars(
                &goose_ir::DataType::Int64,
                &[goose_ir::ScalarValue::Int64(1)],
            )
            .unwrap(),
        ],
    )
    .unwrap();
    goose_io::write_parquet_file(&path, &schema, &[batch], 1024).unwrap();
    let src = goose_io::ParquetTableSource::open("secret", vec![path]).unwrap();
    let payload = goose_vector::TableSource::encode_stage_source(&src, &[])
        .unwrap()
        .unwrap();

    let provider = goose_lakehouse::io_storage_provider_with_policy(
        None,
        None,
        goose_io::LocationPolicy::confined(Vec::new()),
    );
    let err = match provider.decode_stage_source("secret", &schema, &payload, Vec::new(), false) {
        Ok(_) => panic!("confined worker storage provider must reject host local file stage scan"),
        Err(err) => err,
    };
    assert_eq!(err.code, goose_ir::ErrorCode::AccessDenied, "{err}");
}
