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

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_lakehouse::workspace::TrustPosture;
use goose_lakehouse::workspace::WorkspaceSpec;

#[test]
fn coordinator_rejects_client_compute_bindings() {
    let spec = WorkspaceSpec::parse(
        r#"[catalogs.prod]
type="remote"
endpoint="https://sg.example.com""#,
    )
    .unwrap();
    let control = ControlPlane::new(ControlPlaneConfig::default());
    assert!(control.reload_workspace(None, Some(&spec)).is_err());
}

#[test]
fn shuffle_uses_the_operator_snapshot_with_a_prefix_limited_grant() {
    let workspace = |region| {
        WorkspaceSpec::parse(&format!(
            r#"[auth.warehouse]
type="s3"
scope="s3://warehouse"
region="{region}"
access_key_id.literal="fixture"
secret_access_key.literal="fixture""#
        ))
        .unwrap()
    };
    let root = "s3://warehouse/tmp/shuffle";
    let control = ControlPlane::new(ControlPlaneConfig {
        shuffle_uri: Some(root.into()),
        shuffle_mode: goose_exec::ShuffleMode::ObjectStore,
        ..Default::default()
    });
    control
        .reload_workspace(None, Some(&workspace("one")))
        .unwrap();
    let session = control.session_overlay();
    control
        .reload_workspace(None, Some(&workspace("two")))
        .unwrap();
    let mut request = workspace("request");
    let auth = request.auth.remove("warehouse").unwrap();
    request.auth.insert("request".into(), auth);
    session
        .apply_workspace(&request, TrustPosture::RemoteUntrusted)
        .unwrap();
    for (request, region) in [(session, "one"), (control.session_overlay(), "two")] {
        let mut cfg = request
            .catalog
            .read_session()
            .config()
            .clone()
            .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
                worker_addrs: vec!["worker:1".into()],
            });
        request.configure_shuffle_for_test(&mut cfg).unwrap();
        assert_eq!(cfg.shuffle_credentials.len(), 1);
        let entry = &cfg.shuffle_credentials[0];
        assert_eq!(entry.prefix(), root);
        assert!(
            entry
                .properties()
                .contains(&("s3.region".into(), region.into()))
        );
    }
}

#[test]
fn internal_shuffle_secret_and_explicit_shuffle_credentials_are_isolated_from_user_sessions() {
    let root = "s3://flock/shuffle";
    let spec = WorkspaceSpec::parse(
        r#"[auth.shuffle_r2]
type="s3"
scope="s3://flock/shuffle/"
region="auto"
endpoint="https://objects.invalid"
access_key_id.literal="sample-id"
secret_access_key.literal="sample-secret"
internal=true"#,
    )
    .unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        shuffle_uri: Some(root.into()),
        shuffle_mode: goose_exec::ShuffleMode::Auto,
        ..Default::default()
    });
    control.reload_workspace(None, Some(&spec)).unwrap();
    let session = control.session_overlay();

    // User SQL sessions cannot resolve the internal shuffle secret for direct reads or writes.
    let user_creds = session
        .catalog
        .read_session()
        .credentials_for_location("s3://flock/shuffle/part_0.parquet")
        .unwrap();
    assert!(user_creds.is_empty());

    // Multi-worker tunnel execution still resolves the internal secret for object-store
    // shuffle.
    let mut cfg = session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["tunnel://w-1#1".into(), "tunnel://w-2#2".into()],
        });
    session.configure_shuffle_for_test(&mut cfg).unwrap();
    assert_eq!(cfg.shuffle_mode, goose_exec::ShuffleMode::ObjectStore);
    assert_eq!(cfg.shuffle_credentials.len(), 1);
    let entry = &cfg.shuffle_credentials[0];
    assert_eq!(entry.prefix(), root);
    assert!(
        entry
            .properties()
            .contains(&("s3.endpoint".into(), "https://objects.invalid".into()))
    );

    // Explicit ControlPlaneConfig::shuffle_credentials takes precedence and stays isolated.
    let explicit = goose_io::credentials::StorageCredentials::from_properties(
        root,
        std::collections::HashMap::from([
            ("s3.region".into(), "explicit-region".into()),
            ("s3.endpoint".into(), "https://explicit.invalid".into()),
        ]),
    )
    .unwrap();
    let isolated = ControlPlane::new(ControlPlaneConfig {
        shuffle_uri: Some(root.into()),
        shuffle_mode: goose_exec::ShuffleMode::ObjectStore,
        shuffle_credentials: Some(explicit),
        ..Default::default()
    });
    isolated.reload_workspace(None, Some(&spec)).unwrap();
    let isolated_session = isolated.session_overlay();
    assert!(
        isolated_session
            .catalog
            .read_session()
            .credentials_for_location("s3://flock/shuffle/part_0.parquet")
            .unwrap()
            .is_empty()
    );
    let mut isolated_cfg = isolated_session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["worker:1".into()],
        });
    isolated_session
        .configure_shuffle_for_test(&mut isolated_cfg)
        .unwrap();
    let explicit_props = isolated_cfg.shuffle_credentials[0].properties();
    assert!(explicit_props.contains(&("s3.region".into(), "explicit-region".into())));
}

#[test]
fn auto_shuffle_mode_on_direct_tcp_validates_uri_and_resolves_credentials() {
    let root = "s3://flock/auto-shuffle";
    let spec = WorkspaceSpec::parse(
        r#"[auth.shuffle_r2]
type="s3"
scope="s3://flock/auto-shuffle/"
region="us-east-1"
endpoint="https://objects.invalid"
access_key_id.literal="sample-id"
secret_access_key.literal="sample-secret"
internal=true"#,
    )
    .unwrap();
    let control = ControlPlane::new(ControlPlaneConfig {
        shuffle_uri: Some(root.into()),
        shuffle_mode: goose_exec::ShuffleMode::Auto,
        ..Default::default()
    });
    control.reload_workspace(None, Some(&spec)).unwrap();
    let session = control.session_overlay();

    // Pure direct-TCP workers under ShuffleMode::Auto must still resolve shuffle credentials
    // so three-tier dynamic overflow to S3 authenticates cleanly.
    let mut cfg = session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        });
    session.configure_shuffle_for_test(&mut cfg).unwrap();
    assert_eq!(cfg.shuffle_mode, goose_exec::ShuffleMode::Auto);
    assert_eq!(cfg.shuffle_credentials.len(), 1);
    let entry = &cfg.shuffle_credentials[0];
    assert_eq!(entry.prefix(), root);
    assert!(
        entry
            .properties()
            .contains(&("s3.endpoint".into(), "https://objects.invalid".into()))
    );

    // Local filesystem shuffle_uri must be rejected even under ShuffleMode::Auto on direct TCP.
    let local_control = ControlPlane::new(ControlPlaneConfig {
        shuffle_uri: Some("/tmp/local-not-allowed".into()),
        shuffle_mode: goose_exec::ShuffleMode::Auto,
        ..Default::default()
    });
    let local_session = local_control.session_overlay();
    let mut local_cfg = local_session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        });
    assert!(
        local_session
            .configure_shuffle_for_test(&mut local_cfg)
            .is_err()
    );

    // Prometheus metrics expose shuffle reservoir and deferred cleanup gauges/counters.
    let metrics = control.prometheus_metrics();
    for metric in [
        "goose_shuffle_reservoir_mem_bytes",
        "goose_shuffle_reservoir_inflight_local_slots",
        "goose_shuffle_reservoir_inflight_s3_slots",
        "goose_shuffle_reservoir_local_spill_bytes_total",
        "goose_shuffle_reservoir_s3_overflow_bytes_total",
        "goose_shuffle_reservoir_s3_overflow_blocks_total",
        "goose_shuffle_reservoir_gate_opens_total",
        "goose_shuffle_reservoir_backpressure_waits_total",
        "goose_shuffle_pending_cleanup_jobs",
        "goose_shuffle_reconciled_cleanups_total",
        "goose_shuffle_coalesce_retries_total",
    ] {
        assert!(
            metrics.contains(metric),
            "expected Prometheus metric {metric} in /metrics output"
        );
    }
}

#[test]
fn remote_warehouse_never_derives_implicit_goose_shuffle_uri() {
    // 1. Remote warehouse with shuffle_uri: None never derives `<warehouse>/_goose_shuffle`, and
    //    direct-TCP multi-worker Auto execution runs without shuffle_credentials.
    let auto_control = ControlPlane::new(ControlPlaneConfig {
        warehouse_location: Some("s3://prod-lake/warehouse".into()),
        shuffle_mode: goose_exec::ShuffleMode::Auto,
        shuffle_uri: None,
        ..Default::default()
    });
    let auto_session = auto_control.session_overlay();
    let mut tcp_cfg = auto_session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        });
    assert_eq!(tcp_cfg.shuffle_uri, None);
    auto_session
        .configure_shuffle_for_test(&mut tcp_cfg)
        .unwrap();
    assert_eq!(tcp_cfg.shuffle_uri, None);
    assert!(tcp_cfg.shuffle_credentials.is_empty());

    // 2. Explicit ShuffleMode::ObjectStore without shuffle_uri fails with an actionable error.
    let obj_control = ControlPlane::new(ControlPlaneConfig {
        warehouse_location: Some("s3://prod-lake/warehouse".into()),
        shuffle_mode: goose_exec::ShuffleMode::ObjectStore,
        shuffle_uri: None,
        ..Default::default()
    });
    let obj_session = obj_control.session_overlay();
    let mut obj_cfg = obj_session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["127.0.0.1:9001".into(), "127.0.0.1:9002".into()],
        });
    let obj_err = obj_session
        .configure_shuffle_for_test(&mut obj_cfg)
        .unwrap_err();
    assert!(
        obj_err.message.contains("--shuffle-uri") && obj_err.message.contains("direct-tcp"),
        "expected actionable shuffle_uri error, got: {}",
        obj_err.message
    );

    // 3. Multi-worker tunnel topology under ShuffleMode::Auto without shuffle_uri also fails fast.
    let mut tunnel_cfg = auto_session
        .catalog
        .read_session()
        .config()
        .clone()
        .with_execution_mode(goose_exec::ExecutionMode::DistributedTcp {
            worker_addrs: vec!["tunnel://tw-1#1".into(), "tunnel://tw-2#2".into()],
        });
    let tunnel_err = auto_session
        .configure_shuffle_for_test(&mut tunnel_cfg)
        .unwrap_err();
    assert!(
        tunnel_err.message.contains("--shuffle-uri") && tunnel_err.message.contains("direct-tcp"),
        "expected actionable multi-worker tunnel shuffle_uri error, got: {}",
        tunnel_err.message
    );
}
