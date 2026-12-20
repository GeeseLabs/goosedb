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
use goose_exec::ExecutionConfig;
use goose_exec::distributed::WorkerNode;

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
        goose_io::io_storage_provider_with_spill_dir(None),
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
