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

pub mod counting_source;
pub mod iceberg_v3;
pub mod mock_rest;
pub mod mock_s3;
pub mod orders;
pub mod sales;
#[path = "../../../goose-test-utils/src/test_dir.rs"]
pub mod test_dir;
pub mod worker_proxy;

use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_exec::ExecutionConfig;
use goose_exec::distributed::WorkerNode;

pub use crate::parquet_fixture::make_batch as row_batch;
use crate::worker_fixture::local_worker;

pub fn start_local_worker(threads: usize) -> WorkerNode {
    local_worker(ExecutionConfig::default().with_num_drivers(threads))
}

pub fn registered_worker(control: &ControlPlane, name: &str, token: Option<&str>) -> WorkerNode {
    let worker = WorkerNode::start_with_storage_and_token(
        "127.0.0.1:0",
        ExecutionConfig::default().with_num_drivers(2),
        goose_io::io_storage_provider(),
        token.map(goose_exec::distributed::transport::RpcAuthToken::new),
    )
    .unwrap();
    control
        .register_worker(name.into(), worker.addr(), None, worker.cpu_cores())
        .unwrap();
    worker
}

pub fn local_coordinator(threads: usize, scale_out_threshold_bytes: u64) -> ControlPlane {
    ControlPlane::new(ControlPlaneConfig {
        allow_local_paths: true,
        mode: "coordinator".into(),
        scale_out_threshold_bytes,
        num_threads: threads,
        ..Default::default()
    })
}

pub fn workspace(dsl: &str) -> goose_io::workspace::WorkspaceSpec {
    goose_io::workspace::WorkspaceSpec::parse(dsl).unwrap()
}

pub fn edit_workspace(control: &ControlPlane, dsl: &str) {
    let mut spec = control.catalog.read_session().workspace().clone();
    let patch = workspace(dsl);
    if patch == Default::default() {
        spec = patch;
    } else {
        spec.catalogs.extend(patch.catalogs);
        if patch.defaults.catalog.is_some() {
            spec.defaults.catalog = patch.defaults.catalog;
        }
    }
    control
        .apply_workspace(&spec, goose_io::workspace::TrustPosture::TrustedHost)
        .unwrap();
}

pub async fn job_rows(url: &str, id: &str, headers: &[(&str, &str)]) -> serde_json::Value {
    let mut headers = headers.to_vec();
    headers.push(("Accept", "application/json"));
    let response =
        goose_control::http_request("GET", &format!("{url}/{id}/results"), None, &headers)
            .await
            .unwrap();
    assert_eq!(
        response.status,
        200,
        "{}",
        String::from_utf8_lossy(&response.body)
    );
    serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["rows"].take()
}

/// Fetch the job and its separate result stream for relational parity assertions.
pub async fn run_job(
    url: &str,
    payload: &serde_json::Value,
) -> exn::Result<goose_control::HttpResponse, goose_control::ControlError> {
    let mut response = goose_control::http_post_json(url, payload).await?;
    if response.status == 202 {
        let id = serde_json::from_slice::<serde_json::Value>(&response.body).unwrap()["job_id"]
            .as_str()
            .unwrap()
            .to_owned();
        loop {
            response =
                goose_control::http_request("GET", &format!("{url}/{id}?wait_ms=5000"), None, &[])
                    .await?;
            let state = serde_json::from_slice::<serde_json::Value>(&response.body).unwrap();
            if matches!(
                state["state"].as_str(),
                Some("SUCCEEDED" | "CANCELLED" | "FAILED")
            ) {
                break;
            }
        }
    }
    if response.status == 200 {
        let mut job: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
        assert!(job.get("rows").is_none());
        if job["state"] == "SUCCEEDED" {
            job["rows"] = job_rows(url, job["job_id"].as_str().unwrap(), &[]).await;
            response.body = serde_json::to_vec(&job).unwrap();
        }
    }
    Ok(response)
}

pub struct TestHttpServer {
    pub addr: std::net::SocketAddr,
    shutdown: asyncband::shutdown::Shutdown,
    task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
}
impl TestHttpServer {
    pub async fn start(control: ControlPlane) -> Self {
        let server = goose_control::HttpControlServer::bind("127.0.0.1:0", control)
            .await
            .unwrap();
        let addr = server.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        let task = tokio::spawn(server.serve(guard.watch()));
        Self {
            addr,
            shutdown,
            task,
        }
    }

    pub fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    pub async fn stop(self) {
        self.shutdown.request_shutdown();
        self.task.await.unwrap().unwrap();
    }
}
