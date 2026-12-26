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

use goose_exec::distributed::protocol::WireMessage;
use goose_exec::distributed::transport;
use serde::Deserialize;
use serde::Serialize;
use serde_json::json;

use super::HttpOut;
use super::ParsedHttpRequest;
use super::router::parse_json;
use super::router::unknown_route;
use super::spawn_checked;
use crate::ControlError;
use crate::ControlPlane;

#[derive(Serialize)]
struct LocalEngineStatus {
    threads: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    local_files_root: Option<String>,
}

#[derive(Serialize)]
struct ClusterResponse {
    #[serde(flatten)]
    cluster: crate::ClusterSnapshot,
    cache: serde_json::Value,
    sandbox: SandboxPosture,
    local_engine: LocalEngineStatus,
}

#[derive(Serialize)]
struct SandboxPosture {
    local_path_confinement: bool,
    auth_required: bool,
    read_only: bool,
    memory_limit_bytes: Option<usize>,
    default_max_scan_bytes: Option<u64>,
    default_timeout_ms: Option<u64>,
    scratch_enabled: bool,
    pub job_store_tier: String,
    object_cache_enabled: bool,
    max_cell_input_rows: usize,
    max_cell_input_bytes: usize,
    notebooks_enabled: bool,
}

impl SandboxPosture {
    fn from_control(control: &ControlPlane) -> Self {
        let _global = control.global_context().enter();
        let session = control.catalog.read_session();
        let job = &control.jobs.options;
        let baseline = control.baseline();
        let limits = baseline.runtime.workspace_limits();
        Self {
            local_path_confinement: matches!(
                session.location_policy().local,
                goose_io::LocalPathPolicy::Confined { .. }
            ),
            auth_required: control.auth_state().requires_auth(),
            read_only: job.read_only,
            memory_limit_bytes: baseline.tables.as_ref().map_or_else(
                || session.config().memory_limit_bytes,
                |tables| tables.config().memory_limit_bytes,
            ),
            default_max_scan_bytes: job.default_max_scan_bytes.or(limits.max_scan_bytes),
            default_timeout_ms: job.default_timeout_ms.or(limits.timeout_ms),
            scratch_enabled: control.spill_dir.is_some(),
            job_store_tier: job.job_store_tier.as_str().into(),
            object_cache_enabled: goose_io::caching::process_cache().is_some(),
            max_cell_input_rows: job.max_input_rows,
            max_cell_input_bytes: job.max_input_bytes,
            notebooks_enabled: job.notebooks_dir.is_some(),
        }
    }
}

#[derive(Deserialize)]
struct RegisterWorkerRequest {
    #[serde(default, deserialize_with = "crate::cluster::id_json::optional")]
    instance_id: Option<u64>,
    worker_id: String,
    rpc_addr: String,
    #[serde(default)]
    http_addr: Option<String>,
    #[serde(default = "default_cores")]
    cpu_cores: usize,
    #[serde(default)]
    memory_budget_bytes: Option<u64>,
    #[serde(default)]
    protocol_version: Option<u32>,
    #[serde(default)]
    engine_version: Option<String>,
    #[serde(default)]
    git_sha: Option<String>,
}

fn default_cores() -> usize {
    goose_ir::GlobalContext::current().available_parallelism()
}

#[derive(Deserialize)]
struct HeartbeatRequest {
    cache: Option<goose_io::caching::CacheStats>,
    worker_id: String,
    #[serde(deserialize_with = "crate::cluster::generation_json::deserialize")]
    generation: u64,
    #[serde(default)]
    active_tasks: usize,
    #[serde(default)]
    cpu_cores: Option<usize>,
    #[serde(default)]
    memory_budget_bytes: Option<u64>,
    #[serde(default)]
    shuffle_reservoir: Option<crate::cluster::WorkerShuffleReservoirStats>,
}

pub(super) async fn get_workspace(control: &ControlPlane) -> HttpOut {
    let ctrl = control.clone();
    match spawn_checked("Read workspace task failed", move || {
        crate::workspace_api::get_workspace(&ctrl)
    })
    .await
    {
        Ok(doc) => {
            let out = HttpOut::json(200, &doc);
            if doc.etag.is_empty() {
                out
            } else {
                out.with_header("ETag", format!("\"{}\"", doc.etag))
            }
        }
        Err(error) => HttpOut::error(&error),
    }
}

pub(super) async fn put_workspace(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let dry_run = match req.query.get("dry_run").map(String::as_str) {
        None => false,
        Some("true" | "1") => true,
        Some("false" | "0") => false,
        Some(_) => {
            return HttpOut::error(&ControlError::invalid_request(
                "Invalid dry_run query parameter; expected true or false",
            ));
        }
    };
    let parsed: crate::workspace_api::PutWorkspaceRequest = match parse_json(&req.body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    let ctrl = control.clone();
    match spawn_checked("Save workspace task failed", move || {
        crate::workspace_api::put_workspace(&ctrl, parsed, dry_run)
    })
    .await
    {
        Ok(res) => {
            let out = HttpOut::json(200, &res);
            if res.etag.is_empty() {
                out
            } else {
                out.with_header("ETag", format!("\"{}\"", res.etag))
            }
        }
        Err(error) => HttpOut::error(&error),
    }
}

pub(super) async fn cluster_reload(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    if !req.body.is_empty()
        && serde_json::from_slice::<serde_json::Value>(&req.body).ok() != Some(json!({}))
    {
        return HttpOut::error(&ControlError::invalid_request(
            "Expected an empty body or empty JSON object",
        ));
    }
    let ctrl = control.clone();
    match spawn_checked("Server reload task failed", move || ctrl.reload()).await {
        Ok(summary) => HttpOut::json(200, &summary),
        Err(error) => HttpOut::error(&error),
    }
}

pub(super) fn cluster_status(control: &ControlPlane) -> HttpOut {
    let threads = control.catalog.read_session().config().num_drivers;
    HttpOut::json(
        200,
        &ClusterResponse {
            cluster: control.cluster.snapshot(&control.mode),
            cache: control.cache_stats(),
            sandbox: SandboxPosture::from_control(control),
            local_engine: LocalEngineStatus {
                threads,
                local_files_root: control
                    .local_files_root
                    .as_ref()
                    .map(|p| p.display().to_string()),
            },
        },
    )
}

pub(super) async fn register_worker(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let parsed: RegisterWorkerRequest = match parse_json(&req.body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    if let Err(err) = crate::cluster::validate_worker_version_with_git_sha(
        &parsed.worker_id,
        parsed.protocol_version,
        parsed.engine_version.as_deref(),
        parsed.git_sha.as_deref(),
    ) {
        let response = HttpOut::error(&err);
        let log_id = parsed.worker_id;
        goose_io::execution_log::warning("registration_failed", || {
            let id = crate::ClusterState::valid_worker_id(&log_id).then_some(&log_id);
            json!({"role":"serve","worker_id":id,"http_status":response.status,
            "error_code":err.code.as_str()})
        });
        return response;
    }
    let ctrl = control.clone();
    let worker_id = parsed.worker_id;
    let log_id = worker_id.clone();
    let memory_budget_bytes = parsed.memory_budget_bytes;
    let build = crate::cluster::WorkerBuildInfo::from_registration(
        parsed.protocol_version,
        parsed.engine_version,
        parsed.git_sha,
    );
    let res = spawn_checked("Join error", move || {
        let mut entry = ctrl.register_worker_instance(
            worker_id.clone(),
            parsed.rpc_addr,
            parsed.http_addr,
            parsed.cpu_cores,
            parsed.instance_id,
            build,
        )?;
        if memory_budget_bytes.is_some() {
            ctrl.cluster
                .set_worker_memory_budget(&worker_id, memory_budget_bytes);
            entry.memory_budget_bytes = memory_budget_bytes;
        }
        Ok(entry)
    })
    .await;
    match res {
        Ok(entry) => HttpOut::json(200, &entry),
        Err(e) => {
            let response = HttpOut::error(&e);
            goose_io::execution_log::warning("registration_failed", || {
                // Omit malformed identifiers and never log the request body.
                let id = crate::ClusterState::valid_worker_id(&log_id).then_some(&log_id);
                json!({"role":"serve","worker_id":id,"http_status":response.status,
                "error_code":e.code.as_str(),"errno":goose_io::execution_log::os_errno(&e.message)})
            });
            response
        }
    }
}

pub(super) fn worker_heartbeat(req: &ParsedHttpRequest, control: &ControlPlane) -> HttpOut {
    let parsed: HeartbeatRequest = match parse_json(&req.body) {
        Ok(v) => v,
        Err(resp) => return resp,
    };
    match control
        .cluster
        .record_heartbeat(crate::cluster::WorkerHeartbeat {
            worker_id: &parsed.worker_id,
            generation: Some(parsed.generation),
            active_tasks: parsed.active_tasks,
            cpu_cores: parsed.cpu_cores,
            cache: parsed.cache,
            memory_budget_bytes: parsed.memory_budget_bytes,
            shuffle_reservoir: parsed.shuffle_reservoir,
        }) {
        Ok(entry) => HttpOut::json(200, &entry),
        Err(e) => HttpOut::error(&e),
    }
}

pub(super) fn worker_drain_or_undrain(
    path: &str,
    req: &ParsedHttpRequest,
    control: &ControlPlane,
) -> HttpOut {
    if let Some(id) = path
        .strip_prefix("/api/v1/internal/worker/")
        .and_then(|rest| rest.strip_suffix("/drain"))
        .filter(|id| !id.is_empty() && !id.contains('/'))
    {
        #[derive(Default, Deserialize)]
        struct DrainRequest {
            #[serde(
                default,
                deserialize_with = "crate::cluster::generation_json::optional"
            )]
            generation: Option<u64>,
            active_tasks: Option<usize>,
        }
        let request = if req.body.is_empty() {
            DrainRequest::default()
        } else {
            match parse_json(&req.body) {
                Ok(request) => request,
                Err(resp) => return resp,
            }
        };
        if let (Some(generation), Some(active)) = (request.generation, request.active_tasks)
            && let Err(e) =
                control
                    .cluster
                    .record_heartbeat(crate::cluster::WorkerHeartbeat::basic(
                        id,
                        Some(generation),
                        active,
                        None,
                    ))
        {
            return HttpOut::error(&e);
        }
        return drain_worker(id, request.generation, control);
    }
    if let Some(id) = path
        .strip_prefix("/api/v1/internal/worker/")
        .and_then(|rest| rest.strip_suffix("/undrain"))
        .filter(|id| !id.is_empty() && !id.contains('/'))
    {
        #[derive(Default, Deserialize)]
        struct UndrainRequest {
            #[serde(
                default,
                deserialize_with = "crate::cluster::generation_json::optional"
            )]
            generation: Option<u64>,
        }
        let request = if req.body.is_empty() {
            UndrainRequest::default()
        } else {
            match parse_json(&req.body) {
                Ok(request) => request,
                Err(resp) => return resp,
            }
        };
        return undrain_worker(id, request.generation, control);
    }
    unknown_route(req)
}

pub(super) async fn worker_slots(
    id: &str,
    req: &ParsedHttpRequest,
    control: &ControlPlane,
) -> HttpOut {
    let Some(worker) = control.cluster.registration_snapshot(id) else {
        return HttpOut::not_found("Unknown worker");
    };
    let after = match req.query.get("after").map(|s| s.parse::<u64>()).transpose() {
        Ok(seq) => seq.unwrap_or(0),
        Err(_) => {
            return HttpOut::error(&ControlError::invalid_request("Invalid slot event cursor"));
        }
    };
    let auth = control.cluster.rpc_auth();
    let result = spawn_checked("Read worker slot counters", move || {
        let _auth = transport::RpcAuthScope::enter(auth.as_ref());
        let message = transport::send_rpc(&worker.rpc_addr, &WireMessage::ReadWorkerSlots { after })
            .map_err(ControlError::from_distributed)?;
        match message {
            WireMessage::WorkerSlots { instance_id, snapshot } if instance_id == worker.instance_id => {
                let drivers: Vec<_> = snapshot.drivers.into_iter().map(|d| {
                    json!({
                        "tenant": d.tenant, "weight": d.weight,
                        "service_ns": d.service_ns, "runnable": d.runnable,
                    })
                }).collect();
                let events: Vec<_> = snapshot.events.into_iter().map(|e| {
                    json!({
                        "sequence": e.sequence, "elapsed_ns": e.elapsed_ns, "ticket": e.ticket,
                        "job": e.job, "stage": e.stage, "tenant": e.tenant, "action": e.action as u8,
                        "occupied": e.occupied, "pending": e.pending,
                    })
                }).collect();
                Ok(json!({
                    "worker_id": worker.worker_id, "instance_id": instance_id.to_string(),
                    "capacity": snapshot.capacity, "occupied": snapshot.occupied,
                    "pending": snapshot.pending, "drivers": drivers,
                    "thread_cpu_clock": snapshot.thread_cpu_clock,
                    "remote_payload_bytes": snapshot.remote_payload_bytes,
                    "remote_read_ns": snapshot.remote_read_ns, "elapsed_ns": snapshot.elapsed_ns,
                    "peak": snapshot.peak, "weight_conflicts": snapshot.conflicts, "events": events,
                }))
            }
            WireMessage::Error {
                code,
                message,
                report,
            } => {
                let mut err = ControlError::new(code, message);
                if let Some(rep) = report {
                    err = err.with_report(*rep);
                }
                Err(err.into())
            }
            _ => Err(ControlError::transport("Worker changed during slot sampling").into()),
        }
    })
    .await;
    match result {
        Ok(data) => HttpOut::json(200, &data),
        Err(e) => HttpOut::error(&e),
    }
}

pub(super) fn patch_worker(id: &str, body: &[u8], control: &ControlPlane) -> HttpOut {
    #[derive(Deserialize)]
    struct WorkerPatch {
        state: String,
        generation: Option<serde_json::Value>,
    }

    let Ok(patch) = serde_json::from_slice::<WorkerPatch>(body) else {
        return HttpOut::error(&ControlError::invalid_request("Expected a worker state"));
    };
    if !matches!(patch.state.as_str(), "draining" | "healthy") {
        return HttpOut::error(&ControlError::invalid_request(
            "Only 'draining' and 'healthy' states are supported",
        ));
    }
    // The cluster snapshot uses decimal strings so browsers can round-trip every u64.
    let generation = match patch.generation {
        None => None,
        Some(value) => {
            let Some(generation) = value.as_u64().or_else(|| value.as_str()?.parse().ok()) else {
                return HttpOut::error(&ControlError::invalid_request("Invalid worker generation"));
            };
            Some(generation)
        }
    };
    match patch.state.as_str() {
        "draining" => drain_worker(id, generation, control),
        "healthy" => undrain_worker(id, generation, control),
        _ => unreachable!(),
    }
}

fn drain_worker(id: &str, generation: Option<u64>, control: &ControlPlane) -> HttpOut {
    match control.cluster.drain_worker_generation(id, generation) {
        Ok(entry) => {
            let cluster = &control.cluster;
            let releasable = cluster.pool.get().map_or_else(
                || entry.idle_for_extra_work() && cluster.active_queries() == 0,
                |pool| pool.is_worker_idle(&entry),
            );
            let mut response = json!(entry);
            response["releasable"] = json!(releasable);
            HttpOut::json(200, &response)
        }
        Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => HttpOut::not_found(&e.message),
        Err(e) => HttpOut::error(&e),
    }
}

fn undrain_worker(id: &str, generation: Option<u64>, control: &ControlPlane) -> HttpOut {
    match control.cluster.undrain_worker_generation(id, generation) {
        Ok(entry) => HttpOut::json(200, &entry),
        Err(e) if e.code == goose_ir::ErrorCode::TableNotFound => HttpOut::not_found(&e.message),
        Err(e) => HttpOut::error(&e),
    }
}
