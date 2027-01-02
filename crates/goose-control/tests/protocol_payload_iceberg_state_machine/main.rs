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

//! Second-order black-box state-machine and extreme-payload fuzz suite across:
//! - HTTP `/api/v1/query`, `/api/v1/jobs`, `/api/v1/uploads`
//! - PGWire v3.0 Simple & Extended (`Parse`/`Describe`/`Bind` text + binary/`Execute` with
//!   `PortalSuspended`)
//! - Distributed 2-worker execution
//! - Zero-trust `r:` / `m:` / `rw:` location grants + `sandbox_deny_local` over multi-file
//!   partitioned Iceberg (`INSERT`, `MERGE`, `DELETE`, `OPTIMIZE`, `TRUNCATE`, `AT (VERSION =>
//!   ...)`)
//! - Tight-memory and abrupt mid-stream disconnect resource conservation.

mod iceberg_state_machine;
mod payload_matrix;
mod wire_clients;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use goose_control::CatalogAccessPolicy;
use goose_control::CatalogAccessRule;
use goose_control::ControlPlane;
use goose_control::ControlPlaneConfig;
use goose_control::HttpControlServer;
use goose_control::JobOptions;
use goose_control::JobStoreTier;
use goose_control::MemoryJobStore;
use goose_control::PgWireServer;
use goose_control::jobs::Authenticator;
use goose_distributed::WorkerNode;
use goose_distributed::transport::RpcAuthToken;
use goose_exec::ExecutionConfig;
use goose_io::auth::Principal;
use goose_io::auth::StaticTokens;
use goose_io::policy::LocationGrant;
use goose_lakehouse::workspace::WorkspaceSpec;
use serde_json::json;

use crate::iceberg_state_machine::MAINTAINER_TOKEN;
use crate::iceberg_state_machine::READER_TOKEN;
use crate::iceberg_state_machine::WRITER_TOKEN;
use crate::iceberg_state_machine::run_iceberg_state_machine_seed;
use crate::payload_matrix::verify_extreme_param_binding_matrix;
use crate::payload_matrix::verify_extreme_uploads_and_distributed_parity;
use crate::wire_clients::PgWireClient;
use crate::wire_clients::http_post_json;
use crate::wire_clients::http_upload_truncated_chunked_abort;

const STATE_MACHINE_SEEDS: u64 = 6;

// ---------------------------------------------------------------------------
// Deterministic PRNG (splitmix64)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
pub struct TestRng(u64);

impl TestRng {
    pub fn new(seed: u64) -> Self {
        Self(seed ^ 0x51A7_E9AC_2027_0430)
    }

    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    pub fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound.max(1)
    }

    pub fn range(&mut self, lo: usize, hi: usize) -> usize {
        lo + self.usize(hi - lo)
    }

    pub fn bool(&mut self, num: u64, den: u64) -> bool {
        (self.next_u64() % den) < num
    }

    pub fn pick<'a, T>(&mut self, slice: &'a [T]) -> &'a T {
        &slice[self.usize(slice.len())]
    }
}

// ---------------------------------------------------------------------------
// Shared multi-protocol + 2-worker cluster harness
// ---------------------------------------------------------------------------

struct ClusterHarness {
    control: ControlPlane,
    http_addr: SocketAddr,
    pg_addr: SocketAddr,
    shutdown: asyncband::shutdown::Shutdown,
    http_task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
    pg_task: tokio::task::JoinHandle<exn::Result<(), goose_control::ControlError>>,
    workers: Vec<WorkerNode>,
}

impl ClusterHarness {
    async fn start(
        warehouse: &Path,
        scratch: &Path,
        location_grants: Vec<LocationGrant>,
        worker_memory_limit_bytes: Option<usize>,
    ) -> Self {
        let cluster_secret = "cluster-rpc-secret-sm";

        let make_principal = |subject: &str, roles: &[&str], scopes: &[&str]| Principal {
            subject: subject.into(),
            tenant: "default".into(),
            roles: roles.iter().map(|s| (*s).to_owned()).collect(),
            scopes: scopes.iter().map(|s| (*s).to_owned()).collect(),
            quota: Default::default(),
        };

        let mut tokens = StaticTokens::default();
        tokens
            .add(
                WRITER_TOKEN,
                make_principal("writer", &["writer"], &["query:write", "query:read"]),
            )
            .unwrap();
        tokens
            .add(
                MAINTAINER_TOKEN,
                make_principal(
                    "maintainer",
                    &["maintainer"],
                    &["query:maintain", "query:read"],
                ),
            )
            .unwrap();
        tokens
            .add(
                READER_TOKEN,
                make_principal("reader", &["reader"], &["query:read"]),
            )
            .unwrap();

        let mut rules = BTreeMap::new();
        rules.insert(
            "lake".to_owned(),
            CatalogAccessRule {
                public: false,
                allow_roles: vec!["reader".into(), "maintainer".into(), "writer".into()],
                maintain_roles: vec!["maintainer".into(), "writer".into()],
                write_roles: vec!["writer".into()],
            },
        );
        let access = CatalogAccessPolicy::deny_by_default(rules);

        let control = ControlPlane::new(ControlPlaneConfig {
            allow_local_paths: false,
            location_grants,
            mode: "coordinator".into(),
            num_threads: 2,
            scale_out_threshold_bytes: 1,
            ..ControlPlaneConfig::default()
        })
        .with_job_store(
            Arc::new(MemoryJobStore::new(128)),
            JobOptions {
                job_store_tier: JobStoreTier::Memory,
                scratch_dir: Some(scratch.to_path_buf()),
                max_upload_bytes: Some(8 * 1024 * 1024),
                authenticator: Some(Authenticator::Static(tokens)),
                cluster_auth: goose_control::BearerToken::new(cluster_secret.into())
                    .unwrap()
                    .into(),
                ..JobOptions::default()
            },
        )
        .unwrap();

        // Attach Iceberg catalog `lake` backed by `warehouse` and enable deny-by-default RBAC.
        let spec = WorkspaceSpec::parse(&format!(
            "version = 1\n[catalogs.lake]\ntype = \"iceberg\"\nuri = {}\nread_only = false\n",
            json!(warehouse)
        ))
        .unwrap();
        control.reload_workspace(None, Some(&spec)).unwrap();
        control.set_access_policy(Some(access));

        let mut exec_cfg = ExecutionConfig::default().with_num_drivers(2);
        if let Some(limit) = worker_memory_limit_bytes {
            exec_cfg = exec_cfg.with_memory_limit_bytes(Some(limit));
        }
        let mut workers = Vec::new();
        for idx in 0..2 {
            let worker = WorkerNode::start_with_storage_and_token(
                "127.0.0.1:0",
                exec_cfg.clone(),
                goose_lakehouse::io_storage_provider(),
                Some(RpcAuthToken::new(cluster_secret)),
            )
            .unwrap();
            control
                .register_worker(format!("w{idx}"), worker.addr().to_string(), None, 2)
                .unwrap();
            workers.push(worker);
        }

        let http = HttpControlServer::bind("127.0.0.1:0", control.clone())
            .await
            .unwrap();
        let http_addr = http.local_addr();
        let pg = PgWireServer::bind("127.0.0.1:0".parse().unwrap(), control.clone())
            .await
            .unwrap();
        let pg_addr = pg.local_addr();
        let (shutdown, guard) = asyncband::shutdown::new();
        let http_task = tokio::spawn(http.serve(guard.watch()));
        let pg_task = tokio::spawn(pg.serve(guard.watch()));

        let create_schema = http_post_json(
            http_addr,
            "/api/v1/query",
            &json!({ "sql": "CREATE SCHEMA IF NOT EXISTS lake.fuzz", "wait_ms": 5000 }),
            Some(WRITER_TOKEN),
            Some("application/json"),
            &[],
        )
        .await
        .unwrap();
        assert_eq!(
            create_schema.status,
            200,
            "CREATE SCHEMA lake.fuzz failed: {}",
            create_schema.text()
        );

        Self {
            control,
            http_addr,
            pg_addr,
            shutdown,
            http_task,
            pg_task,
            workers,
        }
    }

    async fn stop(mut self) {
        self.shutdown.request_shutdown();
        self.http_task.await.unwrap().unwrap();
        self.pg_task.await.unwrap().unwrap();
        self.workers.clear();
    }
}

async fn wait_portal_pool_drained(control: &ControlPlane, context: &str) {
    let deadline = fastant::Instant::now() + Duration::from_secs(5);
    while control.portal_pool_for_test().reserved_bytes() != 0 {
        if fastant::Instant::now() >= deadline {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(
        control.portal_pool_for_test().reserved_bytes(),
        0,
        "{context}: portal_pool leaked bytes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extreme_payloads_and_params_parity_across_http_pgwire_uploads_and_distributed() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("warehouse");
    let scratch = dir.path().join("scratch");
    let work = dir.path().join("work");
    std::fs::create_dir_all(&wh).unwrap();
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::create_dir_all(&work).unwrap();

    let grants = vec![LocationGrant::parse(&format!("rw:{}", wh.display())).unwrap()];
    let cluster = ClusterHarness::start(&wh, &scratch, grants, None).await;

    verify_extreme_param_binding_matrix(cluster.http_addr, cluster.pg_addr, WRITER_TOKEN).await;
    verify_extreme_uploads_and_distributed_parity(
        &cluster.control,
        cluster.http_addr,
        WRITER_TOKEN,
        &work,
    )
    .await;

    wait_portal_pool_drained(&cluster.control, "after extreme payload & upload matrix").await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_trust_multi_snapshot_iceberg_state_machine_fuzz() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("warehouse");
    let scratch = dir.path().join("scratch");
    let outside = dir.path().join("outside_secret");
    std::fs::create_dir_all(&wh).unwrap();
    std::fs::create_dir_all(&scratch).unwrap();
    std::fs::create_dir_all(&outside).unwrap();

    let outside_csv = outside.join("secret.csv");
    std::fs::write(&outside_csv, "id,secret\n1,classified\n").unwrap();

    // Grant rw: on warehouse only; outside_secret is completely ungranted
    // (allow_local_paths=false).
    let grants = vec![LocationGrant::parse(&format!("rw:{}", wh.display())).unwrap()];
    let cluster = ClusterHarness::start(&wh, &scratch, grants, None).await;

    for seed in 0..STATE_MACHINE_SEEDS {
        let table_fq = format!("lake.fuzz.sm_tbl_{seed}");
        run_iceberg_state_machine_seed(
            seed,
            cluster.http_addr,
            cluster.pg_addr,
            &table_fq,
            &outside_csv,
        )
        .await;
    }

    wait_portal_pool_drained(
        &cluster.control,
        "after multi-snapshot Iceberg state machine",
    )
    .await;
    cluster.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn tight_memory_and_abrupt_disconnect_conservation_over_iceberg_and_uploads() {
    let dir = tempfile::tempdir().unwrap();
    let wh = dir.path().join("warehouse");
    let scratch = dir.path().join("scratch");
    std::fs::create_dir_all(&wh).unwrap();
    std::fs::create_dir_all(&scratch).unwrap();

    let grants = vec![LocationGrant::parse(&format!("rw:{}", wh.display())).unwrap()];
    // Tight 8 MiB worker memory budget to exercise bounded execution + disconnect cleanup.
    let cluster = ClusterHarness::start(&wh, &scratch, grants, Some(8 * 1024 * 1024)).await;

    // Seed an Iceberg table with 200 rows containing long strings & Decimal128.
    let tbl = "lake.fuzz.conservation_tbl";
    let create = http_post_json(
        cluster.http_addr,
        "/api/v1/query",
        &json!({
            "sql": format!("CREATE TABLE {tbl} (id BIGINT, body VARCHAR, amt DECIMAL(18, 6)) USING ICEBERG"),
            "wait_ms": 5000
        }),
        Some(WRITER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(create.status, 200, "{}", create.text());

    let insert = http_post_json(
        cluster.http_addr,
        "/api/v1/query",
        &json!({
            "sql": format!(
                "INSERT INTO {tbl} \
                 SELECT i, REPEAT('x', 64) || CAST(i AS VARCHAR), CAST(i AS DECIMAL(18, 6)) \
                 FROM generate_series(1, 200) AS g(i)"
            ),
            "wait_ms": 10_000
        }),
        Some(WRITER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(insert.status, 200, "{}", insert.text());

    // 1. Repeated abrupt PGWire PortalSuspended disconnects over the Iceberg table.
    for _ in 0..6 {
        let pg = PgWireClient::connect(cluster.pg_addr, "reader", READER_TOKEN)
            .await
            .unwrap();
        pg.execute_suspended_then_disconnect(&format!(
            "SELECT id, body, amt FROM {tbl} ORDER BY id"
        ))
        .await
        .unwrap();
    }
    wait_portal_pool_drained(
        &cluster.control,
        "after abrupt PGWire suspended disconnects",
    )
    .await;

    // 2. Repeated truncated chunked `/api/v1/uploads` aborts: server must clean staged scratch
    //    files and never publish partial uploads.
    for _ in 0..4 {
        http_upload_truncated_chunked_abort(
            cluster.http_addr,
            "/api/v1/uploads?format=csv",
            b"id,name\n1,partial_row_without_eof",
            Some(WRITER_TOKEN),
        )
        .await
        .unwrap();
    }

    // Wait briefly (bounded yield loop, zero sleep) for aborted upload staging tasks to unwind.
    let uploads_dir = scratch.join("uploads");
    let deadline = fastant::Instant::now() + Duration::from_secs(5);
    loop {
        let remaining = std::fs::read_dir(&uploads_dir)
            .map(|rd| {
                rd.filter_map(Result::ok)
                    .filter(|e| !e.file_name().to_string_lossy().starts_with('.'))
                    .count()
            })
            .unwrap_or(0);
        if remaining == 0 || fastant::Instant::now() >= deadline {
            assert_eq!(
                remaining,
                0,
                "aborted chunked uploads leaked {remaining} file(s) in {}",
                uploads_dir.display()
            );
            break;
        }
        tokio::task::yield_now().await;
    }

    // 3. Server and Iceberg table remain 100% healthy and exact after all faults.
    let check = http_post_json(
        cluster.http_addr,
        "/api/v1/query",
        &json!({
            "sql": format!("SELECT COUNT(*), SUM(id) FROM {tbl}"),
            "wait_ms": 5000
        }),
        Some(READER_TOKEN),
        Some("application/json"),
        &[],
    )
    .await
    .unwrap();
    assert_eq!(check.status, 200, "{}", check.text());
    let check_doc = check.json().unwrap();
    let row = &check_doc["rows"].as_array().unwrap()[0];
    assert_eq!(row[0].as_i64().unwrap(), 200);
    assert_eq!(row[1].as_i64().unwrap(), 20_100);

    wait_portal_pool_drained(&cluster.control, "final conservation check").await;
    cluster.stop().await;
}
