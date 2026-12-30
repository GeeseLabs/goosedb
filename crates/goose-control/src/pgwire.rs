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

//! PostgreSQL wire protocol 3.0 listener.
//!
//! Every query runs as a [`crate::JobRequest`], so scopes, tenants, catalog rules, quotas,
//! read-only mode and deadlines apply exactly as they do to HTTP jobs. The password a client
//! sends is its bearer token. It is verified again before each request, so revoking a token
//! also stops the sessions that use it. The listener does not offer TLS.

mod commands;
mod prepare;
mod protocol;
mod session;
mod startup;
mod types;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use asyncband::semaphore::Semaphore;
use asyncband::shutdown::ShutdownWatch;
use goose_ir::runtime::EntropyDomain;
use parking_lot::Mutex;
use tokio::net::TcpListener;

use crate::ControlError;
use crate::ControlPlane;
use crate::HttpControlServer;
use crate::http_server;

/// Connections accepted beyond the session limit, so a cancel request can still arrive when
/// every session is busy.
const SPARE_CONNECTIONS: usize = 16;
/// How long shutdown waits for sessions to tell their clients.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(1);

impl crate::ControlInstance {
    // Register a memory limit only when the first portal is suspended.
    pub(crate) fn portal_pool(&self) -> &Arc<goose_exec::MemoryPool> {
        self.portal_pool.get_or_init(|| {
            let _context = self.global.enter();
            // Allow up to eight fully pinned sessions within this host's memory ceiling.
            let cap = 8 * session::MAX_PINNED_BYTES;
            goose_exec::MemoryPool::new(self.global.memory_capacity_bytes().unwrap_or(cap).min(cap))
        })
    }

    fn cancel_abandoned(&self, id: String, tenant: goose_ir::TenantTag) {
        let jobs = self.jobs.clone();
        self.cancel_pool.submit(tenant, move || {
            if let Err(e) = jobs.cancel_job(&id) {
                log::warn!("Cancelling abandoned PostgreSQL query {id}: {e}");
            }
        });
    }
}

/// Accepts PostgreSQL clients for a [`ControlPlane`].
pub struct PgWireServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    shared: Arc<Shared>,
    max_sessions: usize,
}

pub(crate) struct Shared {
    control: ControlPlane,
    running: Mutex<HashMap<CancelKey, Running>>,
    sessions: Arc<Semaphore>,
}

impl PgWireServer {
    pub async fn bind(addr: SocketAddr, control: ControlPlane) -> exn::Result<Self, ControlError> {
        if !addr.ip().to_canonical().is_loopback()
            && !control.auth_state().requires_auth()
            && !control.jobs.options.insecure_no_auth
        {
            exn::bail!(ControlError::auth_required(
                "A non-loopback PostgreSQL listener requires client authentication or explicit --insecure-no-auth"
            ));
        }
        let failed = |e| ControlError::transport(format!("PostgreSQL bind error on {addr}: {e}"));
        let listener = TcpListener::bind(addr).await.map_err(failed)?;
        let local_addr = listener.local_addr().map_err(failed)?;
        let (max_sessions, _) = http_server::default_http_connection_limits(&control.global);
        Ok(Self {
            listener,
            local_addr,
            shared: Arc::new(Shared {
                control,
                running: Mutex::default(),
                sessions: Arc::new(Semaphore::new(max_sessions)),
            }),
            max_sessions,
        })
    }

    /// Binds the port in [`crate::ControlPlaneConfig::pg_port`] on the address of `http`.
    pub async fn bind_beside(
        http: &HttpControlServer,
        control: &ControlPlane,
    ) -> exn::Result<Option<Self>, ControlError> {
        let Some(port) = control.pg_port else {
            return Ok(None);
        };
        let addr = SocketAddr::new(http.local_addr().ip(), port);
        Self::bind(addr, control.clone()).await.map(Some)
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Serves until shutdown. Drain the coordinator first: queries still running are cancelled.
    pub async fn serve(self, shutdown: ShutdownWatch) -> exn::Result<(), ControlError> {
        let connections = Arc::new(Semaphore::new(self.max_sessions + SPARE_CONNECTIONS));
        let mut handlers = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                biased;
                _ = shutdown.shutdown_requested() => break,
                _ = handlers.join_next(), if !handlers.is_empty() => {}
                accepted = self.listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let Some(permit) = connections.clone().try_acquire_owned(1) else {
                            log::warn!("PostgreSQL connection limit reached; rejecting {peer}");
                            continue;
                        };
                        let _ = stream.set_nodelay(true);
                        let shared = self.shared.clone();
                        let global = shared.control.global_context().clone();
                        let shutdown = shutdown.clone();
                        handlers.spawn(global.scope(async move {
                            let _permit = permit;
                            session::serve(stream, peer, shared, shutdown).await;
                        }));
                    }
                    Err(e) => {
                        log::warn!("PostgreSQL accept error: {e}");
                        http_server::http_delay(http_server::ACCEPT_ERROR_BACKOFF).await;
                    }
                }
            }
        }
        // Stop accepting before waiting for the sessions that are left.
        drop(self.listener);
        let farewell = async { while handlers.join_next().await.is_some() {} };
        let _ = http_server::timeout_after(SHUTDOWN_GRACE, farewell).await;
        handlers.shutdown().await;
        Ok(())
    }
}

/// Runs the HTTP listener and, when configured, the PostgreSQL listener until shutdown.
pub async fn serve_listeners(
    http: HttpControlServer,
    pg: Option<PgWireServer>,
    shutdown: ShutdownWatch,
) -> exn::Result<(), ControlError> {
    let pg_shutdown = shutdown.clone();
    let pg = async {
        match pg {
            Some(server) => server.serve(pg_shutdown).await,
            None => Ok(()),
        }
    };
    let (http, pg) = tokio::join!(http.serve(shutdown), pg);
    http.and(pg)
}

/// The process ID and secret a client presents to cancel a query. Both parts are random.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
struct CancelKey {
    pid: i32,
    secret: i32,
}

/// The cancellable command of a session.
#[derive(Default)]
enum Running {
    #[default]
    Idle,
    Active {
        cancelled: bool,
        job: Option<(String, goose_ir::TenantTag)>,
    },
}

impl Shared {
    /// Registers a session for cancellation until the returned value is dropped.
    fn register(self: &Arc<Self>) -> Registration {
        let global = self.control.global_context();
        let mut running = self.running.lock();
        loop {
            let bits = global.entropy_u64(EntropyDomain::Ids);
            let key = CancelKey {
                pid: ((bits >> 33) as i32).max(1),
                secret: bits as i32,
            };
            if running.keys().all(|other| other.pid != key.pid) {
                running.insert(key, Running::Idle);
                return Registration {
                    shared: self.clone(),
                    key,
                };
            }
        }
    }

    fn update<T>(&self, key: CancelKey, change: impl FnOnce(&mut Running) -> T) -> Option<T> {
        self.running.lock().get_mut(&key).map(change)
    }

    /// Stops the command of the session that holds `key`. Unknown keys and idle sessions are
    /// ignored, and the requester is never told which.
    async fn cancel(&self, key: CancelKey) {
        let job = self.update(key, |running| match running {
            Running::Idle => None,
            Running::Active { cancelled, job } => {
                *cancelled = true;
                job.clone()
            }
        });
        if let Some((id, tenant)) = job.flatten() {
            cancel_job(&self.control, id, tenant).await;
        }
    }
}

async fn cancel_job(control: &ControlPlane, id: String, tenant: goose_ir::TenantTag) {
    let jobs = control.jobs.clone();
    let cancelled = crate::http_protocol::spawn_control_checked(
        control,
        tenant,
        "Cancellation failed",
        move || jobs.cancel_job(&id).map(drop),
    );
    if let Err(e) = cancelled.await {
        log::warn!("PostgreSQL query cancellation failed: {e}");
    }
}

struct Registration {
    shared: Arc<Shared>,
    key: CancelKey,
}

impl Registration {
    fn begin(&self) -> ActiveCommand {
        self.shared.update(self.key, |running| {
            *running = Running::Active {
                cancelled: false,
                job: None,
            };
        });
        ActiveCommand {
            shared: self.shared.clone(),
            key: self.key,
        }
    }
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.shared.running.lock().remove(&self.key);
    }
}

/// Marks a command as running. Dropping it cancels a job that has not finished, which covers
/// disconnects and server shutdown.
struct ActiveCommand {
    shared: Arc<Shared>,
    key: CancelKey,
}

impl ActiveCommand {
    /// Associates the submitted job and reports whether cancellation was already requested.
    fn started(&self, job: &str, tenant: goose_ir::TenantTag) -> bool {
        self.shared
            .update(self.key, |running| match running {
                Running::Active {
                    cancelled,
                    job: slot,
                } => {
                    *slot = Some((job.to_owned(), tenant));
                    *cancelled
                }
                Running::Idle => false,
            })
            .unwrap_or(false)
    }

    fn finished(&self) {
        self.shared.update(self.key, |running| {
            if let Running::Active { job, .. } = running {
                *job = None;
            }
        });
    }

    fn cancelled(&self) -> bool {
        self.shared
            .update(self.key, |running| {
                matches!(
                    running,
                    Running::Active {
                        cancelled: true,
                        ..
                    }
                )
            })
            .unwrap_or(false)
    }
}

impl Drop for ActiveCommand {
    fn drop(&mut self) {
        let job = self
            .shared
            .update(self.key, |running| match std::mem::take(running) {
                Running::Active { job, .. } => job,
                Running::Idle => None,
            });
        if let Some((id, tenant)) = job.flatten() {
            self.shared.control.cancel_abandoned(id, tenant);
        }
    }
}
