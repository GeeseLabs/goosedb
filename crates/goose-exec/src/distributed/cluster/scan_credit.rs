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

use std::collections::HashMap;
use std::collections::HashSet;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::ErrorCode;
use parking_lot::Mutex;
use parking_lot::RwLock;

use super::Coordinator;
use super::NEXT_DISTRIBUTED_ID;
use crate::distributed::DistributedError;
use crate::distributed::protocol::ScanCreditEndpoint;
use crate::distributed::protocol::WireMessage;
use crate::distributed::transport::ListenerThread;
use crate::distributed::transport::TUNNEL_COORDINATOR_ADDR;
use crate::distributed::transport::is_tunnel_addr;
use crate::distributed::transport::start_listener_with_auth;
use crate::distributed::transport::tunnel_coordinator_addr;
pub struct ScanLedger {
    budget: goose_vector::ScanByteBudget,
    workers: RwLock<Option<HashSet<String>>>,
    pub leased_by_worker: Mutex<HashMap<String, u64>>,
    #[cfg(feature = "test-utils")]
    pub requests: std::sync::atomic::AtomicU64,
}
type CreditJobs = Arc<RwLock<HashMap<u64, Arc<ScanLedger>>>>;

pub struct CreditServer {
    pub endpoint: ScanCreditEndpoint,
    pub jobs: CreditJobs,
    listener: Option<ListenerThread>,
}

pub struct CreditJob {
    pub server: Arc<CreditServer>,
    pub(super) stage_limit: Option<u64>,
    id: u64,
    pub job: Arc<ScanLedger>,
}

impl CreditJob {
    pub fn open_message(
        job_id: u64,
        job: Option<&CreditJob>,
        addr: &str,
    ) -> Result<WireMessage, DistributedError> {
        let budget = goose_vector::ScanByteBudget::current();
        let read_limits = budget.read_limits().cloned().unwrap_or_default();
        if !budget.requires_scan_credit() {
            return Ok(WireMessage::OpenJob {
                profile_shuffle: crate::metrics::shuffle::enabled(),
                job_id,
                scan_credit: None,
                read_limits,
            });
        }
        let job = job.ok_or_else(|| {
            DistributedError::transport(
                "A distributed scan limit requires a reachable coordinator callback",
            )
        })?;
        job.job
            .workers
            .write()
            .as_mut()
            .expect("registered credit job")
            .insert(addr.to_owned());
        let endpoint = if is_tunnel_addr(addr) {
            ScanCreditEndpoint {
                addr: tunnel_coordinator_addr(addr),
                instance: job.server.endpoint.instance,
            }
        } else {
            job.server.endpoint.clone()
        };
        Ok(WireMessage::OpenJob {
            profile_shuffle: crate::metrics::shuffle::enabled(),
            job_id,
            scan_credit: Some((addr.into(), endpoint)),
            read_limits,
        })
    }
}
pub fn charge(msg: WireMessage, jobs: &CreditJobs) -> WireMessage {
    let WireMessage::ChargeScanBytes {
        job_id,
        worker,
        bytes,
        desired_bytes,
        refund_bytes,
    } = msg
    else {
        return WireMessage::error(ErrorCode::Internal, "Expected scan credit request");
    };
    let Some(job) = jobs.read().get(&job_id).cloned() else {
        return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
    };
    // Hold the per-job read guard until the debit has settled. Closing a ledger
    // fences both admitted debits and delayed RPCs which already found this job.
    let state = job.workers.read();
    let Some(workers) = state.as_ref() else {
        return WireMessage::error(ErrorCode::Cancelled, "Scan budget is closed");
    };
    if !workers.contains(&worker) {
        return WireMessage::error(ErrorCode::AccessDenied, "Unregistered scan reader");
    }
    #[cfg(feature = "test-utils")]
    job.requests.fetch_add(1, Ordering::Relaxed);
    let mut leases = job.leased_by_worker.lock();
    let leased = leases.entry(worker).or_default();
    if refund_bytes > 0 {
        let refund = refund_bytes.min(*leased);
        *leased -= refund;
        job.budget.refund(refund);
    }
    if bytes == 0 && desired_bytes == 0 {
        return WireMessage::ScanCreditGranted { granted_bytes: 0 };
    }
    // Unused leases are returned only at ClearJob. With multiple workers,
    // even a small speculative grant can strand the last bytes on an idle peer.
    let target = if workers.len() == 1 {
        desired_bytes
    } else {
        bytes
    };
    match job.budget.lease_up_to(bytes, target) {
        Ok(granted_bytes) => {
            *leased = leased.saturating_add(granted_bytes);
            WireMessage::ScanCreditGranted { granted_bytes }
        }
        Err(e) => WireMessage::error(e.code, e.message),
    }
}
fn is_loopback_worker_addr(addr: &str) -> bool {
    addr.starts_with("127.0.0.1:") || addr.starts_with("localhost:") || addr.starts_with("[::1]:")
}

impl Drop for CreditJob {
    fn drop(&mut self) {
        self.server.jobs.write().remove(&self.id);
        crate::ExecGlobalContext::current()
            .rpc_pool()
            .unregister_tunnel_credit(self.id);
        self.job.workers.write().take();
    }
}

impl Coordinator {
    fn insert_credit_job(
        &self,
        bind: Option<(&str, &str)>,
        job_id: u64,
        keys: &[String],
    ) -> exn::Result<CreditJob, DistributedError> {
        let mut servers = self.credit_servers.lock();
        let key = bind.map_or_else(|| TUNNEL_COORDINATOR_ADDR.to_owned(), |(b, _)| b.to_owned());
        let server = match servers.entry(key) {
            std::collections::hash_map::Entry::Occupied(e) => Arc::clone(e.get()),
            std::collections::hash_map::Entry::Vacant(e) => {
                let created = match bind {
                    Some((bind_addr, host)) => {
                        CreditServer::start(bind_addr, host, self.auth.lock().clone())?
                    }
                    None => CreditServer::start_tunnel_only(),
                };
                Arc::clone(e.insert(Arc::new(created)))
            }
        };
        let job = Arc::new(ScanLedger {
            budget: goose_vector::ScanByteBudget::current(),
            workers: RwLock::new(Some(keys.iter().cloned().collect())),
            leased_by_worker: Mutex::default(),
            #[cfg(feature = "test-utils")]
            requests: Default::default(),
        });
        server.jobs.write().insert(job_id, job.clone());
        let jobs_ref = Arc::clone(&server.jobs);
        crate::ExecGlobalContext::current()
            .rpc_pool()
            .register_tunnel_credit(job_id, Arc::new(move |msg| charge(msg, &jobs_ref)));
        Ok(CreditJob {
            server,
            stage_limit: job.budget.remaining(),
            id: job_id,
            job,
        })
    }

    /// Whether every candidate can reach a shared coordinator ledger.
    pub fn supports_scan_credit(&self, workers: &[String]) -> bool {
        self.advertise_host.is_some()
            || workers
                .iter()
                .all(|addr| is_loopback_worker_addr(addr) || is_tunnel_addr(addr))
    }

    pub(crate) fn register_credit_job(
        &self,
        job_id: u64,
        worker_addrs: &[String],
    ) -> exn::Result<Option<CreditJob>, DistributedError> {
        if worker_addrs.iter().all(|a| is_tunnel_addr(a)) {
            return self.insert_credit_job(None, job_id, worker_addrs).map(Some);
        }
        let needs_advertise = worker_addrs
            .iter()
            .any(|a| !is_loopback_worker_addr(a) && !is_tunnel_addr(a));
        let host = if !needs_advertise {
            "127.0.0.1"
        } else {
            let Some(host) = self.advertise_host.as_deref() else {
                return Ok(None);
            };
            host
        };
        let bind = if !needs_advertise {
            "127.0.0.1:0"
        } else if host
            .trim_matches(['[', ']'])
            .parse::<std::net::Ipv6Addr>()
            .is_ok()
        {
            "[::]:0"
        } else {
            "0.0.0.0:0"
        };
        self.insert_credit_job(Some((bind, host)), job_id, worker_addrs)
            .map(Some)
    }
}
impl CreditServer {
    fn start_tunnel_only() -> Self {
        Self {
            endpoint: ScanCreditEndpoint {
                addr: TUNNEL_COORDINATOR_ADDR.to_owned(),
                instance: NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed),
            },
            jobs: CreditJobs::default(),
            listener: None,
        }
    }

    fn start(
        bind_addr: &str,
        host: &str,
        auth: Option<crate::distributed::transport::RpcAuthToken>,
    ) -> exn::Result<Self, DistributedError> {
        let listener = TcpListener::bind(bind_addr).map_err(|e| {
            DistributedError::transport(format!(
                "Failed to bind scan credit listener on {bind_addr}: {e}"
            ))
        })?;
        let port = listener
            .local_addr()
            .map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to inspect scan credit listener address: {e}"
                ))
            })?
            .port();
        let endpoint = ScanCreditEndpoint {
            addr: match host.trim_matches(['[', ']']).parse::<std::net::IpAddr>() {
                Ok(ip) => std::net::SocketAddr::new(ip, port).to_string(),
                Err(_) => format!("{host}:{port}"),
            },
            instance: NEXT_DISTRIBUTED_ID.fetch_add(1, Ordering::Relaxed),
        };
        let shutdown = Arc::new(AtomicBool::new(false));
        let jobs = CreditJobs::default();
        let registered = Arc::clone(&jobs);
        let respond = move |msg| charge(msg, &registered);
        let listener =
            start_listener_with_auth(listener, shutdown, true, auth, respond).map_err(|e| {
                DistributedError::transport(format!(
                    "Failed to start scan credit listener thread: {e}"
                ))
            })?;
        Ok(Self {
            endpoint,
            jobs,
            listener: Some(listener),
        })
    }
}

impl Drop for CreditServer {
    fn drop(&mut self) {
        if let Some(listener) = self.listener.take() {
            listener.stop();
        }
    }
}
