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

use std::net::IpAddr;
use std::net::UdpSocket;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::ControlError;
use crate::http_request_with_timeout;

/// Response payload for the authenticated worker discovery endpoint.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerBootstrapDto {
    pub status: String,
    pub version: String,
    pub mode: String,
    pub draining: bool,
    pub coordinator_http_url: Option<String>,
}

/// Whether a discovered address is usable for advertising a worker endpoint.
pub fn is_usable_advertise_ip(ip: IpAddr) -> bool {
    let ip = ip.to_canonical();
    if ip.is_loopback() || ip.is_unspecified() {
        return false;
    }
    match ip {
        IpAddr::V4(ip) => {
            let [a, b, ..] = ip.octets();
            !(ip.is_link_local() || a == 198 && b & 0xfe == 18)
        }
        IpAddr::V6(ip) => !ip.is_unicast_link_local(),
    }
}

/// Auto-detects the non-loopback advertise host via a non-sending UDP connect probe, falling back
/// to `127.0.0.1` when offline or sandboxed.
pub fn detect_advertise_host(bound_ip: Option<std::net::IpAddr>) -> String {
    let host = goose_ir::GlobalContext::builder_from_host().build();
    detect_advertise_host_for_host(&host, bound_ip)
}

/// Auto-detects the advertise host using an explicit [`goose_ir::GlobalContext`] for `POD_IP`.
pub fn detect_advertise_host_for_host(
    host: &goose_ir::GlobalContext,
    bound_ip: Option<std::net::IpAddr>,
) -> String {
    if let Some(ip) = host
        .env_var("POD_IP")
        .and_then(|ip| ip.trim().parse::<IpAddr>().ok())
        .map(|ip| ip.to_canonical())
        .filter(|ip| ip.is_loopback() || is_usable_advertise_ip(*ip))
    {
        return ip.to_string();
    }
    if let Some(ip) = bound_ip
        .map(|ip| ip.to_canonical())
        .filter(|ip| !ip.is_unspecified())
    {
        // A listener bound to loopback cannot be reached at a probed LAN address.
        return if ip.is_loopback() || is_usable_advertise_ip(ip) {
            ip.to_string()
        } else {
            "127.0.0.1".to_owned()
        };
    }
    for probe in ["8.8.8.8:80", "1.1.1.1:80"] {
        if let Ok(sock) = UdpSocket::bind("0.0.0.0:0")
            && sock.connect(probe).is_ok()
            && let Ok(local) = sock.local_addr()
            && is_usable_advertise_ip(local.ip())
        {
            return local.ip().to_string();
        }
    }
    "127.0.0.1".to_owned()
}

/// Formats an advertised `host:port` authority string (bracketing bare IPv6 addresses).
pub fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Splits a comma-separated list of coordinator URLs.
pub fn parse_coordinator_urls(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .collect()
}

fn iter_bootstrap_urls(seed_urls: &[String]) -> impl Iterator<Item = String> + '_ {
    seed_urls.iter().flat_map(|raw| {
        raw.split(',').filter_map(|part| {
            let base = part.trim().trim_end_matches('/');
            if base.is_empty() {
                None
            } else if base.starts_with("http://") || base.starts_with("https://") {
                Some(base.to_owned())
            } else {
                Some(format!("http://{base}"))
            }
        })
    })
}

fn bootstrap_headers(auth: Option<&str>) -> Vec<(&'static str, &str)> {
    let mut headers = vec![("Accept", "application/json")];
    if let Some(a) = auth {
        headers.push(("Authorization", a));
    }
    headers
}

/// Finds an available coordinator from the configured seeds.
pub async fn discover_worker_bootstrap(
    seed_urls: &[String],
    token: Option<&str>,
) -> exn::Result<WorkerBootstrapDto, ControlError> {
    let auth = token.map(|t| format!("Bearer {t}"));
    let headers = bootstrap_headers(auth.as_deref());
    let timeout = Duration::from_secs(3);
    let mut last_err: Option<String> = None;

    for base_url in iter_bootstrap_urls(seed_urls) {
        let bootstrap_url = format!("{base_url}/api/v1/internal/worker/bootstrap");
        match http_request_with_timeout("GET", &bootstrap_url, None, &headers, Some(timeout)).await
        {
            Ok(resp) if resp.status == 200 => {
                if let Ok(dto) = serde_json::from_slice::<WorkerBootstrapDto>(&resp.body) {
                    if !dto.draining {
                        return Ok(dto);
                    }
                    last_err = Some(format!("Coordinator at {bootstrap_url} is draining"));
                } else {
                    last_err = Some(format!("Invalid JSON from {bootstrap_url}"));
                }
            }
            Ok(resp) if matches!(resp.status, 401 | 403) => {
                let message = format!(
                    "Worker bootstrap returned HTTP {}. Check --cluster-token-file against the coordinator's cluster credential.",
                    resp.status
                );
                return Err(if resp.status == 401 {
                    ControlError::auth_required(message)
                } else {
                    ControlError::access_denied(message)
                }
                .into());
            }
            Ok(resp) => {
                last_err = Some(format!(
                    "Bootstrap request to {bootstrap_url} returned HTTP {}",
                    resp.status
                ));
            }
            Err(e) => {
                last_err = Some(format!("Bootstrap request to {bootstrap_url} failed: {e}"));
            }
        }
    }

    exn::bail!(ControlError::transport(last_err.unwrap_or_else(|| {
        "No reachable Coordinator bootstrap endpoints".into()
    })))
}
