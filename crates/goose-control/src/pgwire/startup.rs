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

//! PostgreSQL wire protocol startup handshake and credential verification.

use std::net::SocketAddr;
use std::sync::Arc;

use serde_json::json;

use crate::ControlPlane;
use crate::pgwire::CancelKey;
use crate::pgwire::Shared;
use crate::pgwire::commands::Settings;
use crate::pgwire::protocol::Fault;
use crate::pgwire::protocol::PgError;
use crate::pgwire::protocol::Wire;
use crate::pgwire::protocol::put_text;

const PROTOCOL_3_0: i32 = 3 << 16;
const CANCEL_REQUEST: i32 = 80_877_102;
const SSL_REQUEST: i32 = 80_877_103;
const GSS_REQUEST: i32 = 80_877_104;
const MAX_PASSWORD_BYTES: usize = 64 << 10;

pub(crate) struct Client {
    pub(crate) user: String,
    pub(crate) database: String,
    pub(crate) settings: Settings,
    /// The `Authorization` header value equivalent to the password.
    pub(crate) bearer: Option<String>,
}

/// Negotiates the protocol and authenticates. Returns `None` after a cancel request.
pub(crate) async fn connect(
    wire: &mut Wire,
    shared: &Shared,
    peer: SocketAddr,
) -> Result<Option<Client>, Fault> {
    let mut refused = Vec::new();
    let (version, mut packet) = loop {
        let mut packet = wire.startup().await?;
        match packet.int32()? {
            code @ (SSL_REQUEST | GSS_REQUEST) if !refused.contains(&code) => {
                refused.push(code);
                wire.raw(b"N");
                wire.flush().await?;
            }
            CANCEL_REQUEST => {
                let key = CancelKey {
                    pid: packet.int32()?,
                    secret: packet.int32()?,
                };
                shared.cancel(key).await;
                return Ok(None);
            }
            version if version >> 16 == PROTOCOL_3_0 >> 16 => break (version, packet),
            _ => return Err(PgError::new("0A000", "Expected protocol version 3.0").into()),
        }
    };

    let mut user = String::new();
    let mut database = String::new();
    let mut settings = Settings::default();
    let mut unknown = Vec::new();
    loop {
        let name = packet.text()?;
        if name.is_empty() {
            break;
        }
        let value = packet.text()?;
        match name.as_str() {
            "user" => user = value,
            "database" => database = value,
            "options" => {
                for (name, value) in option_settings(&value) {
                    settings.set(name, Some(value))?;
                }
            }
            "replication" if !matches!(value.as_str(), "false" | "off" | "no" | "0") => {
                return Err(PgError::new("0A000", "Replication is not supported").into());
            }
            _ if name.starts_with("_pq_.") => unknown.push(name),
            _ => {
                settings.set(&name, Some(&value))?;
            }
        }
    }
    if user.is_empty() {
        return Err(PgError::new("28000", "Startup requires a user name").into());
    }
    if database.is_empty() {
        database.clone_from(&user);
    }
    if version != PROTOCOL_3_0 || !unknown.is_empty() {
        wire.send(b'v', |out| {
            out.extend_from_slice(&PROTOCOL_3_0.to_be_bytes());
            out.extend_from_slice(&(unknown.len() as i32).to_be_bytes());
            for name in &unknown {
                put_text(out, name);
            }
        });
    }

    let mut bearer = None;
    if shared.control.auth_state().requires_auth() {
        wire.send(b'R', |out| out.extend_from_slice(&3_i32.to_be_bytes()));
        wire.flush().await?;
        let (kind, mut message) = wire.message(MAX_PASSWORD_BYTES).await?;
        if kind != b'p' {
            return Err(PgError::protocol("Expected a password message").into());
        }
        bearer = Some(format!("Bearer {}", message.text()?));
    }
    // The user name is not checked: the token alone identifies the principal.
    if let Err(err) = authorize(&shared.control, bearer.as_deref()).await {
        let source = peer.ip().to_string();
        log::warn!("pg_auth_denied source={source}");
        goose_io::execution_log::warning("pg_auth_denied", || json!({"source": source}));
        return Err(err.into());
    }
    Ok(Some(Client {
        user,
        database,
        settings,
        bearer,
    }))
}

/// Settings given as `-c name=value` or `--name=value` in the startup `options`.
fn option_settings(options: &str) -> impl Iterator<Item = (&str, &str)> {
    options.split_whitespace().filter_map(|word| {
        word.strip_prefix("--")
            .or_else(|| word.strip_prefix("-c"))
            .unwrap_or(word)
            .split_once('=')
    })
}

/// Verifies the credential against the current server configuration and returns a control
/// plane scoped to its principal and tenant.
pub(crate) async fn authorize(
    control: &ControlPlane,
    bearer: Option<&str>,
) -> Result<ControlPlane, PgError> {
    let plane = control.request_snapshot();
    let auth = plane.auth_state();
    let Some((mut principal, caller)) = auth.caller(bearer).await else {
        return Err(PgError::new("28P01", "Password authentication failed"));
    };
    if !["query:read", "query:maintain", "query:write"]
        .iter()
        .any(|scope| principal.scopes.contains(*scope))
    {
        return Err(PgError::new(
            "42501",
            "Requires query:read, query:maintain, or query:write",
        ));
    }
    let tenant = if auth.requires_auth() {
        crate::parse_tenant(Some(&principal.tenant)).map_err(|e| PgError::from(&e))?
    } else {
        plane.tenant()
    };
    plane.apply_workspace_quota(&mut principal);
    principal.tenant = tenant.id().into();
    let mut scoped = plane.with_tenant(tenant);
    scoped.caller = caller;
    scoped.principal = Arc::new(principal);
    Ok(scoped)
}
