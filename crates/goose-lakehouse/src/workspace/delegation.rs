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

//! Short-lived credentials derived from a verified request identity.
use std::collections::BTreeMap;
use std::collections::HashMap;

use parking_lot::Mutex;
use serde::Deserialize;

use crate::HttpUrlPolicy;
use crate::IoError;
use crate::IoGlobalContext;
use crate::LakehouseGlobalContext;
use crate::auth::CallerIdentity;
use crate::credentials::StorageCredentials;
use crate::credentials::canonicalize_location_for_prefix;
use crate::credentials::path_within_prefix;
use crate::mounts::AuthMode;
use crate::mounts::MountKind;
use crate::mounts::MountSpec;

fn epoch(host: &goose_ir::GlobalContext) -> u64 {
    host.now_system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

pub fn secure_url(value: &str, policy: HttpUrlPolicy) -> exn::Result<(), IoError> {
    let url = policy.validate_http_url(value)?;
    let local = matches!(url.host_str(), Some("localhost" | "[::1]" | "127.0.0.1"));
    if (url.scheme() != "https" && !local)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        exn::bail!(IoError::access_denied(
            "Delegation requires HTTPS or loopback HTTP"
        ));
    }
    Ok(())
}

#[derive(Clone)]
enum Grant {
    Bearer(String),
    Aws(crate::aws_credentials::AwsCredentials),
}

#[derive(Default)]
pub(crate) struct GrantCache(Mutex<BTreeMap<[u8; 32], (u64, Grant)>>);

impl GrantCache {
    fn get(&self, host: &goose_ir::GlobalContext, key: &[u8; 32]) -> Option<(u64, Grant)> {
        self.0
            .lock()
            .get(key)
            .filter(|(expiry, _)| *expiry > epoch(host).saturating_add(30))
            .cloned()
    }

    /// Drops a rejected AWS grant unless another request has already replaced it.
    fn evict(&self, key: &[u8; 32], access_key_id: &str) {
        self.0.lock().retain(|cached, (_, grant)| {
            cached != key || !matches!(grant, Grant::Aws(aws) if aws.access_key_id == access_key_id)
        });
    }

    fn insert(&self, host: &goose_ir::GlobalContext, key: [u8; 32], expiry: u64, grant: Grant) {
        let mut entries = self.0.lock();
        let refresh = epoch(host).saturating_add(30);
        entries.retain(|_, (end, _)| *end > refresh);
        if expiry > refresh {
            if entries.len() >= 256 {
                entries.pop_first();
            }
            entries.insert(key, (expiry, grant));
        }
    }
}

fn key(identity: &CallerIdentity, mount: &MountSpec, target: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(&[mount.http_policy as u8]);
    for value in [identity.jwt.as_ref(), mount.source.as_str(), target]
        .into_iter()
        .chain(
            mount
                .delegation
                .iter()
                .flat_map(|(k, v)| [k.as_str(), v.as_str()]),
        )
    {
        hash.update(&(value.len() as u64).to_le_bytes());
        hash.update(value.as_bytes());
    }
    *hash.finalize().as_bytes()
}

async fn post_form(
    io: &IoGlobalContext,
    url: &str,
    fields: &[(&str, &str)],
    policy: HttpUrlPolicy,
) -> exn::Result<Vec<u8>, IoError> {
    secure_url(url, policy)?;
    let mut form = reqwest::Url::parse("https://localhost").expect("constant URL");
    form.query_pairs_mut().extend_pairs(fields.iter().copied());
    let body = form.query().unwrap_or_default();
    let response = crate::http_client::catalog_request_in(
        io,
        "POST",
        url,
        Some(body.as_bytes()),
        &[("Content-Type", "application/x-www-form-urlencoded")],
        policy,
    )
    .await
    .map_err(|_| IoError::transport("Credential exchange transport failed"))?;
    if !(200..300).contains(&response.status) || response.body.len() > 128 * 1024 {
        exn::bail!(IoError::auth_required("Credential exchange rejected"));
    }
    Ok(response.body)
}

fn live_identity(
    host: &goose_ir::GlobalContext,
    caller: &CallerIdentity,
) -> exn::Result<(), IoError> {
    if caller.expires <= epoch(host) {
        exn::bail!(IoError::auth_required(
            "Delegated caller identity has expired"
        ));
    }
    Ok(())
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    token_type: String,
    expires_in: Option<u64>,
}

#[derive(Deserialize)]
struct StsResponse {
    #[serde(rename = "AssumeRoleWithWebIdentityResult")]
    result: StsResult,
}
#[derive(Deserialize)]
struct StsResult {
    #[serde(rename = "Credentials")]
    credentials: StsCredentials,
}
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct StsCredentials {
    access_key_id: String,
    secret_access_key: String,
    session_token: String,
    expiration: String,
}

impl MountSpec {
    pub(crate) async fn delegated_token(
        &self,
        identity: &CallerIdentity,
    ) -> exn::Result<String, IoError> {
        let host = &identity.host;
        live_identity(host, identity)?;
        if self.delegated_auth != Some(AuthMode::Passthrough) {
            exn::bail!(IoError::invalid_sql(
                "An Iceberg REST catalog requires auth.passthrough"
            ));
        }
        let opts = &self.delegation;
        let Some(url) = opts
            .get("token_exchange_uri")
            .or_else(|| opts.get("oauth2_server_uri"))
        else {
            return Ok(identity.jwt.to_string());
        };
        let io = IoGlobalContext::of(host);
        let lh = LakehouseGlobalContext::of(host);
        let key = key(identity, self, url);
        if let Some((_, Grant::Bearer(token))) = lh.delegation_cache.get(host, &key) {
            return Ok(token);
        }
        let mut fields = vec![
            (
                "grant_type",
                "urn:ietf:params:oauth:grant-type:token-exchange",
            ),
            ("subject_token", identity.jwt.as_ref()),
            (
                "subject_token_type",
                opts.get("subject_token_type")
                    .map_or("urn:ietf:params:oauth:token-type:jwt", String::as_str),
            ),
        ];
        for name in ["audience", "scope", "requested_token_type"] {
            if let Some(v) = opts.get(name) {
                fields.push((name, v));
            }
        }
        let body = post_form(&io, url, &fields, self.http_policy).await?;
        let token: TokenResponse = serde_json::from_slice(&body)
            .map_err(|_| IoError::auth_required("Invalid token exchange response"))?;
        if !token.token_type.eq_ignore_ascii_case("bearer")
            || token.access_token.is_empty()
            || token.access_token.bytes().any(|b| !(33..127).contains(&b))
            || token.expires_in == Some(0)
        {
            exn::bail!(IoError::auth_required("Invalid exchanged bearer token"));
        }
        live_identity(host, identity)?;
        if let Some(ttl) = token.expires_in {
            lh.delegation_cache.insert(
                host,
                key,
                identity.expires.min(epoch(host).saturating_add(ttl)),
                Grant::Bearer(token.access_token.clone()),
            );
        }
        Ok(token.access_token)
    }

    pub fn delegated_storage(
        &self,
        caller: Option<&CallerIdentity>,
        location: &str,
    ) -> exn::Result<StorageCredentials, IoError> {
        let caller = caller.ok_or_else(|| {
            IoError::auth_required("Delegated authentication requires a caller identity")
        })?;
        let host = &caller.host;
        live_identity(host, caller)?;
        if !self.assumes_caller_role() {
            exn::bail!(IoError::auth_required("OIDC STS requires an S3 mount"));
        }
        let prefix = match self.kind {
            MountKind::IcebergRest => self.catalog_table_scope(location)?,
            _ if self.source.starts_with("s3://") => self.source.clone(),
            _ => exn::bail!(IoError::auth_required("OIDC STS requires an S3 mount")),
        };
        let mount = self.clone();
        let caller_owned = caller.clone();
        let (expiry, aws) = crate::run_io(async move { mount.sts_grant(&caller_owned).await })?;
        let mut config = HashMap::from([
            ("s3.access-key-id".into(), aws.access_key_id),
            ("s3.secret-access-key".into(), aws.secret_access_key),
            (
                "s3.session-token".into(),
                aws.session_token.unwrap_or_default(),
            ),
            (
                "expiration-time".into(),
                expiry.saturating_mul(1000).to_string(),
            ),
        ]);
        if let Some(region) = aws.region {
            config.insert("s3.region".into(), region);
        }
        let grant = StorageCredentials::from_properties(prefix, config)?
            .with_endpoint_policy(self.http_policy);
        grant.lookup_location_for_host(host, location)?;
        Ok(grant)
    }

    /// Root of the catalog table at `location`, which names the table or its metadata file.
    fn catalog_table_scope(&self, location: &str) -> exn::Result<String, IoError> {
        let root = match location.rsplit_once("/metadata/") {
            Some((root, file)) if file.contains(".metadata.json") && !file.contains('/') => root,
            _ => location,
        };
        let within = |scope: &String| {
            let scope = canonicalize_location_for_prefix(scope);
            let root = canonicalize_location_for_prefix(root);
            scope
                .zip(root)
                .is_some_and(|(scope, root)| path_within_prefix(&root, &scope))
        };
        if !canonicalize_location_for_prefix(root).is_some_and(|root| root.starts_with("s3://"))
            || !self.delegation.get("scope").is_none_or(within)
        {
            exn::bail!(IoError::auth_required(
                "Table is outside the scope of the delegated AWS role"
            ));
        }
        Ok(root.to_owned())
    }

    fn sts_endpoint(&self) -> String {
        let opts = &self.delegation;
        opts.get("sts_endpoint").cloned().unwrap_or_else(|| {
            opts.get("region").map_or_else(
                || "https://sts.amazonaws.com".into(),
                |r| format!("https://sts.{r}.amazonaws.com"),
            )
        })
    }

    /// Makes the next request assume the role again after a service rejected its grant.
    pub(crate) fn forget_sts_grant(&self, caller: &CallerIdentity, access_key_id: &str) {
        let key = key(caller, self, &self.sts_endpoint());
        LakehouseGlobalContext::of(&caller.host)
            .delegation_cache
            .evict(&key, access_key_id);
    }

    pub(crate) async fn sts_grant(
        &self,
        caller: &CallerIdentity,
    ) -> exn::Result<(u64, crate::aws_credentials::AwsCredentials), IoError> {
        let host = &caller.host;
        let opts = &self.delegation;
        let role = opts
            .get("role_arn")
            .ok_or_else(|| IoError::invalid_sql("auth.oidc_sts requires role_arn"))?;
        let region = opts.get("region").map(String::as_str);
        if region.is_some_and(|r| !crate::sigv4::is_scope_name(r)) {
            exn::bail!(IoError::invalid_sql("Invalid STS region"));
        }
        let endpoint = self.sts_endpoint();
        let io = IoGlobalContext::of(host);
        let lh = LakehouseGlobalContext::of(host);
        let key = key(caller, self, &endpoint);
        if let Some((expiry, Grant::Aws(grant))) = lh.delegation_cache.get(host, &key) {
            return Ok((expiry, grant));
        }
        let mut session: String = opts
            .get("role_session_name")
            .unwrap_or(&caller.subject)
            .chars()
            .take(64)
            .map(|c| {
                if c.is_ascii_alphanumeric() || "+=,.@-_".contains(c) {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        while session.len() < 2 {
            session.push('_');
        }
        let mut fields = vec![
            ("Action", "AssumeRoleWithWebIdentity"),
            ("Version", "2011-06-15"),
            ("RoleArn", role),
            ("RoleSessionName", &session),
            ("WebIdentityToken", &caller.jwt),
        ];
        if let Some(p) = opts.get("session_policy") {
            fields.push(("Policy", p));
        }
        let body = post_form(&io, &endpoint, &fields, self.http_policy).await?;
        let response: StsResponse = quick_xml::de::from_reader(body.as_slice())
            .map_err(|_| IoError::auth_required("Invalid STS credential response"))?;
        let c = response.result.credentials;
        let end = c
            .expiration
            .parse::<jiff::Timestamp>()
            .ok()
            .and_then(|v| u64::try_from(v.as_second()).ok())
            .unwrap_or_default()
            .min(caller.expires);
        if end <= epoch(host)
            || [&c.access_key_id, &c.secret_access_key, &c.session_token]
                .iter()
                .any(|v| v.is_empty() || v.chars().any(char::is_control))
        {
            exn::bail!(IoError::auth_required("Invalid or expired STS credentials"));
        }
        let grant = crate::aws_credentials::AwsCredentials {
            access_key_id: c.access_key_id,
            secret_access_key: c.secret_access_key,
            session_token: Some(c.session_token),
            region: region.map(str::to_owned),
        };
        lh.delegation_cache
            .insert(host, key, end, Grant::Aws(grant.clone()));
        Ok((end, grant))
    }
}
