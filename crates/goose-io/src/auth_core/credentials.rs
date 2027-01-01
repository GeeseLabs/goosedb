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

use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use serde::Deserialize;

use crate::IoError;
use crate::aws_credentials::chain::Resolver;
use crate::aws_credentials::chain::expiry;

/// Opaque handle implemented by an upper-layer catalog publisher (such as an Iceberg REST
/// table session) attached to [`StorageCredentials`]. It never leaves the coordinator: wire
/// grants omit it.
pub trait TablePublisherToken: Send + Sync + 'static {
    fn as_any(&self) -> &dyn std::any::Any;
    fn same_publisher(&self, other: &dyn TablePublisherToken) -> bool;
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WorkspacePosture {
    TrustedHost,
    RemoteUntrusted,
}

type GrantEntry = (ScopedGrant, Option<i64>);

#[derive(Clone, Default, PartialEq, Eq)]
pub struct StorageCredentials {
    grants: Vec<GrantEntry>,
    location_policy: crate::LocationPolicy,
    workload: Option<Workload>,
    publisher: Option<TablePublisher>,
}

/// Catalog session that publishes commits of the table these credentials write. It never
/// leaves the coordinator: wire grants omit it.
#[derive(Clone)]
struct TablePublisher(Arc<dyn TablePublisherToken>);
impl PartialEq for TablePublisher {
    fn eq(&self, other: &Self) -> bool {
        self.0.same_publisher(other.0.as_ref())
    }
}
impl Eq for TablePublisher {}

#[derive(Clone)]
struct Workload(Arc<Resolver>);
impl PartialEq for Workload {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for Workload {}

#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct CredentialProperties(HashMap<String, String>);
impl fmt::Debug for CredentialProperties {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CredentialProperties([redacted])")
    }
}
impl std::ops::Deref for CredentialProperties {
    type Target = HashMap<String, String>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
#[derive(Clone, Default, PartialEq, Eq, Deserialize)]
pub struct ScopedGrant {
    pub prefix: String,
    pub config: CredentialProperties,
}
impl ScopedGrant {
    pub(crate) fn endpoint_policy(&self) -> crate::HttpUrlPolicy {
        if self.config.contains_key("goose.block-loopback") {
            crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback
        } else {
            crate::HttpUrlPolicy::default()
        }
    }
}

impl fmt::Debug for ScopedGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ScopedGrant([redacted])")
    }
}
impl fmt::Debug for StorageCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StorageCredentials")
            .field("count", &self.grants.len())
            .finish()
    }
}
fn expires(properties: &HashMap<String, String>) -> exn::Result<Option<i64>, IoError> {
    properties
        .get("expiration-time")
        .or_else(|| properties.get("s3.session-token-expires-at-ms"))
        .or_else(|| properties.get("gcs.oauth2.token-expires-at"))
        .map(|s| {
            s.parse::<i64>()
                .ok()
                .or_else(|| {
                    s.parse::<jiff::Timestamp>()
                        .ok()
                        .map(jiff::Timestamp::as_millisecond)
                })
                .ok_or_else(|| {
                    exn::Exn::new(IoError::auth_required(
                        "Invalid storage credential expiration",
                    ))
                })
        })
        .transpose()
}

fn is_retained_storage_key(key: &str) -> bool {
    matches!(
        key,
        "s3.access-key-id"
            | "s3.secret-access-key"
            | "s3.session-token"
            | "s3.region"
            | "s3.endpoint"
            | "s3.path-style-access"
            | "s3.session-token-expires-at-ms"
            | "client.region"
            | "expiration-time"
            | "goose.block-loopback"
    ) || key.starts_with("gcs.")
        || key.starts_with("adls.")
        || key.starts_with("azure.")
}

fn has_storage_config(config: &HashMap<String, String>) -> bool {
    config.keys().any(|k| {
        matches!(
            k.as_str(),
            "s3.access-key-id"
                | "s3.secret-access-key"
                | "s3.session-token"
                | "s3.endpoint"
                | "s3.region"
                | "s3.path-style-access"
                | "client.region"
        ) || k.starts_with("gcs.")
            || k.starts_with("adls.")
            || k.starts_with("azure.")
    })
}

fn has_storage_credentials(config: &HashMap<String, String>) -> bool {
    config.keys().any(|key| {
        matches!(
            key.as_str(),
            "s3.access-key-id"
                | "s3.secret-access-key"
                | "s3.session-token"
                | "gcs.oauth2.token"
                | "gcs.credential"
                | "adls.account-key"
                | "azure.account-key"
                | "azure.sas-token"
        ) || key.starts_with("adls.sas-token.")
    })
}

fn normalize_scheme(location: &str) -> std::borrow::Cow<'_, str> {
    for (scheme, aliases) in [
        ("s3", &["s3://", "s3a://", "s3n://"][..]),
        ("gs", &["gs://", "gcs://"][..]),
        ("az", &["az://", "azblob://", "abfs://", "abfss://"][..]),
    ] {
        if let Some(rest) = aliases
            .iter()
            .find_map(|prefix| crate::opendal_store::uri::strip_scheme_ci(location, prefix))
        {
            return std::borrow::Cow::Owned(format!("{scheme}://{rest}"));
        }
    }
    std::borrow::Cow::Borrowed(location)
}

pub fn path_within_prefix(location: &str, prefix: &str) -> bool {
    location == prefix
        || location
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

/// Decodes a single `/`-separated path segment while rejecting percent-encoded path separators
/// (`%2F`, `%5C`), NUL bytes (`%00`), invalid escapes, non-UTF-8 bytes, and traversal segments
/// (`.` / `..`).
pub(crate) fn decode_safe_uri_segment(seg: &str) -> Option<String> {
    let s = crate::percent::decode_strict(seg, &[0, b'/', b'\\']).ok()?;
    if s == "." || s == ".." {
        return None;
    }
    Some(s)
}

pub fn canonicalize_location_for_prefix(location: &str) -> Option<String> {
    if location.contains(['?', '#', '\\', '\0']) {
        return None;
    }
    let norm = normalize_scheme(location);
    let (scheme_prefix, rest) = match norm.find("://") {
        Some(idx) => (&norm[..idx + 3], &norm[idx + 3..]),
        None => ("", norm.as_ref()),
    };
    let mut out = String::with_capacity(norm.len());
    out.push_str(scheme_prefix);
    let trimmed = rest.trim_end_matches('/');
    for (i, seg) in trimmed.split('/').enumerate() {
        if i > 0 {
            out.push('/');
        }
        let decoded = decode_safe_uri_segment(seg)?;
        out.push_str(&decoded);
    }
    Some(out)
}

pub(crate) fn grant_fingerprint(grant: &ScopedGrant) -> u64 {
    let mut pairs: Vec<(&str, &str)> = grant
        .config
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    pairs.sort_unstable();
    let mut h = blake3::Hasher::new();
    h.update(grant.prefix.as_bytes());
    for (k, v) in pairs {
        h.update(&[0]);
        h.update(k.as_bytes());
        h.update(&[1]);
        h.update(v.as_bytes());
    }
    u64::from_le_bytes(h.finalize().as_bytes()[..8].try_into().unwrap())
}

pub(crate) fn epoch_ms_for(host: &goose_ir::GlobalContext) -> i64 {
    host.now_system_time()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub(crate) fn current_epoch_ms() -> i64 {
    epoch_ms_for(&crate::object_store::default_host())
}

/// Serde-free wire representation of a single scoped grant for coordinator-to-worker RPCs.
pub use goose_vector::WireGrantEntry;

pub mod serde_wire_grants {
    type RawWireGrantRef<'a> = (&'a str, &'a [(String, String)], Option<i64>);
    type RawWireGrant = (String, Vec<(String, String)>, Option<i64>);

    pub fn serialize<S: serde::Serializer>(
        entries: &[goose_vector::WireGrantEntry],
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let raw: Vec<RawWireGrantRef<'_>> = entries
            .iter()
            .map(|e| (e.0.as_str(), e.1.as_slice(), e.2))
            .collect();
        <Vec<RawWireGrantRef<'_>> as serde::Serialize>::serialize(&raw, serializer)
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<goose_vector::WireGrantEntry>, D::Error> {
        let raw = <Vec<RawWireGrant> as serde::Deserialize>::deserialize(deserializer)?;
        Ok(raw
            .into_iter()
            .map(goose_vector::WireGrantEntry::from)
            .collect())
    }
}

/// Remove host resolution capability when switching to an untrusted workspace.
pub fn local_session_credentials_from(
    mut credentials: StorageCredentials,
    posture: WorkspacePosture,
) -> StorageCredentials {
    if posture == WorkspacePosture::RemoteUntrusted {
        credentials.workload = None;
    }
    credentials
}

impl StorageCredentials {
    pub(crate) fn aws_workload(&self) -> Option<&Arc<Resolver>> {
        self.workload.as_ref().map(|w| &w.0)
    }

    pub fn with_aws_workload(mut self, provider: Arc<Resolver>) -> exn::Result<Self, IoError> {
        self.workload = Some(Workload(provider));
        let entry = self
            .grants
            .first()
            .ok_or_else(|| IoError::auth_required("Missing AWS workload scope"))?;
        let snapshot = self.active_entry(entry)?.into_owned();
        self.grants = vec![snapshot];
        Ok(self)
    }

    fn apply_lease(entry: &GrantEntry, lease: crate::aws_credentials::chain::Lease) -> GrantEntry {
        let mut grant = entry.0.clone();
        let props = &mut grant.config.0;
        let expires = lease.value.expires_in.map(|_| expiry(&lease.value));
        if let Some(t) = expires {
            props.insert("expiration-time".into(), t.to_string());
        } else {
            props.remove("expiration-time");
        }
        props.insert("s3.access-key-id".into(), lease.value.access_key_id);
        props.insert("s3.secret-access-key".into(), lease.value.secret_access_key);
        if let Some(token) = lease.value.session_token {
            props.insert("s3.session-token".into(), token);
        } else {
            props.remove("s3.session-token");
        }
        (grant, expires)
    }

    fn active_entry<'a>(
        &self,
        entry: &'a (ScopedGrant, Option<i64>),
    ) -> exn::Result<Cow<'a, GrantEntry>, IoError> {
        let Some(provider) = &self.workload else {
            return Ok(Cow::Borrowed(entry));
        };
        let lease = match provider.0.try_get_cached() {
            Some(lease) => lease,
            None => {
                let resolver = Arc::clone(&provider.0);
                crate::object_store::run_io(async move { resolver.get().await })
                    .map_err(|_| IoError::auth_required("AWS workload credentials unavailable"))?
            }
        };
        Ok(Cow::Owned(Self::apply_lease(entry, lease)))
    }

    async fn active_entry_async<'a>(
        &self,
        entry: &'a (ScopedGrant, Option<i64>),
    ) -> exn::Result<Cow<'a, GrantEntry>, IoError> {
        let Some(provider) = &self.workload else {
            return Ok(Cow::Borrowed(entry));
        };
        let lease = provider
            .0
            .get()
            .await
            .map_err(|_| IoError::auth_required("AWS workload credentials unavailable"))?;
        Ok(Cow::Owned(Self::apply_lease(entry, lease)))
    }

    pub fn from_catalog(
        mut grants: Vec<ScopedGrant>,
        prefix: String,
        config: CredentialProperties,
    ) -> exn::Result<Self, IoError> {
        if has_storage_credentials(&config) {
            grants.push(ScopedGrant { prefix, config });
        }
        Self::from_grants(grants)
    }

    fn from_grants(grants: Vec<ScopedGrant>) -> exn::Result<Self, IoError> {
        let mut parsed = Vec::with_capacity(grants.len());
        for mut grant in grants {
            if grant.prefix.is_empty() {
                return Err(exn::Exn::new(IoError::auth_required(
                    "Missing storage credential scope",
                )));
            }
            let exp = expires(&grant.config)?;
            grant.config.0.retain(|k, _| is_retained_storage_key(k));
            parsed.push((grant, exp));
        }
        parsed.sort_by_key(|(g, _)| std::cmp::Reverse(g.prefix.trim_end_matches('/').len()));
        Ok(Self {
            grants: parsed,
            ..Self::default()
        })
    }

    pub fn from_properties(
        prefix: impl Into<String>,
        properties: HashMap<String, String>,
    ) -> exn::Result<Self, IoError> {
        // A user-supplied region can scope a workload identity before its first lease.
        if !has_storage_config(&properties) {
            return Ok(Self::default());
        }
        Self::from_grants(vec![ScopedGrant {
            prefix: prefix.into(),
            config: CredentialProperties(properties),
        }])
    }

    /// Intersects catalog grants with the table root and the verified caller's lifetime.
    pub fn for_delegated_table(mut self, root: &str, expiry_ms: i64) -> exn::Result<Self, IoError> {
        self.workload = None;
        let root = canonicalize_location_for_prefix(root)
            .ok_or_else(|| IoError::auth_required("Invalid delegated table location"))?;
        self.grants.retain_mut(|(grant, expires)| {
            let Some(prefix) = canonicalize_location_for_prefix(&grant.prefix) else {
                return false;
            };
            if path_within_prefix(&root, &prefix) {
                grant.prefix.clone_from(&root);
            } else if !path_within_prefix(&prefix, &root) {
                return false;
            }
            let end = expires.unwrap_or(expiry_ms).min(expiry_ms);
            *expires = Some(end);
            grant
                .config
                .0
                .insert("expiration-time".into(), end.to_string());
            true
        });
        if self.is_empty() {
            exn::bail!(IoError::auth_required(
                "Catalog did not vend a credential for the requested table"
            ));
        }
        Ok(self)
    }

    /// Exports only the enclosing grant, narrowed to the requested shuffle namespace.
    pub fn wire_entries_for_root(&self, root: &str) -> exn::Result<Vec<WireGrantEntry>, IoError> {
        let Some(entry) = self.lookup_enclosing(root)? else {
            return Ok(Vec::new());
        };
        let (grant, expires) = entry.as_ref();
        let mut pairs: Vec<_> = grant
            .config
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        pairs.sort();
        Ok(vec![WireGrantEntry::new(
            root.trim_end_matches('/'),
            pairs,
            *expires,
        )])
    }

    /// Exports grants in a deterministic serde-free form for the binary worker protocol.
    pub fn to_wire_entries(&self) -> Vec<WireGrantEntry> {
        self.grants
            .iter()
            .map(|entry| {
                // An unavailable source still exports a scoped, expired grant. Workers
                // must fail closed instead of falling back to anonymous access.
                let active = self
                    .active_entry(entry)
                    .unwrap_or_else(|_| Cow::Owned((entry.0.clone(), Some(0))));
                let (grant, exp) = active.as_ref();
                let mut pairs: Vec<(String, String)> = grant
                    .config
                    .iter()
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                pairs.sort();
                WireGrantEntry::new(grant.prefix.clone(), pairs, *exp)
            })
            .collect()
    }

    /// Reconstructs scoped grants from binary worker wire entries, enforcing all key-retention
    /// and scope validation invariants.
    pub fn from_wire_entries(entries: Vec<WireGrantEntry>) -> exn::Result<Self, IoError> {
        let mut parsed = Vec::with_capacity(entries.len());
        for entry in entries {
            let (prefix, pairs, exp) = entry.into_parts();
            if prefix.is_empty() {
                return Err(exn::Exn::new(IoError::auth_required(
                    "Missing storage credential scope",
                )));
            }
            let mut config = HashMap::with_capacity(pairs.len());
            for (k, v) in pairs {
                if is_retained_storage_key(&k) {
                    config.insert(k, v);
                }
            }
            let effective_exp = match exp {
                Some(t) => Some(t),
                None => expires(&config)?,
            };
            parsed.push((
                ScopedGrant {
                    prefix,
                    config: CredentialProperties(config),
                },
                effective_exp,
            ));
        }
        parsed.sort_by_key(|(g, _)| std::cmp::Reverse(g.prefix.trim_end_matches('/').len()));
        Ok(Self {
            grants: parsed,
            ..Self::default()
        })
    }

    pub fn with_location_policy(mut self, policy: crate::LocationPolicy) -> Self {
        self.location_policy = policy;
        self
    }

    /// Applies endpoint confinement to these grants, including on workers.
    pub fn with_endpoint_policy(mut self, policy: crate::HttpUrlPolicy) -> Self {
        self.location_policy.http = policy;
        if policy == crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback {
            for (grant, _) in &mut self.grants {
                grant
                    .config
                    .0
                    .insert("goose.block-loopback".into(), "true".into());
            }
        }
        self
    }

    /// Authorizes commits of a table through an attached catalog publisher token.
    pub fn with_table_publisher_token(mut self, publisher: Arc<dyn TablePublisherToken>) -> Self {
        self.publisher = Some(TablePublisher(publisher));
        self
    }

    pub fn table_publisher_token(&self) -> Option<&dyn TablePublisherToken> {
        self.publisher
            .as_ref()
            .map(|publisher| publisher.0.as_ref())
    }

    pub fn location_policy(&self) -> &crate::LocationPolicy {
        &self.location_policy
    }

    pub fn is_empty(&self) -> bool {
        self.grants.is_empty()
    }

    fn find_matching_entry(&self, norm_loc: &str) -> Option<&GrantEntry> {
        self.grants.iter().find(|(g, _)| {
            canonicalize_location_for_prefix(&g.prefix)
                .is_some_and(|prefix| path_within_prefix(norm_loc, &prefix))
        })
    }

    /// Resolves the most specific enclosing grant and its deterministic fingerprint in a single
    /// timestamp check (`now_ms`).
    pub fn resolve_location(&self, location: &str, now_ms: i64) -> Option<(&ScopedGrant, u64)> {
        let norm_loc = canonicalize_location_for_prefix(location)?;
        let (grant, exp) = self.find_matching_entry(&norm_loc)?;
        if exp.is_some_and(|t| t <= now_ms) {
            return None;
        }
        Some((grant, grant_fingerprint(grant)))
    }

    /// Resolves the active grant for `location` using a single wall-clock timestamp check.
    ///
    /// - When `self.is_empty()` (no scoped credentials configured), returns `Ok(None)` for
    ///   anonymous access.
    /// - When `!self.is_empty()` (scoped/vended credentials configured), returns
    ///   `Err(IoError::auth_required)` if `location` is outside every grant prefix or if the
    ///   matching grant has expired, preventing confused-deputy fallback to host credentials.
    fn grant_with_fingerprint(entry: Cow<'_, GrantEntry>) -> (Cow<'_, ScopedGrant>, u64) {
        let fp = grant_fingerprint(&entry.0);
        let grant = match entry {
            Cow::Borrowed((g, _)) => Cow::Borrowed(g),
            Cow::Owned((g, _)) => Cow::Owned(g),
        };
        (grant, fp)
    }

    pub fn lookup_location_now(
        &self,
        location: &str,
    ) -> exn::Result<Option<(Cow<'_, ScopedGrant>, u64)>, IoError> {
        Ok(self
            .lookup_enclosing(location)?
            .map(Self::grant_with_fingerprint))
    }

    pub fn lookup_location_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        location: &str,
    ) -> exn::Result<Option<(Cow<'_, ScopedGrant>, u64)>, IoError> {
        Ok(self
            .lookup_enclosing_for_host(host, location)?
            .map(Self::grant_with_fingerprint))
    }

    pub(crate) async fn lookup_location_for_host_async<'a>(
        &'a self,
        host: &goose_ir::GlobalContext,
        location: &str,
    ) -> exn::Result<Option<(Cow<'a, ScopedGrant>, u64)>, IoError> {
        Ok(self
            .lookup_enclosing_async_for_host(host, location)
            .await?
            .map(Self::grant_with_fingerprint))
    }

    fn find_enclosing_entry(&self, location: &str) -> exn::Result<Option<&GrantEntry>, IoError> {
        if self.grants.is_empty() {
            return Ok(None);
        }
        let Some(norm_loc) = canonicalize_location_for_prefix(location) else {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "Invalid or disallowed object location for scoped credentials: '{}'",
                crate::redact_uri(location)
            ))));
        };
        let Some(entry) = self.find_matching_entry(&norm_loc) else {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "No scoped storage credential grant covers location '{}'",
                crate::redact_uri(location)
            ))));
        };
        Ok(Some(entry))
    }

    fn validate_entry_expiry<'a>(
        entry: Cow<'a, GrantEntry>,
        location: &str,
        now_ms: i64,
    ) -> exn::Result<Cow<'a, GrantEntry>, IoError> {
        if entry.1.is_some_and(|t| t <= now_ms) {
            return Err(exn::Exn::new(IoError::auth_required(format!(
                "Scoped storage credential grant for '{}' has expired",
                crate::redact_uri(location)
            ))));
        }
        Ok(entry)
    }

    pub(crate) fn lookup_enclosing(
        &self,
        location: &str,
    ) -> exn::Result<Option<Cow<'_, GrantEntry>>, IoError> {
        self.lookup_enclosing_at(location, current_epoch_ms())
    }

    pub(crate) fn lookup_enclosing_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        location: &str,
    ) -> exn::Result<Option<Cow<'_, GrantEntry>>, IoError> {
        self.lookup_enclosing_at(location, epoch_ms_for(host))
    }

    fn lookup_enclosing_at(
        &self,
        location: &str,
        now_ms: i64,
    ) -> exn::Result<Option<Cow<'_, GrantEntry>>, IoError> {
        let Some(entry) = self.find_enclosing_entry(location)? else {
            return Ok(None);
        };
        let entry = self.active_entry(entry)?;
        Ok(Some(Self::validate_entry_expiry(entry, location, now_ms)?))
    }

    #[cfg(feature = "test-utils")]
    pub(crate) async fn lookup_enclosing_async<'a>(
        &'a self,
        location: &str,
    ) -> exn::Result<Option<Cow<'a, GrantEntry>>, IoError> {
        self.lookup_enclosing_at_async(location, current_epoch_ms())
            .await
    }

    pub(crate) async fn lookup_enclosing_async_for_host<'a>(
        &'a self,
        host: &goose_ir::GlobalContext,
        location: &str,
    ) -> exn::Result<Option<Cow<'a, GrantEntry>>, IoError> {
        self.lookup_enclosing_at_async(location, epoch_ms_for(host))
            .await
    }

    async fn lookup_enclosing_at_async<'a>(
        &'a self,
        location: &str,
        now_ms: i64,
    ) -> exn::Result<Option<Cow<'a, GrantEntry>>, IoError> {
        let Some(entry) = self.find_enclosing_entry(location)? else {
            return Ok(None);
        };
        let entry = self.active_entry_async(entry).await?;
        Ok(Some(Self::validate_entry_expiry(entry, location, now_ms)?))
    }

    /// Choose the most specific enclosing grant and check its expiry at use time.
    pub fn for_location(&self, location: &str, now_ms: i64) -> Option<&ScopedGrant> {
        self.resolve_location(location, now_ms).map(|(g, _)| g)
    }

    pub fn for_location_for_host(
        &self,
        host: &goose_ir::GlobalContext,
        location: &str,
    ) -> Option<&ScopedGrant> {
        self.for_location(location, epoch_ms_for(host))
    }

    /// Look up the active grant for `location` using the current wall clock.
    pub fn for_location_now(&self, location: &str) -> Option<&ScopedGrant> {
        self.for_location(location, current_epoch_ms())
    }
}
