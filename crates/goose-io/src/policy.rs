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

//! Read, write, and HTTP connection policy for caller-supplied locations.

use std::net::IpAddr;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use reqwest::Url;
use reqwest::dns::Name;
use reqwest::dns::Resolve;
use reqwest::dns::Resolving;

use crate::IoError;
use crate::grant;
pub use crate::grant::GrantAccess;
pub use crate::grant::GrantMode;
pub use crate::grant::GrantTarget;
pub use crate::grant::LocationGrant;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum LocalPathPolicy {
    #[default]
    Unrestricted,
    Confined {
        roots: Vec<PathBuf>,
    },
}

impl LocalPathPolicy {
    pub fn check_path(&self, path: &Path) -> exn::Result<(), IoError> {
        let Self::Confined { roots } = self else {
            return Ok(());
        };
        let denied = || IoError::access_denied("Local path is outside the configured roots");
        if roots.is_empty() {
            exn::bail!(denied());
        }
        let resolved = Self::resolve_path(path)?;
        if roots.iter().any(|root| resolved.starts_with(root)) {
            return Ok(());
        }
        exn::bail!(denied());
    }
    /// Resolves an existing path or a normal new path under its deepest existing ancestor.
    pub fn resolve_path(path: &Path) -> exn::Result<PathBuf, IoError> {
        let denied = || IoError::access_denied("Cannot resolve local path safely");
        let absolute = std::path::absolute(path).map_err(|_| denied())?;
        let mut ancestor = absolute.as_path();
        let mut tail = Vec::new();
        let mut resolved = loop {
            match ancestor.canonicalize() {
                Ok(path) => break path,
                // A dangling link may point outside the roots. Reject it rather than
                // treating its name as a newly creatable entry under the parent.
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    match std::fs::symlink_metadata(ancestor) {
                        // A concurrent creator may have published a regular entry
                        // since canonicalize returned NotFound. Resolve it afresh.
                        Ok(meta) if !meta.file_type().is_symlink() => {
                            break ancestor.canonicalize().map_err(|_| denied())?;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        _ => exn::bail!(denied()),
                    }
                    let parent = ancestor.parent().ok_or_else(denied)?;
                    let component = ancestor.components().next_back().ok_or_else(denied)?;
                    if !matches!(component, Component::Normal(_)) {
                        exn::bail!(denied());
                    }
                    tail.push(component.as_os_str());
                    ancestor = parent;
                }
                Err(_) => exn::bail!(denied()),
            }
        };
        resolved.extend(tail.into_iter().rev());
        Ok(resolved)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum HttpUrlPolicy {
    #[default]
    BlockMetadataAndLinkLocal,
    BlockMetadataLinkLocalAndLoopback,
}

impl HttpUrlPolicy {
    fn blocks_localhost(self) -> bool {
        self == Self::BlockMetadataLinkLocalAndLoopback
    }

    fn allows_name(self, host: &str) -> bool {
        let name = host.trim_end_matches('.').to_ascii_lowercase();
        !matches!(name.as_str(), "metadata.google.internal" | "metadata.goog")
            && !name.ends_with(".metadata.goog")
            && !name.ends_with(".metadata.google.internal")
            && (!self.blocks_localhost() || (name != "localhost" && !name.ends_with(".localhost")))
    }

    fn allows_ip(self, ip: IpAddr) -> bool {
        match ip.to_canonical() {
            IpAddr::V4(ip) => {
                !ip.is_link_local()
                    && !matches!(ip.octets(), [100, 100, 100, 200] | [192, 0, 0, 192])
                    && (!self.blocks_localhost()
                        || !(ip.is_loopback()
                            || ip.is_unspecified()
                            || ip.is_private()
                            || ip.is_multicast()
                            || ip.is_broadcast()
                            || ip.is_documentation()
                            || matches!(
                                ip.octets(),
                                [100, 64..=127, _, _]
                                    | [192, 0, 0, _]
                                    | [198, 18..=19, _, _]
                                    | [0 | 240..=255, _, _, _]
                            )))
            }
            IpAddr::V6(ip) => {
                // Transition prefixes can route to an IPv4 destination even when the
                // outer address looks public. Apply the IPv4 policy before connecting.
                let segments = ip.segments();
                let embedded = match segments {
                    [0x64, 0xff9b, 0, 0, 0, 0, a, b]
                    | [0, 0, 0, 0, 0, 0, a, b]
                    | [0, 0, 0, 0, 0xffff, 0, a, b]
                    | [0x2002, a, b, ..] => Some((a, b)),
                    _ => None,
                };
                if let Some((a, b)) = embedded {
                    let v4 = std::net::Ipv4Addr::from((u32::from(a) << 16) | u32::from(b));
                    return !self.blocks_localhost() && self.allows_ip(IpAddr::V4(v4));
                }
                !matches!(segments, [0x64, 0xff9b, 1, ..])
                    && !ip.is_unicast_link_local()
                    && ip.segments() != [0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x254]
                    && (!self.blocks_localhost()
                        || !(ip.is_loopback()
                            || ip.is_unspecified()
                            || ip.is_unique_local()
                            || ip.is_multicast()
                            || matches!(
                                ip.segments(),
                                [0x2001, 0xdb8, ..]
                                    | [0x3fff, 0..=0x0fff, ..]
                                    | [0xfec0..=0xfeff, ..]
                                    | [0x0100, 0, 0, 0, ..]
                                    | [0x2001, 0..=0x1ff, ..]
                            )))
            }
        }
    }

    pub fn validate_http_url(self, location: &str) -> exn::Result<Url, IoError> {
        let url = Url::parse(location).map_err(|_| IoError::invalid_sql("Invalid HTTP URL"))?;
        if !matches!(url.scheme(), "http" | "https") {
            exn::bail!(IoError::invalid_sql("Expected an HTTP or HTTPS URL"));
        }
        let allowed = url.host_str().is_some_and(|host| {
            let literal = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);
            literal
                .parse::<IpAddr>()
                .map_or_else(|_| self.allows_name(host), |ip| self.allows_ip(ip))
        });
        if allowed {
            Ok(url)
        } else {
            exn::bail!(IoError::access_denied(
                "HTTP destination is blocked by the location policy"
            ));
        }
    }

    /// Applies the same policy to redirects and the addresses used to connect.
    pub fn configure_client(self, builder: reqwest::ClientBuilder) -> reqwest::ClientBuilder {
        builder
            .no_proxy()
            .dns_resolver(Arc::new(self))
            .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                if self.validate_http_url(attempt.url().as_str()).is_err() {
                    attempt.error("HTTP redirect destination is blocked by the location policy")
                } else if attempt.previous().len() >= 10 {
                    attempt.error("Too many HTTP redirects")
                } else {
                    attempt.follow()
                }
            }))
    }
}

impl Resolve for HttpUrlPolicy {
    fn resolve(&self, name: Name) -> Resolving {
        let policy = *self;
        Box::pin(async move {
            let denied = || {
                std::io::Error::new(
                    std::io::ErrorKind::PermissionDenied,
                    "HTTP destination is blocked by the location policy",
                )
            };
            if !policy.allows_name(name.as_str()) {
                return Err(denied().into());
            }
            let addresses: Vec<_> = tokio::net::lookup_host((name.as_str(), 0))
                .await?
                .filter(|addr| policy.allows_ip(addr.ip()))
                .collect();
            if addresses.is_empty() {
                return Err(denied().into());
            }
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DeniedLocations {
    local_roots: Vec<PathBuf>,
    remote_prefixes: Vec<String>,
}

#[non_exhaustive]
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocationPolicy {
    pub local: LocalPathPolicy,
    pub http: HttpUrlPolicy,
    denied: Option<Box<DeniedLocations>>,
    grants: Option<Box<grant::LocationGrants>>,
    /// Off-owner replay may read cached ranges but must leave cold blocks unfilled.
    pub(crate) replay_off_owner: bool,
}

impl LocationPolicy {
    pub fn new(local: LocalPathPolicy, http: HttpUrlPolicy) -> Self {
        Self {
            local,
            http,
            denied: None,
            grants: None,
            replay_off_owner: false,
        }
    }

    pub fn with_local(mut self, local: LocalPathPolicy) -> Self {
        self.local = local;
        self
    }

    pub fn with_http(mut self, http: HttpUrlPolicy) -> Self {
        self.http = http;
        self
    }

    /// Attaches explicit per-location grants (`r:`, `m:`, `rw:`), preserving any previously
    /// configured local grant exclusions. Including any remote grant activates remote allow-list
    /// enforcement so undeclared remote prefixes are rejected.
    pub fn with_grants(mut self, grants: Vec<LocationGrant>) -> Self {
        if !grants.is_empty() {
            let mut next = grant::LocationGrants::from_grants(grants, false);
            if let Some(prev) = self.grants.take() {
                next.excluded_local_roots = prev.excluded_local_roots;
            }
            self.grants = Some(Box::new(next));
        }
        self
    }

    /// Attaches explicit grants and enforces remote allow-listing even when zero remote grants
    /// are configured (deny-by-default for all remote locations), preserving any prior local
    /// grant exclusions.
    pub fn with_strict_remote_grants(mut self, grants: Vec<LocationGrant>) -> Self {
        let mut next = grant::LocationGrants::from_grants(grants, true);
        if let Some(prev) = self.grants.take() {
            next.excluded_local_roots = prev.excluded_local_roots;
        }
        self.grants = Some(Box::new(next));
        self
    }

    pub fn extend_grants(&mut self, grants: impl IntoIterator<Item = LocationGrant>) {
        let mut iter = grants.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        self.grants
            .get_or_insert_with(Default::default)
            .extend(iter);
    }

    /// Excludes specific local directory roots from any configured or subsequently added local
    /// location grants.
    pub fn exclude_local_grant_roots(&mut self, excluded: &[PathBuf]) {
        if excluded.is_empty() {
            return;
        }
        self.grants
            .get_or_insert_with(Default::default)
            .exclude_local_roots(excluded);
    }

    /// Monotonically caps every configured location grant (local and remote) to at most `max_mode`.
    pub fn clamp_grants(&mut self, max_mode: GrantMode) {
        if let Some(grants) = self.grants.as_deref_mut() {
            grants.clamp_mode(max_mode);
        }
    }

    /// Intersects `self`'s remote grant boundaries with `other`'s remote grant boundaries
    /// (without ever widening local filesystem access or existing remote grants).
    pub fn inherit_remote_grants(&mut self, other: &Self) {
        let Some(src) = other.grants.as_deref() else {
            return;
        };
        if !src.enforce_remote {
            return;
        }
        self.grants
            .get_or_insert_with(Default::default)
            .intersect_remote_with(src);
    }

    pub fn grants(&self) -> &[LocationGrant] {
        self.grants.as_deref().map_or(&[], |g| g.entries.as_slice())
    }

    /// Local directory roots explicitly excluded from local location grants.
    pub fn excluded_local_grant_roots(&self) -> &[PathBuf] {
        self.grants
            .as_deref()
            .map_or(&[], |g| g.excluded_local_roots.as_slice())
    }

    pub fn has_remote_grant_enforcement(&self) -> bool {
        self.grants.as_deref().is_some_and(|g| g.enforce_remote)
    }

    /// Confines local filesystem access to an empty allow-list and removes any local grants while
    /// preserving existing remote grants and HTTP policy.
    pub fn deny_local_access(&mut self) {
        self.local = LocalPathPolicy::Confined { roots: Vec::new() };
        if let Some(grants) = self.grants.as_deref_mut() {
            grants
                .entries
                .retain(|g| !matches!(g.target, grant::GrantTarget::Local(_)));
        }
    }

    /// Returns true when local filesystem reads and writes are completely disabled.
    pub fn is_local_denied(&self) -> bool {
        matches!(&self.local, LocalPathPolicy::Confined { roots } if roots.is_empty())
            && !self
                .grants()
                .iter()
                .any(|g| matches!(g.target, grant::GrantTarget::Local(_)))
    }

    /// Denies local filesystem access under `roots`, overriding any enclosing local grants or
    /// confined root allowances.
    pub fn with_denied_local_roots(mut self, roots: Vec<PathBuf>) -> Self {
        if !roots.is_empty() {
            let mut normalized: Vec<PathBuf> = roots
                .into_iter()
                .map(|r| LocalPathPolicy::resolve_path(&r).unwrap_or(r))
                .collect();
            normalized.sort();
            normalized.dedup();
            self.denied.get_or_insert_with(Default::default).local_roots = normalized;
        }
        self
    }

    /// Denies remote object-store access under `prefixes`, overriding any enclosing remote grants.
    pub fn with_denied_remote_prefixes(mut self, prefixes: Vec<String>) -> Self {
        if !prefixes.is_empty() {
            let mut normalized: Vec<String> = prefixes
                .into_iter()
                .map(|p| normalize_remote_prefix(&p).unwrap_or_else(|_| p.trim().to_owned()))
                .filter(|p| !p.is_empty())
                .collect();
            normalized.sort();
            normalized.dedup();
            self.denied
                .get_or_insert_with(Default::default)
                .remote_prefixes = normalized;
        }
        self
    }

    /// Appends additional denied local directory roots and remote URI prefixes monotonically.
    pub fn extend_denied_locations(&mut self, local_roots: &[PathBuf], remote_prefixes: &[String]) {
        if local_roots.is_empty() && remote_prefixes.is_empty() {
            return;
        }
        let denied = self.denied.get_or_insert_with(Default::default);
        denied.local_roots.extend(
            local_roots
                .iter()
                .map(|r| LocalPathPolicy::resolve_path(r).unwrap_or_else(|_| r.clone())),
        );
        denied.local_roots.sort();
        denied.local_roots.dedup();
        denied.remote_prefixes.extend(
            remote_prefixes
                .iter()
                .map(|p| normalize_remote_prefix(p).unwrap_or_else(|_| p.trim().to_owned()))
                .filter(|p| !p.is_empty()),
        );
        denied.remote_prefixes.sort();
        denied.remote_prefixes.dedup();
    }

    /// Inherits already-normalized denial entries from `other` without re-normalizing
    /// percent-escapes or filesystem paths.
    pub fn inherit_denied_locations(&mut self, other: &Self) {
        let Some(src) = other.denied.as_deref() else {
            return;
        };
        if src.local_roots.is_empty() && src.remote_prefixes.is_empty() {
            return;
        }
        let denied = self.denied.get_or_insert_with(Default::default);
        denied.local_roots.extend(src.local_roots.iter().cloned());
        denied.local_roots.sort();
        denied.local_roots.dedup();
        denied
            .remote_prefixes
            .extend(src.remote_prefixes.iter().cloned());
        denied.remote_prefixes.sort();
        denied.remote_prefixes.dedup();
    }

    /// Normalized local directory roots explicitly denied by this policy.
    pub fn denied_local_roots(&self) -> &[PathBuf] {
        self.denied
            .as_deref()
            .map_or(&[], |d| d.local_roots.as_slice())
    }

    /// Normalized remote URI prefixes explicitly denied by this policy.
    pub fn denied_remote_prefixes(&self) -> &[String] {
        self.denied
            .as_deref()
            .map_or(&[], |d| d.remote_prefixes.as_slice())
    }

    pub fn confined(roots: Vec<PathBuf>) -> Self {
        Self {
            local: LocalPathPolicy::Confined { roots },
            http: HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback,
            denied: None,
            grants: None,
            replay_off_owner: false,
        }
    }

    fn check_denied_local_path(&self, path: &Path) -> exn::Result<(), IoError> {
        let denied = self.denied_local_roots();
        if denied.is_empty() {
            return Ok(());
        }
        let resolved = LocalPathPolicy::resolve_path(path)?;
        if denied.iter().any(|root| resolved.starts_with(root)) {
            exn::bail!(IoError::access_denied(
                "Access to coordinator internal storage is denied"
            ));
        }
        Ok(())
    }

    fn check_denied_remote_uri(&self, location: &str) -> exn::Result<(), IoError> {
        let denied = self.denied_remote_prefixes();
        if denied.is_empty() {
            return Ok(());
        }
        let loc = normalize_remote_prefix(location)?;
        for root in denied {
            if remote_uri_within(root, &loc) {
                exn::bail!(IoError::access_denied(
                    "Access to coordinator internal storage is denied"
                ));
            }
        }
        Ok(())
    }

    fn check_remote_access(&self, location: &str, access: GrantAccess) -> exn::Result<(), IoError> {
        self.check_denied_remote_uri(location)?;
        let Some(grants) = self.grants.as_deref().filter(|g| g.enforce_remote) else {
            return Ok(());
        };
        let normalized = normalize_remote_prefix(location)?;
        if grants.permits_remote(&normalized, access) {
            return Ok(());
        }
        exn::bail!(IoError::access_denied(format!(
            "Remote location is outside the configured grants. {}",
            grant::remediation_hint(access, location)
        )));
    }

    fn check_local_read_path(
        &self,
        path: &Path,
        location_for_hint: &str,
    ) -> exn::Result<(), IoError> {
        self.check_denied_local_path(path)?;
        let LocalPathPolicy::Confined { roots } = &self.local else {
            return Ok(());
        };
        let has_local_grants = self.grants.as_deref().is_some_and(|g| {
            g.entries
                .iter()
                .any(|e| matches!(e.target, GrantTarget::Local(_)))
        });
        if roots.is_empty() && !has_local_grants {
            exn::bail!(IoError::access_denied(format!(
                "Local path is outside the configured roots. {}",
                grant::remediation_hint(GrantAccess::Read, location_for_hint)
            )));
        }
        let resolved = LocalPathPolicy::resolve_path(path)?;
        if roots.iter().any(|root| resolved.starts_with(root))
            || self
                .grants
                .as_deref()
                .is_some_and(|g| g.permits_local_read(&resolved))
        {
            return Ok(());
        }
        exn::bail!(IoError::access_denied(format!(
            "Local path is outside the configured roots. {}",
            grant::remediation_hint(GrantAccess::Read, location_for_hint)
        )));
    }

    /// Checks a concrete (non-glob) read location against `self`, rejecting local paths outside
    /// confined roots without splitting `*`/`?` glob segments (preventing symlinked `*` bypasses).
    pub fn check_concrete_read_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            return self.check_remote_access(location, GrantAccess::Read);
        }
        let path = crate::local_path_from_location(location)?;
        self.check_local_read_path(&path, location)
    }

    pub fn check_read_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            return self.check_remote_access(location, GrantAccess::Read);
        }
        if crate::contains_glob(location) {
            let (root, pattern) = crate::glob_hive::split_glob_root(location);
            if matches!(self.local, LocalPathPolicy::Confined { .. })
                && Path::new(&root)
                    .components()
                    .chain(Path::new(&pattern).components())
                    .any(|part| part == Component::ParentDir)
            {
                exn::bail!(IoError::access_denied("Parent traversal in local glob"));
            }
            return self.check_local_read_path(Path::new(&root), &root);
        }
        let path = crate::local_path_from_location(location)?;
        self.check_local_read_path(&path, location)
    }

    pub fn check_write_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_mutating_path(location, GrantAccess::Write)
    }

    /// Checks physical maintenance access (`OPTIMIZE` / compaction / snapshot expiration).
    /// Permits both `MAINTAIN` (`m:`) and `READ+WRITE` (`rw:`) grants while denying `READ` (`r:`).
    pub fn check_maintain_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_mutating_path(location, GrantAccess::Maintain)
    }

    fn check_mutating_path(&self, location: &str, access: GrantAccess) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            self.check_remote_access(location, access)?;
        } else {
            self.check_local_mutating_path(
                &crate::local_path_from_location(location)?,
                crate::goose_db::is_goose_location(location),
                access,
                location,
            )?;
        }
        Ok(())
    }

    pub(crate) fn check_contained_write_path(&self, path: &Path) -> exn::Result<(), IoError> {
        let hint = path.to_string_lossy();
        self.check_local_mutating_path(path, false, GrantAccess::Write, &hint)
    }

    fn check_local_mutating_path(
        &self,
        path: &Path,
        allow_goose_root_file: bool,
        access: GrantAccess,
        location_for_hint: &str,
    ) -> exn::Result<(), IoError> {
        let absolute = absolute_write_path(path)?;
        if absolute
            .symlink_metadata()
            .is_ok_and(|meta| meta.file_type().is_symlink())
        {
            exn::bail!(IoError::access_denied(
                "Local write target cannot be a symlink"
            ));
        }
        self.check_denied_local_path(&absolute)?;
        let resolved = LocalPathPolicy::resolve_path(&absolute)?;
        if let Some(grants) = self.grants.as_deref()
            && grants.has_local_grant_for(&resolved)
        {
            if grants.permits_local_mutation(&absolute, &resolved, allow_goose_root_file, access)? {
                return Ok(());
            }
            exn::bail!(IoError::access_denied(format!(
                "Local path or its parent is outside the configured roots. {}",
                grant::remediation_hint(access, location_for_hint)
            )));
        }
        let LocalPathPolicy::Confined { roots } = &self.local else {
            return Ok(());
        };
        let contained = |path: &Path| roots.iter().any(|root| path.starts_with(root));
        if allow_goose_root_file && !resolved.is_dir() && roots.contains(&resolved) {
            return Ok(());
        }
        if contained(&resolved) && resolved.parent().is_some_and(contained) {
            let parent = absolute
                .parent()
                .map(LocalPathPolicy::resolve_path)
                .transpose()?;
            if parent.as_deref().is_some_and(contained) {
                return Ok(());
            }
        }
        if self
            .grants
            .as_deref()
            .map(|g| g.permits_local_mutation(&absolute, &resolved, allow_goose_root_file, access))
            .transpose()?
            .unwrap_or(false)
        {
            return Ok(());
        }
        exn::bail!(IoError::access_denied(format!(
            "Local path or its parent is outside the configured roots. {}",
            grant::remediation_hint(access, location_for_hint)
        )));
    }

    fn check_stdin_and_http(&self, location: &str) -> exn::Result<(), IoError> {
        if crate::is_stdin_location(location) {
            exn::bail!(IoError::invalid_sql(
                "Stdin requires an enabled SQL session"
            ));
        }
        if crate::opendal_store::uri::is_http_uri(location) {
            self.http.validate_http_url(location)?;
        }
        Ok(())
    }
}

pub(crate) fn absolute_write_path(path: &Path) -> exn::Result<PathBuf, IoError> {
    // Component iteration removes trailing separators before symlink inspection.
    std::path::absolute(path)
        .map(|absolute| absolute.components().collect())
        .map_err(|_| IoError::access_denied("Cannot resolve local write path safely").into())
}

fn normalize_remote_path_segments(raw_path: &str) -> exn::Result<Vec<String>, IoError> {
    let mut normalized = Vec::new();
    for raw_seg in raw_path.split('/') {
        let decoded = crate::percent::decode_strict(raw_seg, &[0, b'\\'])
            .map_err(|_| IoError::access_denied("Invalid or unsafe remote URI path segment"))?;
        for seg in decoded.split('/') {
            match seg {
                "" | "." => {}
                ".." => {
                    normalized.pop();
                }
                other => normalized.push(other.to_owned()),
            }
        }
    }
    Ok(normalized)
}

pub(crate) fn normalize_remote_prefix(uri: &str) -> exn::Result<String, IoError> {
    let trimmed = uri.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    if crate::opendal_store::uri::is_http_uri(trimmed) {
        let url = Url::parse(trimmed)
            .map_err(|_| IoError::access_denied("Invalid HTTP URI in denied-prefix check"))?;
        let host = url
            .host_str()
            .ok_or_else(|| IoError::access_denied("HTTP URI missing host"))?
            .trim_end_matches('.')
            .to_ascii_lowercase();
        let authority = match url.port() {
            Some(port) => format!("{host}:{port}"),
            None => host,
        };
        let normalized = normalize_remote_path_segments(url.path().trim_start_matches('/'))?;
        let scheme = url.scheme().to_ascii_lowercase();
        return Ok(if normalized.is_empty() {
            format!("{scheme}://{authority}")
        } else {
            format!("{scheme}://{authority}/{}", normalized.join("/"))
        });
    }
    if trimmed.contains(['?', '#', '\\', '\0']) {
        exn::bail!(IoError::access_denied(
            "Remote URI contains disallowed characters"
        ));
    }
    let Some((scheme, rest)) = trimmed.split_once("://") else {
        return Ok(trimmed.trim_end_matches('/').to_owned());
    };
    let (raw_authority, raw_path) = match rest.split_once('/') {
        Some((a, p)) => (a, p),
        None => (rest, ""),
    };
    let scheme_lc = scheme.to_ascii_lowercase();
    let (canon_scheme, authority) = match scheme_lc.as_str() {
        "s3" | "s3a" | "s3n" => ("s3", raw_authority.to_ascii_lowercase()),
        "gs" | "gcs" => ("gs", raw_authority.to_owned()),
        "az" | "azblob" | "abfs" | "abfss" => {
            let norm_auth = if let Some((container, host)) = raw_authority.split_once('@') {
                let acct = host.split('.').next().unwrap_or("");
                if acct.is_empty() {
                    container.to_ascii_lowercase()
                } else {
                    format!(
                        "{}@{}",
                        container.to_ascii_lowercase(),
                        acct.to_ascii_lowercase()
                    )
                }
            } else {
                raw_authority.to_ascii_lowercase()
            };
            ("az", norm_auth)
        }
        other => (other, raw_authority.to_ascii_lowercase()),
    };
    let normalized = normalize_remote_path_segments(raw_path)?;
    Ok(if normalized.is_empty() {
        format!("{canon_scheme}://{authority}")
    } else {
        format!("{canon_scheme}://{authority}/{}", normalized.join("/"))
    })
}

pub(crate) fn split_az_uri(uri: &str) -> Option<(&str, Option<&str>, &str)> {
    let rest = uri.strip_prefix("az://")?;
    let (auth, path) = match rest.split_once('/') {
        Some((a, p)) => (a, p),
        None => (rest, ""),
    };
    let (container, account) = match auth.split_once('@') {
        Some((c, a)) if !a.is_empty() => (c, Some(a)),
        Some((c, _)) => (c, None),
        None => (auth, None),
    };
    Some((container, account, path))
}

fn remote_uri_within(root: &str, candidate: &str) -> bool {
    if root.is_empty() || candidate.is_empty() {
        return false;
    }
    if let (Some((r_cont, r_acct, r_path)), Some((c_cont, c_acct, c_path))) =
        (split_az_uri(root), split_az_uri(candidate))
    {
        if r_cont != c_cont {
            return false;
        }
        // Fail closed when either side omits `@account` (e.g. `az://cont/...` vs
        // `abfss://cont@acct.dfs.core.windows.net/...`).
        if let (Some(ra), Some(ca)) = (r_acct, c_acct)
            && ra != ca
        {
            return false;
        }
        return r_path.is_empty()
            || c_path == r_path
            || c_path
                .strip_prefix(r_path)
                .is_some_and(|rest| rest.starts_with('/'));
    }
    candidate == root
        || candidate
            .strip_prefix(root)
            .is_some_and(|rest| rest.starts_with('/'))
}
