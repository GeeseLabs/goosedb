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
}

impl LocationPolicy {
    pub fn new(local: LocalPathPolicy, http: HttpUrlPolicy) -> Self {
        Self {
            local,
            http,
            denied: None,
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

    #[doc(hidden)]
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

    #[doc(hidden)]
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

    #[doc(hidden)]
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
    #[doc(hidden)]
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

    #[doc(hidden)]
    pub fn denied_local_roots(&self) -> &[PathBuf] {
        self.denied
            .as_deref()
            .map_or(&[], |d| d.local_roots.as_slice())
    }

    #[doc(hidden)]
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

    /// Checks a concrete (non-glob) read location against `self`, rejecting local paths outside
    /// confined roots without splitting `*`/`?` glob segments (preventing symlinked `*` bypasses).
    pub fn check_concrete_read_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            self.check_denied_remote_uri(location)?;
            return Ok(());
        }
        let path = crate::local_path_from_location(location)?;
        self.check_denied_local_path(&path)?;
        self.local.check_path(&path)
    }

    pub fn check_read_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            self.check_denied_remote_uri(location)?;
            return Ok(());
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
            self.check_denied_local_path(Path::new(&root))?;
            return self.local.check_path(Path::new(&root));
        }
        let path = crate::local_path_from_location(location)?;
        self.check_denied_local_path(&path)?;
        self.local.check_path(&path)
    }

    pub fn check_write_path(&self, location: &str) -> exn::Result<(), IoError> {
        self.check_stdin_and_http(location)?;
        if crate::is_remote_uri(location) {
            self.check_denied_remote_uri(location)?;
        } else {
            self.check_local_write_path(
                &crate::local_path_from_location(location)?,
                crate::goose_db::is_goose_location(location),
            )?;
        }
        Ok(())
    }

    pub(crate) fn check_contained_write_path(&self, path: &Path) -> exn::Result<(), IoError> {
        self.check_local_write_path(path, false)
    }

    fn check_local_write_path(
        &self,
        path: &Path,
        allow_goose_root_file: bool,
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
        let LocalPathPolicy::Confined { roots } = &self.local else {
            return Ok(());
        };
        let resolved = LocalPathPolicy::resolve_path(&absolute)?;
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
        exn::bail!(IoError::access_denied(
            "Local path or its parent is outside the configured roots"
        ));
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

fn normalize_remote_prefix(uri: &str) -> exn::Result<String, IoError> {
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

fn split_az_uri(uri: &str) -> Option<(&str, Option<&str>, &str)> {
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
