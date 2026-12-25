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

//! Explicit per-location access grants (`--grant "<mode>:<target>"`) supporting
//! `READ` (`r`), `MAINTAIN` (`m`), and `READ+WRITE` (`rw`) modes.

use std::fmt;
use std::path::Component;
use std::path::Path;
use std::path::PathBuf;
use std::str::FromStr;

use reqwest::Url;

use crate::IoError;
use crate::policy::LocalPathPolicy;
use crate::policy::normalize_remote_prefix;
use crate::policy::split_az_uri;

/// Physical-semantic privilege level granted to a location scope.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantMode {
    Read,
    Maintain,
    ReadWrite,
}

impl GrantMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "r",
            Self::Maintain => "m",
            Self::ReadWrite => "rw",
        }
    }
    pub const fn permits_read(self) -> bool {
        true
    }
    pub const fn permits_maintain(self) -> bool {
        matches!(self, Self::Maintain | Self::ReadWrite)
    }
    pub const fn permits_write(self) -> bool {
        matches!(self, Self::ReadWrite)
    }
    pub const fn permits(self, access: GrantAccess) -> bool {
        match access {
            GrantAccess::Read => self.permits_read(),
            GrantAccess::Maintain => self.permits_maintain(),
            GrantAccess::Write => self.permits_write(),
        }
    }
}

impl fmt::Display for GrantMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for GrantMode {
    type Err = IoError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "r" | "read" => Ok(Self::Read),
            "m" | "maintain" | "rm" => Ok(Self::Maintain),
            "rw" | "w" | "write" | "readwrite" | "read-write" | "read_write" => Ok(Self::ReadWrite),
            other => Err(IoError::invalid_sql(format!(
                "Invalid grant mode '{other}' (expected r/read, m/maintain, or rw/write)"
            ))),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum GrantAccess {
    Read,
    Maintain,
    Write,
}

impl GrantAccess {
    pub const fn required_mode(self) -> GrantMode {
        match self {
            Self::Read => GrantMode::Read,
            Self::Maintain => GrantMode::Maintain,
            Self::Write => GrantMode::ReadWrite,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum GrantTarget {
    Local(PathBuf),
    Remote(String),
}

impl fmt::Display for GrantTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Local(path) => write!(f, "{}", path.display()),
            Self::Remote(prefix) => write!(f, "{prefix}/*"),
        }
    }
}

/// Single parsed explicit location grant (`<mode>:<target>`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LocationGrant {
    pub mode: GrantMode,
    pub target: GrantTarget,
}

impl fmt::Display for LocationGrant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.mode, self.target)
    }
}

impl LocationGrant {
    /// Parses `<mode>:<target>` (e.g. `r:/data`, `rw:s3://bucket/prefix/*`, `m:gs://lake/*`).
    pub fn parse(raw: &str) -> exn::Result<Self, IoError> {
        let trimmed = raw.trim();
        let Some((mode_str, target_raw)) = trimmed.split_once(':') else {
            exn::bail!(IoError::invalid_sql(format!(
                "Invalid grant '{}': expected <mode>:<target> (for example r:/data or rw:s3://bucket/prefix/*)",
                crate::redact_uri(trimmed)
            )));
        };
        let mode = GrantMode::from_str(mode_str)?;
        let target = strip_trailing_wildcard(target_raw.trim())?;
        if crate::is_remote_uri(target) || (target.contains("://") && !is_file_uri(target)) {
            Self::remote(mode, target)
        } else {
            Self::local(mode, target)
        }
    }

    pub fn local(mode: GrantMode, raw: &str) -> exn::Result<Self, IoError> {
        let cleaned = strip_trailing_wildcard(raw.trim())?;
        let resolved = LocalPathPolicy::resolve_path(&crate::local_path_from_location(cleaned)?)?;
        Ok(Self {
            mode,
            target: GrantTarget::Local(resolved),
        })
    }

    pub fn remote(mode: GrantMode, uri: &str) -> exn::Result<Self, IoError> {
        let cleaned = strip_trailing_wildcard(uri.trim())?;
        if cleaned.contains(['?', '#', '\\', '\0']) {
            exn::bail!(IoError::invalid_sql(
                "Remote grant URI cannot contain query strings, fragments, backslashes, or NUL bytes"
            ));
        }
        let Some((_, rest)) = cleaned.split_once("://") else {
            exn::bail!(IoError::invalid_sql("Remote grant target must be a URI"));
        };
        let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
        if authority.trim().is_empty() {
            exn::bail!(IoError::invalid_sql(
                "Remote grant URI must specify a non-empty host, bucket, or container"
            ));
        }
        // Reject raw or percent-encoded `..` before Url::parse collapses HTTP(S) path segments.
        reject_parent_segments(path)?;
        if crate::opendal_store::uri::is_http_uri(cleaned) {
            let url = Url::parse(cleaned)
                .map_err(|_| IoError::invalid_sql("Invalid HTTP(S) URL in grant target"))?;
            if url.host_str().is_none_or(str::is_empty) {
                exn::bail!(IoError::invalid_sql(
                    "HTTP(S) grant target must include a host"
                ));
            }
        }
        let normalized = normalize_remote_prefix(cleaned)?;
        if normalized.is_empty() {
            exn::bail!(IoError::invalid_sql("Grant target cannot be empty"));
        }
        Ok(Self {
            mode,
            target: GrantTarget::Remote(normalized),
        })
    }
}

fn is_file_uri(raw: &str) -> bool {
    raw.get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case("file://"))
}

fn strip_trailing_wildcard(raw: &str) -> exn::Result<&str, IoError> {
    if raw.is_empty() || raw.chars().any(char::is_control) {
        exn::bail!(IoError::invalid_sql(
            "Grant target must be non-empty and contain no control characters"
        ));
    }
    let stripped = raw
        .strip_suffix("/**")
        .or_else(|| raw.strip_suffix("/*"))
        .unwrap_or(raw);
    if stripped.contains(['*', '?']) {
        exn::bail!(IoError::invalid_sql(
            "Grant target only supports an optional trailing /* wildcard"
        ));
    }
    if let Some((scheme, rest)) = stripped.split_once("://") {
        if is_file_uri(stripped) {
            if rest.is_empty() {
                exn::bail!(IoError::invalid_sql("Grant target cannot be empty"));
            }
            return Ok(if rest == "/" {
                stripped
            } else {
                stripped.trim_end_matches('/')
            });
        }
        return Ok(if rest.trim_matches('/').is_empty() {
            stripped
        } else {
            &stripped[..scheme.len() + 3 + rest.trim_end_matches('/').len()]
        });
    }
    let trimmed = stripped.trim_end_matches('/');
    let result = if trimmed.is_empty() && stripped.starts_with('/') {
        "/"
    } else {
        trimmed
    };
    if result.is_empty() {
        exn::bail!(IoError::invalid_sql("Grant target cannot be empty"));
    }
    Ok(result)
}

fn reject_parent_segments(raw_path: &str) -> exn::Result<(), IoError> {
    for seg in raw_path.split('/') {
        let decoded = crate::percent::decode_strict(seg, &[0, b'\\'])
            .map_err(|_| IoError::invalid_sql("Invalid percent-encoding in remote grant URI"))?;
        if decoded.split('/').any(|s| s == "..") {
            exn::bail!(IoError::invalid_sql(
                "Remote grant target cannot contain parent directory traversal ('..')"
            ));
        }
    }
    Ok(())
}

/// Fail-closed remote prefix match for allow grants (requires exact Azure `@account` match).
fn remote_grant_within(grant_prefix: &str, candidate: &str) -> bool {
    if grant_prefix.is_empty() || candidate.is_empty() {
        return false;
    }
    if let (Some((g_cont, g_acct, g_path)), Some((c_cont, c_acct, c_path))) =
        (split_az_uri(grant_prefix), split_az_uri(candidate))
    {
        return g_cont == c_cont
            && g_acct == c_acct
            && (g_path.is_empty()
                || c_path == g_path
                || c_path
                    .strip_prefix(g_path)
                    .is_some_and(|r| r.starts_with('/')));
    }
    candidate == grant_prefix
        || candidate
            .strip_prefix(grant_prefix)
            .is_some_and(|r| r.starts_with('/'))
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct LocationGrants {
    pub(crate) entries: Vec<LocationGrant>,
    pub(crate) enforce_remote: bool,
    pub(crate) excluded_local_roots: Vec<PathBuf>,
}

impl LocationGrants {
    pub(crate) fn from_grants(entries: Vec<LocationGrant>, enforce_remote: bool) -> Self {
        let has_remote = entries
            .iter()
            .any(|g| matches!(g.target, GrantTarget::Remote(_)));
        let mut grants = Self {
            entries,
            enforce_remote: enforce_remote || has_remote,
            excluded_local_roots: Vec::new(),
        };
        grants.canonicalize_entries();
        grants
    }

    pub(crate) fn extend(&mut self, incoming: impl IntoIterator<Item = LocationGrant>) {
        for grant in incoming {
            if matches!(grant.target, GrantTarget::Remote(_)) {
                self.enforce_remote = true;
            }
            self.entries.push(grant);
        }
        self.canonicalize_entries();
    }

    /// Restricts `self` to remote grants also permitted by `other` (set intersection).
    ///
    /// If `self` has not yet enabled remote enforcement, it adopts `other`'s remote grants.
    /// If `self` already enforces remote grants, each surviving entry must be permitted by BOTH
    /// `self` and `other` using the narrower prefix and narrower [`GrantMode`].
    pub(crate) fn intersect_remote_with(&mut self, other: &Self) {
        if !other.enforce_remote {
            return;
        }
        let other_remote: Vec<&LocationGrant> = other
            .entries
            .iter()
            .filter(|g| matches!(g.target, GrantTarget::Remote(_)))
            .collect();
        if !self.enforce_remote {
            self.enforce_remote = true;
            self.entries.extend(other_remote.into_iter().cloned());
            self.canonicalize_entries();
            return;
        }
        let mut local_entries = Vec::new();
        let mut self_remote = Vec::new();
        for grant in self.entries.drain(..) {
            match grant.target {
                GrantTarget::Local(_) => local_entries.push(grant),
                GrantTarget::Remote(_) => self_remote.push(grant),
            }
        }
        let mut intersected = local_entries;
        for a in &self_remote {
            let GrantTarget::Remote(ref pa) = a.target else {
                continue;
            };
            for b in &other_remote {
                let GrantTarget::Remote(ref pb) = b.target else {
                    continue;
                };
                let narrower = if remote_grant_within(pa, pb) {
                    Some(pb.clone())
                } else if remote_grant_within(pb, pa) {
                    Some(pa.clone())
                } else {
                    None
                };
                if let Some(prefix) = narrower {
                    intersected.push(LocationGrant {
                        mode: a.mode.min(b.mode),
                        target: GrantTarget::Remote(prefix),
                    });
                }
            }
        }
        self.entries = intersected;
        self.canonicalize_entries();
    }

    pub(crate) fn exclude_local_roots(&mut self, excluded: &[PathBuf]) {
        self.excluded_local_roots.extend(
            excluded
                .iter()
                .map(|r| LocalPathPolicy::resolve_path(r).unwrap_or_else(|_| r.clone())),
        );
        self.excluded_local_roots.sort();
        self.excluded_local_roots.dedup();
    }

    pub(crate) fn clamp_mode(&mut self, max_mode: GrantMode) {
        for grant in &mut self.entries {
            grant.mode = grant.mode.min(max_mode);
        }
        self.canonicalize_entries();
    }

    pub(crate) fn has_local_grant_for(&self, resolved: &Path) -> bool {
        !self.is_excluded_local(resolved)
            && self.entries.iter().any(
                |g| matches!(&g.target, GrantTarget::Local(root) if resolved.starts_with(root)),
            )
    }

    fn canonicalize_entries(&mut self) {
        self.entries.sort();
        self.entries.dedup();
    }

    fn is_excluded_local(&self, resolved: &Path) -> bool {
        self.excluded_local_roots
            .iter()
            .any(|r| resolved.starts_with(r))
    }

    pub(crate) fn permits_local_read(&self, resolved: &Path) -> bool {
        !self.is_excluded_local(resolved)
            && self.entries.iter().any(|g| {
                g.mode.permits_read()
                    && matches!(&g.target, GrantTarget::Local(root) if resolved.starts_with(root))
            })
    }

    pub(crate) fn permits_local_mutation(
        &self,
        absolute: &Path,
        resolved: &Path,
        allow_goose_root_file: bool,
        access: GrantAccess,
    ) -> exn::Result<bool, IoError> {
        if self.is_excluded_local(resolved) {
            return Ok(false);
        }
        let matching: Vec<&PathBuf> = self
            .entries
            .iter()
            .filter_map(|g| match (g.mode.permits(access), &g.target) {
                (true, GrantTarget::Local(root)) => Some(root),
                _ => None,
            })
            .collect();
        if matching.is_empty() {
            return Ok(false);
        }
        let contained =
            |p: &Path| !self.is_excluded_local(p) && matching.iter().any(|r| p.starts_with(r));
        if allow_goose_root_file && !resolved.is_dir() && matching.iter().any(|r| *r == resolved) {
            return Ok(true);
        }
        if contained(resolved) && resolved.parent().is_some_and(contained) {
            let parent = absolute
                .parent()
                .map(LocalPathPolicy::resolve_path)
                .transpose()?;
            if parent.as_deref().is_some_and(contained) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    pub(crate) fn permits_remote(&self, normalized_uri: &str, access: GrantAccess) -> bool {
        self.entries.iter().any(|g| {
            g.mode.permits(access)
                && matches!(&g.target, GrantTarget::Remote(p) if remote_grant_within(p, normalized_uri))
        })
    }
}

/// Formats an actionable remediation hint without leaking credentials or resolved symlink targets.
pub(crate) fn remediation_hint(access: GrantAccess, location: &str) -> String {
    let mode = access.required_mode().as_str();
    let suggested = suggest_grant_target(location);
    format!(
        "Grant explicit access with --grant \"{mode}:{suggested}\" or declare it in Goosefile.toml."
    )
}

fn suggest_grant_target(location: &str) -> String {
    let trimmed = location.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return "<target>".to_owned();
    }
    if crate::is_remote_uri(trimmed) {
        let stripped_qf = trimmed.split(['?', '#']).next().unwrap_or(trimmed);
        let is_az = stripped_qf.split_once("://").is_some_and(|(s, _)| {
            matches!(
                s.to_ascii_lowercase().as_str(),
                "az" | "azblob" | "abfs" | "abfss"
            )
        });
        let base = if is_az {
            match normalize_remote_prefix(stripped_qf) {
                Ok(norm) if !norm.is_empty() => norm,
                _ => return "<uri>".to_owned(),
            }
        } else {
            let redacted = crate::redact_uri(trimmed);
            redacted
                .split(['?', '#'])
                .next()
                .unwrap_or(&redacted)
                .trim_end_matches('/')
                .to_owned()
        };
        let clean = base.trim_end_matches('/');
        let Some((scheme, rest)) = clean.split_once("://") else {
            return "<uri>".to_owned();
        };
        let Some((authority, path)) = rest.split_once('/') else {
            return format!("{clean}/*");
        };
        return match path.rsplit_once('/') {
            Some((parent, leaf)) if !parent.is_empty() && leaf.contains('.') => {
                format!("{scheme}://{authority}/{parent}/*")
            }
            _ if !path.is_empty() && path.contains('.') => format!("{scheme}://{authority}/*"),
            _ => format!("{clean}/*"),
        };
    }
    // Use only lexical caller-supplied components (stripping query/fragment) so neither
    // URL query secrets nor resolved symlink targets leak in diagnostics.
    let raw_full = if is_file_uri(trimmed) {
        &trimmed[7..]
    } else {
        trimmed
    };
    let raw = raw_full.split(['?', '#']).next().unwrap_or(raw_full);
    let path = Path::new(raw);
    if path.components().any(|c| c == Component::ParentDir) {
        return "<path>".to_owned();
    }
    let display = if path.extension().is_some()
        && let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        parent.display().to_string()
    } else if raw == "/" {
        "/".to_owned()
    } else {
        raw.trim_end_matches('/').to_owned()
    };
    if display.is_empty() {
        "<path>".to_owned()
    } else {
        display
    }
}
