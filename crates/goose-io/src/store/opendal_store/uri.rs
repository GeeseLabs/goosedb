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

use std::path::Path;
use std::path::PathBuf;

use goose_ir::ErrorCode;
use opendal::ErrorKind;
use reqwest::StatusCode;
use reqwest::Url;

use crate::IoError;
use crate::credentials::decode_safe_uri_segment;
use crate::error_detail::StorageErrorDetail;
use crate::opendal_store::diagnostics::StorageErrorContext;
use crate::opendal_store::diagnostics::format_anonymous_s3_forbidden;
use crate::opendal_store::diagnostics::is_s3_region_or_endpoint_mismatch;
use crate::opendal_store::diagnostics::looks_like_auth_failure;
use crate::opendal_store::diagnostics::storage_remediation_hint;
use crate::percent;
use crate::percent::PercentDecodeError;

const REMOTE_SCHEMES: &[&str] = &[
    "s3://",
    "s3a://",
    "s3n://",
    "gs://",
    "gcs://",
    "az://",
    "azblob://",
    "abfs://",
    "abfss://",
    "http://",
    "https://",
];

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ParsedScheme {
    S3 {
        bucket: String,
    },
    Gcs {
        bucket: String,
    },
    Azblob {
        container: String,
        account: Option<String>,
    },
    Http {
        endpoint: String,
    },
    /// HTTP(S) URL carrying a query string or userinfo (such as a presigned URL), served directly
    /// through the shared `reqwest` client so query parameters are preserved verbatim.
    HttpDirect {
        url: String,
    },
    Fs {
        root: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedLocation {
    pub scheme: ParsedScheme,
    /// Relative key passed to the OpenDAL operator (no leading `/`, percent-decoded).
    pub rel_key: String,
    /// Canonical URI prefix used for reconstructing full URIs from `list()`.
    pub base_uri: String,
}

/// Returns true when `location` uses a remote cloud/HTTP object-storage URI scheme.
pub fn is_remote_uri(location: &str) -> bool {
    strip_any_scheme(location, REMOTE_SCHEMES).is_some()
}

/// Returns true when `location` uses an `http://` or `https://` scheme.
pub(crate) fn is_http_uri(location: &str) -> bool {
    strip_any_scheme(location, &["http://", "https://"]).is_some()
}

/// Returns true when `location` uses an S3 URI scheme (`s3://`, `s3a://`, `s3n://`).
pub(crate) fn is_s3_uri(location: &str) -> bool {
    strip_any_scheme(location, &["s3://", "s3a://", "s3n://"]).is_some()
}

/// Returns true when `location` uses a GCS URI scheme (`gs://`, `gcs://`).
pub(crate) fn is_gcs_uri(location: &str) -> bool {
    strip_any_scheme(location, &["gs://", "gcs://"]).is_some()
}

/// Returns true when `location` is a `file://` URI or local filesystem path.
pub fn is_local_location(location: &str) -> bool {
    !is_remote_uri(location)
}

/// Redacts query parameters, fragments, and HTTP(S) userinfo from a URI so presigned tokens or
/// embedded credentials are never leaked in logs, `Debug` output, or error messages.
pub fn redact_uri(uri: &str) -> String {
    if strip_any_scheme(uri, &["http://", "https://"]).is_some()
        && let Ok(mut parsed) = Url::parse(uri)
    {
        let _ = parsed.set_username("");
        let _ = parsed.set_password(None);
        parsed.set_query(None);
        parsed.set_fragment(None);
        return parsed.into();
    }
    let no_frag = uri.split('#').next().unwrap_or(uri);
    let no_query = no_frag.split('?').next().unwrap_or(no_frag);
    if let Some(idx) = no_query.find("://") {
        let scheme = &no_query[..idx + 3];
        let rest = &no_query[idx + 3..];
        let (authority, path) = match rest.find('/') {
            Some(slash) => (&rest[..slash], &rest[slash..]),
            None => (rest, ""),
        };
        if let Some((_, host)) = authority.rsplit_once('@') {
            return format!("{scheme}{host}{path}");
        }
    }
    no_query.to_owned()
}

/// Converts a local filesystem path or `file://` URI into a concrete [`PathBuf`].
pub fn local_path_from_location(location: &str) -> exn::Result<PathBuf, IoError> {
    if location.contains('\0') {
        exn::bail!(IoError::invalid_sql(
            "Local path must not contain NUL bytes"
        ));
    }
    if let Some(rest) = strip_scheme_ci(location, "file://") {
        let rest_no_query = rest.split(['?', '#']).next().unwrap_or(rest);
        let path = match rest_no_query.split_once('/') {
            Some((host, _)) if host.eq_ignore_ascii_case("localhost") => {
                &rest_no_query[host.len()..]
            }
            _ => rest_no_query,
        };
        if !path.starts_with('/') {
            exn::bail!(IoError::invalid_sql(format!(
                "file:// URI '{}' must point to an absolute local path",
                redact_uri(location)
            )));
        }
        let decoded = percent_decode_path(path)?;
        #[cfg(windows)]
        let decoded = strip_windows_file_uri_leading_slash(decoded);
        return Ok(PathBuf::from(decoded));
    }
    Ok(PathBuf::from(location))
}

#[cfg(any(windows, feature = "test-utils"))]
pub fn strip_windows_file_uri_leading_slash(decoded: String) -> String {
    let bytes = decoded.as_bytes();
    if bytes.len() >= 3 && bytes[0] == b'/' && bytes[1].is_ascii_alphabetic() && bytes[2] == b':' {
        if bytes.len() == 3 {
            return format!("{}/", &decoded[1..]);
        }
        if bytes[3] == b'/' || bytes[3] == b'\\' {
            return decoded[1..].to_owned();
        }
    }
    decoded
}

pub fn split_fs_root_and_rel(raw: &str, key: &str) -> exn::Result<(String, String), IoError> {
    // Handle Windows verbatim / device namespaces explicitly.
    if let Some(rest) = raw.strip_prefix(r"\\?\") {
        if let Some(unc) = strip_scheme_ci(rest, r"UNC\") {
            return split_unc_root_and_rel(unc, key);
        }
        if is_windows_drive_root(rest) {
            return split_drive_root_and_rel(rest, key);
        }
        exn::bail!(IoError::invalid_sql(format!(
            "Unsupported local path namespace '{}'",
            redact_uri(key)
        )));
    }
    if raw.starts_with(r"\\.\") {
        exn::bail!(IoError::invalid_sql(format!(
            "Unsupported local device path '{}'",
            redact_uri(key)
        )));
    }
    // Windows UNC path (`\\server\share\...`, plus `//server/share/...` on Windows).
    if let Some(unc) = raw.strip_prefix(r"\\") {
        return split_unc_root_and_rel(unc, key);
    }
    #[cfg(windows)]
    if let Some(unc) = raw.strip_prefix("//") {
        return split_unc_root_and_rel(unc, key);
    }
    // Windows rooted drive-letter path (`C:\...` or `C:/...`). Bare `C:` / `C:foo`
    // are drive-relative and must be resolved or rejected rather than mapped to `C:/`.
    if is_windows_drive_root(raw) {
        return split_drive_root_and_rel(raw, key);
    }
    let bytes = raw.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        exn::bail!(IoError::invalid_sql(format!(
            "Unresolved drive-relative local path '{}'",
            redact_uri(key)
        )));
    }
    // Unix absolute path (or fallback root).
    let rel = if cfg!(windows) {
        raw.replace('\\', "/").trim_start_matches('/').to_owned()
    } else {
        raw.trim_start_matches('/').to_owned()
    };
    validate_fs_rel_key(&rel, key)?;
    Ok(("/".to_owned(), rel))
}

fn is_windows_drive_root(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && (bytes[2] == b'/' || bytes[2] == b'\\')
}

fn split_drive_root_and_rel(raw: &str, key: &str) -> exn::Result<(String, String), IoError> {
    let drive = (raw.as_bytes()[0] as char).to_ascii_uppercase();
    let rel = raw[3..]
        .replace('\\', "/")
        .trim_start_matches('/')
        .to_owned();
    validate_fs_rel_key(&rel, key)?;
    Ok((format!("{drive}:/"), rel))
}

fn split_unc_root_and_rel(unc: &str, key: &str) -> exn::Result<(String, String), IoError> {
    let normalized = unc.replace('\\', "/");
    let mut parts = normalized.splitn(3, '/');
    let server = parts.next().unwrap_or("");
    let share = parts.next().unwrap_or("");
    let rest = parts.next().unwrap_or("").trim_start_matches('/');
    if server.is_empty()
        || share.is_empty()
        || matches!(server, "." | "..")
        || matches!(share, "." | "..")
    {
        exn::bail!(IoError::invalid_sql(format!(
            "Invalid UNC local path '{}'",
            redact_uri(key)
        )));
    }
    validate_fs_rel_key(rest, key)?;
    Ok((format!(r"\\{server}\{share}\"), rest.to_owned()))
}

fn validate_fs_rel_key(rel: &str, key: &str) -> exn::Result<(), IoError> {
    let bytes = rel.as_bytes();
    if rel.starts_with(['/', '\\'])
        || (bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':')
    {
        exn::bail!(IoError::invalid_sql(format!(
            "Invalid nested root in local path '{}'",
            redact_uri(key)
        )));
    }
    Ok(())
}

fn decode_cloud_rel_key(raw_rel: &str, full_uri: &str) -> exn::Result<String, IoError> {
    if raw_rel.is_empty() {
        return Ok(String::new());
    }
    let mut out = String::with_capacity(raw_rel.len());
    for (i, seg) in raw_rel.split('/').enumerate() {
        if i > 0 {
            out.push('/');
        }
        let decoded = decode_safe_uri_segment(seg).ok_or_else(|| {
            IoError::invalid_sql(format!(
                "Invalid or unsafe path segment in object URI '{}'",
                redact_uri(full_uri)
            ))
        })?;
        out.push_str(&decoded);
    }
    Ok(out)
}

#[cfg(feature = "test-utils")]
pub fn parse_location(key: &str) -> exn::Result<ParsedLocation, IoError> {
    parse_location_for_host(&crate::opendal_store::ambient_host(), key)
}

pub fn parse_location_for_host(
    host: &goose_ir::GlobalContext,
    key: &str,
) -> exn::Result<ParsedLocation, IoError> {
    if key.is_empty() {
        exn::bail!(IoError::invalid_sql("Object storage key must not be empty"));
    }
    for (aliases, base_prefix, make_scheme) in [
        (
            &["s3://", "s3a://", "s3n://"][..],
            "s3",
            (|b: String| ParsedScheme::S3 { bucket: b }) as fn(String) -> ParsedScheme,
        ),
        (
            &["gs://", "gcs://"][..],
            "gs",
            (|b: String| ParsedScheme::Gcs { bucket: b }) as fn(String) -> ParsedScheme,
        ),
    ] {
        if let Some(rest) = strip_any_scheme(key, aliases) {
            reject_cloud_uri_special_chars(key)?;
            let (bucket, rel) = split_bucket_and_key(rest, key)?;
            let bucket = if base_prefix == "s3" {
                bucket.to_ascii_lowercase()
            } else {
                bucket.to_owned()
            };
            return Ok(ParsedLocation {
                scheme: make_scheme(bucket.clone()),
                rel_key: decode_cloud_rel_key(rel, key)?,
                base_uri: format!("{base_prefix}://{bucket}"),
            });
        }
    }
    if let Some(rest) = strip_any_scheme(key, &["az://", "azblob://", "abfs://", "abfss://"]) {
        reject_cloud_uri_special_chars(key)?;
        let (authority, rel) = split_bucket_and_key(rest, key)?;
        let (container, account) = if let Some((c, host)) = authority.split_once('@') {
            let acct = host.split('.').next().filter(|s| !s.is_empty());
            (c, acct.map(str::to_owned))
        } else {
            (authority, None)
        };
        if container.is_empty() {
            exn::bail!(IoError::invalid_sql(format!(
                "Azure URI '{}' is missing a container name",
                redact_uri(key)
            )));
        }
        return Ok(ParsedLocation {
            scheme: ParsedScheme::Azblob {
                container: container.to_owned(),
                account,
            },
            rel_key: decode_cloud_rel_key(rel, key)?,
            base_uri: format!("az://{authority}"),
        });
    }
    if strip_any_scheme(key, &["http://", "https://"]).is_some() {
        let url = Url::parse(key).map_err(|e| {
            IoError::invalid_sql(format!(
                "Invalid HTTP object URI '{}': {e}",
                redact_uri(key)
            ))
        })?;
        let host = url.host_str().ok_or_else(|| {
            IoError::invalid_sql(format!(
                "HTTP object URI '{}' missing host",
                redact_uri(key)
            ))
        })?;
        let endpoint = match url.port() {
            Some(port) => format!("{}://{host}:{port}", url.scheme()),
            None => format!("{}://{host}", url.scheme()),
        };
        if url.query().is_some() || !url.username().is_empty() || url.password().is_some() {
            return Ok(ParsedLocation {
                scheme: ParsedScheme::HttpDirect {
                    url: key.to_owned(),
                },
                rel_key: String::new(),
                base_uri: endpoint,
            });
        }
        let decoded_rel = decode_cloud_rel_key(url.path().trim_start_matches('/'), key)?;
        return Ok(ParsedLocation {
            scheme: ParsedScheme::Http {
                endpoint: endpoint.clone(),
            },
            rel_key: decoded_rel,
            base_uri: endpoint,
        });
    }
    let local_raw = if strip_scheme_ci(key, "file://").is_some() {
        local_path_from_location(key)?
            .to_string_lossy()
            .into_owned()
    } else if Path::new(key).is_absolute() {
        key.to_owned()
    } else {
        host.absolute_path(key)
            .map_err(|e| IoError::transport(format!("Failed to resolve cwd: {e}")))?
            .to_string_lossy()
            .into_owned()
    };
    let (root, rel_key) = split_fs_root_and_rel(&local_raw, key)?;
    Ok(ParsedLocation {
        scheme: ParsedScheme::Fs { root },
        rel_key,
        base_uri: String::new(),
    })
}

pub(crate) fn remote_uri_from_key(base: &str, key: &str) -> String {
    let mut uri = format!("{base}/");
    for c in key.chars() {
        match c {
            '%' => uri.push_str("%25"),
            '?' => uri.push_str("%3F"),
            '#' => uri.push_str("%23"),
            '\\' => uri.push_str("%5C"),
            _ => uri.push(c),
        }
    }
    uri
}

/// Returns a canonical storage URI using the same key representation as object listings.
pub fn canonicalize_remote_uri(uri: &str) -> exn::Result<String, IoError> {
    canonicalize_remote_uri_for_host(&crate::opendal_store::ambient_host(), uri)
}

pub fn canonicalize_remote_uri_for_host(
    host: &goose_ir::GlobalContext,
    uri: &str,
) -> exn::Result<String, IoError> {
    let parsed = parse_location_for_host(host, uri)?;
    match parsed.scheme {
        ParsedScheme::Fs { .. } => {
            exn::bail!(IoError::invalid_sql("Expected a remote object URI"))
        }
        ParsedScheme::HttpDirect { url } => Ok(url),
        _ => Ok(remote_uri_from_key(
            &parsed.base_uri,
            parsed.rel_key.trim_matches('/'),
        )),
    }
}

fn reject_cloud_uri_special_chars(uri: &str) -> exn::Result<(), IoError> {
    if uri.contains(['?', '#', '\\', '\0']) {
        exn::bail!(IoError::invalid_sql(format!(
            "Cloud object URI '{}' contains disallowed characters",
            redact_uri(uri)
        )));
    }
    Ok(())
}

fn strip_any_scheme<'a>(input: &'a str, schemes: &[&str]) -> Option<&'a str> {
    schemes
        .iter()
        .find_map(|scheme| strip_scheme_ci(input, scheme))
}

pub(crate) fn strip_scheme_ci<'a>(input: &'a str, scheme: &str) -> Option<&'a str> {
    input
        .get(..scheme.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(scheme))
        .then(|| &input[scheme.len()..])
}

fn split_bucket_and_key<'a>(rest: &'a str, full: &str) -> exn::Result<(&'a str, &'a str), IoError> {
    let (bucket, key) = match rest.split_once('/') {
        Some((b, k)) => (b, k.trim_start_matches('/')),
        None => (rest, ""),
    };
    if bucket.is_empty() {
        exn::bail!(IoError::invalid_sql(format!(
            "Object URI '{}' is missing a bucket or container",
            redact_uri(full)
        )));
    }
    Ok((bucket, key))
}

fn percent_decode_path(path: &str) -> exn::Result<String, IoError> {
    percent::decode_strict(path, &[0]).map_err(|error| {
        exn::Exn::new(match error {
            PercentDecodeError::InvalidEscape => {
                IoError::invalid_sql("Invalid percent escape in file:// URI")
            }
            PercentDecodeError::RejectedByte(_) => {
                IoError::invalid_sql("file:// URI path must not contain NUL bytes")
            }
            PercentDecodeError::InvalidUtf8 => {
                IoError::data_corruption("file:// URI path is not UTF-8")
            }
        })
    })
}

fn is_uri_text_delimiter(c: char) -> bool {
    c.is_whitespace() || matches!(c, ')' | '}' | '\'' | '"')
}

/// Removes query values, fragments, and URL credentials from embedded URIs.
pub fn redact_uri_in_text(text: &str) -> String {
    let mut result = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(separator) = rest.find("://") {
        let scheme = rest[..separator]
            .char_indices()
            .rfind(|(_, ch)| !ch.is_ascii_alphanumeric() && !matches!(ch, '+' | '-' | '.'))
            .map_or(0, |(offset, ch)| offset + ch.len_utf8());
        let end = rest[separator + 3..]
            .find(is_uri_text_delimiter)
            .map_or(rest.len(), |offset| separator + 3 + offset);
        result.push_str(&rest[..scheme]);
        result.push_str(&redact_uri(&rest[scheme..end]));
        rest = &rest[end..];
    }
    result.push_str(rest);
    result
}

pub(crate) fn http_request_error(err: reqwest::Error, context: &str) -> IoError {
    let err = err.without_url();
    let mut cause: Option<&dyn std::error::Error> = Some(&err);
    while let Some(error) = cause {
        if error.to_string().contains("blocked by the location policy") {
            return IoError::access_denied(format!(
                "{context}: HTTP destination is blocked by the location policy"
            ));
        }
        cause = error.source();
    }
    IoError::transport(format!(
        "{context}: {}",
        redact_uri_in_text(&err.to_string())
    ))
}

fn redact_request_queries(text: &str) -> String {
    let mut safe = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(query) = rest.find('?') {
        safe.push_str(&rest[..query]);
        rest = &rest[query + 1..];
        let end = rest.find(is_uri_text_delimiter).unwrap_or(rest.len());
        rest = &rest[end..];
    }
    safe.push_str(rest);
    safe
}

/// Removes balanced `{ ... }` blocks introduced by `marker` (such as `context: { ... }` or
/// `response: Parts { ... }`) so user-facing OpenDAL diagnostics never leak raw internal context
/// maps or HTTP response headers.
fn strip_balanced_brace_block(detail: &str, marker: &str) -> String {
    let mut out = detail.to_owned();
    while let Some(start) = out.find(marker) {
        let brace_offset = marker.find('{').unwrap_or(0);
        let mut depth = 0usize;
        let mut in_quotes = false;
        let mut escaped = false;
        let mut end_rel = None;
        for (idx, ch) in out[start + brace_offset..].char_indices() {
            if in_quotes {
                if escaped {
                    escaped = false;
                } else if ch == '\\' {
                    escaped = true;
                } else if ch == '"' {
                    in_quotes = false;
                }
                continue;
            }
            match ch {
                '"' => in_quotes = true,
                '{' => depth += 1,
                '}' => {
                    depth = depth.saturating_sub(1);
                    if depth == 0 {
                        end_rel = Some(brace_offset + idx + 1);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(end_rel) = end_rel else {
            break;
        };
        let before = out[..start].trim_end_matches([',', ' ']);
        let after = out[start + end_rel..].trim_start_matches([',', ' ']);
        out = if before.is_empty() {
            after.to_owned()
        } else if after.is_empty() {
            before.to_owned()
        } else if after.starts_with("=>") {
            format!("{before} {after}")
        } else {
            format!("{before}, {after}")
        };
    }
    out
}

fn extract_debug_quoted_field(body: &str, field: &str) -> Option<String> {
    let pattern = format!("{field}: \"");
    let start = body.find(&pattern)? + pattern.len();
    let mut out = String::new();
    let mut escaped = false;
    for ch in body[start..].chars() {
        if escaped {
            out.push(ch);
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '"' {
            return Some(out);
        } else {
            out.push(ch);
        }
    }
    None
}

fn extract_xml_tag(body: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}>");
    let close = format!("</{tag}>");
    let start = body.find(&open)? + open.len();
    let end = body[start..].find(&close)? + start;
    let val = body[start..end].trim();
    (!val.is_empty()).then(|| val.to_owned())
}

/// Formats an OpenDAL error string into concise human text (stripping internal `context: { ... }`,
/// `response: Parts { ... }`, and `<Service>Error { ... }` `Debug` dumps) and extracts any remote
/// storage service error code (e.g. `"NoSuchBucket"`, `"AccessDenied"`).
fn format_opendal_detail(raw: &str) -> (String, Option<String>) {
    let stripped = strip_balanced_brace_block(
        &strip_balanced_brace_block(raw, "context: {"),
        "response: Parts {",
    );
    let rhs = stripped
        .split_once(" => ")
        .map_or(stripped.as_str(), |(_, tail)| tail)
        .trim();

    // Format `<Service>Error { code: "...", message: "...", ... }` Debug structs cleanly.
    if let Some(err_kw) = rhs.find("Error {") {
        let prefix = &rhs[..err_kw];
        let ident_start = prefix
            .rfind(|c: char| !c.is_ascii_alphanumeric())
            .map_or(0, |i| i + 1);
        if ident_start < err_kw {
            let brace_start = err_kw + "Error ".len();
            let mut depth = 0usize;
            let mut in_quotes = false;
            let mut escaped = false;
            let mut brace_end = None;
            for (idx, ch) in rhs[brace_start..].char_indices() {
                if in_quotes {
                    if escaped {
                        escaped = false;
                    } else if ch == '\\' {
                        escaped = true;
                    } else if ch == '"' {
                        in_quotes = false;
                    }
                    continue;
                }
                match ch {
                    '"' => in_quotes = true,
                    '{' => depth += 1,
                    '}' => {
                        depth = depth.saturating_sub(1);
                        if depth == 0 {
                            brace_end = Some(brace_start + idx + 1);
                            break;
                        }
                    }
                    _ => {}
                }
            }
            if let Some(end) = brace_end {
                let body = &rhs[brace_start + 1..end - 1];
                let code = extract_debug_quoted_field(body, "code").filter(|s| !s.is_empty());
                let message = extract_debug_quoted_field(body, "message").filter(|s| !s.is_empty());
                let summary = match (&code, &message) {
                    (Some(c), Some(m)) if !m.starts_with(c.as_str()) => format!("{c}: {m}"),
                    (_, Some(m)) => m.clone(),
                    (Some(c), None) => c.clone(),
                    (None, None) => "remote storage service error".to_owned(),
                };
                let before = rhs[..ident_start].trim();
                let after = rhs[end..].trim_start_matches([',', ' ']);
                let combined = match (before.is_empty(), after.is_empty()) {
                    (true, true) => summary,
                    (false, true) => format!("{before} {summary}"),
                    (true, false) => format!("{summary} ({after})"),
                    (false, false) => format!("{before} {summary} ({after})"),
                };
                return (combined, code);
            }
        }
    }

    if let Some(code) = extract_xml_tag(rhs, "Code") {
        let summary = match extract_xml_tag(rhs, "Message") {
            Some(m) if !m.starts_with(code.as_str()) => format!("{code}: {m}"),
            Some(m) => m,
            None => code.clone(),
        };
        return (summary, Some(code));
    }

    let final_text = if rhs.is_empty() {
        stripped.trim().to_owned()
    } else {
        rhs.to_owned()
    };
    (final_text, None)
}

/// Maps an [`opendal::Error`] to a typed [`IoError`].
pub fn map_opendal_error(err: opendal::Error, op: &str, key: &str) -> exn::Exn<IoError> {
    map_opendal_error_with_context(err, op, key, StorageErrorContext::default())
}

pub(crate) fn map_opendal_error_with_context(
    err: opendal::Error,
    op: &str,
    key: &str,
    ctx: StorageErrorContext,
) -> exn::Exn<IoError> {
    let safe_key = redact_uri(key);
    let raw_detail = redact_request_queries(&redact_uri_in_text(&err.to_string()));
    let (detail, service_code) = format_opendal_detail(&raw_detail);
    let mut msg = format!("OpenDAL {op} failed for '{safe_key}': {detail}");
    let mut source = std::error::Error::source(&err);
    while let Some(cause) = source {
        if let Some(storage) = cause.downcast_ref::<IoError>() {
            return IoError::new(storage.code, msg).into();
        }
        source = cause.source();
    }
    let code_str = service_code.as_deref().unwrap_or("");
    let is_anon_s3_auth_deny = ctx.anonymous
        && is_s3_uri(key)
        && !is_s3_region_or_endpoint_mismatch(code_str, &detail)
        && (err.kind() == ErrorKind::PermissionDenied
            || matches!(code_str, "AccessDenied" | "AllAccessDisabled"));
    if !is_anon_s3_auth_deny
        && !detail.contains("blocked by the location policy")
        && let Some(hint) =
            storage_remediation_hint(key, service_code.as_deref(), &detail, err.kind(), ctx)
    {
        msg.push(' ');
        msg.push_str(&hint);
    }
    let io_err = if detail.contains("blocked by the location policy") {
        IoError::access_denied(msg)
    } else if matches!(
        code_str,
        "ExpiredToken" | "TokenRefreshRequired" | "RequestExpired"
    ) || detail.contains("ExpiredToken")
        || detail.contains("TokenRefreshRequired")
    {
        IoError::new(ErrorCode::Expired, msg)
    } else if is_anon_s3_auth_deny {
        IoError::auth_required(format_anonymous_s3_forbidden(op, &safe_key))
    } else if matches!(
        code_str,
        "NoSuchBucket"
            | "NoSuchKey"
            | "NotFound"
            | "ContainerNotFound"
            | "BlobNotFound"
            | "ResourceNotFound"
    ) {
        IoError::table_not_found(msg)
    } else if matches!(
        code_str,
        "AccessDenied"
            | "AllAccessDisabled"
            | "AccountProblem"
            | "InvalidAccessKeyId"
            | "SignatureDoesNotMatch"
            | "AuthorizationHeaderMalformed"
            | "InvalidToken"
            | "InvalidSecurity"
            | "AuthenticationFailed"
            | "AuthorizationFailure"
            | "AuthorizationPermissionMismatch"
    ) {
        IoError::auth_required(msg)
    } else if matches!(
        code_str,
        "PermanentRedirect" | "IllegalLocationConstraintException"
    ) {
        IoError::new(ErrorCode::InvalidRequest, msg)
    } else if looks_like_auth_failure(code_str, &detail, err.kind()) {
        IoError::auth_required(msg)
    } else {
        match err.kind() {
            ErrorKind::NotFound => IoError::table_not_found(msg),
            ErrorKind::PermissionDenied => IoError::auth_required(msg),
            ErrorKind::ConfigInvalid
            | ErrorKind::Unsupported
            | ErrorKind::IsADirectory
            | ErrorKind::NotADirectory
            | ErrorKind::IsSameFile => IoError::new(ErrorCode::InvalidRequest, msg),
            ErrorKind::ConditionNotMatch | ErrorKind::AlreadyExists => IoError::cas_conflict(msg),
            _ => IoError::transport(msg),
        }
    };
    if matches!(code_str, "NoSuchBucket" | "ContainerNotFound") {
        return exn::Exn::new(StorageErrorDetail::MissingBucketOrContainer).raise(io_err);
    }
    exn::Exn::new(io_err)
}

pub(crate) fn map_http_status_error(status: StatusCode, op: &str, url: &str) -> exn::Exn<IoError> {
    let safe_url = redact_uri(url);
    let msg = format!("HTTP {op} failed for '{safe_url}': status {status}");
    let io_err = match status {
        StatusCode::NOT_FOUND => IoError::table_not_found(msg),
        StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => IoError::auth_required(msg),
        StatusCode::CONFLICT | StatusCode::PRECONDITION_FAILED => IoError::cas_conflict(msg),
        StatusCode::GONE => IoError::new(ErrorCode::Expired, msg),
        _ => IoError::transport(msg),
    };
    exn::Exn::new(io_err)
}

pub(crate) fn transient_direct_status(status: StatusCode) -> bool {
    matches!(status.as_u16(), 429 | 500 | 502 | 503 | 504)
}

/// Joins a relative path (`data/part-0.parquet`, `metadata/snap-1.avro`) onto a table base URI.
pub fn child_uri(base_uri: &str, rel_path: &str) -> String {
    let base = base_uri.trim_end_matches('/');
    let rel = rel_path.trim_start_matches('/');
    let encoded_rel = percent_encode_uri_path(rel);
    format!("{base}/{encoded_rel}")
}

pub(crate) fn percent_encode_uri_path(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        if b.is_ascii_alphanumeric()
            || matches!(b, b'/' | b'-' | b'_' | b'.' | b'~' | b'=' | b':' | b'@')
        {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
