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

//! Single-source-of-truth first-run remediation hints for cloud object storage failures
//! (S3, Cloudflare R2, S3-compatible endpoints, and GCS).
//!
//! Hints name exact `Goosefile.toml` configuration keys and environment variable names and
//! never echo caller credentials, tokens, or query-bearing URLs.

use opendal::ErrorKind;

use crate::opendal_store::uri::is_gcs_uri;
use crate::opendal_store::uri::is_s3_uri;

/// Request context carried into OpenDAL error mapping so remediation hints reflect how the
/// operator was configured without inspecting or echoing any secret values.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct StorageErrorContext {
    /// True when the request was sent anonymously (no scoped credentials or AWS workload chain).
    pub(crate) anonymous: bool,
    /// True when a custom `s3.endpoint` was configured (for example R2 or a self-hosted S3 store).
    pub(crate) custom_s3_endpoint: bool,
    /// True when virtual-host addressing was selected for S3 (`url_style = "virtual"`).
    pub(crate) s3_virtual_host_style: bool,
}

/// Formats the dedicated message for an anonymous S3/R2 HTTP 403/401 rejection, naming exact
/// `Goosefile.toml` auth keys and AWS environment variable names.
pub(crate) fn format_anonymous_s3_forbidden(op: &str, safe_key: &str) -> String {
    format!(
        "S3 {op} failed for '{safe_key}': HTTP 403 Forbidden on an anonymous request. GooseDB does not read ambient AWS environment credentials by default; configure an [auth.<name>] block in Goosefile.toml (`type = \"aws_chain\"` for AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION / IAM roles, or `type = \"s3\"` with `access_key_id`, `secret_access_key`, `region`, and optional `endpoint`) and pass -w <path>."
    )
}

/// Returns true when the error represents an S3 region or endpoint redirect mismatch
/// (HTTP `301`, `PermanentRedirect`, `AuthorizationHeaderMalformed`, etc.).
pub(crate) fn is_s3_region_or_endpoint_mismatch(service_code: &str, detail: &str) -> bool {
    if matches!(
        service_code,
        "PermanentRedirect"
            | "TemporaryRedirect"
            | "AuthorizationHeaderMalformed"
            | "IllegalLocationConstraintException"
    ) {
        return true;
    }
    let lower = detail.to_ascii_lowercase();
    lower.contains("permanentredirect")
        || lower.contains("301 moved permanently")
        || lower.contains("status: 301")
        || lower.contains("http 301")
        || lower.contains("must be addressed using the specified endpoint")
        || lower.contains("authorizationheadermalformed")
        || (lower.contains("region") && lower.contains("expecting '"))
        || lower.contains("wrong region")
}

/// Extracts a safe AWS/cloud region identifier (for example `us-west-2` or `eu-central-1`) from a
/// service message such as `the region 'us-east-1' is wrong; expecting 'us-west-2'`.
fn extract_expected_region(detail: &str) -> Option<&str> {
    let lower = detail.to_ascii_lowercase();
    for marker in ["expecting '", "expected '", "expected region '"] {
        let Some(pos) = lower.find(marker) else {
            continue;
        };
        let rest = &detail[pos + marker.len()..];
        let Some((candidate, _)) = rest.split_once('\'') else {
            continue;
        };
        if is_safe_region_token(candidate) {
            return Some(candidate);
        }
    }
    None
}

fn is_safe_region_token(candidate: &str) -> bool {
    (2..=32).contains(&candidate.len())
        && candidate.contains('-')
        && candidate
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !candidate.starts_with('-')
        && !candidate.ends_with('-')
}

fn needs_s3_path_addressing_hint(
    service_code: &str,
    detail: &str,
    kind: ErrorKind,
    ctx: StorageErrorContext,
) -> bool {
    if !ctx.custom_s3_endpoint {
        return false;
    }
    let lower = detail.to_ascii_lowercase();
    if lower.contains("path-style")
        || lower.contains("secondleveldomain")
        || lower.contains("dns error")
        || lower.contains("failed to lookup address")
        || lower.contains("name or service not known")
        || lower.contains("invalidbucketname")
        || (lower.contains("certificate") && ctx.s3_virtual_host_style)
    {
        return true;
    }
    ctx.s3_virtual_host_style
        && (matches!(
            kind,
            ErrorKind::NotFound | ErrorKind::ConfigInvalid | ErrorKind::Unexpected
        ) || matches!(
            service_code,
            "NoSuchBucket" | "InvalidBucketName" | "BadRequest" | "InvalidRequest"
        ))
}

pub(crate) fn looks_like_auth_failure(service_code: &str, detail: &str, kind: ErrorKind) -> bool {
    if kind == ErrorKind::PermissionDenied {
        return true;
    }
    if matches!(
        service_code,
        "AccessDenied"
            | "AllAccessDisabled"
            | "AccountProblem"
            | "InvalidAccessKeyId"
            | "SignatureDoesNotMatch"
            | "InvalidToken"
            | "InvalidSecurity"
            | "AuthenticationFailed"
            | "AuthorizationFailure"
            | "AuthorizationPermissionMismatch"
            | "Unauthorized"
            | "Forbidden"
    ) {
        return true;
    }
    let lower = detail.to_ascii_lowercase();
    lower.contains("401 unauthorized")
        || lower.contains("403 forbidden")
        || lower.contains("status: 401")
        || lower.contains("status: 403")
        || lower.contains("anonymous caller does not have")
        || lower.contains("invalid credentials")
}

/// Computes an actionable, secret-free remediation hint for common cloud storage first-run errors.
pub(crate) fn storage_remediation_hint(
    key: &str,
    service_code: Option<&str>,
    detail: &str,
    kind: ErrorKind,
    ctx: StorageErrorContext,
) -> Option<String> {
    let code = service_code.unwrap_or("");
    if is_s3_uri(key) {
        if is_s3_region_or_endpoint_mismatch(code, detail) {
            return Some(match extract_expected_region(detail) {
                Some(region) => format!(
                    "Hint: S3 region or endpoint mismatch (expected region '{region}'). Set `region = \"{region}\"` (and `endpoint` for custom S3/R2 endpoints) in [auth.<name>] in Goosefile.toml, or set AWS_REGION={region} / AWS_ENDPOINT_URL when using `type = \"aws_chain\"`."
                ),
                None => "Hint: S3 region or endpoint mismatch (HTTP 301/redirect). Set matching `region` and `endpoint` in [auth.<name>] in Goosefile.toml, or set AWS_REGION / AWS_ENDPOINT_URL when using `type = \"aws_chain\"`.".to_owned(),
            });
        }
        if needs_s3_path_addressing_hint(code, detail, kind, ctx) {
            return Some(
                "Hint: custom S3 endpoints (such as R2 or self-hosted object stores) often require path addressing. Set `url_style = \"path\"` alongside `endpoint` and `region` in [auth.<name>] in Goosefile.toml (or `s3.path-style-access = \"true\"` in catalog properties)."
                    .to_owned(),
            );
        }
        if matches!(
            code,
            "ExpiredToken" | "TokenRefreshRequired" | "RequestExpired"
        ) || detail.contains("ExpiredToken")
            || detail.contains("TokenRefreshRequired")
        {
            return Some(
                "Hint: S3 session credentials expired. Refresh `session_token` / AWS_SESSION_TOKEN, or switch [auth.<name>] in Goosefile.toml to `type = \"aws_chain\"` or `type = \"oidc_sts\"`."
                    .to_owned(),
            );
        }
        if !ctx.anonymous && looks_like_auth_failure(code, detail, kind) {
            return Some(
                "Hint: verify [auth.<name>] `access_key_id`, `secret_access_key`, `session_token`, `region`, and `endpoint` in Goosefile.toml (or AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY / AWS_REGION when using `type = \"aws_chain\"`) and confirm bucket permissions."
                    .to_owned(),
            );
        }
    } else if is_gcs_uri(key) && looks_like_auth_failure(code, detail, kind) {
        if ctx.anonymous {
            return Some(
                "Hint: GCS request was sent anonymously. GooseDB does not read ambient GOOGLE_APPLICATION_CREDENTIALS by default; configure an [auth.<name>] block in Goosefile.toml with `type = \"gcs\"` and `credential_file = { env = \"GOOGLE_APPLICATION_CREDENTIALS\" }` (or `token`) and pass -w <path>."
                    .to_owned(),
            );
        }
        return Some(
            "Hint: verify [auth.<name>] (`type = \"gcs\"`) `credential_file` / `token` (for example GOOGLE_APPLICATION_CREDENTIALS) in Goosefile.toml and confirm IAM permissions on the GCS bucket."
                .to_owned(),
        );
    }
    None
}
