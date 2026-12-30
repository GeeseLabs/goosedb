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

//! Signature Version 4 authentication of requests to an AWS catalog endpoint.
//!
//! Signatures cover the request as it is sent, including its body. Rejections are
//! classified by AWS error code, so that only a stale credential or signing time is retried.

use std::fmt;
use std::sync::Arc;

use reqsign_aws_v4::Credential;
use reqsign_aws_v4::PercentEncodingMode;
use reqsign_aws_v4::RequestSigner;
use reqsign_core::SignRequest;
use reqsign_core::hash::hex_sha256;
use serde_json::Value;

use crate::IoError;
use crate::auth::CallerIdentity;
use crate::aws_credentials::AwsCredentials;
use crate::aws_credentials::chain::Lease;
use crate::aws_credentials::chain::Resolver;
use crate::aws_credentials::transport::error_code;
use crate::http_client::HttpResponse;
use crate::http_client::validate_http_url;
use crate::mounts::MountSpec;

/// Signing name of catalogs behind Amazon API Gateway, and of endpoints that name no service.
const DEFAULT_SERVICE: &str = "execute-api";
/// Services whose endpoint hosts name the service and then the region.
const ENDPOINT_SERVICES: [&str; 3] = ["glue", "s3tables", DEFAULT_SERVICE];
const AWS_DOMAINS: [&str; 4] = [
    ".amazonaws.com",
    ".amazonaws.com.cn",
    ".api.aws",
    ".api.amazonwebservices.com.cn",
];
/// Headers a signature adds to a request. The transport derives `host` from the signed URL.
const SIGNATURE_HEADERS: [&str; 4] = [
    "authorization",
    "x-amz-content-sha256",
    "x-amz-date",
    "x-amz-security-token",
];

/// Signing region and service that a mount names explicitly.
#[derive(Clone, Default, PartialEq)]
pub(crate) struct SigV4Scope {
    pub region: Option<String>,
    pub service: Option<String>,
}

impl SigV4Scope {
    pub(crate) fn is_empty(&self) -> bool {
        self.region.is_none() && self.service.is_none()
    }

    pub(crate) fn validate(&self) -> exn::Result<(), IoError> {
        for (name, value) in [
            ("sigv4_region", &self.region),
            ("sigv4_service", &self.service),
        ] {
            if value.as_deref().is_some_and(|value| !is_scope_name(value)) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Invalid {name}: use lowercase letters, digits and hyphens"
                )));
            }
        }
        Ok(())
    }

    /// Fills in what the mount leaves out: first from the host of an AWS endpoint, then with
    /// the region of the credentials and the default service.
    fn resolve(
        &self,
        endpoint: &str,
        credential_region: Option<&str>,
    ) -> exn::Result<(String, String), IoError> {
        self.validate()?;
        let url = validate_http_url(endpoint)?;
        let (host_service, host_region) = endpoint_scope(url.host_str().unwrap_or_default());
        let region = self
            .region
            .as_deref()
            .or(host_region)
            .or(credential_region)
            .filter(|region| is_scope_name(region))
            .ok_or_else(|| {
                IoError::invalid_sql("Set sigv4_region for this Iceberg REST catalog")
            })?;
        let service = self
            .service
            .as_deref()
            .or(host_service)
            .unwrap_or(DEFAULT_SERVICE);
        Ok((region.to_owned(), service.to_owned()))
    }
}

pub(crate) fn is_scope_name(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

/// Service and region in the host name of a public, FIPS or VPC endpoint.
fn endpoint_scope(host: &str) -> (Option<&'static str>, Option<&str>) {
    let Some(name) = AWS_DOMAINS.iter().find_map(|d| host.strip_suffix(d)) else {
        return (None, None);
    };
    let mut labels = name.split('.');
    let service = labels.find_map(|label| {
        let label = label.strip_suffix("-fips").unwrap_or(label);
        ENDPOINT_SERVICES.into_iter().find(|s| *s == label)
    });
    (service, service.and(labels.next()))
}

#[derive(Clone)]
enum CredentialSource {
    Static(Credential),
    Workload(Arc<Resolver>),
    /// The role that a verified caller assumes through the mount.
    Caller(Box<(MountSpec, CallerIdentity)>),
}

/// AWS Signature Version 4 authentication for a catalog endpoint.
#[derive(Clone)]
pub struct SigV4Auth {
    pub region: String,
    pub service: String,
    source: CredentialSource,
}

impl fmt::Debug for SigV4Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SigV4Auth")
            .field("region", &self.region)
            .field("service", &self.service)
            .finish_non_exhaustive()
    }
}

fn credential(identity: AwsCredentials) -> Credential {
    Credential {
        access_key_id: identity.access_key_id,
        secret_access_key: identity.secret_access_key,
        session_token: identity.session_token,
        expires_in: None,
    }
}

impl SigV4Auth {
    fn new(
        scope: &SigV4Scope,
        endpoint: &str,
        region: Option<&str>,
        source: CredentialSource,
    ) -> exn::Result<Self, IoError> {
        let (region, service) = scope.resolve(endpoint, region)?;
        Ok(Self {
            region,
            service,
            source,
        })
    }

    pub(crate) fn with_static(
        scope: &SigV4Scope,
        endpoint: &str,
        identity: AwsCredentials,
    ) -> exn::Result<Self, IoError> {
        let region = identity.region.clone();
        let source = CredentialSource::Static(credential(identity));
        Self::new(scope, endpoint, region.as_deref(), source)
    }

    pub(crate) fn with_workload(
        scope: &SigV4Scope,
        endpoint: &str,
        resolver: Arc<Resolver>,
    ) -> exn::Result<Self, IoError> {
        let region = resolver.config.region.clone();
        let source = CredentialSource::Workload(resolver);
        Self::new(scope, endpoint, Some(&region), source)
    }

    pub(crate) fn for_caller(
        scope: &SigV4Scope,
        endpoint: &str,
        mount: MountSpec,
        caller: CallerIdentity,
    ) -> exn::Result<Self, IoError> {
        let region = mount.delegation.get("region").cloned();
        let source = CredentialSource::Caller(Box::new((mount, caller)));
        Self::new(scope, endpoint, region.as_deref(), source)
    }

    /// Returns the current credential, renewing one that is about to expire.
    pub(crate) async fn lease(&self) -> exn::Result<Lease, IoError> {
        let fixed = |value| Lease {
            value,
            generation: 0,
        };
        match &self.source {
            CredentialSource::Static(value) => Ok(fixed(value.clone())),
            CredentialSource::Workload(resolver) => resolver
                .get()
                .await
                .map_err(|_| IoError::auth_required("AWS catalog credentials unavailable").into()),
            CredentialSource::Caller(source) => {
                let (mount, caller) = source.as_ref();
                let (_, identity) = mount.sts_grant(caller).await?;
                Ok(fixed(credential(identity)))
            }
        }
    }

    /// Replaces what the service rejected as stale. Returns `None` when a second attempt
    /// would send the same credential again.
    pub(crate) async fn renew(
        &self,
        rejected: &Lease,
        rejection: Rejection,
    ) -> exn::Result<Option<Lease>, IoError> {
        match (rejection, &self.source) {
            (Rejection::Final, _) | (Rejection::Credential, CredentialSource::Static(_)) => {
                return Ok(None);
            }
            // The next signature carries the current time.
            (Rejection::Clock, _) => {}
            (Rejection::Credential, CredentialSource::Workload(resolver)) => {
                resolver.invalidate(rejected.generation).await;
            }
            (Rejection::Credential, CredentialSource::Caller(source)) => {
                let (mount, caller) = source.as_ref();
                mount.forget_sts_grant(caller, &rejected.value.access_key_id);
            }
        }
        // The service refused the request, so a failure here never leaves its outcome open.
        self.lease().await.map(Some).map_err(|error| {
            error.raise(IoError::auth_required(
                "AWS catalog credentials were rejected and cannot be renewed",
            ))
        })
    }

    /// Signs a request and returns the headers to send in addition to `headers`.
    pub(crate) async fn sign(
        &self,
        method: &str,
        url: &str,
        headers: &[(&str, &str)],
        body: &[u8],
        lease: &Lease,
    ) -> exn::Result<Vec<(&'static str, String)>, IoError> {
        let failed = || IoError::auth_required("Cannot sign the Iceberg REST request");
        // The transport parses the URL in the same way, which fixes its host and escapes.
        let url = validate_http_url(url)?;
        let mut request = http::Request::builder()
            .method(method)
            .uri(url.as_str())
            .header("x-amz-content-sha256", hex_sha256(body));
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let (mut parts, ()) = request.body(()).map_err(|_| failed())?.into_parts();
        // Only S3 itself signs the path as it is sent. Other services escape it once more.
        RequestSigner::new(&self.service, &self.region)
            .with_percent_encoding_mode(PercentEncodingMode::Double)
            .sign_request(
                &reqsign_core::Context::new(),
                &mut parts,
                Some(&lease.value),
                None,
            )
            .await
            .map_err(|_| failed())?;
        SIGNATURE_HEADERS
            .into_iter()
            .filter_map(|name| Some((name, parts.headers.get(name)?)))
            .map(|(name, value)| {
                let value = value.to_str().map_err(|_| failed())?;
                Ok((name, value.to_owned()))
            })
            .collect()
    }
}

/// What has to change before a rejected request can succeed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Rejection {
    Credential,
    Clock,
    Final,
}

/// AWS authentication error codes, without their `Exception` suffix.
const REJECTIONS: [(&str, Rejection); 12] = [
    ("ExpiredToken", Rejection::Credential),
    ("TokenRefreshRequired", Rejection::Credential),
    ("InvalidToken", Rejection::Credential),
    ("InvalidClientTokenId", Rejection::Credential),
    ("UnrecognizedClient", Rejection::Credential),
    ("RequestExpired", Rejection::Clock),
    ("RequestTimeTooSkewed", Rejection::Clock),
    ("InvalidSignature", Rejection::Final),
    ("SignatureDoesNotMatch", Rejection::Final),
    ("IncompleteSignature", Rejection::Final),
    ("MissingAuthenticationToken", Rejection::Final),
    ("AccessDenied", Rejection::Final),
];

/// Messages that qualify a generic code, or that arrive without one.
const REJECTION_MESSAGES: [(&str, &str); 4] = [
    (
        "security token included in the request is expired",
        "ExpiredToken",
    ),
    (
        "security token included in the request is invalid",
        "InvalidToken",
    ),
    ("signature expired", "RequestExpired"),
    ("signature not yet current", "RequestExpired"),
];

/// Recognizes an authentication failure. The returned code is one of [`REJECTIONS`]: response
/// text can quote the signature and session token, and never reaches a diagnostic.
pub(crate) fn rejection(response: &HttpResponse) -> Option<(&'static str, Rejection)> {
    if !matches!(response.status, 400 | 401 | 403) {
        return None;
    }
    let json = serde_json::from_slice::<Value>(&response.body).unwrap_or_default();
    let text = |object: &Value, keys: [&str; 2]| {
        let value = keys.into_iter().find_map(|key| object.get(key)?.as_str());
        value.map(str::to_owned)
    };
    let message = text(&json["error"], ["message", "Message"])
        .or_else(|| text(&json, ["message", "Message"]))
        .unwrap_or_default()
        .to_ascii_lowercase();
    let described = REJECTION_MESSAGES
        .into_iter()
        .find_map(|(part, code)| message.contains(part).then(|| code.to_owned()));
    let code = described
        .or_else(|| response.headers.get("x-amzn-errortype").cloned())
        .or_else(|| text(&json["error"], ["type", "code"]))
        .or_else(|| error_code(&response.body))
        .unwrap_or_default();
    // `namespace#Code` and `Code:documentation-url` are both in use.
    let code = code.rsplit('#').next().unwrap_or_default();
    let code = code.split(':').next().unwrap_or_default().trim();
    let code = code.strip_suffix("Exception").unwrap_or(code);
    REJECTIONS
        .into_iter()
        .find(|(name, _)| *name == code)
        .or_else(|| (response.status == 401).then_some(("Unauthorized", Rejection::Credential)))
}
