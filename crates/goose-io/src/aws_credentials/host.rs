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

//! Private HTTP capabilities for AWS identity providers. Credential traffic never
//! follows redirects, inherits a proxy, or accepts an object-store endpoint.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use goose_ir::GlobalContext;
use reqsign_core::Context;
use reqsign_core::Env;
use reqsign_core::Error;
use reqsign_core::FileRead;
use reqsign_core::HttpSend;

const LIMIT: usize = 1024 * 1024;

pub(super) struct HostFiles(pub(super) Arc<GlobalContext>);

impl fmt::Debug for HostFiles {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostFiles")
    }
}

impl FileRead for HostFiles {
    async fn file_read(&self, path: &str) -> reqsign_core::Result<Vec<u8>> {
        if !self
            .0
            .host_file_regular_status(std::path::Path::new(path))
            .map_err(|e| {
                Error::config_invalid("Cannot inspect AWS configuration file").with_source(e)
            })?
        {
            return Err(Error::config_invalid(
                "Expected a regular AWS configuration file",
            ));
        }
        let data = self
            .0
            .read_host_file_limited(std::path::Path::new(path), LIMIT + 1)
            .map_err(|e| {
                Error::config_invalid("AWS configuration file is unavailable").with_source(e)
            })?;
        if data.len() > LIMIT {
            return Err(Error::config_invalid(
                "AWS configuration file exceeds size limit",
            ));
        }
        Ok(data)
    }
}

#[derive(Clone, Copy, Debug)]
pub enum Target {
    Sts,
    Container,
    Imds,
    AliyunEcs,
}

impl Target {
    pub fn permits(self, method: &http::Method, uri: &http::Uri) -> bool {
        let Some(authority) = uri.authority() else {
            return false;
        };
        if authority.as_str().contains('@') || authority.port().is_some() {
            return false;
        }
        let host = authority.host();
        match self {
            Self::Sts => {
                let regional = host.strip_prefix("sts.").and_then(|suffix| {
                    suffix
                        .strip_suffix(".amazonaws.com")
                        .or_else(|| suffix.strip_suffix(".amazonaws.com.cn"))
                });
                ((method == http::Method::POST && uri.query().is_none())
                    || (method == http::Method::GET && uri.query().is_some()))
                    && uri.scheme_str() == Some("https")
                    && uri.path() == "/"
                    && (host == "sts.amazonaws.com"
                        || host == "sts.amazonaws.com.cn"
                        || regional.is_some_and(|region| {
                            !region.is_empty()
                                && region.bytes().all(|ch| {
                                    ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-'
                                })
                        }))
            }
            Self::Container => {
                method == http::Method::GET
                    && uri.scheme_str() == Some("http")
                    && matches!(host, "169.254.170.2" | "169.254.170.23" | "[fd00:ec2::23]")
            }
            Self::AliyunEcs => {
                uri.scheme_str() == Some("http")
                    && host == "100.100.100.200"
                    && uri.query().is_none()
                    && ((method == http::Method::PUT && uri.path() == "/latest/api/token")
                        || (method == http::Method::GET
                            && uri
                                .path()
                                .strip_prefix("/latest/meta-data/ram/security-credentials/")
                                .is_some_and(|role| {
                                    role.bytes().all(|ch| {
                                        ch.is_ascii_alphanumeric() || ch == b'-' || ch == b'_'
                                    })
                                })))
            }
            Self::Imds => {
                uri.scheme_str() == Some("http")
                    && matches!(host, "169.254.169.254" | "[fd00:ec2::254]")
                    && uri.query().is_none()
                    && ((method == http::Method::PUT && uri.path() == "/latest/api/token")
                        || (method == http::Method::GET
                            && uri
                                .path()
                                .starts_with("/latest/meta-data/iam/security-credentials/")))
            }
        }
    }
}

#[derive(Debug, Clone)]
struct Transport {
    target: Target,
    client: reqwest::Client,
}

impl HttpSend for Transport {
    async fn http_send(
        &self,
        req: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        if !self.target.permits(req.method(), req.uri()) {
            return Err(Error::request_invalid(
                "credential endpoint outside source policy",
            ));
        }
        let token_header = match self.target {
            Target::Imds => Some("x-aws-ec2-metadata-token"),
            Target::AliyunEcs => Some("x-aliyun-ecs-metadata-token"),
            _ => None,
        };
        if req.method() == http::Method::GET
            && token_header
                .is_some_and(|key| !req.headers().get(key).is_some_and(|v| !v.is_empty()))
        {
            return Err(Error::request_invalid("IMDSv2 session token required"));
        }
        let (parts, body) = req.into_parts();
        let mut response = self
            .client
            .request(parts.method, parts.uri.to_string())
            .headers(parts.headers)
            .body(body)
            .send()
            .await
            .map_err(|_| Error::unexpected("AWS identity endpoint unavailable"))?;
        let status = response.status();
        let mut data = Vec::new();
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| Error::unexpected("AWS identity response interrupted"))?
        {
            if chunk.len() > LIMIT - data.len() {
                return Err(Error::unexpected(
                    "AWS identity response exceeds size limit",
                ));
            }
            data.extend_from_slice(&chunk);
        }
        http::Response::builder()
            .status(status)
            .body(data.into())
            .map_err(|_| Error::unexpected("invalid AWS identity response"))
    }
}

const PROFILE_KEYS: &[&str] = &[
    "AWS_PROFILE",
    "AWS_CONFIG_FILE",
    "AWS_SHARED_CREDENTIALS_FILE",
    "AWS_REGION",
    "AWS_DEFAULT_REGION",
];

struct HostEnv {
    host: Arc<GlobalContext>,
    keys: Vec<&'static str>,
    profile: bool,
}

impl fmt::Debug for HostEnv {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("HostEnv")
    }
}

impl Env for HostEnv {
    fn var(&self, key: &str) -> Option<String> {
        if !self.keys.contains(&key) {
            return None;
        }
        if let Some(value) = self.host.non_empty_env(key) {
            return Some(value);
        }
        if self.host.is_isolated()
            && matches!(
                key,
                "AWS_EC2_METADATA_DISABLED" | "ALIBABA_CLOUD_ECS_METADATA_DISABLED"
            )
        {
            return Some("true".to_owned());
        }
        None
    }
    fn vars(&self) -> std::collections::HashMap<String, String> {
        self.keys
            .iter()
            .filter_map(|key| self.var(key).map(|v| (key.to_string(), v)))
            .collect()
    }
    fn home_dir(&self) -> Option<std::path::PathBuf> {
        self.profile.then(|| self.host.home_dir()).flatten()
    }
}

pub(super) fn profile_context(host: &Arc<GlobalContext>) -> Context {
    Context::new()
        .with_env(HostEnv {
            host: host.clone(),
            keys: PROFILE_KEYS.to_vec(),
            profile: true,
        })
        .with_file_read(HostFiles(host.clone()))
}

pub(super) fn context(
    host: &Arc<GlobalContext>,
    target: Target,
    sources: &[super::chain::Source],
) -> reqsign_core::Result<Context> {
    use super::chain::Source;
    let mut keys = Vec::new();
    let mut files = false;
    match target {
        Target::Sts => {
            if sources.contains(&Source::Env) {
                keys.extend([
                    "AWS_ACCESS_KEY_ID",
                    "AWS_SECRET_ACCESS_KEY",
                    "AWS_SESSION_TOKEN",
                ]);
            }
            if sources.contains(&Source::Profile) {
                keys.extend_from_slice(PROFILE_KEYS);
                files = true;
            }
            if sources.contains(&Source::WebIdentity) {
                keys.extend([
                    "AWS_ROLE_ARN",
                    "AWS_ROLE_SESSION_NAME",
                    "AWS_WEB_IDENTITY_TOKEN_FILE",
                ]);
                files = true;
            }
        }
        Target::Container if sources.contains(&Source::Container) => {
            keys.extend([
                "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
                "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
                "AWS_CONTAINER_AUTHORIZATION_TOKEN",
            ]);
            files = true;
        }
        Target::AliyunEcs if sources.contains(&Source::AliyunEcs) => {
            keys.push("ALIBABA_CLOUD_ECS_METADATA_DISABLED")
        }
        Target::Imds if sources.contains(&Source::Imds) => keys.extend([
            "AWS_EC2_METADATA_DISABLED",
            "AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE",
        ]),
        _ => return Ok(Context::new()),
    }
    let env = HostEnv {
        host: host.clone(),
        keys,
        profile: matches!(target, Target::Sts) && sources.contains(&Source::Profile),
    };
    let client = crate::build_http_client(|| {
        let builder = reqwest::Client::builder();
        let builder = if matches!(target, Target::Sts) {
            crate::HttpUrlPolicy::BlockMetadataLinkLocalAndLoopback.configure_client(builder)
        } else {
            builder.no_proxy().connect_timeout(Duration::from_secs(2))
        };
        builder
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(10))
    })
    .map_err(|_| Error::config_invalid("cannot initialize AWS credential transport"))?;
    let ctx = Context::new()
        .with_env(env)
        .with_http_send(Transport { target, client });
    Ok(if files {
        ctx.with_file_read(HostFiles(host.clone()))
    } else {
        ctx
    })
}
