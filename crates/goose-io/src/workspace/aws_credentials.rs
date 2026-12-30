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

//! Explicit AWS environment and shared-file credential resolution.

pub(crate) mod chain;
use std::error::Error as _;
mod host;
/// In-memory AWS credential rotation fixture enabled strictly under `credential-test-fixtures`.
#[cfg(feature = "credential-test-fixtures")]
pub mod rotation_fixture;
pub(crate) mod sigv4;
pub(crate) mod transport;

use reqsign_aws_v4::SharedConfig;
use reqsign_core::Context;

use crate::IoError;

/// AWS signing identity. Material can be forwarded only into a signer or scoped storage grant.
#[derive(Clone, PartialEq, Eq)]
pub struct AwsCredentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
    pub region: Option<String>,
}

impl std::fmt::Debug for AwsCredentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AwsCredentials([redacted])")
    }
}

// reqsign treats every file-read error as a missing file. Read the two inputs
// once before parsing, preserving the distinction between absence and failure.
struct ProfileInputs(std::collections::HashMap<String, Vec<u8>>);
impl std::fmt::Debug for ProfileInputs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ProfileInputs")
    }
}
impl reqsign_core::FileRead for ProfileInputs {
    async fn file_read(&self, path: &str) -> reqsign_core::Result<Vec<u8>> {
        Ok(self.0.get(path).cloned().unwrap_or_default())
    }
}
enum ProfileLookup {
    Legacy { include_credentials: bool },
    ExplicitSource,
}
async fn profile_inputs(ctx: &Context, mode: ProfileLookup) -> reqsign_core::Result<Context> {
    let mut files = std::collections::HashMap::new();
    for (key, default) in [
        ("AWS_CONFIG_FILE", "~/.aws/config"),
        ("AWS_SHARED_CREDENTIALS_FILE", "~/.aws/credentials"),
    ] {
        if matches!(
            mode,
            ProfileLookup::Legacy {
                include_credentials: false
            }
        ) && key == "AWS_SHARED_CREDENTIALS_FILE"
        {
            continue;
        }
        let configured = ctx.env_var(key);
        let Some(path) = ctx.expand_home_dir(configured.as_deref().unwrap_or(default)) else {
            if configured.is_some() {
                return Err(reqsign_core::Error::config_invalid("Invalid AWS file path"));
            }
            continue;
        };
        match ctx.file_read(&path).await {
            Ok(data) => {
                files.insert(path, data);
            }
            Err(e)
                if (configured.is_none() || matches!(mode, ProfileLookup::Legacy { .. }))
                    && e.source()
                        .and_then(|e| e.downcast_ref::<std::io::Error>())
                        .is_some_and(|e| e.kind() == std::io::ErrorKind::NotFound) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(ctx.clone().with_file_read(ProfileInputs(files)))
}

/// Resolve the legacy env/profile expression without enabling metadata or network access.
pub fn resolve_aws_credentials(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    profile: Option<&str>,
) -> exn::Result<AwsCredentials, IoError> {
    let env = environment_identity(host)?;
    if env
        .as_ref()
        .is_some_and(|identity| identity.region.is_some())
    {
        return Ok(env.unwrap());
    }
    let ctx = host::profile_context(host);
    let mut loader = SharedConfig::new();
    if let Some(name) = profile {
        loader = loader.with_profile(name);
    }
    let include_credentials = env.is_none();
    let selected = crate::object_store::run_io(async move {
        let ctx = profile_inputs(
            &ctx,
            ProfileLookup::Legacy {
                include_credentials,
            },
        )
        .await?;
        loader.load(&ctx).await
    })
    .map_err(|_| IoError::auth_required("Cannot read AWS profile"))?;
    if let Some(mut identity) = env {
        identity.region = selected.region().map(str::to_owned);
        return Ok(identity);
    }
    profile_identity(&selected)
}

fn resolve_aws_region(host: &goose_ir::GlobalContext) -> Option<String> {
    host.non_empty_env("AWS_REGION")
        .or_else(|| host.non_empty_env("AWS_DEFAULT_REGION"))
}

/// Best-effort region lookup from environment variables or shared AWS config files.
///
/// Missing or empty profile files return `None` so dynamic workload chains (for example
/// EC2 IMDSv2 or ECS container roles) can proceed without static shared credentials.
pub(crate) fn resolve_aws_region_for_profile(
    host: &std::sync::Arc<goose_ir::GlobalContext>,
    profile: Option<&str>,
) -> Option<String> {
    if let Some(region) = resolve_aws_region(host) {
        return Some(region);
    }
    let ctx = host::profile_context(host);
    let mut loader = SharedConfig::new();
    if let Some(name) = profile {
        loader = loader.with_profile(name);
    }
    crate::object_store::run_io(async move {
        let ctx = profile_inputs(
            &ctx,
            ProfileLookup::Legacy {
                include_credentials: false,
            },
        )
        .await?;
        loader.load(&ctx).await
    })
    .ok()
    .and_then(|selected| selected.region().map(str::to_owned))
}

fn environment_identity(
    host: &goose_ir::GlobalContext,
) -> exn::Result<Option<AwsCredentials>, IoError> {
    let token = host.non_empty_env("AWS_SESSION_TOKEN");
    match (
        host.non_empty_env("AWS_ACCESS_KEY_ID"),
        host.non_empty_env("AWS_SECRET_ACCESS_KEY"),
    ) {
        (Some(access_key_id), Some(secret_access_key)) => Ok(Some(AwsCredentials {
            access_key_id,
            secret_access_key,
            session_token: token,
            region: resolve_aws_region(host),
        })),
        (None, None) if token.is_none() => Ok(None),
        _ => exn::bail!(IoError::auth_required(
            "Incomplete AWS environment credentials"
        )),
    }
}

fn profile_identity(p: &reqsign_aws_v4::Profile) -> exn::Result<AwsCredentials, IoError> {
    let required = |key| {
        p.get(key)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| IoError::auth_required("Incomplete AWS profile"))
    };
    Ok(AwsCredentials {
        access_key_id: required("aws_access_key_id")?,
        secret_access_key: required("aws_secret_access_key")?,
        session_token: p.get("aws_session_token").map(str::to_owned),
        region: p.region().map(str::to_owned),
    })
}
