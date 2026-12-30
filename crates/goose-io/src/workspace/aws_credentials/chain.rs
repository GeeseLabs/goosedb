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

//! Ordered AWS providers for an explicitly trusted workload. No ambient fallback
//! is appended to a caller's source list.

use std::collections::HashSet;
use std::sync::Arc;

use reqsign_aws_v4::AssumeRoleCredentialProvider;
use reqsign_aws_v4::AssumeRoleWithWebIdentityCredentialProvider;
use reqsign_aws_v4::Credential;
use reqsign_aws_v4::ECSCredentialProvider;
use reqsign_aws_v4::EnvCredentialProvider;
use reqsign_aws_v4::IMDSv2CredentialProvider;
use reqsign_aws_v4::ProfileCredentialProvider;
use reqsign_aws_v4::RequestSigner;
use reqsign_aws_v4::SharedConfig;
use reqsign_aws_v4::StaticCredentialProvider;
use reqsign_core::Context;
use reqsign_core::Error;
use reqsign_core::ProvideCredential;
use reqsign_core::Signer;

pub use crate::aws_credentials::host::Target;
use crate::aws_credentials::host::context;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Source {
    Env,
    WebIdentity,
    Profile,
    Container,
    Imds,
    AliyunEcs,
}

#[derive(Clone, Default)]
pub struct Role {
    pub arn: String,
    pub external_id: Option<String>,
    pub session_name: Option<String>,
    pub duration: Option<u32>,
}

impl Role {
    async fn assume(
        &self,
        ctx: &Context,
        base: Credential,
        region: &str,
        regional_sts: bool,
    ) -> reqsign_core::Result<Credential> {
        let mut source =
            StaticCredentialProvider::new(&base.access_key_id, &base.secret_access_key);
        if let Some(token) = base.session_token {
            source = source.with_session_token(&token);
        }
        let signer = Signer::new(ctx.clone(), source, RequestSigner::new("sts", region));
        let mut role = AssumeRoleCredentialProvider::new(self.arn.clone(), signer)
            .with_region(region.to_owned());
        if regional_sts {
            role = role.with_regional_sts_endpoint();
        }
        if let Some(id) = &self.external_id {
            role = role.with_external_id(id.clone());
        }
        if let Some(name) = &self.session_name {
            role = role.with_role_session_name(name.clone());
        }
        if let Some(duration) = self.duration {
            role = role.with_duration_seconds(duration);
        }
        role.provide_credential(ctx)
            .await?
            .ok_or_else(|| Error::credential_invalid("AssumeRole returned no credentials"))
    }
}

async fn profile_chain(
    ctx: &Context,
    name: Option<&str>,
    region: &str,
    regional_sts: bool,
) -> reqsign_core::Result<Option<Credential>> {
    let mut name = name
        .map(str::to_owned)
        .or_else(|| ctx.env_var("AWS_PROFILE"))
        .unwrap_or_else(|| "default".into());
    let inputs = crate::aws_credentials::profile_inputs(
        ctx,
        crate::aws_credentials::ProfileLookup::ExplicitSource,
    )
    .await?;
    let ctx = &inputs;
    let mut seen = HashSet::new();
    let mut roles = Vec::new();
    loop {
        if seen.len() == 32 || !seen.insert(name.clone()) {
            return Err(Error::config_invalid(
                "AWS source_profile chain is cyclic or too long",
            ));
        }
        let profile = SharedConfig::new().with_profile(&name).load(ctx).await?;
        if let Some(arn) = profile.get("role_arn") {
            let source = profile.get("source_profile").ok_or_else(|| {
                Error::config_invalid("AssumeRole profile requires source_profile")
            })?;
            roles.push(Role {
                arn: arn.into(),
                external_id: profile.get("external_id").map(str::to_owned),
                session_name: profile.get("role_session_name").map(str::to_owned),
                duration: profile
                    .get("duration_seconds")
                    .map(str::parse)
                    .transpose()
                    .map_err(|_| Error::config_invalid("invalid role duration"))?,
            });
            name = source.to_owned();
            continue;
        }
        let has_id = profile
            .get("aws_access_key_id")
            .is_some_and(|s| !s.is_empty());
        let has_secret = profile
            .get("aws_secret_access_key")
            .is_some_and(|s| !s.is_empty());
        if has_id != has_secret || (!has_id && profile.get("aws_session_token").is_some()) {
            return Err(Error::credential_invalid(
                "Incomplete AWS profile credentials",
            ));
        }
        let Some(mut base) = ProfileCredentialProvider::new()
            .with_profile(name)
            .provide_credential(ctx)
            .await?
        else {
            if roles.is_empty() {
                return Ok(None);
            }
            return Err(Error::credential_invalid(
                "source profile is missing credentials",
            ));
        };
        for role in roles.iter().rev() {
            base = role.assume(ctx, base, region, regional_sts).await?;
        }
        return Ok(Some(base));
    }
}

#[derive(Clone)]
pub struct Chain {
    pub sources: Vec<Source>,
    pub profile: Option<String>,
    pub region: String,
    pub regional_sts: bool,
    pub role: Option<Role>,
    pub refresh_before_ms: i64,
}

impl Chain {
    async fn resolve(&self, contexts: &Contexts) -> reqsign_core::Result<Credential> {
        for source in &self.sources {
            let ctx = match source {
                Source::Container => &contexts.container,
                Source::Imds => &contexts.imds,
                Source::AliyunEcs => &contexts.aliyun_ecs,
                _ => &contexts.sts,
            };
            let found = match source {
                Source::Env => {
                    let id = ctx.env_var("AWS_ACCESS_KEY_ID");
                    let secret = ctx.env_var("AWS_SECRET_ACCESS_KEY");
                    if id.is_some() != secret.is_some()
                        || (id.is_none() && ctx.env_var("AWS_SESSION_TOKEN").is_some())
                    {
                        return Err(Error::credential_invalid(
                            "Incomplete AWS environment credentials",
                        ));
                    }
                    EnvCredentialProvider::new().provide_credential(ctx).await?
                }
                Source::Profile => {
                    profile_chain(
                        ctx,
                        self.profile.as_deref(),
                        &self.region,
                        self.regional_sts,
                    )
                    .await?
                }
                Source::WebIdentity => {
                    let mut provider = AssumeRoleWithWebIdentityCredentialProvider::new()
                        .with_region(self.region.clone());
                    if self.regional_sts {
                        provider = provider.with_regional_sts_endpoint();
                    }
                    provider.provide_credential(ctx).await?
                }
                Source::Container
                    if ctx.env_var("AWS_CONTAINER_CREDENTIALS_FULL_URI").is_none()
                        && ctx
                            .env_var("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI")
                            .is_none() =>
                {
                    None
                }
                Source::Container => ECSCredentialProvider::new().provide_credential(ctx).await?,
                Source::AliyunEcs => reqsign_aliyun_oss::EcsRamRoleCredentialProvider::new()
                    .with_disable_imdsv1(true)
                    .provide_credential(ctx)
                    .await?
                    .map(|c| Credential {
                        access_key_id: c.access_key_id,
                        secret_access_key: c.access_key_secret,
                        session_token: c.security_token,
                        expires_in: c.expires_in,
                    }),
                Source::Imds => {
                    IMDSv2CredentialProvider::new()
                        .provide_credential(ctx)
                        .await?
                }
            };
            if let Some(base) = found {
                return match &self.role {
                    Some(role) => {
                        role.assume(&contexts.sts, base, &self.region, self.regional_sts)
                            .await
                    }
                    None => Ok(base),
                };
            }
        }
        Err(Error::credential_invalid(
            "configured AWS sources returned no credentials",
        ))
    }
}

#[derive(Clone)]
pub struct Lease {
    pub value: Credential,
    pub generation: u64,
}

#[derive(Default)]
pub struct State {
    active: Option<Lease>,
    next_refresh: i64,
    generation: u64,
}

pub struct Contexts {
    pub sts: Context,
    pub container: Context,
    pub imds: Context,
    pub aliyun_ecs: Context,
}

impl Contexts {
    pub fn new(
        host: &Arc<goose_ir::GlobalContext>,
        sources: &[Source],
    ) -> reqsign_core::Result<Self> {
        Ok(Self {
            sts: context(host, Target::Sts, sources)?,
            container: context(host, Target::Container, sources)?,
            aliyun_ecs: context(host, Target::AliyunEcs, sources)?,
            imds: context(host, Target::Imds, sources)?,
        })
    }
}

pub struct Resolver {
    pub config: Chain,
    pub ctx: Contexts,
    now: Box<dyn Fn() -> i64 + Send + Sync>,
    cached: parking_lot::RwLock<Option<(Lease, i64)>>,
    pub state: asyncband::mutex::Mutex<State>,
}

impl Resolver {
    pub fn new(config: Chain, ctx: Contexts, host: Arc<goose_ir::GlobalContext>) -> Self {
        Self {
            config,
            ctx,
            now: Box::new(move || host.now_unix_millis()),
            cached: parking_lot::RwLock::new(None),
            state: Default::default(),
        }
    }

    #[cfg(feature = "credential-test-fixtures")]
    pub fn with_clock(mut self, now: impl Fn() -> i64 + Send + Sync + 'static) -> Self {
        self.now = Box::new(now);
        self
    }

    /// Returns the active lease without awaiting or acquiring the async refresh mutex
    /// whenever the cached credential has not yet reached its refresh window.
    pub fn try_get_cached(&self) -> Option<Lease> {
        self.try_get_cached_with_clock(&self.now)
    }

    pub(crate) fn try_get_cached_with_clock(&self, now_ms: impl Fn() -> i64) -> Option<Lease> {
        let guard = self.cached.read();
        let (lease, next_refresh) = guard.as_ref()?;
        (now_ms() < *next_refresh).then(|| lease.clone())
    }

    pub async fn get(&self) -> reqsign_core::Result<Lease> {
        self.get_with_clock(&self.now).await
    }

    pub async fn get_with_clock(&self, now_ms: impl Fn() -> i64) -> reqsign_core::Result<Lease> {
        if let Some(lease) = self.try_get_cached_with_clock(&now_ms) {
            return Ok(lease);
        }
        let mut state = self.state.lock().await;
        if let Some(lease) = &state.active
            && now_ms() < state.next_refresh
        {
            return Ok(lease.clone());
        }
        let result = self.config.resolve(&self.ctx).await;
        let now = now_ms();
        match result {
            Ok(value) if expiry(&value) > now => {
                state.generation += 1;
                let hard = expiry(&value);
                let lead = self
                    .config
                    .refresh_before_ms
                    .min(hard.saturating_sub(now) / 2);
                state.next_refresh = hard.saturating_sub(lead);
                let lease = Lease {
                    value,
                    generation: state.generation,
                };
                state.active = Some(lease.clone());
                *self.cached.write() = Some((lease.clone(), state.next_refresh));
                Ok(lease)
            }
            _ => {
                if let Some(old) = state.active.clone().filter(|l| expiry(&l.value) > now) {
                    state.next_refresh = expiry(&old.value).min(now.saturating_add(1000));
                    *self.cached.write() = Some((old.clone(), state.next_refresh));
                    return Ok(old);
                }
                *self.cached.write() = None;
                Err(Error::credential_invalid("AWS credential refresh failed"))
            }
        }
    }

    pub async fn invalidate(&self, generation: u64) {
        let mut state = self.state.lock().await;
        if state.generation == generation {
            state.active = None;
            state.next_refresh = 0;
            *self.cached.write() = None;
        }
    }
}

pub fn expiry(c: &Credential) -> i64 {
    c.expires_in.map_or(i64::MAX, |t| {
        t.as_second().saturating_mul(1000) + i64::from(t.subsec_nanosecond()) / 1_000_000
    })
}

impl Source {
    pub fn parse(name: &str) -> Option<Self> {
        match name {
            "aliyun_ecs" => Some(Self::AliyunEcs),
            "env" => Some(Self::Env),
            "profile" => Some(Self::Profile),
            "web_identity" => Some(Self::WebIdentity),
            "container" => Some(Self::Container),
            "imds" => Some(Self::Imds),
            _ => None,
        }
    }
}
