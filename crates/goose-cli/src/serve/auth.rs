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

//! Coordinator client authentication and cluster token resolution.

use std::path::PathBuf;

use goose_control::BearerToken;
use goose_control::ClusterTokens;
use goose_control::ControlError;

use crate::cli::ServeArgs;
use crate::config;
use crate::error::CliError;
use crate::execution_log::ConsoleLog;
use crate::platform::resolve_string;

pub(crate) fn cluster_tokens(
    ctx: &goose_ir::GlobalContext,
    args: &ServeArgs,
    auth: &config::AuthSection,
    console: ConsoleLog,
) -> exn::Result<ClusterTokens, CliError> {
    let tokens = config::cluster_credentials_with_console(
        ctx,
        args.cluster_token_file.as_deref(),
        auth,
        console,
    )?
    .into_iter()
    .map(BearerToken::new)
    .collect::<exn::Result<Vec<_>, ControlError>>()
    .map_err(CliError::from_control)?;
    Ok(ClusterTokens::new(tokens))
}

pub(crate) struct ServerAuth {
    pub(crate) authenticator: Option<goose_control::jobs::Authenticator>,
    pub(crate) dev_secret: Option<String>,
    pub(crate) insecure: bool,
}

pub(crate) fn server_auth(
    ctx: &goose_ir::GlobalContext,
    args: &ServeArgs,
    auth: &config::AuthSection,
    has_bearer_token: bool,
    existing_dev_secret: Option<&str>,
    console: ConsoleLog,
) -> exn::Result<ServerAuth, CliError> {
    use goose_control::jobs::Authenticator;
    use goose_io::auth::JwtClaimsPolicy;
    use goose_io::auth::JwtVerifier;
    use goose_io::auth::Principal;
    use goose_io::auth::StaticTokens;

    let string = |name, value: &Option<String>| resolve_string(ctx, None, name, value.as_deref());
    let insecure = config::insecure_no_auth(ctx, args.insecure_no_auth)?;
    let env_key = config::non_empty_env_in(ctx, "GOOSE_HMAC_SECRET");
    let env_file = config::non_empty_env_in(ctx, "GOOSE_HMAC_SECRET_FILE").map(PathBuf::from);
    let (hmac_secret, hmac_file) = if env_key.is_some() || env_file.is_some() {
        (env_key, env_file)
    } else {
        (auth.hmac_secret.clone(), auth.hmac_secret_file.clone())
    };
    let hmac_issuer = string("GOOSE_HMAC_ISSUER", &auth.hmac_issuer);
    let hmac_audience = string("GOOSE_HMAC_AUDIENCE", &auth.hmac_audience);
    let oidc_uri = string("GOOSE_OIDC_JWKS_URI", &auth.oidc_jwks_uri);
    let oidc_issuer = string("GOOSE_OIDC_ISSUER", &auth.oidc_issuer);
    let oidc_audience = string("GOOSE_OIDC_AUDIENCE", &auth.oidc_audience);
    let tenant_claim = string("GOOSE_TENANT_CLAIM", &auth.tenant_claim);
    let hmac_mode = hmac_secret.is_some()
        || hmac_file.is_some()
        || hmac_issuer.is_some()
        || hmac_audience.is_some();
    let oidc_mode = oidc_uri.is_some() || oidc_issuer.is_some() || oidc_audience.is_some();
    if [
        has_bearer_token,
        !auth.tokens.is_empty(),
        hmac_mode,
        oidc_mode,
        args.dev_token,
        insecure,
    ]
    .into_iter()
    .filter(|mode| *mode)
    .count()
        > 1
    {
        return Err(CliError::invalid_arg("Choose one client authentication mode: static, scoped static, HMAC, OIDC, --dev-token or --insecure-no-auth").into());
    }
    if tenant_claim.is_some() && !(hmac_mode || oidc_mode) {
        return Err(CliError::invalid_arg("tenant_claim requires JWT authentication").into());
    }
    if tenant_claim.as_ref().is_some_and(|v| v.trim().is_empty()) {
        return Err(CliError::invalid_arg("tenant_claim must be nonempty").into());
    }
    let policy = |issuer: Option<String>,
                  audience: Option<String>|
     -> exn::Result<JwtClaimsPolicy, CliError> {
        let required = |s: Option<String>| {
            s.filter(|v| !v.trim().is_empty()).ok_or_else(|| {
                CliError::invalid_arg("JWT authentication requires issuer and audience")
            })
        };
        Ok(JwtClaimsPolicy {
            issuer: required(issuer)?,
            audience: required(audience)?,
            tenant_claim: tenant_claim.unwrap_or_else(|| "tenant".into()),
        })
    };
    let mut dev_secret = None;
    let authenticator = if hmac_mode {
        let secret = match (hmac_secret, hmac_file) {
            (Some(secret), None) => secret,
            (None, Some(file)) => config::read_token_with_console(ctx, &file, console)?,
            _ => {
                return Err(CliError::invalid_arg(
                    "Configure one of hmac_secret or hmac_secret_file",
                )
                .into());
            }
        };
        Some(Authenticator::Jwt(
            JwtVerifier::hmac(policy(hmac_issuer, hmac_audience)?, secret.as_bytes())
                .map_err(CliError::from_io)?,
        ))
    } else if oidc_mode {
        let uri = oidc_uri
            .ok_or_else(|| CliError::invalid_arg("OIDC authentication requires oidc_jwks_uri"))?;
        Some(Authenticator::Jwt(
            JwtVerifier::oidc(policy(oidc_issuer, oidc_audience)?, &uri)
                .map_err(CliError::from_io)?,
        ))
    } else if args.dev_token || !auth.tokens.is_empty() {
        let mut table = StaticTokens::default();
        let supported = Principal::operator().scopes;
        for entry in &auth.tokens {
            let scopes = match &entry.scopes {
                Some(scopes) if scopes.is_subset(&supported) => scopes.clone(),
                Some(_) => {
                    return Err(CliError::invalid_arg(
                        "Unknown static token scope; valid scopes are: query:read, query:maintain, query:write, cluster:admin, metrics:read, workspace:override, notebook:read, notebook:write",
                    )
                    .into());
                }
                None if entry.roles.is_empty() => supported.clone(),
                None => entry
                    .roles
                    .iter()
                    .filter(|r| supported.contains(*r))
                    .cloned()
                    .collect(),
            };
            let principal = Principal {
                subject: entry.subject.clone(),
                tenant: entry.tenant.clone(),
                roles: entry.roles.clone(),
                scopes,
                quota: entry.quota.clone(),
            };
            match (&entry.token, &entry.sha256) {
                (Some(token), None) => table.add(token, principal),
                (None, Some(hex)) => {
                    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(CliError::invalid_arg("Expected 64 SHA-256 hex digits").into());
                    }
                    let mut hash = [0; 32];
                    for (i, byte) in hash.iter_mut().enumerate() {
                        *byte = u8::from_str_radix(&hex[2 * i..2 * i + 2], 16)
                            .map_err(|_| CliError::invalid_arg("Invalid token digest"))?;
                    }
                    table.add_digest(hash, principal)
                }
                _ => {
                    return Err(CliError::invalid_arg(
                        "Each scoped token needs exactly one token or sha256",
                    )
                    .into());
                }
            }
            .map_err(CliError::from_io)?;
        }
        if args.dev_token {
            let secret = match existing_dev_secret {
                Some(secret) => secret.to_owned(),
                None => goose_io::auth::generate_dev_token().map_err(CliError::from_io)?,
            };
            table
                .add(&secret, Principal::operator())
                .map_err(CliError::from_io)?;
            dev_secret = Some(secret);
        }
        Some(Authenticator::Static(table))
    } else {
        None
    };
    Ok(ServerAuth {
        authenticator,
        dev_secret,
        insecure,
    })
}
