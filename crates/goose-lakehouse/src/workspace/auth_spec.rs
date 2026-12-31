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

use std::collections::BTreeMap;
use std::sync::Arc;

use goose_iceberg_workspace as shared;
use goose_ir::GlobalContext;

use crate::IoError;
use crate::secrets::SecretSpec;
use crate::workspace::AuthSpec;
use crate::workspace::SecretValue;
use crate::workspace::TrustPosture;
use crate::workspace::codec::map_workspace_error;

fn resolve(
    host: &GlobalContext,
    auth_name: &str,
    value: &SecretValue,
    posture: &TrustPosture,
) -> exn::Result<String, IoError> {
    let shared_secret = shared::SecretValue::from(value);
    if shared_secret.is_host_bound() && *posture != TrustPosture::TrustedHost {
        exn::bail!(IoError::access_denied("Host credentials require trust"));
    }
    shared_secret
        .resolve_with(
            auth_name,
            |key| host.env_var(key),
            |path| {
                host.read_host_to_string(path)
                    .map_err(|err| shared::WorkspaceError::io(err.to_string()))
            },
        )
        .map_err(|err| map_workspace_error(err, Some(posture)))
}

pub fn compile_auth(
    name: &str,
    auth: &AuthSpec,
    posture: &TrustPosture,
) -> exn::Result<Option<SecretSpec>, IoError> {
    let host = crate::workspace::ambient_host();
    compile_auth_for_host(&host, name, auth, posture)
}

pub fn compile_auth_for_host(
    host: &Arc<GlobalContext>,
    name: &str,
    auth: &AuthSpec,
    posture: &TrustPosture,
) -> exn::Result<Option<SecretSpec>, IoError> {
    let mut props = BTreeMap::<&str, String>::new();
    let mut put = |key, value: &Option<String>| {
        if let Some(value) = value {
            props.insert(key, value.clone());
        }
    };
    let kind = match auth {
        AuthSpec::S3 {
            internal,
            region,
            endpoint,
            url_style,
            access_key_id,
            secret_access_key,
            session_token,
            scope,
        } => {
            put("region", region);
            put("endpoint", endpoint);
            put("url_style", url_style);
            put("scope", scope);
            if *internal {
                props.insert("internal", "true".into());
            }
            props.insert("key_id", resolve(host, name, access_key_id, posture)?);
            props.insert("secret", resolve(host, name, secret_access_key, posture)?);
            if let Some(token) = session_token {
                props.insert("session_token", resolve(host, name, token, posture)?);
            }
            "s3"
        }
        AuthSpec::AwsChain {
            internal,
            profile,
            region,
            endpoint,
            scope,
        } => {
            if *posture != TrustPosture::TrustedHost {
                exn::bail!(IoError::access_denied("AWS credentials require trust"));
            }
            return Ok(Some(SecretSpec::aws_chain_for_host(
                Arc::clone(host),
                name,
                *internal,
                profile.clone(),
                region.clone(),
                endpoint.clone(),
                scope.clone(),
            )?));
        }
        AuthSpec::Gcs {
            credential_file,
            token,
            scope,
        } => {
            put("scope", scope);
            if let Some(path) = credential_file {
                props.insert(
                    "credential_path",
                    path.to_str()
                        .ok_or_else(|| IoError::invalid_sql("Invalid credential path"))?
                        .to_owned(),
                );
            }
            if let Some(token) = token {
                props.insert("token", resolve(host, name, token, posture)?);
            }
            "gcs"
        }
        AuthSpec::Azure {
            account_name,
            endpoint,
            sas_token,
            access_key,
            scope,
        } => {
            put("scope", scope);
            put("endpoint", endpoint);
            props.insert("account_name", account_name.clone());
            if let Some(token) = sas_token {
                props.insert("sas_token", resolve(host, name, token, posture)?);
            }
            if let Some(key) = access_key {
                props.insert("secret", resolve(host, name, key, posture)?);
            }
            "azure"
        }
        AuthSpec::Bearer { token } => {
            props.insert("token", resolve(host, name, token, posture)?);
            "bearer"
        }
        AuthSpec::OAuth2 {
            token_url,
            client_id,
            client_secret,
            audience,
            scope,
        } => {
            put("audience", audience);
            put("oauth2_scope", scope);
            props.insert("token_url", token_url.clone());
            props.insert("client_id", resolve(host, name, client_id, posture)?);
            props.insert(
                "client_secret",
                resolve(host, name, client_secret, posture)?,
            );
            "oauth2"
        }
        // Delegated per-caller auth modes do not compile to static SecretSpecs; they attach
        // as AuthMode::OidcSts / AuthMode::Passthrough on mounts and fail closed with
        // AuthRequired in delegation.rs whenever no verified caller JWT is present.
        AuthSpec::OidcSts { .. } | AuthSpec::Passthrough { .. } => return Ok(None),
    };
    props.insert("type", kind.into());
    let secret = SecretSpec::new(name, props.into_iter().map(|(k, v)| (k.to_owned(), v)))?;
    Ok(Some(if *posture == TrustPosture::TrustedHost {
        secret
    } else {
        secret.confined()?
    }))
}
