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

use goose_io::IoError;
use goose_lakehouse::mounts::AuthMode;
use goose_lakehouse::workspace::AuthSpec;
use goose_lakehouse::workspace::WorkspaceSpec;

/// Delegated grants belong to the resource and are resolved with the current caller.
pub(crate) fn attach(
    kind: &str,
    uri: &str,
    props: &mut BTreeMap<String, String>,
    delegation: &mut BTreeMap<String, String>,
    spec: &WorkspaceSpec,
    auth: Option<&str>,
) -> exn::Result<Option<AuthMode>, IoError> {
    let Some(name) = auth.filter(|n| *n != "none") else {
        return Ok(None);
    };
    let auth = &spec.auth[name];
    let mut put = |key: &str, value: Option<&String>| {
        if let Some(value) = value {
            delegation.insert(key.into(), value.clone());
        }
    };
    let mode = match auth {
        AuthSpec::OidcSts {
            role_arn,
            region,
            sts_endpoint,
            role_session_name,
            session_policy,
            scope,
        } => {
            if kind != "iceberg_rest"
                && scope.as_ref().is_some_and(|root| {
                    !crate::context::runtime::location_within_directory(root, uri)
                })
            {
                exn::bail!(IoError::access_denied("Invalid delegated storage scope"));
            }
            put("role_arn", Some(role_arn));
            put("region", Some(region));
            put("sts_endpoint", sts_endpoint.as_ref());
            put("role_session_name", role_session_name.as_ref());
            put("session_policy", session_policy.as_ref());
            if kind == "iceberg_rest" {
                put("scope", scope.as_ref());
            }
            AuthMode::OidcSts
        }
        AuthSpec::Passthrough {
            token_exchange_uri,
            audience,
            scope,
        } => {
            put("token_exchange_uri", token_exchange_uri.as_ref());
            put("audience", audience.as_ref());
            put("scope", scope.as_ref());
            AuthMode::Passthrough
        }
        _ => {
            let compatible = match auth {
                AuthSpec::Bearer { .. } | AuthSpec::OAuth2 { .. } => kind == "iceberg_rest",
                AuthSpec::S3 { .. } | AuthSpec::AwsChain { .. } => true,
                _ => kind != "iceberg_rest",
            };
            if !compatible {
                exn::bail!(IoError::invalid_sql(
                    "Incompatible workspace authentication"
                ));
            }
            props.insert("secret".into(), name.to_owned());
            return Ok(None);
        }
    };
    Ok(Some(mode))
}
