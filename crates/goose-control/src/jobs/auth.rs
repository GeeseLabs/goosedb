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

//! Bearer credentials, cluster tokens, and request authentication state.

use crate::ControlError;

#[derive(Clone)]
pub struct BearerToken {
    secret: String,
    digest: [u8; 32],
}

impl BearerToken {
    pub fn new(token: String) -> exn::Result<Self, ControlError> {
        if !goose_io::auth::valid_bearer(&token) {
            return Err(ControlError::auth_required("Invalid bearer credential").into());
        }
        let digest = goose_io::auth::token_digest(&token);
        Ok(Self {
            secret: token,
            digest,
        })
    }

    pub fn verify_secret(&self, value: &str) -> bool {
        goose_io::auth::matches_digest(&self.digest, value)
    }

    pub fn authenticate(&self, header: Option<&str>) -> bool {
        let Some((scheme, value)) = header.and_then(|h| h.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("Bearer") && self.verify_secret(value)
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.secret
    }
}

/// Ordered cluster credentials. The first key authenticates outbound connections.
#[derive(Default)]
pub struct ClusterTokens(Vec<BearerToken>);

impl From<BearerToken> for ClusterTokens {
    fn from(token: BearerToken) -> Self {
        Self(vec![token])
    }
}

impl ClusterTokens {
    pub fn new(tokens: Vec<BearerToken>) -> Self {
        Self(tokens)
    }

    pub fn count(&self) -> usize {
        self.0.len()
    }

    pub fn authenticate(&self, header: Option<&str>) -> bool {
        let Some((scheme, value)) = header.and_then(|h| h.split_once(' ')) else {
            return false;
        };
        scheme.eq_ignore_ascii_case("Bearer")
            && goose_io::auth::matches_any_digest(self.0.iter().map(|token| &token.digest), value)
    }

    pub(crate) fn rpc_auth(&self) -> Option<goose_exec::distributed::transport::RpcAuthToken> {
        let (primary, additional) = self.0.split_first()?;
        Some(
            goose_exec::distributed::transport::RpcAuthToken::new(primary.as_str())
                .with_additional(additional.iter().map(BearerToken::as_str)),
        )
    }
}

pub enum Authenticator {
    Static(goose_io::auth::StaticTokens),
    Jwt(goose_io::auth::JwtVerifier),
}

#[derive(Default)]
pub struct AuthState {
    pub auth: Option<BearerToken>,
    pub authenticator: Option<Authenticator>,
    pub cluster_auth: ClusterTokens,
}

impl AuthState {
    pub(crate) fn static_count(&self) -> usize {
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.count(),
            Some(Authenticator::Jwt(_)) => 0,
            None => usize::from(self.auth.is_some()),
        }
    }

    pub(crate) fn requires_cluster_auth(&self) -> bool {
        self.cluster_auth.count() > 0 || self.requires_auth()
    }

    pub fn requires_auth(&self) -> bool {
        self.auth.is_some() || self.authenticator.is_some()
    }

    // A worker key stays internal even if also configured as a client credential.
    fn worker_credential(&self, header: Option<&str>) -> bool {
        self.cluster_auth.count() != 0 && self.cluster_auth.authenticate(header)
    }

    /// Checks a bearer credential without I/O before a large request body is read. It mirrors
    /// the route authorization: internal worker routes accept only the cluster token, and other
    /// routes accept only client credentials. A signed token is verified once the body has
    /// arrived. The final client check happens in `caller`.
    pub(crate) fn may_authenticate(&self, internal: bool, header: Option<&str>) -> bool {
        if internal {
            return !self.requires_cluster_auth() || self.cluster_auth.authenticate(header);
        }
        if self.worker_credential(header) {
            return false;
        }
        if !self.requires_auth() {
            return true;
        }
        let Some((scheme, value)) = header.and_then(|header| header.split_once(' ')) else {
            return false;
        };
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return false;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).is_some(),
            Some(Authenticator::Jwt(_)) => true,
            None => self
                .auth
                .as_ref()
                .is_some_and(|token| token.verify_secret(value)),
        }
    }

    pub(crate) async fn caller(
        &self,
        header: Option<&str>,
    ) -> Option<(
        goose_io::auth::Principal,
        Option<goose_io::auth::CallerIdentity>,
    )> {
        use goose_io::auth::Principal;
        if self.worker_credential(header) {
            return None;
        }
        if !self.requires_auth() {
            return Some((Principal::operator(), None));
        }
        let (scheme, value) = header?.split_once(' ')?;
        if !scheme.eq_ignore_ascii_case("Bearer") || value.is_empty() {
            return None;
        }
        match &self.authenticator {
            Some(Authenticator::Static(table)) => table.verify(value).map(|p| (p, None)),
            Some(Authenticator::Jwt(jwt)) => {
                jwt.verify_caller(value).await.map(|(p, c)| (p, Some(c)))
            }
            None => self
                .auth
                .as_ref()?
                .verify_secret(value)
                .then(|| (Principal::operator(), None)),
        }
    }
}

#[cfg(feature = "test-utils")]
impl AuthState {
    /// Checks whether a request header can satisfy authentication for the given listener class.
    pub fn may_authenticate_for_test(&self, internal: bool, header: Option<&str>) -> bool {
        self.may_authenticate(internal, header)
    }
}
