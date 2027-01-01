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

//! Authentication against operator-configured credentials and OIDC signing keys.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;
use std::time::UNIX_EPOCH;

use asyncband::mutex::Mutex;
use aws_lc_rs::constant_time;
use aws_lc_rs::digest;
use aws_lc_rs::hmac;
use aws_lc_rs::signature;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use fastant::Instant;
use goose_ir::GlobalContext;
use goose_ir::TenantTag;
use serde::Deserialize;
use serde::Serialize;
use serde_json::Value;

use crate::IoError;

fn deserialize_opt_byte_size<'de, D>(de: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    let parsed = match value {
        Value::Number(n) => n.as_u64(),
        Value::String(text) => goose_ir::parse_byte_size(&text).ok(),
        _ => None,
    };
    parsed.map(Some).ok_or_else(|| {
        serde::de::Error::custom(
            "invalid byte size; expected integer bytes or a size such as 512MiB",
        )
    })
}

fn deserialize_opt_duration_ms<'de, D>(de: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let Some(value) = Option::<Value>::deserialize(de)? else {
        return Ok(None);
    };
    let parsed = match value {
        Value::Number(n) => n.as_u64(),
        Value::String(text) => goose_ir::DurationSpec::parse_millis(&text)
            .ok()
            .and_then(goose_ir::DurationSpec::checked_millis),
        _ => None,
    };
    parsed.map(Some).ok_or_else(|| {
        serde::de::Error::custom(
            "invalid duration; expected integer milliseconds or a duration such as 500ms, 30s, or 5m",
        )
    })
}

#[derive(Default, Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct PrincipalQuota {
    #[serde(rename = "max_memory", deserialize_with = "deserialize_opt_byte_size")]
    pub max_memory_bytes: Option<u64>,
    #[serde(
        rename = "max_timeout",
        deserialize_with = "deserialize_opt_duration_ms"
    )]
    pub max_timeout_ms: Option<u64>,
    #[serde(rename = "max_scan", deserialize_with = "deserialize_opt_byte_size")]
    pub max_scan_bytes: Option<u64>,
    pub max_concurrency: Option<u32>,
    pub max_recursion_depth: Option<u64>,
}

impl PrincipalQuota {
    /// Returns the numeric execution ceilings carried by this principal quota.
    pub const fn execution_limits(&self) -> goose_ir::ExecutionLimits {
        goose_ir::ExecutionLimits {
            max_scan_bytes: self.max_scan_bytes,
            max_memory_bytes: self.max_memory_bytes,
            timeout_ms: self.max_timeout_ms,
            max_recursion_depth: self.max_recursion_depth,
        }
    }

    /// Monotonically tightens this principal's resource ceilings against `ceiling`.
    pub fn clamp_execution_limits(&mut self, ceiling: goose_ir::ExecutionLimits) {
        let clamped = self.execution_limits().clamp(ceiling);
        self.max_scan_bytes = clamped.max_scan_bytes;
        self.max_memory_bytes = clamped.max_memory_bytes;
        self.max_timeout_ms = clamped.timeout_ms;
        self.max_recursion_depth = clamped.max_recursion_depth;
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Principal {
    pub subject: String,
    pub tenant: String,
    #[serde(default)]
    pub roles: Vec<String>,
    pub scopes: BTreeSet<String>,
    #[serde(default)]
    pub quota: PrincipalQuota,
}

impl Principal {
    pub fn operator() -> Self {
        Self {
            subject: "operator".into(),
            tenant: TenantTag::default().id().into(),
            roles: Vec::new(),
            scopes: [
                "query:read",
                "query:maintain",
                "query:write",
                "workspace:override",
                "notebook:read",
                "notebook:write",
                "metrics:read",
                "cluster:admin",
            ]
            .map(String::from)
            .into(),
            quota: PrincipalQuota::default(),
        }
    }

    pub fn valid(&self) -> bool {
        !self.subject.trim().is_empty()
            && self.subject.trim() == self.subject
            && self.subject.len() <= 512
            && self
                .roles
                .iter()
                .chain(self.scopes.iter())
                .all(|s| !s.trim().is_empty() && !s.chars().any(char::is_control))
            && self.quota.max_concurrency != Some(0)
            && !self.subject.chars().any(char::is_control)
            && TenantTag::new(&self.tenant, 1).is_ok()
            && self.quota.max_memory_bytes != Some(0)
            && self.quota.max_timeout_ms != Some(0)
            && self.quota.max_scan_bytes != Some(0)
            && self.quota.max_recursion_depth != Some(0)
    }
}

fn denied() -> exn::Exn<IoError> {
    IoError::auth_required("Invalid bearer credential").into()
}

pub fn valid_bearer(secret: &str) -> bool {
    !secret.is_empty() && secret.len() <= 32 * 1024 && secret.bytes().all(|b| b.is_ascii_graphic())
}
pub fn token_digest(secret: &str) -> [u8; 32] {
    let mut bytes = [0; 32];
    bytes.copy_from_slice(digest::digest(&digest::SHA256, secret.as_bytes()).as_ref());
    bytes
}
fn ct_eq_digest(a: &[u8; 32], b: &[u8; 32]) -> bool {
    constant_time::verify_slices_are_equal(a, b).is_ok()
}

pub fn matches_digest(expected: &[u8; 32], candidate: &str) -> bool {
    ct_eq_digest(expected, &token_digest(candidate))
}

/// Hash once and compare every configured key, independent of match position.
pub fn matches_any_digest<'a>(
    expected: impl Iterator<Item = &'a [u8; 32]>,
    candidate: &str,
) -> bool {
    let digest = token_digest(candidate);
    let mut matched = false;
    for hash in expected {
        matched |= ct_eq_digest(hash, &digest);
    }
    matched
}

pub fn generate_dev_token() -> exn::Result<String, IoError> {
    let mut bytes = [0; 32];
    loop {
        aws_lc_rs::rand::fill(&mut bytes)
            .map_err(|_| IoError::auth_required("Cannot generate an ephemeral credential"))?;
        // Guarantee an alphanumeric leading character (`URL_SAFE_NO_PAD` uses `-`/`_` for indices
        // 62..63).
        if bytes[0] < 0xf8 {
            return Ok(B64.encode(bytes));
        }
    }
}

#[derive(Default)]
pub struct StaticTokens(Vec<([u8; 32], Principal)>);

impl StaticTokens {
    pub fn count(&self) -> usize {
        self.0.len()
    }

    pub fn add(&mut self, secret: &str, principal: Principal) -> exn::Result<(), IoError> {
        if !valid_bearer(secret) {
            return Err(denied());
        }
        self.add_digest(token_digest(secret), principal)
    }

    pub fn add_digest(&mut self, hash: [u8; 32], principal: Principal) -> exn::Result<(), IoError> {
        if hash == token_digest("")
            || !principal.valid()
            || self.0.iter().any(|(other, _)| ct_eq_digest(other, &hash))
        {
            return Err(denied());
        }
        self.0.push((hash, principal));
        Ok(())
    }

    pub fn verify(&self, secret: &str) -> Option<Principal> {
        if !valid_bearer(secret) {
            return None;
        }
        let hash = token_digest(secret);
        let mut found = None;
        for (stored, principal) in &self.0 {
            if ct_eq_digest(stored, &hash) {
                found = Some(principal);
            }
        }
        found.cloned()
    }
}

pub struct JwtClaimsPolicy {
    pub issuer: String,
    pub audience: String,
    pub tenant_claim: String,
}

impl JwtClaimsPolicy {
    fn validate(&self) -> exn::Result<(), IoError> {
        if [&self.issuer, &self.audience, &self.tenant_claim]
            .iter()
            .any(|s| s.trim().is_empty() || s.chars().any(char::is_control))
        {
            return Err(IoError::auth_required(
                "JWT issuer, audience and tenant claim must be nonempty",
            )
            .into());
        }
        Ok(())
    }

    fn principal_for_host(&self, host: &GlobalContext, payload: &str) -> Option<(Principal, u64)> {
        let claims: Value = serde_json::from_slice(&B64.decode(payload).ok()?).ok()?;
        let now = host
            .now_system_time()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_secs();
        if self.issuer.is_empty()
            || self.audience.is_empty()
            || claims["iss"].as_str()? != self.issuer
            || now >= claims["exp"].as_u64()?.saturating_add(60)
            || !matches!(claims.get("nbf").map(Value::as_u64), None | Some(Some(_)))
            || claims["nbf"]
                .as_u64()
                .is_some_and(|t| t > now.saturating_add(60))
        {
            return None;
        }
        let audience = &claims["aud"];
        if audience.as_str() != Some(&self.audience)
            && !audience
                .as_array()
                .is_some_and(|a| a.iter().any(|v| v.as_str() == Some(&self.audience)))
        {
            return None;
        }
        let list = |field: &str| -> Option<Vec<String>> {
            match claims.get(field) {
                None => Some(Vec::new()),
                Some(Value::String(s)) => {
                    Some(s.split_ascii_whitespace().map(String::from).collect())
                }
                Some(Value::Array(a)) => a.iter().map(|v| v.as_str().map(String::from)).collect(),
                _ => None,
            }
        };
        let roles = list("roles")?;
        let scopes = list("scope")?
            .into_iter()
            .chain(list("scp")?)
            .chain(roles.iter().cloned())
            .collect();
        let principal = Principal {
            subject: claims["sub"].as_str()?.into(),
            tenant: claims
                .get(&self.tenant_claim)
                .map_or(
                    (self.tenant_claim == "tenant").then_some("default"),
                    Value::as_str,
                )?
                .into(),
            roles,
            scopes,
            quota: match claims.get("quota") {
                Some(q) => serde_json::from_value(q.clone()).ok()?,
                None => PrincipalQuota::default(),
            },
        };
        principal
            .valid()
            .then_some((principal, claims["exp"].as_u64()?))
    }
}

/// A bearer identity constructed only after signature and claims verification.
#[derive(Clone)]
pub struct CallerIdentity {
    pub host: Arc<GlobalContext>,
    pub jwt: std::sync::Arc<str>,
    pub subject: String,
    pub expires: u64,
}

impl CallerIdentity {
    /// Returns true once the verified JWT `exp` claim has been reached, prompting the
    /// session to re-run full token verification against the current server generation.
    pub fn is_expired(&self) -> bool {
        self.is_expired_for_host(&self.host)
    }

    pub fn is_expired_for_host(&self, host: &GlobalContext) -> bool {
        let now_secs = host
            .now_system_time()
            .duration_since(UNIX_EPOCH)
            .map_or(u64::MAX, |d| d.as_secs());
        now_secs >= self.expires
    }

    /// Returns a non-reversible digest of the verified bearer token and its expiration
    /// timestamp for scoping cache entries without exposing credentials.
    pub fn cache_fingerprint(&self) -> [u8; 32] {
        let mut ctx = digest::Context::new(&digest::SHA256);
        ctx.update(b"goosedb-caller-identity-v1");
        ctx.update(&(self.jwt.len() as u64).to_le_bytes());
        ctx.update(self.jwt.as_bytes());
        ctx.update(&self.expires.to_le_bytes());
        let mut bytes = [0; 32];
        bytes.copy_from_slice(ctx.finish().as_ref());
        bytes
    }
}

impl std::fmt::Debug for CallerIdentity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("CallerIdentity([redacted])")
    }
}

enum JwtKeys {
    Hmac(Box<hmac::Key>),
    Jwks(Box<Jwks>),
}
pub struct JwtVerifier {
    host: Option<Arc<GlobalContext>>,
    policy: JwtClaimsPolicy,
    keys: JwtKeys,
}
impl JwtVerifier {
    pub fn hmac(policy: JwtClaimsPolicy, secret: &[u8]) -> exn::Result<Self, IoError> {
        Self::build_hmac(None, policy, secret)
    }

    pub fn hmac_for_host(
        host: Arc<GlobalContext>,
        policy: JwtClaimsPolicy,
        secret: &[u8],
    ) -> exn::Result<Self, IoError> {
        Self::build_hmac(Some(host), policy, secret)
    }

    fn build_hmac(
        host: Option<Arc<GlobalContext>>,
        policy: JwtClaimsPolicy,
        secret: &[u8],
    ) -> exn::Result<Self, IoError> {
        policy.validate()?;
        if secret.len() < 32 {
            return Err(
                IoError::auth_required("HS256 requires at least 32 bytes of key material").into(),
            );
        }
        Ok(Self {
            host,
            policy,
            keys: JwtKeys::Hmac(Box::new(hmac::Key::new(hmac::HMAC_SHA256, secret))),
        })
    }

    pub fn oidc(policy: JwtClaimsPolicy, uri: &str) -> exn::Result<Self, IoError> {
        Self::build_oidc(None, policy, uri)
    }

    pub fn oidc_for_host(
        host: Arc<GlobalContext>,
        policy: JwtClaimsPolicy,
        uri: &str,
    ) -> exn::Result<Self, IoError> {
        Self::build_oidc(Some(host), policy, uri)
    }

    fn build_oidc(
        host: Option<Arc<GlobalContext>>,
        policy: JwtClaimsPolicy,
        uri: &str,
    ) -> exn::Result<Self, IoError> {
        policy.validate()?;
        let url = crate::http_client::validate_http_url(uri).map_err(|_| denied())?;
        let loopback = url
            .host_str()
            .and_then(|s| s.trim_matches(['[', ']']).parse::<std::net::IpAddr>().ok())
            .is_some_and(|ip| ip.is_loopback());
        if !(url.scheme() == "https" || (url.scheme() == "http" && loopback))
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(
                IoError::auth_required("JWKS requires an HTTPS URL or loopback HTTP").into(),
            );
        }
        let client = match &host {
            Some(host) => std::sync::OnceLock::from(
                crate::IoGlobalContext::of(host)
                    .http_client(crate::HttpUrlPolicy::default(), false),
            ),
            None => std::sync::OnceLock::new(),
        };
        Ok(Self {
            host,
            policy,
            keys: JwtKeys::Jwks(Box::new(Jwks {
                url,
                client,
                cache: Default::default(),
                refresh: Mutex::new(()),
            })),
        })
    }

    pub async fn verify(&self, token: &str) -> Option<Principal> {
        self.verify_caller(token)
            .await
            .map(|(principal, _)| principal)
    }

    pub async fn verify_for_host(
        &self,
        host: &Arc<GlobalContext>,
        token: &str,
    ) -> Option<Principal> {
        self.verify_caller_for_host(host, token)
            .await
            .map(|(principal, _)| principal)
    }

    pub async fn verify_caller(&self, token: &str) -> Option<(Principal, CallerIdentity)> {
        match &self.host {
            Some(host) => self.verify_caller_for_host(host, token).await,
            None => {
                let host = crate::object_store::default_host();
                self.verify_caller_for_host(&host, token).await
            }
        }
    }

    pub async fn verify_caller_for_host(
        &self,
        host: &Arc<GlobalContext>,
        token: &str,
    ) -> Option<(Principal, CallerIdentity)> {
        if token.len() > 32 * 1024 {
            return None;
        }
        let (signed, tag) = token.rsplit_once('.')?;
        let (header, payload) = signed.split_once('.')?;
        if header.is_empty() || payload.is_empty() || tag.is_empty() || payload.contains('.') {
            return None;
        }
        let header: Value = serde_json::from_slice(&B64.decode(header).ok()?).ok()?;
        if header.get("crit").is_some() || header.get("b64").is_some() {
            return None;
        }
        let sig = B64.decode(tag).ok()?;
        match (&self.keys, header["alg"].as_str()?) {
            (JwtKeys::Hmac(key), "HS256") => hmac::verify(key, signed.as_bytes(), &sig).ok()?,
            (JwtKeys::Jwks(jwks), alg @ ("RS256" | "ES256")) => {
                let kid = match header.get("kid") {
                    Some(k) => Some(k.as_str()?),
                    None => None,
                };
                let key = jwks.key(host, kid, alg).await?;
                key.verify(alg, signed.as_bytes(), &sig)?;
            }
            _ => return None,
        }
        let (principal, expires) = self.policy.principal_for_host(host, payload)?;
        let caller = CallerIdentity {
            host: Arc::clone(host),
            jwt: token.into(),
            subject: principal.subject.clone(),
            expires,
        };
        Some((principal, caller))
    }
}

#[derive(Deserialize)]
struct KeySet {
    keys: Vec<Jwk>,
}
#[derive(Deserialize)]
#[serde(transparent)]
struct Jwk(Value);

impl Jwk {
    fn compatible(&self, alg: &str) -> bool {
        let key = &self.0;
        key.get("alg").is_none_or(|a| a == alg)
            && key.get("use").is_none_or(|u| u == "sig")
            && key.get("key_ops").is_none_or(|ops| {
                ops.as_array()
                    .is_some_and(|a| a.iter().any(|op| op == "verify"))
            })
            && ((alg == "RS256" && key["kty"] == "RSA")
                || (alg == "ES256" && key["kty"] == "EC" && key["crv"] == "P-256"))
    }
    fn verify(&self, alg: &str, message: &[u8], sig: &[u8]) -> Option<()> {
        let key = &self.0;
        let decode = |field: &str| B64.decode(key[field].as_str()?).ok();
        match (key["kty"].as_str()?, alg) {
            ("RSA", "RS256") => signature::RsaPublicKeyComponents {
                n: decode("n")?,
                e: decode("e")?,
            }
            .verify(&signature::RSA_PKCS1_2048_8192_SHA256, message, sig)
            .ok(),
            ("EC", "ES256") if key["crv"] == "P-256" => {
                let mut point = [4u8; 65];
                point[1..33].copy_from_slice(&<[u8; 32]>::try_from(decode("x")?).ok()?);
                point[33..].copy_from_slice(&<[u8; 32]>::try_from(decode("y")?).ok()?);
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_FIXED, point)
                    .verify(message, sig)
                    .ok()
            }
            _ => None,
        }
    }
}

#[derive(Default)]
struct KeyCache {
    keys: Vec<Arc<Jwk>>,
    loaded: Option<Instant>,
    attempted: Option<Instant>,
}
impl KeyCache {
    fn fresh(&self) -> bool {
        self.loaded
            .is_some_and(|t| t.elapsed() < Duration::from_secs(300))
    }
    fn lookup(&self, kid: Option<&str>, alg: &str) -> Option<Arc<Jwk>> {
        if !self.fresh() {
            return None;
        }
        let mut matches = self
            .keys
            .iter()
            .filter(|k| kid.is_none_or(|id| k.0["kid"] == id) && k.compatible(alg));
        let key = matches.next()?;
        matches.next().is_none().then(|| Arc::clone(key))
    }
}
struct Jwks {
    url: reqwest::Url,
    client: std::sync::OnceLock<reqwest::Client>,
    cache: parking_lot::RwLock<KeyCache>,
    refresh: Mutex<()>,
}
impl Jwks {
    // Outer None asks for a refresh. A cached miss is a definitive rejection.
    fn cached(&self, kid: Option<&str>, alg: &str) -> Option<Option<Arc<Jwk>>> {
        let cache = self.cache.read();
        if let Some(key) = cache.lookup(kid, alg) {
            return Some(Some(key));
        }
        if cache
            .attempted
            .is_some_and(|t| t.elapsed() < Duration::from_secs(5))
        {
            return Some(None);
        }
        None
    }
    async fn key(&self, host: &GlobalContext, kid: Option<&str>, alg: &str) -> Option<Arc<Jwk>> {
        if kid.is_some_and(|s| s.is_empty() || s.len() > 256) {
            return None;
        }
        if let Some(key) = self.cached(kid, alg) {
            return key;
        }
        let _refresh = self.refresh.lock().await;
        if let Some(key) = self.cached(kid, alg) {
            return key;
        }
        let keys = self.fetch(host).await;
        let mut cache = self.cache.write();
        cache.attempted = Some(Instant::now());
        cache.keys = keys?;
        cache.loaded = cache.attempted;
        cache.lookup(kid, alg)
    }
    async fn fetch(&self, host: &GlobalContext) -> Option<Vec<Arc<Jwk>>> {
        let client = self.client.get_or_init(|| {
            crate::IoGlobalContext::of(host).http_client(crate::HttpUrlPolicy::default(), false)
        });
        let mut response = client
            .get(self.url.clone())
            .timeout(Duration::from_secs(5))
            .send()
            .await
            .ok()?
            .error_for_status()
            .ok()?;
        if response.content_length().is_some_and(|n| n > 256 * 1024) {
            return None;
        }
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.ok()? {
            if bytes.len() + chunk.len() > 256 * 1024 {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
        let keys: KeySet = serde_json::from_slice(&bytes).ok()?;
        if keys.keys.len() > 128 {
            return None;
        }
        Some(keys.keys.into_iter().map(Arc::new).collect())
    }
}

#[cfg(feature = "test-utils")]
pub(crate) struct CachedSigningKeysFixture {
    host: Arc<GlobalContext>,
    jwks: Box<Jwks>,
    signing: Arc<Jwk>,
}

#[cfg(feature = "test-utils")]
impl CachedSigningKeysFixture {
    pub(crate) fn new(now: Instant) -> Self {
        let policy = JwtClaimsPolicy {
            issuer: "issuer".into(),
            audience: "goose".into(),
            tenant_claim: "tenant".into(),
        };
        let host = GlobalContext::isolated().build();
        let verifier =
            JwtVerifier::oidc_for_host(Arc::clone(&host), policy, "http://127.0.0.1/keys").unwrap();
        let JwtKeys::Jwks(jwks) = verifier.keys else {
            unreachable!()
        };
        let signing = Arc::new(Jwk(serde_json::json!({"kid":"a","kty":"RSA","use":"sig"})));
        let encryption = Arc::new(Jwk(serde_json::json!({"kid":"a","kty":"RSA","use":"enc"})));
        {
            let mut cache = jwks.cache.write();
            cache.keys = vec![signing.clone(), encryption];
            cache.loaded = Some(now);
        }
        Self {
            host,
            jwks,
            signing,
        }
    }

    pub(crate) async fn lock_refresh(&self) -> asyncband::mutex::MutexGuard<'_, ()> {
        self.jwks.refresh.lock().await
    }

    pub(crate) async fn key_matches_signing(&self, kid: Option<&str>) -> bool {
        let key = self.jwks.key(&self.host, kid, "RS256").await.unwrap();
        Arc::ptr_eq(&key, &self.signing)
    }
}
