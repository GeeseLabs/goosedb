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

use aws_lc_rs::hmac;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
use goose_io::auth::*;
use goose_ir::GlobalContext;
use serde_json::Value;

#[test]
fn scoped_static_credentials_and_dev_entropy() {
    let mut tokens = StaticTokens::default();
    let key = generate_dev_token().unwrap();
    assert_eq!(B64.decode(&key).unwrap().len(), 32);
    assert_ne!(generate_dev_token().unwrap(), key);
    for _ in 0..256 {
        let candidate = generate_dev_token().unwrap();
        assert!(
            candidate.as_bytes()[0].is_ascii_alphanumeric(),
            "dev token must not start with punctuation: {candidate}"
        );
        assert_eq!(B64.decode(&candidate).unwrap().len(), 32);
    }
    let principal = Principal::operator();
    tokens.add(&key, principal.clone()).unwrap();
    assert!(tokens.add(&key, principal.clone()).is_err());
    assert_eq!(tokens.verify(&key), Some(principal));
    assert!(tokens.verify("unregistered").is_none());
}

#[tokio::test]
async fn signed_claims_validate_time_audience_issuer_and_scope() {
    let policy = JwtClaimsPolicy {
        issuer: "issuer".into(),
        audience: "goose".into(),
        tenant_claim: "organization".into(),
    };
    let secret = [17; 32];
    let verifier = JwtVerifier::hmac(policy, &secret).unwrap();
    let key = hmac::Key::new(hmac::HMAC_SHA256, &secret);
    let now = 1_700_000_000_u64;
    let clock = GlobalContext::isolated()
        .unix_micros((now * 1_000_000) as i64)
        .build();
    let _clock = clock.enter();
    let claims = serde_json::json!({"iss":"issuer","aud":["goose"],"exp":now+300,"sub":"reader","organization":"alpha","scp":["query:read"],"quota":{"max_scan":"100B","max_memory":"512MiB","max_timeout":"30s"}});
    let sign = |claims: &Value| {
        let data = format!(
            "{}.{}",
            B64.encode(br#"{"alg":"HS256"}"#),
            B64.encode(claims.to_string())
        );
        format!(
            "{data}.{}",
            B64.encode(hmac::sign(&key, data.as_bytes()).as_ref())
        )
    };
    let p = verifier.verify(&sign(&claims)).await.unwrap();
    assert_eq!((p.subject.as_str(), p.tenant.as_str()), ("reader", "alpha"));
    assert_eq!(p.quota.max_scan_bytes, Some(100));
    assert_eq!(p.scopes, ["query:read".to_string()].into());
    let mut all = claims.clone();
    all["scope"] = Value::from("query:maintain query:write workspace:override notebook:read");
    all["scp"] = serde_json::json!([
        "query:read",
        "notebook:write",
        "metrics:read",
        "cluster:admin"
    ]);
    assert_eq!(
        verifier.verify(&sign(&all)).await.unwrap().scopes,
        Principal::operator().scopes
    );
    for (field, value) in [
        ("aud", Value::from("other")),
        ("exp", Value::from(now - 61)),
        ("nbf", Value::from(now + 61)),
        ("iss", Value::from("other")),
    ] {
        let mut different = claims.clone();
        different[field] = value;
        assert!(verifier.verify(&sign(&different)).await.is_none());
    }
}
#[tokio::test]
async fn cached_signing_keys_remain_available_during_refresh() {
    let fixture =
        goose_io::test_utils::auth::CachedSigningKeysFixture::new(fastant::Instant::now());
    let _refresh = fixture.lock_refresh().await;
    for kid in [Some("a"), None] {
        let matched = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            fixture.key_matches_signing(kid),
        )
        .await
        .unwrap();
        assert!(matched);
    }
}

#[test]
fn invalid_static_credentials_and_policy_are_rejected_without_echo() {
    let mut table = StaticTokens::default();
    let p = Principal::operator();
    for s in ["", " ", "test bad", "é"] {
        assert!(table.add(s, p.clone()).is_err());
        assert!(table.verify(s).is_none());
    }
    assert!(table.add_digest(token_digest(""), p).is_err());
    let invalid = JwtClaimsPolicy {
        issuer: "".into(),
        audience: "goose".into(),
        tenant_claim: "tenant".into(),
    };
    assert!(JwtVerifier::hmac(invalid, &[0; 32]).is_err());
}

#[test]
fn caller_identity_fingerprint_distinguishes_tokens_and_keeps_debug_redacted() {
    let a = goose_io::test_utils::auth::caller_identity("ann", "jwt-token-a", 4_000_000_000);
    let a_same = goose_io::test_utils::auth::caller_identity("ann", "jwt-token-a", 4_000_000_000);
    let b = goose_io::test_utils::auth::caller_identity("ann", "jwt-token-b", 4_000_000_000);
    let a_exp = goose_io::test_utils::auth::caller_identity("ann", "jwt-token-a", 4_000_000_060);

    assert_eq!(format!("{a:?}"), "CallerIdentity([redacted])");
    assert_eq!(a.cache_fingerprint(), a_same.cache_fingerprint());
    assert_ne!(a.cache_fingerprint(), b.cache_fingerprint());
    assert_ne!(a.cache_fingerprint(), a_exp.cache_fingerprint());
}
