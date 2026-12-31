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

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

use bytes::Bytes;
use goose_io::test_utils::aws_credentials::*;
use goose_io::test_utils::credentials::StorageCredentialsTestExt;
use reqsign_core::Context;
use reqsign_core::Error;
use reqsign_core::FileRead;
use reqsign_core::HttpSend;
use reqsign_core::StaticEnv;

const EXPIRY: &str = "2100-01-01T00:00:00Z";

#[derive(Clone, Debug)]
struct Mock(Arc<AtomicUsize>);

impl FileRead for Mock {
    async fn file_read(&self, path: &str) -> reqsign_core::Result<Vec<u8>> {
        Ok(match path {
            "/jwt" => b"fixture-jwt".to_vec(),
            "/config" => b"[profile reader]\nrole_arn=arn:aws:iam::123456789012:role/reader\nsource_profile=base\nexternal_id=fixture-external\n".to_vec(),
            "/creds" => b"[base]\naws_access_key_id=profile-id\naws_secret_access_key=fixture-secret\n".to_vec(),
            _ => return Err(Error::config_invalid("unknown mock file")),
        })
    }
}
impl HttpSend for Mock {
    async fn http_send(
        &self,
        req: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        let call = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        let payload = match (req.uri().host(), req.uri().path()) {
            (Some("169.254.169.254"), "/latest/api/token") => {
                assert_eq!(req.method(), http::Method::PUT);
                "fixture-imds-session".into()
            }
            (Some("169.254.169.254"), "/latest/meta-data/iam/security-credentials/") => {
                assert_eq!(
                    req.headers()["x-aws-ec2-metadata-token"],
                    "fixture-imds-session"
                );
                "reader".into()
            }
            (Some("169.254.169.254"), "/latest/meta-data/iam/security-credentials/reader")
            | (Some("169.254.170.23"), "/credentials") => {
                if req.uri().host() == Some("169.254.170.23") {
                    assert_eq!(req.headers()["authorization"], "fixture-jwt");
                }
                format!(
                    r#"{{"Code":"Success","AccessKeyId":"node-id","SecretAccessKey":"fixture","Token":"session","Expiration":"{EXPIRY}"}}"#
                )
            }
            (Some("100.100.100.200"), "/latest/api/token") => {
                assert_eq!(req.method(), http::Method::PUT);
                "fixture-token".into()
            }
            (Some("100.100.100.200"), path) => {
                assert_eq!(
                    req.headers()["x-aliyun-ecs-metadata-token"],
                    "fixture-token"
                );
                match path {
                    "/latest/meta-data/ram/security-credentials/" => "reader".into(),
                    "/latest/meta-data/ram/security-credentials/reader" => format!(
                        r#"{{"Code":"Success","AccessKeyId":"ram-id","AccessKeySecret":"fixture","SecurityToken":"session-{call}","Expiration":"{EXPIRY}"}}"#
                    ),
                    _ => panic!("unexpected metadata path"),
                }
            }
            (Some("sts.us-east-1.amazonaws.com"), "/") => {
                let action = if req.method() == http::Method::POST {
                    assert!(req.body().windows(11).any(|v| v == b"fixture-jwt"));
                    "AssumeRoleWithWebIdentity"
                } else {
                    assert!(req.headers().contains_key("authorization"));
                    assert!(
                        req.uri()
                            .query()
                            .unwrap()
                            .contains("ExternalId=fixture-external")
                    );
                    "AssumeRole"
                };
                format!(
                    "<{action}Response><{action}Result><Credentials><AccessKeyId>FIXTURESTSACCESS0001</AccessKeyId><SecretAccessKey>fixture-secret</SecretAccessKey><SessionToken>session</SessionToken><Expiration>{EXPIRY}</Expiration></Credentials></{action}Result></{action}Response>"
                )
            }
            _ => panic!("unexpected identity endpoint in mock"),
        };
        Ok(http::Response::new(Bytes::from(payload)))
    }
}

fn fixture(sources: &[Source]) -> (Resolver, Arc<AtomicUsize>) {
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Mock(calls.clone());
    let ctx = Context::new()
        .with_env(StaticEnv {
            home_dir: None,
            envs: [
                ("AWS_ACCESS_KEY_ID", "env-id"),
                ("AWS_SECRET_ACCESS_KEY", "fixture-secret"),
                ("AWS_PROFILE", "reader"),
                ("AWS_CONFIG_FILE", "/config"),
                ("AWS_SHARED_CREDENTIALS_FILE", "/creds"),
                ("AWS_WEB_IDENTITY_TOKEN_FILE", "/jwt"),
                ("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/reader"),
                (
                    "AWS_CONTAINER_CREDENTIALS_FULL_URI",
                    "http://169.254.170.23/credentials",
                ),
                ("AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "/jwt"),
            ]
            .into_iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect(),
        })
        .with_file_read(mock.clone())
        .with_http_send(mock);
    let resolver = Resolver::new(
        Chain {
            sources: sources.to_vec(),
            region: "us-east-1".into(),
            regional_sts: true,
            profile: None,
            role: None,
            refresh_before_ms: 300000,
        },
        Contexts {
            sts: ctx.clone(),
            container: ctx.clone(),
            aliyun_ecs: ctx.clone(),
            imds: ctx,
        },
        goose_ir::GlobalContext::isolated().build(),
    );
    (resolver, calls)
}

#[tokio::test]
async fn configured_source_errors_stop_before_next_provider() {
    for (source, key, value) in [
        (Source::Env, "AWS_ACCESS_KEY_ID", "fixture"),
        (Source::Env, "AWS_SESSION_TOKEN", "fixture"),
        (Source::Profile, "AWS_CONFIG_FILE", "/unreadable"),
    ] {
        let (mut resolver, calls) = fixture(&[source, Source::Container]);
        resolver.ctx.sts = Context::new().with_env(StaticEnv {
            home_dir: None,
            envs: [(key.into(), value.into())].into(),
        });
        assert!(resolver.get().await.is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn explicit_order_uses_only_selected_source() {
    for (sources, key, count) in [
        (vec![Source::Env, Source::Imds], "env-id", 0),
        (vec![Source::Imds, Source::Env], "node-id", 3),
        (vec![Source::AliyunEcs], "ram-id", 3),
        (vec![Source::Container], "node-id", 1),
        (vec![Source::WebIdentity], "FIXTURESTSACCESS0001", 1),
        (vec![Source::Profile], "FIXTURESTSACCESS0001", 1),
    ] {
        let (resolver, calls) = fixture(&sources);
        assert_eq!(resolver.get().await.unwrap().value.access_key_id, key);
        assert_eq!(calls.load(Ordering::SeqCst), count);
    }
}

#[tokio::test]
async fn concurrent_readers_share_refresh_and_late_rejection_cannot_bust_new_lease() {
    let (resolver, calls) = fixture(&[Source::WebIdentity]);
    let resolver = Arc::new(resolver);
    let mut readers = tokio::task::JoinSet::new();
    for _ in 0..16 {
        let r = resolver.clone();
        readers.spawn(async move { r.get().await.unwrap().generation });
    }
    while let Some(generation) = readers.join_next().await {
        assert_eq!(generation.unwrap(), 1);
    }
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    resolver.invalidate(1).await;
    assert_eq!(resolver.get().await.unwrap().generation, 2);
    resolver.invalidate(1).await;
    assert_eq!(resolver.get().await.unwrap().generation, 2);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn aliyun_ecs_refreshes_the_session_before_expiry() {
    let (resolver, calls) = fixture(&[Source::AliyunEcs]);
    let hard = EXPIRY
        .parse::<reqsign_core::time::Timestamp>()
        .unwrap()
        .as_second()
        * 1000;
    let first = resolver.get_with_clock(|| hard - 900_000).await.unwrap();
    assert_eq!(first.value.session_token.as_deref(), Some("session-3"));
    let next = resolver.get_with_clock(|| hard - 300_000).await.unwrap();
    assert_eq!(next.value.session_token.as_deref(), Some("session-6"));
    assert_eq!(calls.load(Ordering::SeqCst), 6);
}

#[test]
fn metadata_transports_are_disjoint_and_do_not_follow_url_overrides() {
    let imds = "http://169.254.169.254/latest/api/token".parse().unwrap();
    assert!(Target::Imds.permits(&http::Method::PUT, &imds));
    assert!(!Target::Container.permits(&http::Method::GET, &imds));
    for uri in [
        "http://example.org/token",
        "https://sts.example.org/",
        "http://169.254.170.23:8000/a",
        "http://169.254.170.23@other.test/a",
    ] {
        let uri = uri.parse().unwrap();
        assert!(!Target::Container.permits(&http::Method::GET, &uri));
        assert!(!Target::Sts.permits(&http::Method::POST, &uri));
    }
}

#[tokio::test]
async fn proactive_refresh_falls_back_only_until_hard_expiry() {
    let (mut resolver, calls) = fixture(&[Source::Container]);
    let hard = EXPIRY
        .parse::<reqsign_core::time::Timestamp>()
        .unwrap()
        .as_second()
        * 1000;
    let first = resolver.get_with_clock(|| hard - 900_000).await.unwrap();
    assert_eq!(first.generation, 1);
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 300_001)
            .await
            .unwrap()
            .generation,
        1
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 300_000)
            .await
            .unwrap()
            .generation,
        2
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    resolver.ctx.container = Context::new();
    assert_eq!(
        resolver
            .get_with_clock(|| hard - 1)
            .await
            .unwrap()
            .generation,
        2
    );
    assert!(resolver.get_with_clock(|| hard).await.is_err());
}

#[tokio::test]
async fn s3_replays_once_only_on_explicit_expiration() {
    use goose_io::test_utils::aws_credentials::transport::WorkloadTransport;
    use http::Request;
    use http::Response;
    use http::StatusCode;
    use opendal::Buffer;
    use opendal::HttpBody;
    use opendal::HttpTransport;
    use opendal::HttpTransporter;
    struct Endpoint {
        code: StatusCode,
        xml: &'static str,
        calls: Arc<AtomicUsize>,
    }
    impl HttpTransport for Endpoint {
        async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
            assert!(req.headers().contains_key("authorization"));
            assert_eq!(req.body().to_bytes().as_ref(), b"test content");
            self.calls.fetch_add(1, Ordering::SeqCst);
            let body = Buffer::from(self.xml.as_bytes());
            Ok(Response::builder()
                .status(self.code)
                .body(HttpBody::new(
                    goose_io::test_utils::aws_credentials::transport::SavedBody(Some(body)),
                    Some(self.xml.len() as u64),
                ))
                .unwrap())
        }
    }
    let expired = "<Error><Code>ExpiredToken</Code></Error>";
    for (code, xml, attempts) in [
        (StatusCode::UNAUTHORIZED, "", 2),
        (StatusCode::BAD_REQUEST, expired, 2),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>TokenRefreshRequired</Code></Error>",
            2,
        ),
        (
            StatusCode::BAD_REQUEST,
            r#"{"__type":"com.amazon.coral#TokenRefreshRequired"}"#,
            2,
        ),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>InvalidArgument</Code></Error>",
            1,
        ),
        (
            StatusCode::BAD_REQUEST,
            "<Error><Code>InvalidToken</Code></Error>",
            1,
        ),
        (StatusCode::FORBIDDEN, expired, 2),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>InvalidToken</Code></Error>",
            2,
        ),
        (
            StatusCode::FORBIDDEN,
            "<?xml version=\"1.0\"?><Error><Code>RequestExpired</Code></Error>",
            2,
        ),
        (StatusCode::FORBIDDEN, r#"{"code":"ExpiredToken"}"#, 2),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>AccessDenied</Code></Error>",
            1,
        ),
        (
            StatusCode::FORBIDDEN,
            "<Error><Code>SignatureDoesNotMatch</Code></Error>",
            1,
        ),
        (StatusCode::FORBIDDEN, "", 1),
    ] {
        let calls = Arc::new(AtomicUsize::new(0));
        let (resolver, identity_calls) = fixture(&[Source::Container]);
        let resolver = Arc::new(resolver);
        let wire = goose_io::test_utils::aws_credentials::transport::SigningTransport {
            resolver: resolver.clone(),
            inner: HttpTransporter::new(Endpoint {
                code,
                xml,
                calls: calls.clone(),
            }),
        };
        let transport = WorkloadTransport {
            resolver,
            inner: HttpTransporter::new(wire),
        };
        let req = Request::put("https://example.s3.us-east-1.amazonaws.com/object")
            .body(Buffer::from("test content".as_bytes()))
            .unwrap();
        let mut resp = transport.fetch(req).await.unwrap();
        assert_eq!(resp.status(), code);
        assert_eq!(
            resp.body_mut()
                .to_buffer()
                .await
                .unwrap()
                .to_bytes()
                .as_ref(),
            xml.as_bytes()
        );
        assert_eq!(calls.load(Ordering::SeqCst), attempts);
        assert_eq!(identity_calls.load(Ordering::SeqCst), attempts);
    }
}

#[tokio::test]
async fn resolver_cached_fast_path_and_invalidation() {
    use std::sync::atomic::AtomicI64;

    let now = Arc::new(AtomicI64::new(1_000));
    let (resolver, calls) = fixture(&[Source::Imds]);
    let clock = now.clone();
    let resolver = resolver.with_clock(move || clock.load(Ordering::SeqCst));

    assert!(resolver.try_get_cached().is_none());

    let first = resolver.get().await.unwrap();
    assert_eq!(first.generation, 1);
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    // Steady-state cached reads bypass the async refresh mutex completely.
    let held = resolver.state.lock().await;
    let cached = resolver.try_get_cached().expect("fresh cached lease");
    assert_eq!(cached.generation, first.generation);
    assert_eq!(cached.value.access_key_id, first.value.access_key_id);
    // `get()` also hits the read-lock fast path without contending on `state`.
    let via_get = tokio::time::timeout(std::time::Duration::from_millis(200), resolver.get())
        .await
        .expect("fresh get() should not block on async mutex")
        .unwrap();
    assert_eq!(via_get.generation, first.generation);
    drop(held);

    // Past the refresh window, `try_get_cached()` returns None so refresh runs.
    let exp = expiry(&first.value);
    now.store(exp - 1, Ordering::SeqCst);
    assert!(resolver.try_get_cached().is_none());
    let second = resolver.get().await.unwrap();
    assert_eq!(second.generation, 2);

    // Stale generation invalidation must not clear the newer cached lease.
    now.store(1_000, Ordering::SeqCst);
    resolver.invalidate(first.generation).await;
    assert_eq!(
        resolver.try_get_cached().map(|l| l.generation),
        Some(second.generation)
    );

    // Current generation invalidation clears the cached lease.
    resolver.invalidate(second.generation).await;
    assert!(resolver.try_get_cached().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn join_all_concurrent_lookup_and_signing_does_not_self_deadlock() {
    use std::time::Duration;

    use goose_io::OpenDalObjectStore;
    use goose_io::credentials::StorageCredentials;
    use goose_io::object_store::BoxFuture;
    use goose_io::object_store::ObjectStore;
    use goose_io::test_utils::object_store::JoinAllResults;

    let (resolver, _) = fixture(&[Source::Imds]);
    let resolver = Arc::new(resolver);
    let mut props = std::collections::HashMap::new();
    props.insert("s3.region".into(), "us-east-1".into());
    let base = StorageCredentials::from_properties("s3://fixture-bucket/", props).unwrap();
    let creds = base.with_aws_workload(resolver.clone()).unwrap();
    let store = OpenDalObjectStore::with_credentials(creds.clone());

    // Force the refresh path by invalidating the current lease while holding `resolver.state`
    // in another task. Previously, polling `resolver.get().await` (Slot 0) followed by
    // synchronous `block_on_io(provider.0.get())` (Slot 1) inside one `JoinAllResults::poll`
    // permanently self-deadlocked on `resolver.state`'s FIFO semaphore.
    let generation = resolver.get().await.unwrap().generation;
    resolver.invalidate(generation).await;

    let locked = Arc::new(asyncband::event::ManualResetEvent::new());
    let holder = {
        let resolver = resolver.clone();
        let locked = locked.clone();
        tokio::spawn(async move {
            let _held = resolver.state.lock().await;
            locked.set();
            tokio::time::sleep(Duration::from_millis(30)).await;
        })
    };
    locked.wait().await;

    let f0: BoxFuture<'_, exn::Result<u64, goose_io::IoError>> = Box::pin(async {
        let lease = resolver
            .get()
            .await
            .map_err(|_| goose_io::IoError::auth_required("resolver failed"))?;
        Ok(lease.generation)
    });
    let f1: BoxFuture<'_, exn::Result<u64, goose_io::IoError>> = Box::pin(async {
        let ns = store
            .authorized_cache_namespace_async("s3://fixture-bucket/data/part_000.parquet")
            .await?;
        assert!(ns.is_some());
        store
            .authorize_read_async("s3://fixture-bucket/data/part_000.parquet")
            .await?;
        let entry = creds
            .lookup_enclosing_async("s3://fixture-bucket/data/part_000.parquet")
            .await?;
        assert!(entry.is_some());
        Ok(2)
    });

    let out = tokio::time::timeout(Duration::from_secs(5), JoinAllResults::new(vec![f0, f1]))
        .await
        .expect("JoinAllResults must not self-deadlock on workload credential lookup")
        .unwrap();
    holder.await.unwrap();
    assert_eq!(out[1], 2);

    // Verify 128 concurrent async tasks on `goose-io` do not explode blocking threads via
    // `block_in_place` when checking credentials in steady state.
    let count_goose_io_threads = || -> usize {
        std::fs::read_dir("/proc/self/task")
            .map(|entries| {
                entries
                    .flatten()
                    .filter(|e| {
                        std::fs::read_to_string(e.path().join("comm"))
                            .is_ok_and(|c| c.trim() == "goose-io")
                    })
                    .count()
            })
            .unwrap_or(0)
    };
    // Warm the global `goose-io` runtime before sampling baseline worker threads.
    goose_io::test_utils::object_store::spawn_io(async {})
        .await
        .unwrap();
    let before = count_goose_io_threads();
    let mut handles = Vec::with_capacity(128);
    for i in 0..128 {
        let creds = creds.clone();
        let key = format!("s3://fixture-bucket/data/part_{i:03}.parquet");
        handles.push(goose_io::test_utils::object_store::spawn_io(async move {
            assert!(creds.lookup_enclosing_async(&key).await.unwrap().is_some());
            assert!(creds.lookup_enclosing(&key).unwrap().is_some());
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    let after = count_goose_io_threads();
    assert!(
        // Sibling tests can start blocking workers on this process-wide runtime.
        after <= before.saturating_add(4).max(32),
        "unexpected goose-io thread growth: before={before}, after={after}"
    );
}

#[tokio::test]
async fn aws_chain_compiles_dynamic_workload_with_imds_and_respects_isolation() {
    use goose_ir::ErrorCode;
    use goose_lakehouse::test_utils::secrets::SecretSpecTestExt;
    use goose_lakehouse::workspace::AuthSpec;
    use goose_lakehouse::workspace::TrustPosture;
    use goose_lakehouse::workspace::compile_auth;

    let auth = AuthSpec::AwsChain {
        internal: false,
        profile: None,
        region: Some("us-west-2".into()),
        endpoint: None,
        scope: Some("s3://lake/".into()),
    };

    // Untrusted posture still fails closed before building any workload secret.
    let denied = compile_auth("ec2", &auth, &TrustPosture::RemoteUntrusted).unwrap_err();
    assert_eq!(denied.code, ErrorCode::AccessDenied);

    // Hermetic host without static env or ~/.aws/credentials still compiles aws_chain
    // into a dynamic workload secret that includes EC2 IMDSv2 and WebIdentity/Container.
    let isolated = goose_ir::GlobalContext::isolated().build();
    let _guard = isolated.enter();
    let secret = compile_auth("ec2", &auth, &TrustPosture::TrustedHost)
        .unwrap()
        .expect("aws_chain produces an s3 workload secret");
    let chain = secret
        .aws_workload_chain()
        .expect("aws_chain must attach a dynamic workload chain");
    assert_eq!(
        chain.sources,
        vec![
            Source::Env,
            Source::WebIdentity,
            Source::Profile,
            Source::Container,
            Source::Imds,
        ]
    );
    assert_eq!(chain.region, "us-west-2");
    assert!(chain.regional_sts);
    assert_eq!(chain.refresh_before_ms, 300_000);

    // Under GlobalContext::isolated(), IMDS network probes stay disabled so tests fail
    // immediately without touching 169.254.169.254.
    let err = secret.storage_credentials("s3://lake/table").unwrap_err();
    assert_eq!(err.code, ErrorCode::AuthRequired);

    // Running the compiled chain with no static env/profile/container falls through to
    // EC2 IMDSv2 and resolves temporary instance-profile credentials cleanly.
    let calls = Arc::new(AtomicUsize::new(0));
    let mock = Mock(calls.clone());
    let empty_env_ctx = Context::new()
        .with_env(StaticEnv {
            home_dir: None,
            envs: Default::default(),
        })
        .with_file_read(mock.clone())
        .with_http_send(mock);
    let imds_resolver = Resolver::new(
        chain.clone(),
        Contexts {
            sts: empty_env_ctx.clone(),
            container: empty_env_ctx.clone(),
            aliyun_ecs: empty_env_ctx.clone(),
            imds: empty_env_ctx,
        },
        goose_ir::GlobalContext::isolated().build(),
    );
    let lease = imds_resolver.get().await.unwrap();
    assert_eq!(lease.value.access_key_id, "node-id");
    assert_eq!(lease.value.session_token.as_deref(), Some("session"));
    assert_eq!(calls.load(Ordering::SeqCst), 3);

    // Static environment credentials and region still work end-to-end with zero IMDS calls.
    drop(_guard);
    let env_host = goose_ir::GlobalContext::isolated()
        .env("AWS_ACCESS_KEY_ID", "env-ak")
        .env("AWS_SECRET_ACCESS_KEY", "env-sk")
        .env("AWS_REGION", "eu-central-1")
        .build();
    let _env_guard = env_host.enter();
    let env_auth = AuthSpec::AwsChain {
        internal: false,
        profile: None,
        region: None,
        endpoint: None,
        scope: Some("s3://lake/".into()),
    };
    let env_secret = compile_auth("env_chain", &env_auth, &TrustPosture::TrustedHost)
        .unwrap()
        .unwrap();
    assert_eq!(
        env_secret.aws_workload_chain().unwrap().region,
        "eu-central-1"
    );
    let creds = env_secret.storage_credentials("s3://lake/table").unwrap();
    let grant = creds.for_location_now("s3://lake/table").unwrap();
    assert_eq!(grant.config["s3.access-key-id"], "env-ak");
    assert_eq!(grant.config["s3.region"], "eu-central-1");

    // Profile region from ~/.aws/config is picked up even when no static keys exist in the file.
    drop(_env_guard);
    let profile_host = goose_ir::GlobalContext::isolated()
        .env("AWS_CONFIG_FILE", "/aws/config")
        .host_file("/aws/config", "[profile ops]\nregion = ap-northeast-1\n")
        .build();
    let _profile_guard = profile_host.enter();
    let profile_auth = AuthSpec::AwsChain {
        internal: false,
        profile: Some("ops".into()),
        region: None,
        endpoint: None,
        scope: None,
    };
    let profile_secret = compile_auth("ops_chain", &profile_auth, &TrustPosture::TrustedHost)
        .unwrap()
        .unwrap();
    let profile_chain = profile_secret.aws_workload_chain().unwrap();
    assert_eq!(profile_chain.region, "ap-northeast-1");
    assert_eq!(profile_chain.profile.as_deref(), Some("ops"));
}
