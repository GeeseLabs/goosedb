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

//! Offline short-lived role used by the SQL integration test.
use std::future::Future;
use std::future::IntoFuture;
use std::future::poll_fn;
use std::sync::Arc;
use std::sync::atomic::AtomicI64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::task::Poll;

use bytes::Bytes;
use reqsign_core::Context;
use reqsign_core::HttpSend;
use reqsign_core::StaticEnv;

use crate::IoError;
use crate::aws_credentials::chain::Chain;
use crate::aws_credentials::chain::Contexts;
use crate::aws_credentials::chain::Resolver;
use crate::aws_credentials::chain::Source;
use crate::object_store::BoxFuture;
use crate::object_store::ObjectStore;

const LIFETIME_MS: i64 = 900_000;
const QUEUED_MS: i64 = LIFETIME_MS + 1;

#[derive(Debug, Default)]
struct Clock {
    elapsed: AtomicI64,
    issued: AtomicUsize,
    expires: AtomicI64,
    received: AtomicUsize,
}
impl HttpSend for ArcClock {
    async fn http_send(
        &self,
        req: http::Request<Bytes>,
    ) -> reqsign_core::Result<http::Response<Bytes>> {
        assert_eq!(req.uri().host(), Some("169.254.170.2"));
        let now = self.0.elapsed.load(Ordering::SeqCst);
        self.0.expires.store(now + LIFETIME_MS, Ordering::SeqCst);
        let expiration = jiff::Timestamp::from_millisecond(now + LIFETIME_MS)
            .unwrap()
            .to_string();
        let generation = self.0.issued.fetch_add(1, Ordering::SeqCst) + 1;
        let body = serde_json::json!({"AccessKeyId":format!("fixture-{generation}"),"SecretAccessKey":"fixture","Token":format!("session-{generation}"),"Expiration":expiration});
        Ok(http::Response::new(Bytes::from(body.to_string())))
    }
}
#[derive(Debug, Clone)]
struct ArcClock(Arc<Clock>);

struct Receiver {
    clock: Arc<Clock>,
    data: Bytes,
}
impl opendal::HttpTransport for Receiver {
    async fn fetch(
        &self,
        req: http::Request<opendal::Buffer>,
    ) -> opendal::Result<http::Response<opendal::HttpBody>> {
        let generation = self.clock.issued.load(Ordering::SeqCst);
        let auth = req.headers()["authorization"].to_str().unwrap();
        assert!(auth.contains(&format!("Credential=fixture-{generation}/")));
        assert_eq!(
            req.headers()["x-amz-security-token"].to_str().unwrap(),
            format!("session-{generation}")
        );
        assert!(
            self.clock.elapsed.load(Ordering::SeqCst) < self.clock.expires.load(Ordering::SeqCst),
            "signed before admission with expired credentials"
        );
        self.clock.received.store(generation, Ordering::SeqCst);
        let mut response = http::Response::builder();
        let data = if let Some(range) = req.headers().get("range") {
            let (lo, hi) = range
                .to_str()
                .unwrap()
                .strip_prefix("bytes=")
                .unwrap()
                .split_once('-')
                .unwrap();
            let lo = lo.parse::<usize>().unwrap();
            let hi = if hi.is_empty() {
                self.data.len() - 1
            } else {
                hi.parse().unwrap()
            };
            response = response.status(206).header(
                "Content-Range",
                format!("bytes {lo}-{hi}/{}", self.data.len()),
            );
            self.data.slice(lo..=hi)
        } else {
            self.data.clone()
        };
        let len = data.len();
        Ok(response
            .header("Content-Length", len)
            .body(opendal::HttpBody::new(
                crate::aws_credentials::transport::SavedBody(Some(data.into())),
                Some(len as u64),
            ))
            .unwrap())
    }
}

pub struct RotatingStore {
    len: u64,
    clock: Arc<Clock>,
    operator: opendal::Operator,
    slots: Arc<asyncband::semaphore::Semaphore>,
    serial: asyncband::mutex::Mutex<()>,
}
impl RotatingStore {
    pub fn new(data: Vec<u8>) -> Self {
        Self::for_host(&crate::object_store::default_host(), data)
    }

    pub fn for_host(host: &goose_ir::GlobalContext, data: Vec<u8>) -> Self {
        // reqsign also validates the lease against its signing wall clock.
        let clock = Arc::new(Clock {
            elapsed: AtomicI64::new(host.now_unix_millis()),
            ..Clock::default()
        });
        let ctx = Context::new()
            .with_http_send(ArcClock(clock.clone()))
            .with_env(StaticEnv {
                envs: [(
                    "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI".into(),
                    "/fixture".into(),
                )]
                .into(),
                home_dir: None,
            });
        let resolver = Resolver::new(
            Chain {
                sources: vec![Source::Container],
                profile: None,
                region: "us-east-1".into(),
                regional_sts: true,
                role: None,
                refresh_before_ms: 300_000,
            },
            Contexts {
                sts: Context::new(),
                imds: Context::new(),
                aliyun_ecs: Context::new(),
                container: ctx,
            },
            goose_ir::GlobalContext::isolated().build(),
        );
        let time = clock.clone();
        let resolver = Arc::new(resolver.with_clock(move || time.elapsed.load(Ordering::SeqCst)));
        let operator = opendal::Operator::new(
            opendal::services::S3::default()
                .region("us-east-1")
                .bucket("fixture")
                .disable_config_load()
                .disable_ec2_metadata()
                .skip_signature(),
        )
        .unwrap();
        let len = data.len() as u64;
        let receiver = Receiver {
            clock: clock.clone(),
            data: data.into(),
        };
        let ctx = operator
            .context()
            .with_http_transport(opendal::HttpTransporter::new(receiver));
        let slots = Arc::new(asyncband::semaphore::Semaphore::new(1));
        let mut store = crate::OpenDalObjectStore::new();
        store.slots = slots.clone();
        let operator = store.scheduled_operator(
            Arc::new(crate::object_store::IoRequestContext::capture()),
            operator.with_context(ctx),
            "s3://fixture",
            None,
            None,
            Some(&resolver),
        );
        Self {
            len,
            clock,
            operator,
            slots,
            serial: Default::default(),
        }
    }
    pub fn issued(&self) -> usize {
        self.clock.received.load(Ordering::SeqCst)
    }
    pub fn elapsed_ms(&self) -> i64 {
        self.clock.elapsed.load(Ordering::SeqCst)
    }
}
impl ObjectStore for RotatingStore {
    fn file_len<'a>(&'a self, _: &'a str) -> BoxFuture<'a, exn::Result<u64, IoError>> {
        Box::pin(async { Ok(self.len) })
    }
    fn get_range<'a>(
        &'a self,
        key: &'a str,
        start: u64,
        len: usize,
    ) -> BoxFuture<'a, exn::Result<Bytes, IoError>> {
        Box::pin(async move {
            let _serial = self.serial.lock().await;
            let occupied = self.slots.acquire(1).await;
            let mut request = std::pin::pin!(
                self.operator
                    .read_with(key)
                    .range(start..start + len as u64)
                    .into_future()
            );
            poll_fn(|cx| {
                assert!(
                    request.as_mut().poll(cx).is_pending(),
                    "request bypassed occupied send permit"
                );
                Poll::Ready(())
            })
            .await;
            self.clock.elapsed.fetch_add(QUEUED_MS, Ordering::SeqCst);
            drop(occupied);
            let data = request
                .await
                .map_err(|e| IoError::transport(format!("mock S3 range failed: {e}")))?;
            Ok(data.to_bytes())
        })
    }
}
