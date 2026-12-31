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

#[path = "common/scan_faults.rs"]
mod scan_faults;

use std::pin::Pin;
use std::sync::Arc;
use std::task::Context;
use std::task::Poll;

use futures_core::Stream;
use goose_io::Bytes;
use goose_io::IoError;
use goose_io::opendal_store::map_opendal_error;
use goose_ir::ErrorCode;
use opendal::Buffer;
use opendal::HttpBody;
use opendal::HttpTransport;
use opendal::HttpTransporter;
use opendal::OperationContext;
use opendal::Operator;
use opendal::raw::Layer;
use opendal::raw::Servicer;
use scan_faults::Fault;
use scan_faults::Store;

struct Body(Option<Buffer>);

impl Stream for Body {
    type Item = opendal::Result<Buffer>;

    fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(self.0.take().map(Ok))
    }
}

// Replay a local range in memory through OpenDAL's HTTP body length checks.
#[derive(Clone, Debug)]
struct Replay {
    bytes: Bytes,
    fault: Option<Fault>,
}

impl Layer for Replay {
    fn apply_context(&self, _: Servicer, inner: OperationContext) -> OperationContext {
        inner.with_http_transport(HttpTransporter::new(self.clone()))
    }
}

impl HttpTransport for Replay {
    async fn fetch(&self, _: http::Request<Buffer>) -> opendal::Result<http::Response<HttpBody>> {
        let bytes = match self.fault {
            Some(Fault::Transient) => {
                return Err(
                    opendal::Error::new(opendal::ErrorKind::Unexpected, "interrupted")
                        .set_temporary(),
                );
            }
            Some(Fault::Short) => self.bytes.slice(..1),
            None => self.bytes.clone(),
        };
        let len = self.bytes.len();
        Ok(http::Response::builder()
            .header("Content-Length", len)
            .body(HttpBody::new(Body(Some(bytes.into())), Some(len as u64)))
            .unwrap())
    }
}

async fn respond(key: &str, bytes: Bytes, fault: Option<Fault>) -> exn::Result<Bytes, IoError> {
    let op = Operator::new(opendal::services::Http::default().endpoint("https://fixture.invalid"))
        .unwrap()
        .layer(Replay { bytes, fault });
    op.read("range")
        .await
        .map(|b| b.to_bytes())
        .map_err(|e| map_opendal_error(e, "read", key))
}

#[test]
fn scan_recovers_after_interrupted_response() {
    for fault in [Fault::Transient, Fault::Short] {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(Store::default());
        for source in scan_faults::sources(dir.path(), store.clone()) {
            let scan = || -> exn::Result<usize, IoError> {
                let (morsels, _) = source.plan_morsels(goose_vector::ScanPlanRequest::new(
                    None,
                    &[],
                    scan_faults::ROWS,
                ))?;
                let mut rows = 0;
                source.arm_morsels(&morsels);
                for m in &morsels {
                    for batch in source.read_morsel(m, 1024)? {
                        rows += batch.active_rows();
                    }
                }
                Ok(rows)
            };
            *store.trigger.lock() = Some(fault);
            let err = scan().unwrap_err();
            assert!(store.trigger.lock().is_none(), "{} {err:?}", source.name());
            assert_eq!(err.code, ErrorCode::Transport, "{} {err:?}", source.name());
            assert_eq!(scan().unwrap(), scan_faults::ROWS);
        }
    }
}
