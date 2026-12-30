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

//! Remote object-storage spill upload/read/delete traits and OpenDAL transport implementation.

use std::sync::Arc;

use bytes::Bytes;
use goose_ir::ErrorCode;
use goose_ir::GlobalContext;
use goose_vector::QueryDeadline;

use crate::IoError;
use crate::ObjectStore;
use crate::credentials::StorageCredentials;
use crate::opendal_store::OpenDalObjectStore;

pub(crate) const CLEANUP_DEADLINE_MS: u64 = 10_000;
const ABORT_DEADLINE_MS: u64 = 5_000;

pub(crate) fn on_io_thread() -> bool {
    crate::global::is_io_runtime_thread()
}

/// Streaming upload handle for one immutable remote spill segment object.
pub trait RemoteSpillUpload: Send {
    fn write_part(&mut self, bytes: Bytes) -> exn::Result<(), IoError>;
    fn complete(self: Box<Self>) -> exn::Result<(), IoError>;
    fn abort(self: Box<Self>);
}

/// Abstract remote object-storage backend used by
/// [`ObjectStoreSpillRuntime`](crate::spill::object::ObjectStoreSpillRuntime).
///
/// Production uses [`OpenDalSpillBackend`]; deterministic fault-injection tests can supply
/// an in-memory implementation.
pub trait RemoteSpillBackend: Send + Sync {
    fn start_upload(
        &self,
        key: &str,
        part_bytes: usize,
    ) -> exn::Result<Box<dyn RemoteSpillUpload>, IoError>;

    fn read_range(&self, key: &str, offset: u64, len: usize) -> exn::Result<Bytes, IoError>;

    fn delete_object(&self, key: &str) -> exn::Result<(), IoError>;
}

/// OpenDAL-backed [`RemoteSpillBackend`] supporting S3, GCS, Azure Blob, and `file://` stores.
pub struct OpenDalSpillBackend {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    store: Arc<OpenDalObjectStore>,
}

impl OpenDalSpillBackend {
    pub fn open(root_uri: &str, credentials: StorageCredentials) -> exn::Result<Self, IoError> {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::open_for_host(host, io, root_uri, credentials)
    }

    pub fn open_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        root_uri: &str,
        credentials: StorageCredentials,
    ) -> exn::Result<Self, IoError> {
        let store = {
            let _entered = host.enter();
            OpenDalObjectStore::from_uri(root_uri, credentials)?
                .with_metrics(io.shuffle_metrics.clone())
        };
        Ok(Self {
            host,
            io,
            store: Arc::new(store),
        })
    }

    pub fn from_store(store: Arc<OpenDalObjectStore>) -> Self {
        let (host, io) = crate::object_store::ambient_host_and_io();
        Self::from_store_for_host(host, io, store)
    }

    pub fn from_store_for_host(
        host: Arc<GlobalContext>,
        io: Arc<crate::IoGlobalContext>,
        store: Arc<OpenDalObjectStore>,
    ) -> Self {
        Self { host, io, store }
    }
}

struct OpenDalSpillUpload {
    host: Arc<GlobalContext>,
    io: Arc<crate::IoGlobalContext>,
    key: String,
    writer: Option<opendal::Writer>,
}

async fn while_uploading<T>(
    upload: impl Future<Output = exn::Result<T, IoError>>,
) -> exn::Result<T, IoError> {
    let request = crate::object_store::IoRequestContext::for_poll().await;
    let scans = &request.budget;
    let bounded = crate::object_store::before_deadline(request.deadline, upload);
    let Some(flag) = scans.read_cancellation() else {
        return bounded.await;
    };
    tokio::select! {
        biased;
        () = crate::object_store::wait_for_cancellation(flag) =>
            Err(IoError::new(ErrorCode::Cancelled, "Remote spill upload cancelled").into()),
        result = bounded => result,
    }
}

impl RemoteSpillUpload for OpenDalSpillUpload {
    fn write_part(&mut self, bytes: Bytes) -> exn::Result<(), IoError> {
        let Some(mut writer) = self.writer.take() else {
            exn::bail!(IoError::internal("Remote spill upload already closed"));
        };
        let key = self.key.clone();
        let (writer, res) =
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                let res = while_uploading(async {
                    writer.write(bytes).await.map_err(|e| {
                        crate::opendal_store::map_opendal_error(e, "write remote spill part", &key)
                    })
                })
                .await;
                (writer, res)
            });
        self.writer = Some(writer);
        res
    }

    fn complete(mut self: Box<Self>) -> exn::Result<(), IoError> {
        let Some(mut writer) = self.writer.take() else {
            exn::bail!(IoError::internal("Remote spill upload already closed"));
        };
        let key = self.key.clone();
        let (writer, result) =
            crate::object_store::run_io_for_host(&self.host, &self.io, async move {
                let result = while_uploading(async {
                    writer
                        .close()
                        .await
                        .map_err(|e| {
                            crate::opendal_store::map_opendal_error(
                                e,
                                "complete remote spill upload",
                                &key,
                            )
                        })
                        .map(|_| ())
                })
                .await;
                (writer, result)
            });
        if result.is_err() {
            self.writer = Some(writer);
        }
        result
    }

    fn abort(self: Box<Self>) {
        drop(self);
    }
}

impl Drop for OpenDalSpillUpload {
    fn drop(&mut self) {
        let Some(mut writer) = self.writer.take() else {
            return;
        };
        let host = Arc::clone(&self.host);
        let io = Arc::clone(&self.io);
        if on_io_thread() {
            let _entered = host.enter();
            io.defer_segment_abort(writer, None);
            return;
        }
        let io_for_abort = Arc::clone(&io);
        crate::object_store::run_cleanup_io_for_host(
            &host,
            &io,
            goose_ir::TenantTag::default(),
            async move {
                let deadline = QueryDeadline::after_ms(Some(ABORT_DEADLINE_MS));
                if let Err(error) = crate::object_store::before_deadline(deadline, async {
                    writer
                        .abort()
                        .await
                        .map_err(|e| IoError::transport(e.to_string()).into())
                })
                .await
                {
                    log::warn!("Remote spill abort deferred: {}", error.code);
                    io_for_abort.defer_segment_abort(writer, None);
                }
            },
        );
    }
}

impl RemoteSpillBackend for OpenDalSpillBackend {
    fn start_upload(
        &self,
        key: &str,
        part_bytes: usize,
    ) -> exn::Result<Box<dyn RemoteSpillUpload>, IoError> {
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        let writer = crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            while_uploading(store.segment_writer(&key_owned, part_bytes.max(1), 1)).await
        })?;
        Ok(Box::new(OpenDalSpillUpload {
            host: Arc::clone(&self.host),
            io: Arc::clone(&self.io),
            key: key.to_owned(),
            writer: Some(writer),
        }))
    }

    fn read_range(&self, key: &str, offset: u64, len: usize) -> exn::Result<Bytes, IoError> {
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            store.get_range(&key_owned, offset, len).await
        })
    }

    fn delete_object(&self, key: &str) -> exn::Result<(), IoError> {
        if on_io_thread() {
            // A synchronous delete cannot wait on its own executor.
            exn::bail!(IoError::transport(
                "Remote spill deletion requires a cleanup worker"
            ));
        }
        let store = Arc::clone(&self.store);
        let key_owned = key.to_owned();
        let deadline = {
            let _entered = self.host.enter();
            QueryDeadline::after_ms(Some(CLEANUP_DEADLINE_MS))
        }
        .earliest(QueryDeadline::current());
        crate::object_store::run_io_for_host(&self.host, &self.io, async move {
            crate::object_store::scope_request(
                goose_vector::ScanByteBudget::default(),
                deadline,
                crate::object_store::before_deadline(deadline, store.delete_object(&key_owned)),
            )
            .await
        })
    }
}
