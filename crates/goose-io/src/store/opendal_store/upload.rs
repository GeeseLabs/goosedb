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

//! Bounded multipart object upload writer with abort-on-drop and deadline cleanup.

use std::io::BufWriter;
use std::io::Write;
use std::sync::Arc;

use crate::IoError;
use crate::io_channel::AsyncIoFutureSlot;
use crate::io_channel::PollAsyncSlot;

pub(crate) const PART_BYTES: usize = 8 << 20;
const OUTPUT_BUFFER: usize = 64 << 10;
pub(crate) const UPLOAD_CONCURRENCY: usize = 4;
/// In-flight parts, a pending part, the next input slice and the encoder buffer.
pub const UPLOAD_BYTES: usize = (UPLOAD_CONCURRENCY + 2) * PART_BYTES + OUTPUT_BUFFER;

pub fn reserve_upload(
    make: &goose_vector::SinkMemoryReservations,
) -> exn::Result<(goose_vector::SinkMemoryReservation, usize), IoError> {
    let mut charge = (make.create)();
    if make.target_work_bytes >= UPLOAD_BYTES {
        match charge(UPLOAD_BYTES) {
            Ok(()) => return Ok((charge, UPLOAD_CONCURRENCY)),
            Err(err) if err.code == goose_ir::ErrorCode::MemoryLimitExceeded => {}
            Err(err) => return Err(err),
        }
    }
    // A serial writer needs only a pending part and the incoming slice.
    charge(2 * PART_BYTES + OUTPUT_BUFFER)?;
    Ok((charge, 1))
}

/// Dropping an unfinished attempt aborts multipart uploads.
pub struct ObjectWriter {
    wait: Option<goose_vector::source::SinkIoWait>,
    _reservation: Option<goose_vector::SinkMemoryReservation>,
    store: Arc<crate::OpenDalObjectStore>,
    key: String,
    writer: Option<opendal::Writer>,
}

pub type Upload = BufWriter<ObjectWriter>;

/// During suspension the upload belongs to the async task. If a sibling
/// fails, the scheduler can retire this driver before it polls the result.
struct InFlight(Option<opendal::Writer>);

// The transport captured the query deadline at open time. Give DELETE
// its own bounded cleanup window even after that deadline has expired.
pub(crate) async fn abort_upload(mut writer: opendal::Writer) {
    let (host, io) = crate::object_store::IoRequestContext::for_poll()
        .await
        .resolved_host_and_io();
    let deadline = goose_vector::QueryDeadline::after_ms_for_host(&host, Some(15_000));
    let cleanup = crate::object_store::IoRequestContext {
        deadline,
        abort: true,
        ..crate::object_store::IoRequestContext::for_host(host, io)
    };
    let _ = cleanup
        .run(crate::object_store::before_deadline(deadline, async {
            Ok(writer.abort().await)
        }))
        .await;
}

impl Drop for InFlight {
    fn drop(&mut self) {
        if let Some(writer) = self.0.take() {
            drop(crate::object_store::spawn_io(abort_upload(writer)));
        }
    }
}

impl crate::OpenDalObjectStore {
    /// Stream a new object with the same bounded multipart buffer and abort guard as sinks.
    pub fn upload_from(
        self: &Arc<Self>,
        key: &str,
        mut input: impl std::io::Read,
    ) -> exn::Result<(), IoError> {
        let mut writer = ObjectWriter::open(self.clone(), key.to_owned(), true, None, None, None)?;
        std::io::copy(&mut input, &mut writer).map_err(upload_error)?;
        ObjectWriter::complete(&mut writer)?;
        Ok(())
    }

    pub fn discard_upload(self: &Arc<Self>, key: String) {
        let store = self.clone();
        drop(crate::object_store::spawn_io(async move {
            if let Err(e) = store.delete_object(&key).await {
                log::warn!("Cannot remove staged object: {e}");
            }
        }));
    }
}

impl ObjectWriter {
    pub fn open(
        store: Arc<crate::OpenDalObjectStore>,
        key: String,
        exclusive: bool,
        cancelled: Option<Arc<std::sync::atomic::AtomicBool>>,
        wait: Option<goose_vector::source::SinkIoWait>,
        reservation: Option<(goose_vector::SinkMemoryReservation, usize)>,
    ) -> exn::Result<Upload, IoError> {
        let (reservation, concurrency) = match reservation {
            Some((charge, depth)) => (Some(charge), depth),
            None => (None, UPLOAD_CONCURRENCY),
        };
        let st = store.clone();
        let uri = key.clone();
        let writer = wait_for_upload(wait, async move {
            st.staged_writer(&uri, PART_BYTES, concurrency, exclusive, cancelled)
                .await
        })?;
        Ok(Self::buffered(store, key, writer, wait, reservation))
    }

    pub(crate) fn buffered(
        store: Arc<crate::OpenDalObjectStore>,
        key: String,
        writer: opendal::Writer,
        wait: Option<goose_vector::source::SinkIoWait>,
        reservation: Option<goose_vector::SinkMemoryReservation>,
    ) -> Upload {
        BufWriter::with_capacity(
            OUTPUT_BUFFER,
            Self {
                store,
                key,
                writer: Some(writer),
                wait,
                _reservation: reservation,
            },
        )
    }

    pub fn complete(upload: &mut Upload) -> exn::Result<String, IoError> {
        upload.flush().map_err(upload_error)?;
        let inner = upload.get_mut();
        inner.send(None)?;
        inner.writer.take();
        Ok(inner.key.clone())
    }

    fn send(&mut self, data: Option<Vec<u8>>) -> exn::Result<(), IoError> {
        let writer = self
            .writer
            .take()
            .ok_or_else(|| IoError::transport("Upload already stopped"))?;
        let store = self.store.clone();
        let key = self.key.clone();
        let mut pending = InFlight(Some(writer));
        let (mut pending, result) = wait_for_upload(self.wait, async move {
            let writer = pending.0.as_mut().expect("active upload");
            let result = async {
                let _permit =
                    crate::object_store::before_deadline(crate::object_store::io_deadline(), {
                        store.admit_segment_part(&key, data.as_ref().map_or(0, Vec::len))
                    })
                    .await?;
                // The transport interrupts each request at the deadline or on cancellation,
                // but lets a dispatched multipart initiation return its upload ID first.
                // Dropping the write here instead could discard that ID and leave an upload
                // that no abort can name.
                match data {
                    Some(bytes) => writer.write(bytes).await,
                    None => writer.close().await.map(|_| ()),
                }
                .map_err(|e| crate::opendal_store::map_opendal_error(e, "write result", &key))
            }
            .await;
            Ok((pending, result))
        })?;
        self.writer = pending.0.take();
        // BufWriter retries buffered bytes on drop. A failed part must
        // never be submitted again by that implicit flush.
        if result.is_err() {
            self.abort();
        }
        result
    }

    fn abort(&mut self) {
        if let Some(writer) = self.writer.take() {
            crate::object_store::run_cleanup_io_on(&self.store.host, abort_upload(writer));
        }
    }
}

pub fn upload_error(error: std::io::Error) -> IoError {
    error
        .get_ref()
        .and_then(|e| e.downcast_ref::<IoError>())
        .cloned()
        .unwrap_or_else(|| IoError::transport(error.to_string()))
}

// One result slot per writer. A suspended driver retains no compute grant.
// Dropping the slot on retirement cancels the future.
fn wait_for_upload<T: Send + 'static>(
    wait: Option<goose_vector::source::SinkIoWait>,
    future: impl Future<Output = exn::Result<T, IoError>> + Send + 'static,
) -> exn::Result<T, IoError> {
    let Some(wait) = wait else {
        return crate::run_io(future);
    };
    let slot = AsyncIoFutureSlot::spawn(future);
    loop {
        match slot.poll() {
            PollAsyncSlot::Ready(result) => return result,
            PollAsyncSlot::Pending { signal, observed } => wait(signal, observed)?,
        }
    }
}

impl Write for ObjectWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let n = bytes.len().min(PART_BYTES);
        self.send(Some(bytes[..n].to_vec()))
            .map_err(|e| std::io::Error::other((*e).clone()))?;
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Drop for ObjectWriter {
    fn drop(&mut self) {
        self.abort();
    }
}
