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

use std::io::Write;
use std::io::{self};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::mpsc::BoundedReceiver;
use asyncband::mpsc::BoundedSender;
use asyncband::mpsc::TrySendError;
use goose_ir::Schema;
use goose_vector::RowVector;
use parking_lot::Condvar;
use parking_lot::Mutex;

use crate::ControlError;
use crate::jobs::format::Encoder;
use crate::jobs::format::Format;
use crate::jobs::format::schema_header;

pub enum ResultChunk {
    Data(Vec<u8>),
    Final(Vec<u8>),
}

pub type Packet = io::Result<ResultChunk>;
pub type Body = BoundedReceiver<Packet>;

pub fn blocking_send_packet(
    runtime: &tokio::runtime::Handle,
    send: &BoundedSender<Packet>,
    packet: Packet,
) -> io::Result<()> {
    let packet = match send.try_send(packet) {
        Ok(()) => return Ok(()),
        Err(TrySendError::Disconnected(_)) => return Err(io::ErrorKind::BrokenPipe.into()),
        Err(TrySendError::Full(packet)) => packet,
    };
    let (tx, rx) = goose_io::io_oneshot();
    let send = send.clone();
    runtime.spawn(async move {
        let res = send
            .send(packet)
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe));
        tx.send(res);
    });
    rx.recv_blocking()
        .unwrap_or_else(|| Err(io::Error::from(io::ErrorKind::BrokenPipe)))
}

struct Writer {
    send: std::sync::Weak<BoundedSender<Packet>>,
    cancel: Arc<AtomicBool>,
    runtime: tokio::runtime::Handle,
    finalizing: Arc<AtomicBool>,
}
impl Write for Writer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let len = data.len().min(64 << 10);
        if len == 0 {
            return Ok(0);
        }
        if self.cancel.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let send = self.send.upgrade().ok_or(io::ErrorKind::BrokenPipe)?;
        let bytes = data[..len].to_vec();
        let chunk = if self.finalizing.load(Ordering::Acquire) {
            ResultChunk::Final(bytes)
        } else {
            ResultChunk::Data(bytes)
        };
        match send.try_reserve() {
            Ok(permit) => {
                let _ = permit.send(Ok(chunk));
                return Ok(len);
            }
            Err(TrySendError::Disconnected(())) => {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            Err(TrySendError::Full(())) => {}
        }
        let weak = self.send.clone();
        drop(send);
        let cancel = self.cancel.clone();
        let (tx, rx) = goose_io::io_oneshot();
        self.runtime.spawn(async move {
            let res = loop {
                if cancel.load(Ordering::Acquire) {
                    break Err(io::Error::from(io::ErrorKind::BrokenPipe));
                }
                let Some(send) = weak.upgrade() else {
                    break Err(io::Error::from(io::ErrorKind::BrokenPipe));
                };
                match tokio::time::timeout(Duration::from_millis(50), send.reserve()).await {
                    Ok(Ok(permit)) => {
                        break permit
                            .send(Ok(chunk))
                            .map(|()| len)
                            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe));
                    }
                    Ok(Err(_)) => break Err(io::Error::from(io::ErrorKind::BrokenPipe)),
                    Err(_) => {}
                };
            };
            tx.send(res);
        });
        rx.recv_blocking()
            .unwrap_or_else(|| Err(io::Error::from(io::ErrorKind::BrokenPipe)))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

enum Cursor {
    Pending(Body),
    Ready(Body),
    Attached {
        format: Format,
        first_line_schema: bool,
    },
    Closed,
}

pub enum Attachment {
    Pending,
    AlreadyAttached,
    Closed,
    Attached(Body, LiveBody),
}

pub struct LiveArrow {
    writer: Mutex<Option<Encoder<Writer>>>,
    sender: Mutex<Option<Arc<BoundedSender<Packet>>>>,
    schema: Mutex<Option<Vec<crate::FieldDto>>>,
    cursor: Mutex<Cursor>,
    attached: Condvar,
    ready: ManualResetEvent,
    pub published: AtomicBool,
    pub disconnected: AtomicBool,
    pub succeeded: AtomicBool,
    finalizing: Arc<AtomicBool>,
    pub rows: AtomicUsize,
    pub bytes: AtomicUsize,
    cancel: Arc<AtomicBool>,
    host: Arc<goose_ir::GlobalContext>,
}
impl LiveArrow {
    pub fn new(host: Arc<goose_ir::GlobalContext>, cancel: Arc<AtomicBool>) -> Self {
        let (send, recv) = asyncband::mpsc::bounded(2);
        Self {
            writer: Default::default(),
            sender: Mutex::new(Some(Arc::new(send))),
            schema: Mutex::new(None),
            cursor: Mutex::new(Cursor::Pending(recv)),
            attached: Default::default(),
            ready: Default::default(),
            published: Default::default(),
            disconnected: Default::default(),
            succeeded: Default::default(),
            finalizing: Default::default(),
            rows: Default::default(),
            bytes: Default::default(),
            cancel,
            host,
        }
    }
    pub(crate) async fn wait_ready(&self) {
        self.ready.wait().await;
    }
    pub async fn wait(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.wait_ready()).await;
    }
    pub fn schema(&self) -> Option<Vec<crate::FieldDto>> {
        self.schema.lock().clone()
    }
    pub fn may_retry(&self) -> bool {
        !self.published.load(Ordering::Acquire) && matches!(*self.cursor.lock(), Cursor::Pending(_))
    }
    pub fn cancel_unattached(&self) -> bool {
        let cursor = self.cursor.lock();
        if !matches!(*cursor, Cursor::Ready(_)) {
            return false;
        }
        self.cancel.store(true, Ordering::Release);
        self.attached.notify_all();
        true
    }
    #[cfg(feature = "test-utils")]
    pub fn attach(self: &Arc<Self>, format: Format) -> Attachment {
        self.attach_with_schema_framing(format, false)
    }

    pub fn attach_with_schema_framing(
        self: &Arc<Self>,
        format: Format,
        first_line_schema: bool,
    ) -> Attachment {
        let mut cursor = self.cursor.lock();
        if self.cancel.load(Ordering::Acquire) {
            return Attachment::Closed;
        }
        match &*cursor {
            Cursor::Pending(_) => Attachment::Pending,
            Cursor::Closed => Attachment::Closed,
            Cursor::Attached { .. } => Attachment::AlreadyAttached,
            Cursor::Ready(_) => {
                let Cursor::Ready(body) = std::mem::replace(
                    &mut *cursor,
                    Cursor::Attached {
                        format,
                        first_line_schema,
                    },
                ) else {
                    unreachable!()
                };
                self.published.store(true, Ordering::Release);
                self.attached.notify_all();
                Attachment::Attached(body, LiveBody(self.clone()))
            }
        }
    }
    fn encode(&self, schema: &Schema, batch: Option<&RowVector>) -> exn::Result<(), ControlError> {
        let mut writer = self.writer.lock();
        if writer.is_none() {
            let fields = crate::catalog::schema_to_field_dtos(schema);
            *self.schema.lock() = Some(fields.clone());
            let mut cursor = self.cursor.lock();
            if matches!(*cursor, Cursor::Pending(_)) {
                let Cursor::Pending(body) = std::mem::replace(&mut *cursor, Cursor::Closed) else {
                    unreachable!()
                };
                *cursor = Cursor::Ready(body);
                self.ready.set();
            }
            let (format, first_line_schema) = loop {
                if self.cancel.load(Ordering::Acquire) || matches!(*cursor, Cursor::Closed) {
                    *cursor = Cursor::Closed;
                    self.ready.set();
                    exn::bail!(ControlError::cancelled("Result stream was not attached"));
                }
                if let Cursor::Attached {
                    format,
                    first_line_schema,
                } = *cursor
                {
                    break (format, first_line_schema);
                }
                self.attached
                    .wait_for(&mut cursor, Duration::from_millis(50));
            };
            drop(cursor);
            let send = self
                .sender
                .lock()
                .as_ref()
                .map(Arc::downgrade)
                .ok_or_else(|| ControlError::cancelled("Result stream closed"))?;
            let runtime = crate::jobs::runtime(&self.host);
            let output = Writer {
                send,
                cancel: self.cancel.clone(),
                runtime,
                finalizing: self.finalizing.clone(),
            };
            let failed = |e: crate::jobs::PageError| ControlError::internal(e.to_string());
            let mut encoder = Encoder::new(output, schema, format, None).map_err(failed)?;
            // Emit the first-line schema frame only when the client negotiated it and the schema
            // exceeds the response-header cap.
            if format == Format::Ndjson
                && first_line_schema
                && schema_header(&fields, true).is_none()
            {
                encoder.schema_line(&fields).map_err(failed)?;
            }
            *writer = Some(encoder);
        }
        if let Some(batch) = batch {
            let ipc = writer.as_mut().expect("initialized IPC writer");
            ipc.push(batch)
                .map_err(|e| ControlError::internal(e.to_string()))?;
            self.rows.fetch_add(batch.active_rows(), Ordering::Relaxed);
            self.bytes
                .fetch_add(batch.logical_byte_size(), Ordering::Relaxed);
        }
        Ok(())
    }
    pub fn push(&self, batch: &RowVector) -> exn::Result<(), ControlError> {
        self.push_with_schema(&batch.schema, batch)
    }
    pub fn push_with_schema(
        &self,
        schema: &Schema,
        batch: &RowVector,
    ) -> exn::Result<(), ControlError> {
        self.encode(schema, Some(batch))
    }
    pub fn start_empty(&self, schema: &Schema) -> exn::Result<(), ControlError> {
        self.encode(schema, None)
    }
    /// Complete Arrow EOS or the text writer while quota, cancellation and the
    /// reader are still active. The HTTP terminator waits for job-store success.
    pub fn finish_encoder(&self) -> exn::Result<(), ControlError> {
        let writer = self
            .writer
            .lock()
            .take()
            .ok_or_else(|| ControlError::internal("Missing live result encoder"))?;
        self.finalizing.store(true, Ordering::Release);
        writer
            .finish()
            .map_err(|e| ControlError::internal(e.to_string()).into())
    }

    pub fn publish(&self, ok: bool) {
        *self.cursor.lock() = Cursor::Closed;
        self.succeeded.store(ok, Ordering::Release);
        self.ready.set();
        self.attached.notify_all();
        self.sender.lock().take();
    }
}

pub struct LiveBody(Arc<LiveArrow>);
impl LiveBody {
    pub fn complete(&self) -> bool {
        self.0.succeeded.load(Ordering::Acquire)
    }
}
impl Drop for LiveBody {
    fn drop(&mut self) {
        if !self.complete() {
            self.0.disconnected.store(true, Ordering::Release);
            self.0.cancel.store(true, Ordering::Release);
        }
    }
}
