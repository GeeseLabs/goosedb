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

//! Message framing for protocol version 3.0.

use std::io;
use std::io::ErrorKind;
use std::time::Duration;

use bytes::Buf;
use bytes::Bytes;
use bytes::BytesMut;
use goose_ir::ErrorCode;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use super::types::Column;
use crate::ControlError;
use crate::ErrorEnvelope;
use crate::http_server::http_timeout;
use crate::http_server::timeout_after;

/// Largest accepted message body, including its length field.
pub(super) const MAX_FRAME_BYTES: usize = 16 << 20;
const MAX_STARTUP_BYTES: usize = 10_000;
const FLUSH_BYTES: usize = 64 << 10;
const READ_BYTES: usize = 8 << 10;
const MAX_LOOKAHEAD_BYTES: usize = 64 << 10;
/// A client may pause while it works through a large result, but not indefinitely.
const WRITE_TIMEOUT: Duration = Duration::from_secs(300);
/// Unread input discarded before closing, so that the final error is not lost to a reset.
const MAX_LINGER_BYTES: usize = 1 << 20;

#[derive(Debug)]
pub(super) struct PgError {
    code: &'static str,
    message: String,
    hint: Option<String>,
    /// Byte offset into the SQL that was executed.
    offset: Option<usize>,
    /// Character position in the client's SQL, counted from 1.
    position: Option<usize>,
}

impl PgError {
    pub fn new(code: &'static str, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            hint: None,
            offset: None,
            position: None,
        }
    }

    pub fn protocol(message: impl Into<String>) -> Self {
        Self::new("08P01", message)
    }

    pub fn with_code(mut self, code: &'static str) -> Self {
        self.code = code;
        self
    }

    pub fn cancelled() -> Self {
        Self::new("57014", "Canceling statement due to user request")
    }

    /// Whether other parameter types could make the statement bind.
    pub fn is_typing(&self) -> bool {
        matches!(self.code, "42601" | "42804" | "22023")
    }
}

impl From<&ControlError> for PgError {
    fn from(err: &ControlError) -> Self {
        let message = err.message.to_ascii_lowercase();
        let missing = message.contains("not found") || message.contains("does not exist");
        let relation = ["table '", "view '", "relation '", "iceberg table "]
            .iter()
            .any(|kind| message.contains(kind));
        let code = match err.code {
            ErrorCode::InvalidRequest | ErrorCode::InvalidSql | ErrorCode::TypeMismatch
                if message.contains("non-nullable")
                    || message.contains("not null constraint")
                    || message.contains("null in goose column") =>
            {
                "23502"
            }
            ErrorCode::InvalidSql
                if message.contains("unknown column")
                    || (message.contains("unknown ") && message.contains("column '"))
                    || (missing && message.contains("column '")) =>
            {
                "42703"
            }
            ErrorCode::InvalidSql | ErrorCode::Conflict
                if relation && message.contains("already exists") =>
            {
                "42P07"
            }
            ErrorCode::InvalidSql if relation && missing => "42P01",
            ErrorCode::InvalidSql => "42601",
            ErrorCode::TableNotFound => "42P01",
            ErrorCode::AmbiguousColumn => "42702",
            ErrorCode::TypeMismatch => "42804",
            ErrorCode::Overflow => "22003",
            ErrorCode::DivisionByZero => "22012",
            ErrorCode::AuthRequired => "28000",
            ErrorCode::CasConflict | ErrorCode::Conflict => "40001",
            ErrorCode::Cancelled | ErrorCode::Timeout => "57014",
            ErrorCode::MemoryLimitExceeded => "53200",
            ErrorCode::Transport => "58000",
            ErrorCode::DataCorruption => "XX001",
            ErrorCode::Expired => "55000",
            ErrorCode::AccessDenied => "42501",
            ErrorCode::QuotaExceeded => "53400",
            ErrorCode::InvalidRequest => "22023",
            ErrorCode::CommitUnknown => "40003",
            _ => "XX000",
        };
        // The envelope applies the same redaction as HTTP error bodies.
        let envelope = ErrorEnvelope::from_control_error(err.code.http_status(), err);
        Self {
            code,
            message: envelope.message,
            hint: envelope.hint,
            offset: envelope.span.map(|span| span.start),
            position: None,
        }
    }
}

/// Why a command did not complete.
#[derive(Debug)]
pub(super) enum Fault {
    /// Reported to the client; the session continues.
    Error(PgError),
    /// Reported to the client before the connection closes.
    Fatal(PgError),
    /// The connection is unusable.
    Io(io::Error),
}

impl Fault {
    /// Points the error into `sql`, where the executed statement began at byte `start`.
    pub fn locate(mut self, sql: &str, start: usize) -> Self {
        if let Self::Error(err) = &mut self {
            err.position = err
                .offset
                .and_then(|offset| sql.get(..start + offset))
                .map(|before| before.chars().count() + 1);
        }
        self
    }
}

impl From<PgError> for Fault {
    fn from(err: PgError) -> Self {
        Self::Error(err)
    }
}

impl From<exn::Exn<ControlError>> for Fault {
    fn from(err: exn::Exn<ControlError>) -> Self {
        Self::Error(PgError::from(&*err))
    }
}

impl From<io::Error> for Fault {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

/// The body of one received message.
pub(super) struct Message(Bytes);

impl Message {
    pub fn byte(&mut self) -> Result<u8, PgError> {
        Ok(self.take(1)?[0])
    }

    pub fn int16(&mut self) -> Result<i16, PgError> {
        Ok(self.take(2)?.get_i16())
    }

    /// A 16-bit element count. Values above `i16::MAX` are valid parameter counts.
    pub fn count(&mut self) -> Result<usize, PgError> {
        Ok(usize::from(self.take(2)?.get_u16()))
    }

    pub fn int32(&mut self) -> Result<i32, PgError> {
        Ok(self.take(4)?.get_i32())
    }

    pub fn text(&mut self) -> Result<String, PgError> {
        let end = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| PgError::protocol("Unterminated string in message"))?;
        let raw = self.take(end + 1)?;
        std::str::from_utf8(&raw[..end])
            .map(str::to_owned)
            .map_err(|_| PgError::new("22021", "Expected UTF-8 text"))
    }

    /// A length-prefixed value, where -1 means NULL.
    pub fn value(&mut self) -> Result<Option<Bytes>, PgError> {
        match self.int32()? {
            -1 => Ok(None),
            n => usize::try_from(n)
                .map_err(|_| PgError::protocol("Invalid value length"))
                .and_then(|n| self.take(n))
                .map(Some),
        }
    }

    fn take(&mut self, n: usize) -> Result<Bytes, PgError> {
        if n > self.0.len() {
            return Err(PgError::protocol("Message is shorter than its contents"));
        }
        Ok(self.0.split_to(n))
    }
}

/// A buffered client connection.
pub(super) struct Wire {
    stream: TcpStream,
    input: BytesMut,
    output: Vec<u8>,
}

impl Wire {
    pub fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            input: BytesMut::new(),
            output: Vec::new(),
        }
    }

    /// Reads until `need` bytes are buffered. The buffer grows with the bytes that arrive
    /// rather than with the length a client announces.
    async fn fill(&mut self, need: usize) -> io::Result<()> {
        while self.input.len() < need {
            self.input.reserve(self.input.len().max(READ_BYTES));
            if http_timeout(self.stream.read_buf(&mut self.input)).await?? == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(())
    }

    /// Waits without a deadline for the next message to begin.
    pub async fn ready(&mut self) -> io::Result<()> {
        if self.input.is_empty() {
            self.input.reserve(READ_BYTES);
            if self.stream.read_buf(&mut self.input).await? == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
        }
        Ok(())
    }

    /// Reads the untyped packet that starts a connection.
    pub async fn startup(&mut self) -> Result<Message, Fault> {
        self.body(0, 8, MAX_STARTUP_BYTES).await
    }

    pub async fn message(&mut self, limit: usize) -> Result<(u8, Message), Fault> {
        self.fill(1).await?;
        let kind = self.input[0];
        Ok((kind, self.body(1, 4, limit).await?))
    }

    async fn body(&mut self, skip: usize, min: usize, max: usize) -> Result<Message, Fault> {
        self.fill(skip + 4).await?;
        let length = (&self.input[skip..]).get_i32();
        let length = usize::try_from(length)
            .ok()
            .filter(|n| (min..=max).contains(n))
            .ok_or_else(|| {
                Fault::Fatal(PgError::protocol(format!(
                    "Invalid message length {length}; the limit is {max} bytes"
                )))
            })?;
        self.fill(skip + length).await?;
        let mut frame = self.input.split_to(skip + length).freeze();
        frame.advance(skip + 4);
        Ok(Message(frame))
    }

    /// Completes when the client sends `Terminate ('X')` or closes its write half (EOF).
    /// Pipelined non-terminate requests are buffered into `self.input` without loss (up to
    /// `MAX_LOOKAHEAD_BYTES`) so follow-up messages remain intact if the active query finishes.
    pub async fn disconnected(&mut self) {
        loop {
            if input_has_terminate(&self.input) {
                return;
            }
            if self.input.len() >= MAX_LOOKAHEAD_BYTES {
                std::future::pending::<()>().await;
            }
            let room = MAX_LOOKAHEAD_BYTES - self.input.len();
            self.input.reserve(room.min(READ_BYTES));
            match self.stream.read_buf(&mut self.input).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    }

    pub async fn flush(&mut self) -> io::Result<()> {
        if self.output.is_empty() {
            return Ok(());
        }
        let written = timeout_after(WRITE_TIMEOUT, self.stream.write_all(&self.output));
        written.await??;
        self.output.clear();
        Ok(())
    }

    /// Sends everything held back unless another request has already arrived.
    pub async fn flush_before_read(&mut self) -> io::Result<()> {
        if self.input.is_empty() {
            self.flush().await
        } else {
            self.flush_if_full().await
        }
    }

    /// Bounds the output held for a client that pipelines requests.
    pub async fn flush_if_full(&mut self) -> io::Result<()> {
        if self.output.len() >= FLUSH_BYTES {
            self.flush().await?;
        }
        Ok(())
    }

    /// Sends the remaining output and closes without discarding it on unread input.
    pub async fn close(mut self) {
        if self.flush().await.is_err() || self.stream.shutdown().await.is_err() {
            return;
        }
        let drain = async {
            let mut left = MAX_LINGER_BYTES;
            let mut buffer = [0_u8; 4096];
            while let Ok(n @ 1..) = self.stream.read(&mut buffer).await {
                left = left.saturating_sub(n);
                if left == 0 {
                    return;
                }
            }
        };
        let _ = http_timeout(drain).await;
    }

    pub fn raw(&mut self, bytes: &[u8]) {
        self.output.extend_from_slice(bytes);
    }

    pub fn send(&mut self, kind: u8, write: impl FnOnce(&mut Vec<u8>)) {
        put_message(&mut self.output, kind, write);
    }

    pub fn parameter_status(&mut self, name: &str, value: &str) {
        self.send(b'S', |out| {
            put_text(out, name);
            put_text(out, value);
        });
    }

    pub fn row_description(&mut self, columns: &[Column], formats: &Formats) {
        self.send(b'T', |out| {
            out.extend_from_slice(&(columns.len() as u16).to_be_bytes());
            for (i, column) in columns.iter().enumerate() {
                put_text(out, &column.name);
                // Results are not tied to a source table or column number.
                out.extend_from_slice(&[0; 6]);
                out.extend_from_slice(&column.oid.to_be_bytes());
                out.extend_from_slice(&column.width.to_be_bytes());
                out.extend_from_slice(&column.modifier.to_be_bytes());
                out.extend_from_slice(&i16::from(formats.binary(i)).to_be_bytes());
            }
        });
    }

    pub fn complete(&mut self, tag: &str) {
        self.send(b'C', |out| put_text(out, tag));
    }

    pub fn error(&mut self, err: &PgError, fatal: bool) {
        let severity = if fatal { "FATAL" } else { "ERROR" };
        let position = err.position.map(|n| n.to_string());
        self.send(b'E', |out| {
            for (field, value) in [
                (b'S', Some(severity)),
                (b'V', Some(severity)),
                (b'C', Some(err.code)),
                (b'M', Some(err.message.as_str())),
                (b'H', err.hint.as_deref()),
                (b'P', position.as_deref()),
            ] {
                if let Some(value) = value {
                    out.push(field);
                    put_text(out, value);
                }
            }
            out.push(0);
        });
    }
}

pub(super) fn put_message(out: &mut Vec<u8>, kind: u8, write: impl FnOnce(&mut Vec<u8>)) {
    out.push(kind);
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    write(out);
    let length = (out.len() - start) as i32;
    out[start..start + 4].copy_from_slice(&length.to_be_bytes());
}

/// Writes a NUL-terminated string. An embedded NUL would end it early, so NULs are dropped.
pub(super) fn put_text(out: &mut Vec<u8>, text: &str) {
    out.extend(text.bytes().filter(|b| *b != 0));
    out.push(0);
}

/// Result formats requested when binding: none, one for all columns, or one per column.
#[derive(Clone, Debug, Default)]
pub(super) struct Formats(Vec<bool>);

impl Formats {
    pub fn read(message: &mut Message) -> Result<Self, PgError> {
        let count = message.count()?;
        let format = |_| match message.int16()? {
            0 => Ok(false),
            1 => Ok(true),
            code => Err(PgError::protocol(format!("Invalid format code {code}"))),
        };
        (0..count).map(format).collect::<Result<_, _>>().map(Self)
    }

    pub fn accepts(&self, columns: usize) -> bool {
        self.0.len() <= 1 || self.0.len() == columns
    }

    pub fn binary(&self, column: usize) -> bool {
        match self.0.as_slice() {
            [all] => *all,
            each => each.get(column).copied().unwrap_or(false),
        }
    }
}

/// Walks complete PGWire frames buffered in `buf`, returning true as soon as a
/// `Terminate ('X')` message is encountered.
fn input_has_terminate(buf: &[u8]) -> bool {
    let mut offset = 0usize;
    while buf.len().saturating_sub(offset) >= 5 {
        let kind = buf[offset];
        let len = i32::from_be_bytes([
            buf[offset + 1],
            buf[offset + 2],
            buf[offset + 3],
            buf[offset + 4],
        ]);
        if kind == b'X' && len == 4 {
            return true;
        }
        let Ok(len) = usize::try_from(len) else {
            return false;
        };
        if len < 4 {
            return false;
        }
        let Some(next) = offset.checked_add(1).and_then(|o| o.checked_add(len)) else {
            return false;
        };
        if next > buf.len() {
            return false;
        }
        offset = next;
    }
    false
}
