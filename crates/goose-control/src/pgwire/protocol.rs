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
use tokio::io::Interest;
use tokio::net::TcpStream;

use crate::ControlError;
use crate::ErrorEnvelope;
use crate::http_server::http_delay;
use crate::http_server::http_timeout;
use crate::http_server::timeout_after;
use crate::pgwire::types::Column;

/// Largest accepted message body, including its length field.
pub(crate) const MAX_FRAME_BYTES: usize = 16 << 20;
const MAX_STARTUP_BYTES: usize = 10_000;
const FLUSH_BYTES: usize = 64 << 10;
const READ_BYTES: usize = 8 << 10;
const MAX_LOOKAHEAD_BYTES: usize = 64 << 10;
/// A client may pause while it works through a large result, but not indefinitely.
const WRITE_TIMEOUT: Duration = Duration::from_secs(300);
/// Unread input discarded before closing, so that the final error is not lost to a reset.
const MAX_LINGER_BYTES: usize = 1 << 20;

#[derive(Debug)]
pub(crate) struct PgError {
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

/// What a message says went wrong, where the error code alone is too broad for a SQLSTATE.
/// The layers below report these cases only in text, so this is the one place that reads it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Failure {
    NullViolation,
    MissingColumn,
    MissingRelation,
    DuplicateSchema,
    DuplicateRelation,
    Other,
}

/// Strips the interiors of paired `'...'` and `"..."` literals (preserving the outer quotes) so
/// identifier text such as `lake."concurrent"` or `lake."non-nullable"` cannot spoof error
/// message keywords.
fn strip_quoted_contents(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let q = bytes[i];
        let starts_quote =
            q == b'"' || (q == b'\'' && (i == 0 || !bytes[i - 1].is_ascii_alphanumeric()));
        if starts_quote {
            let mut j = i + 1;
            let mut closed = None;
            while j < bytes.len() {
                if bytes[j] == q {
                    if j + 1 < bytes.len() && bytes[j + 1] == q {
                        j += 2;
                        continue;
                    }
                    closed = Some(j);
                    break;
                }
                j += 1;
            }
            if let Some(end) = closed {
                out.push(q as char);
                out.push(q as char);
                i = end + 1;
                continue;
            }
        }
        let ch = input[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

impl Failure {
    fn of(message: &str) -> Self {
        let message = strip_quoted_contents(&message.to_ascii_lowercase());
        let has = |any: &[&str]| any.iter().any(|text| message.contains(text));
        let missing = has(&["not found", "does not exist"]);
        let duplicate = has(&["already exists"]);
        let race = has(&["changed meanwhile", "concurrent"]);
        let relation = has(&["table '", "view '", "relation '", "iceberg table "]);
        // Match anchored duplicate prefixes before null-constraint text so a quoted identifier
        // such as `CREATE SCHEMA lake."non-nullable"` or `lake."concurrent"` maps to `42P06`.
        if duplicate && !race && message.starts_with("schema '") {
            Self::DuplicateSchema
        } else if duplicate
            && !race
            && (message.starts_with("table '")
                || message.starts_with("view '")
                || message.starts_with("relation '")
                || message.starts_with("iceberg table ")
                || message.starts_with("destination iceberg table ")
                || message.starts_with("view already exists"))
        {
            Self::DuplicateRelation
        } else if has(&[
            "null in non-nullable column",
            "missing non-nullable column",
            "declared as non-nullable",
            "not null constraint",
            "null in goose column",
        ]) {
            Self::NullViolation
        } else if has(&["unknown column"])
            || (has(&["column '"]) && (missing || has(&["unknown "])))
        {
            Self::MissingColumn
        } else if missing && relation {
            Self::MissingRelation
        } else {
            Self::Other
        }
    }
}

/// The SQLSTATE of an error, and whether running the statement again could succeed.
/// Clients retry `40001` on their own, so only a lost race may use it.
fn classify(code: ErrorCode, kind: Failure) -> (&'static str, bool) {
    use ErrorCode as C;
    use Failure as K;
    match (code, kind) {
        (C::InvalidRequest | C::InvalidSql | C::TypeMismatch, K::NullViolation) => ("23502", false),
        (C::InvalidSql | C::Conflict | C::CasConflict, K::DuplicateSchema) => ("42P06", false),
        (C::InvalidSql | C::Conflict | C::CasConflict, K::DuplicateRelation) => ("42P07", false),
        (C::InvalidSql, K::MissingColumn) => ("42703", false),
        (C::InvalidSql, K::MissingRelation) | (C::TableNotFound, _) => ("42P01", false),
        (C::CasConflict, _) => ("40001", true),
        (C::Conflict, _) => ("55000", false),
        (C::InvalidSql, _) => ("42601", false),
        (C::AmbiguousColumn, _) => ("42702", false),
        (C::TypeMismatch, _) => ("42804", false),
        (C::Overflow, _) => ("22003", false),
        (C::DivisionByZero, _) => ("22012", false),
        (C::AuthRequired, _) => ("28000", false),
        (C::Cancelled | C::Timeout, _) => ("57014", false),
        (C::MemoryLimitExceeded, _) => ("53200", false),
        (C::Transport, _) => ("58000", true),
        (C::DataCorruption, _) => ("XX001", false),
        (C::Expired, _) => ("55000", false),
        (C::AccessDenied, _) => ("42501", false),
        (C::QuotaExceeded, _) => ("53400", true),
        (C::InvalidRequest, _) => ("22023", false),
        (C::CommitUnknown, _) => ("40003", false),
        _ => ("XX000", false),
    }
}

impl From<&ControlError> for PgError {
    fn from(err: &ControlError) -> Self {
        let (code, retryable) = classify(err.code, Failure::of(&err.message));
        // The envelope applies the same redaction as HTTP error bodies.
        let envelope = ErrorEnvelope::from_control_error(err.code.http_status(), err);
        // The hint for a lost race asks for a retry, which an existing name does not allow.
        let hint = envelope
            .hint
            .filter(|_| retryable || err.code != ErrorCode::CasConflict);
        Self {
            code,
            message: envelope.message,
            hint,
            offset: envelope.span.map(|span| span.start),
            position: None,
        }
    }
}

/// Why a command did not complete.
#[derive(Debug)]
pub(crate) enum Fault {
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
pub(crate) struct Message(Bytes);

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
pub(crate) struct Wire {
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

    /// Completes when the client closes its write half (TCP EOF) or errors.
    /// Consumes up to `MAX_LOOKAHEAD_BYTES` into `self.input` (so a trailing `Terminate ('X')`
    /// before socket close does not mask EOF), while preserving pipelined requests (such as
    /// `[Query, Terminate]` sent before closing) intact in `self.input`.
    pub async fn disconnected(&mut self) {
        let mut buf = [0_u8; READ_BYTES];
        loop {
            let room = MAX_LOOKAHEAD_BYTES.saturating_sub(self.input.len());
            if room == 0 {
                // Readiness can report a FIN behind unread data. Throttle repeated readable
                // events without consuming the next frame or spinning on a live pipeline.
                while let Ok(ready) = self
                    .stream
                    .ready(Interest::READABLE | Interest::ERROR)
                    .await
                {
                    if ready.is_read_closed() || ready.is_error() {
                        break;
                    }
                    http_delay(Duration::from_millis(50)).await;
                }
                return;
            }
            let take = room.min(buf.len());
            match self.stream.read(&mut buf[..take]).await {
                Ok(0) | Err(_) => return,
                Ok(n) => self.input.extend_from_slice(&buf[..n]),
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

pub(crate) fn put_message(out: &mut Vec<u8>, kind: u8, write: impl FnOnce(&mut Vec<u8>)) {
    out.push(kind);
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    write(out);
    let length = (out.len() - start) as i32;
    out[start..start + 4].copy_from_slice(&length.to_be_bytes());
}

/// Writes a NUL-terminated string. An embedded NUL would end it early, so NULs are dropped.
pub(crate) fn put_text(out: &mut Vec<u8>, text: &str) {
    out.extend(text.bytes().filter(|b| *b != 0));
    out.push(0);
}

/// Result formats requested when binding: none, one for all columns, or one per column.
#[derive(Clone, Debug, Default)]
pub(crate) struct Formats(Vec<bool>);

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
