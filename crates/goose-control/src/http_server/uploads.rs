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

use std::io;
use std::io::Read;

use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;

use crate::http_server::*;

pub(crate) const PATH: &str = "/api/v1/uploads";

// Only a successfully terminated HTTP body sends the empty packet. A disconnected
// sender must abort a partial multipart write, never publish it as a shorter file.
struct Input {
    rx: goose_io::IoReceiver<Vec<u8>>,
    packet: io::Cursor<Vec<u8>>,
    eof: bool,
}

impl Read for Input {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.eof || out.is_empty() {
            return Ok(0);
        }
        if self.packet.position() as usize == self.packet.get_ref().len() {
            let bytes = self
                .rx
                .recv_blocking()
                .ok_or(io::ErrorKind::UnexpectedEof)?;
            self.eof = bytes.is_empty();
            self.packet = io::Cursor::new(bytes);
        }
        Read::read(&mut self.packet, out)
    }
}

enum ReceiveError {
    Http(HttpOut),
    StageClosed,
}

fn bad_upload_body() -> HttpOut {
    HttpOut::error(&ControlError::invalid_request(
        "Incomplete or invalid upload body",
    ))
}

fn upload_too_large() -> HttpOut {
    HttpOut::error_with_status(
        413,
        &ControlError::invalid_request("Upload exceeds max_upload_bytes"),
    )
}

async fn receive(
    req: &ParsedHttpRequest,
    socket: &mut TcpStream,
    prefix: Vec<u8>,
    length: Option<u64>,
    limit: u64,
    tx: goose_io::IoSender<Vec<u8>>,
) -> Result<(u64, String), ReceiveError> {
    let bad = || ReceiveError::Http(bad_upload_body());
    let large = || ReceiveError::Http(upload_too_large());
    if req
        .headers
        .get("expect")
        .is_some_and(|s| s.eq_ignore_ascii_case("100-continue"))
    {
        socket
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await
            .map_err(|_| bad())?;
    }
    let mut reader = BufReader::with_capacity(
        65536,
        AsyncReadExt::chain(std::io::Cursor::new(prefix), socket),
    );
    let mut total = 0;
    let mut hasher = crate::jobs::StreamingSha256::new();
    loop {
        let size = if let Some(len) = length {
            len
        } else {
            let mut line = Vec::new();
            http_timeout(AsyncReadExt::take(&mut reader, 1024).read_until(b'\n', &mut line))
                .await
                .map_err(|_| bad())?
                .map_err(|_| bad())?;
            let line = line.strip_suffix(b"\r\n").ok_or_else(bad)?;
            let size = line.split(|b| *b == b';').next().unwrap_or_default();
            if !size.iter().all(u8::is_ascii_hexdigit) {
                return Err(bad());
            }
            u64::from_str_radix(std::str::from_utf8(size).map_err(|_| bad())?, 16)
                .map_err(|_| bad())?
        };
        if size > limit - total {
            return Err(large());
        }
        total += size;
        let mut remaining = size;
        while remaining > 0 {
            let mut buf = vec![0; remaining.min(65536) as usize];
            http_timeout(reader.read_exact(&mut buf))
                .await
                .map_err(|_| bad())?
                .map_err(|_| bad())?;
            remaining -= buf.len() as u64;
            hasher.update(&buf);
            tx.send(buf).await.map_err(|_| ReceiveError::StageClosed)?;
        }
        if length.is_some() {
            break;
        }
        let mut end = [0; 2];
        http_timeout(reader.read_exact(&mut end))
            .await
            .map_err(|_| bad())?
            .map_err(|_| bad())?;
        if &end != b"\r\n" {
            return Err(bad());
        }
        if size == 0 {
            break;
        }
    }
    if total == 0 {
        return Err(bad());
    }
    tx.send(Vec::new())
        .await
        .map_err(|_| ReceiveError::StageClosed)?;
    Ok((total, hasher.finalize_hex()))
}

pub(crate) async fn route(
    req: &ParsedHttpRequest,
    control: ControlPlane,
    body: Option<(&mut TcpStream, Vec<u8>)>,
) -> HttpOut {
    let jobs = &control.jobs;
    if req
        .headers
        .get("x-goose-coordinator-id")
        .is_some_and(|id| id != &jobs.coordinator_id)
    {
        return HttpOut::error(&ControlError::conflict(
            "Upload belongs to another coordinator",
        ));
    }
    if req.method == "DELETE"
        && let Some(id) = req.path.strip_prefix("/api/v1/uploads/")
    {
        return if jobs.uploads.delete(&control, id) {
            HttpOut::empty(204)
        } else {
            HttpOut::not_found("Unknown upload")
        };
    }
    let Some((socket, prefix)) = body else {
        return unknown_route(req);
    };
    let Some(format) = req.query.get("format").filter(|s| {
        matches!(
            s.as_str(),
            "parquet" | "arrow" | "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "goose"
        )
    }) else {
        return HttpOut::error(&ControlError::invalid_request("Unsupported upload format"));
    };
    let expected_sha256 = match req.headers.get("x-content-sha256") {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
                return HttpOut::error(&ControlError::invalid_request(
                    "X-Content-SHA256 must be a 64-character hex SHA-256 digest",
                ));
            }
            Some(trimmed.to_ascii_lowercase())
        }
        None => None,
    };
    let limit = jobs.upload_limit();
    let length = match req.headers.get("content-length") {
        Some(v) => match v.parse::<u64>() {
            Ok(n) if n > limit => return upload_too_large(),
            Ok(0) => return bad_upload_body(),
            Ok(n) => Some(n),
            Err(_) => return bad_upload_body(),
        },
        None if req.headers.contains_key("transfer-encoding") => None,
        None => return bad_upload_body(),
    };
    let id = format!(
        "upl_{}",
        control.history.next_id().trim_start_matches("job_")
    );
    let (tx, rx) = goose_io::bounded_io_channel(2);
    let input = Input {
        rx,
        packet: io::Cursor::default(),
        eof: false,
    };
    let (ctrl, key, fmt) = (control.clone(), id.clone(), format.clone());
    let stage = crate::spawn_blocking(&control.global, move || {
        ctrl.jobs.stage_upload(&ctrl, &key, &fmt, input)
    });
    let received = receive(req, socket, prefix, length, limit, tx).await;
    let result = stage.await;
    let (bytes, sha256) = match received {
        Ok(pair) => pair,
        Err(ReceiveError::Http(e)) => return e,
        Err(ReceiveError::StageClosed) => {
            return match result {
                Ok(Err(e)) => HttpOut::error(&e),
                Ok(Ok(_)) | Err(_) => HttpOut::error(&ControlError::internal("Upload failed")),
            };
        }
    };
    let mut upload = match result {
        Ok(Ok(upload)) => upload,
        Ok(Err(e)) => return HttpOut::error(&e),
        Err(_) => return HttpOut::error(&ControlError::internal("Upload failed")),
    };
    if let Some(expected) = expected_sha256
        && expected != sha256
    {
        drop(upload);
        return HttpOut::error_with_status(
            422,
            &ControlError::invalid_request(format!(
                "X-Content-SHA256 mismatch: expected {expected}, got {sha256}"
            )),
        );
    }
    upload.sha256 = sha256.clone();
    let expires = upload.expires;
    if let Err(e) = jobs.uploads.publish(
        &control.global,
        id.clone(),
        upload,
        jobs.options.max_cached_result_bytes,
    ) {
        return HttpOut::error(&e);
    }
    HttpOut::json(
        201,
        &json!({
            "upload_id": id,
            "coordinator_id": jobs.coordinator_id,
            "format": format,
            "bytes": bytes,
            "sha256": sha256,
            "expires_at_ms": expires
        }),
    )
}
