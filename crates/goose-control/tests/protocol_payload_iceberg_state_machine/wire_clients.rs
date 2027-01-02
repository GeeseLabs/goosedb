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

//! Independent HTTP/1.1 and PostgreSQL Wire Protocol v3.0 clients for black-box
//! end-to-end state-machine and extreme-payload fuzzing.

use std::collections::BTreeMap;
use std::net::SocketAddr;

use serde_json::Value;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

const PROTOCOL_V3: i32 = 3 << 16;

// PostgreSQL built-in OIDs exercised in Extended Query Parse/Describe/Bind/Execute.
pub const OID_UNSPECIFIED: u32 = 0;
pub const OID_BOOL: u32 = 16;
pub const OID_INT8: u32 = 20;
pub const OID_TEXT: u32 = 25;
pub const OID_JSON: u32 = 114;
pub const OID_FLOAT8: u32 = 701;
pub const OID_NUMERIC: u32 = 1700;
pub const OID_JSONB: u32 = 3802;

#[derive(Debug, Clone)]
pub struct HttpReply {
    pub status: u16,
    pub body: Vec<u8>,
}

impl HttpReply {
    pub fn json(&self) -> Result<Value, String> {
        serde_json::from_slice(&self.body).map_err(|e| {
            format!(
                "invalid JSON response (status {}): {e}; body={}",
                self.status,
                String::from_utf8_lossy(&self.body)
            )
        })
    }

    pub fn text(&self) -> String {
        String::from_utf8_lossy(&self.body).into_owned()
    }
}

pub async fn raw_http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> Result<HttpReply, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("http connect failed: {e}"))?;

    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n");
    let mut has_cl = false;
    let mut has_te = false;
    for (k, v) in headers {
        if k.eq_ignore_ascii_case("content-length") {
            has_cl = true;
        }
        if k.eq_ignore_ascii_case("transfer-encoding") {
            has_te = true;
        }
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(b) = body
        && !has_cl
        && !has_te
    {
        req.push_str(&format!("Content-Length: {}\r\n", b.len()));
    }
    req.push_str("\r\n");

    let mut wire = req.into_bytes();
    if let Some(b) = body {
        wire.extend_from_slice(b);
    }
    stream
        .write_all(&wire)
        .await
        .map_err(|e| format!("http write failed: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("http flush failed: {e}"))?;

    let mut raw = Vec::new();
    stream
        .read_to_end(&mut raw)
        .await
        .map_err(|e| format!("http read failed: {e}"))?;
    parse_http_response(&raw)
}

pub async fn http_post_json(
    addr: SocketAddr,
    path: &str,
    body: &Value,
    token: Option<&str>,
    accept: Option<&str>,
    extra_headers: &[(&str, &str)],
) -> Result<HttpReply, String> {
    let payload = serde_json::to_vec(body).map_err(|e| format!("json encode failed: {e}"))?;
    let auth_val = token.map(|t| format!("Bearer {t}"));
    let mut hdrs: Vec<(&str, &str)> = vec![("Content-Type", "application/json")];
    if let Some(ref a) = auth_val {
        hdrs.push(("Authorization", a.as_str()));
    }
    if let Some(acc) = accept {
        hdrs.push(("Accept", acc));
    }
    hdrs.extend_from_slice(extra_headers);
    raw_http_request(addr, "POST", path, &hdrs, Some(&payload)).await
}

pub async fn http_get(
    addr: SocketAddr,
    path: &str,
    token: Option<&str>,
    accept: Option<&str>,
) -> Result<HttpReply, String> {
    let auth_val = token.map(|t| format!("Bearer {t}"));
    let mut hdrs: Vec<(&str, &str)> = Vec::new();
    if let Some(ref a) = auth_val {
        hdrs.push(("Authorization", a.as_str()));
    }
    if let Some(acc) = accept {
        hdrs.push(("Accept", acc));
    }
    raw_http_request(addr, "GET", path, &hdrs, None).await
}

pub async fn http_upload_chunked(
    addr: SocketAddr,
    path: &str,
    payload: &[u8],
    chunk_size: usize,
    token: Option<&str>,
    sha256_hex: Option<&str>,
) -> Result<HttpReply, String> {
    let mut chunked = Vec::with_capacity(payload.len() + 64);
    for chunk in payload.chunks(chunk_size.max(1)) {
        chunked.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        chunked.extend_from_slice(chunk);
        chunked.extend_from_slice(b"\r\n");
    }
    chunked.extend_from_slice(b"0\r\n\r\n");

    let auth_val = token.map(|t| format!("Bearer {t}"));
    let mut hdrs: Vec<(&str, &str)> = vec![("Transfer-Encoding", "chunked")];
    if let Some(ref a) = auth_val {
        hdrs.push(("Authorization", a.as_str()));
    }
    if let Some(digest) = sha256_hex {
        hdrs.push(("X-Content-SHA256", digest));
    }
    raw_http_request(addr, "POST", path, &hdrs, Some(&chunked)).await
}

/// Starts a chunked `/api/v1/uploads` transfer, sends one partial chunk without the terminating
/// `0\r\n\r\n`, and abruptly closes the TCP connection to verify the server aborts and cleans up.
pub async fn http_upload_truncated_chunked_abort(
    addr: SocketAddr,
    path: &str,
    partial_bytes: &[u8],
    token: Option<&str>,
) -> Result<(), String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("http connect failed: {e}"))?;
    let mut req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n"
    );
    if let Some(tok) = token {
        req.push_str(&format!("Authorization: Bearer {tok}\r\n"));
    }
    req.push_str("\r\n");
    // Advertise more bytes than we send before dropping the connection.
    let advertised = partial_bytes.len() + 4096;
    req.push_str(&format!("{advertised:x}\r\n"));
    let mut wire = req.into_bytes();
    wire.extend_from_slice(partial_bytes);
    stream
        .write_all(&wire)
        .await
        .map_err(|e| format!("truncated upload write failed: {e}"))?;
    stream
        .flush()
        .await
        .map_err(|e| format!("truncated upload flush failed: {e}"))?;
    drop(stream);
    Ok(())
}

fn parse_http_response(raw: &[u8]) -> Result<HttpReply, String> {
    let sep = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "missing HTTP header terminator".to_owned())?;
    let head = std::str::from_utf8(&raw[..sep])
        .map_err(|e| format!("non-UTF8 HTTP response headers: {e}"))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "empty HTTP status line".to_owned())?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| format!("malformed HTTP status line: {status_line}"))?
        .parse()
        .map_err(|e| format!("invalid HTTP status code in {status_line}: {e}"))?;

    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }

    let raw_body = &raw[sep + 4..];
    let body = if headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"))
    {
        decode_chunked_body(raw_body)?
    } else if let Some(cl) = headers.get("content-length") {
        let expected: usize = cl
            .parse()
            .map_err(|e| format!("invalid Content-Length '{cl}': {e}"))?;
        if raw_body.len() != expected {
            return Err(format!(
                "Content-Length mismatch: header {expected} != actual {}",
                raw_body.len()
            ));
        }
        raw_body.to_vec()
    } else {
        raw_body.to_vec()
    };

    Ok(HttpReply { status, body })
}

fn decode_chunked_body(mut rest: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    loop {
        let crlf = rest
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| "truncated chunk size line".to_owned())?;
        let line =
            std::str::from_utf8(&rest[..crlf]).map_err(|e| format!("non-UTF8 chunk size: {e}"))?;
        let hex = line.split(';').next().unwrap_or("").trim();
        let size = usize::from_str_radix(hex, 16)
            .map_err(|e| format!("invalid chunk size '{hex}': {e}"))?;
        rest = &rest[crlf + 2..];
        if size == 0 {
            if !rest.starts_with(b"\r\n") {
                return Err("missing terminal CRLF after 0-chunk".to_owned());
            }
            return Ok(out);
        }
        if rest.len() < size + 2 {
            return Err(format!(
                "truncated chunk payload: need {}, have {}",
                size + 2,
                rest.len()
            ));
        }
        out.extend_from_slice(&rest[..size]);
        if &rest[size..size + 2] != b"\r\n" {
            return Err("missing CRLF after chunk payload".to_owned());
        }
        rest = &rest[size + 2..];
    }
}

/// Independent RFC 4180 CSV parser handling quoted fields, doubled quotes, embedded newlines,
/// and embedded NUL bytes.
pub fn parse_csv_bytes(data: &[u8]) -> Result<Vec<Vec<String>>, String> {
    let text = std::str::from_utf8(data).map_err(|e| format!("non-UTF8 CSV response: {e}"))?;
    let bytes = text.as_bytes();
    let mut rows: Vec<Vec<String>> = Vec::new();
    let mut row: Vec<String> = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let mut field = Vec::new();
        if bytes[i] == b'"' {
            i += 1;
            let mut closed = false;
            while i < bytes.len() {
                if bytes[i] == b'"' {
                    if i + 1 < bytes.len() && bytes[i + 1] == b'"' {
                        field.push(b'"');
                        i += 2;
                    } else {
                        i += 1;
                        closed = true;
                        break;
                    }
                } else {
                    field.push(bytes[i]);
                    i += 1;
                }
            }
            if !closed {
                return Err("unterminated quoted CSV field".to_owned());
            }
        } else {
            while i < bytes.len() && !matches!(bytes[i], b',' | b'\r' | b'\n') {
                field.push(bytes[i]);
                i += 1;
            }
        }
        let s = String::from_utf8(field).map_err(|e| format!("invalid UTF-8 in CSV field: {e}"))?;
        row.push(s);
        if i < bytes.len() && bytes[i] == b',' {
            i += 1;
            if i == bytes.len() {
                row.push(String::new());
                rows.push(std::mem::take(&mut row));
            }
        } else if i < bytes.len() && (bytes[i] == b'\r' || bytes[i] == b'\n') {
            if bytes[i] == b'\r' && i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                i += 2;
            } else {
                i += 1;
            }
            rows.push(std::mem::take(&mut row));
        } else {
            rows.push(std::mem::take(&mut row));
        }
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Independent PGWire v3.0 client (Simple + Extended Parse/Describe/Bind/Execute)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub enum PgParam {
    Null,
    Text(Vec<u8>),
    Binary(Vec<u8>),
}

impl PgParam {
    pub fn text(s: &str) -> Self {
        Self::Text(s.as_bytes().to_vec())
    }

    pub fn bin_i64(v: i64) -> Self {
        Self::Binary(v.to_be_bytes().to_vec())
    }

    pub fn bin_f64(v: f64) -> Self {
        Self::Binary(v.to_be_bytes().to_vec())
    }

    pub fn bin_bool(v: bool) -> Self {
        Self::Binary(vec![u8::from(v)])
    }

    pub fn bin_jsonb(json: &str) -> Self {
        let mut out = Vec::with_capacity(1 + json.len());
        out.push(1);
        out.extend_from_slice(json.as_bytes());
        Self::Binary(out)
    }

    /// Encodes a decimal string as a PostgreSQL binary `NUMERIC` payload (base-10000 groups).
    pub fn bin_numeric(decimal_text: &str) -> Self {
        let (sign, digits) = match decimal_text.strip_prefix('-') {
            Some(rest) => (0x4000_u16, rest),
            None => (0_u16, decimal_text),
        };
        let (whole, fraction) = digits.split_once('.').unwrap_or((digits, ""));
        let whole_pad = (4 - (whole.len() % 4)) % 4;
        let frac_pad = (4 - (fraction.len() % 4)) % 4;
        let padded = format!(
            "{}{whole}{fraction}{}",
            "0".repeat(whole_pad),
            "0".repeat(frac_pad),
        );
        let groups: Vec<u16> = padded
            .as_bytes()
            .chunks(4)
            .map(|c| c.iter().fold(0_u16, |n, b| n * 10 + u16::from(b - b'0')))
            .collect();
        let first = groups.iter().position(|g| *g != 0);
        let last = groups.iter().rposition(|g| *g != 0);
        let (sig, weight) = match (first, last) {
            (Some(a), Some(b)) => (
                &groups[a..=b],
                whole.len().div_ceil(4) as i16 - 1 - a as i16,
            ),
            _ => (&[][..], 0_i16),
        };
        let mut out = Vec::with_capacity(8 + sig.len() * 2);
        out.extend_from_slice(&(sig.len() as u16).to_be_bytes());
        out.extend_from_slice(&weight.to_be_bytes());
        out.extend_from_slice(&sign.to_be_bytes());
        out.extend_from_slice(&(fraction.len() as u16).to_be_bytes());
        for g in sig {
            out.extend_from_slice(&g.to_be_bytes());
        }
        Self::Binary(out)
    }

    fn is_binary(&self) -> bool {
        matches!(self, Self::Binary(_))
    }
}

#[derive(Debug, Clone)]
pub struct PgErrorInfo {
    pub sqlstate: String,
    pub message: String,
}

#[derive(Debug)]
pub struct PgQueryOutput {
    pub cols: Vec<String>,
    pub param_oids: Vec<u32>,
    pub rows: Vec<Vec<Option<Vec<u8>>>>,
    pub suspended_count: usize,
}

pub struct PgWireClient {
    stream: TcpStream,
}

fn pg_msg(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(tag);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

fn parse_pg_error(body: &[u8]) -> PgErrorInfo {
    let mut sqlstate = String::new();
    let mut message = String::new();
    let mut i = 0usize;
    while i < body.len() && body[i] != 0 {
        let code = body[i];
        i += 1;
        let nul = body[i..]
            .iter()
            .position(|&b| b == 0)
            .map_or(body.len(), |off| i + off);
        let val = String::from_utf8_lossy(&body[i..nul]).into_owned();
        if code == b'C' {
            sqlstate = val;
        } else if code == b'M' {
            message = val;
        }
        i = (nul + 1).min(body.len());
    }
    PgErrorInfo { sqlstate, message }
}

fn parse_row_desc(body: &[u8]) -> Result<Vec<String>, String> {
    if body.len() < 2 {
        return Err("truncated RowDescription".to_owned());
    }
    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut cols = Vec::with_capacity(n);
    for _ in 0..n {
        let nul = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| "unterminated column name in RowDescription".to_owned())?;
        let name = std::str::from_utf8(&rest[..nul])
            .map_err(|e| format!("non-UTF8 column name: {e}"))?
            .to_owned();
        if rest.len() < nul + 1 + 18 {
            return Err("truncated column metadata in RowDescription".to_owned());
        }
        cols.push(name);
        rest = &rest[nul + 1 + 18..];
    }
    Ok(cols)
}

fn parse_param_desc(body: &[u8]) -> Result<Vec<u32>, String> {
    if body.len() < 2 {
        return Err("truncated ParameterDescription".to_owned());
    }
    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
    if body.len() != 2 + n * 4 {
        return Err(format!(
            "ParameterDescription length mismatch: expected {}, got {}",
            2 + n * 4,
            body.len()
        ));
    }
    let mut oids = Vec::with_capacity(n);
    for i in 0..n {
        let off = 2 + i * 4;
        oids.push(u32::from_be_bytes(body[off..off + 4].try_into().unwrap()));
    }
    Ok(oids)
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<Vec<u8>>>, String> {
    if body.len() < 2 {
        return Err("truncated DataRow".to_owned());
    }
    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut cells = Vec::with_capacity(n);
    for _ in 0..n {
        if rest.len() < 4 {
            return Err("truncated DataRow length".to_owned());
        }
        let len = i32::from_be_bytes(rest[..4].try_into().unwrap());
        rest = &rest[4..];
        if len < 0 {
            cells.push(None);
        } else {
            let sz = len as usize;
            if rest.len() < sz {
                return Err("truncated DataRow field".to_owned());
            }
            cells.push(Some(rest[..sz].to_vec()));
            rest = &rest[sz..];
        }
    }
    if !rest.is_empty() {
        return Err(format!("trailing {} bytes in DataRow", rest.len()));
    }
    Ok(cells)
}

impl PgWireClient {
    pub async fn connect(addr: SocketAddr, user: &str, password: &str) -> Result<Self, String> {
        let mut stream = TcpStream::connect(addr)
            .await
            .map_err(|e| format!("pg connect failed: {e}"))?;
        let mut body = Vec::new();
        body.extend_from_slice(&PROTOCOL_V3.to_be_bytes());
        body.extend_from_slice(b"user\0");
        body.extend_from_slice(user.as_bytes());
        body.push(0);
        body.extend_from_slice(b"database\0goose\0\0");

        let mut frame = Vec::with_capacity(4 + body.len());
        frame.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        frame.extend_from_slice(&body);
        stream
            .write_all(&frame)
            .await
            .map_err(|e| format!("pg startup write failed: {e}"))?;
        stream.flush().await.map_err(|e| e.to_string())?;

        let mut client = Self { stream };
        loop {
            let (tag, payload) = client.read_frame().await?;
            match tag {
                b'R' => {
                    if payload.len() < 4 {
                        return Err("truncated Authentication frame".to_owned());
                    }
                    let code = i32::from_be_bytes(payload[..4].try_into().unwrap());
                    if code == 3 {
                        let mut p = password.as_bytes().to_vec();
                        p.push(0);
                        client.write_all(&pg_msg(b'p', &p)).await?;
                    } else if code != 0 {
                        return Err(format!("unexpected PG auth code {code}"));
                    }
                }
                b'S' | b'K' => {}
                b'Z' => return Ok(client),
                b'E' => {
                    let e = parse_pg_error(&payload);
                    return Err(format!("PG startup error [{}]: {}", e.sqlstate, e.message));
                }
                other => return Err(format!("unexpected PG startup tag '{}'", other as char)),
            }
        }
    }

    async fn write_all(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.stream
            .write_all(bytes)
            .await
            .map_err(|e| format!("pg write failed: {e}"))?;
        self.stream
            .flush()
            .await
            .map_err(|e| format!("pg flush failed: {e}"))
    }

    async fn read_frame(&mut self) -> Result<(u8, Vec<u8>), String> {
        let mut hdr = [0u8; 5];
        self.stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| format!("pg header read failed: {e}"))?;
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap());
        if len < 4 {
            return Err(format!("invalid PG frame length {len}"));
        }
        let mut body = vec![0u8; (len - 4) as usize];
        self.stream
            .read_exact(&mut body)
            .await
            .map_err(|e| format!("pg body read failed: {e}"))?;
        Ok((hdr[0], body))
    }

    pub async fn simple_query(
        &mut self,
        sql: &str,
    ) -> Result<Result<PgQueryOutput, PgErrorInfo>, String> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.write_all(&pg_msg(b'Q', &payload)).await?;

        let mut cols = Vec::new();
        let mut rows = Vec::new();
        let mut pg_err = None;
        loop {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'T' => cols = parse_row_desc(&body)?,
                b'D' => rows.push(parse_data_row(&body)?),
                b'C' | b'I' | b'N' | b'S' => {}
                b'E' => pg_err = Some(parse_pg_error(&body)),
                b'Z' => {
                    return match pg_err {
                        Some(err) => Ok(Err(err)),
                        None => Ok(Ok(PgQueryOutput {
                            cols,
                            param_oids: Vec::new(),
                            rows,
                            suspended_count: 0,
                        })),
                    };
                }
                other => return Err(format!("unexpected simple query tag '{}'", other as char)),
            }
        }
    }

    /// Full Extended Query flow: `Parse` -> `Describe(S)` -> `Bind` -> `Describe(P)` ->
    /// chunked `Execute(max_rows)` (observing `PortalSuspended`) -> `Sync`.
    pub async fn extended_query(
        &mut self,
        stmt_name: &str,
        portal_name: &str,
        sql: &str,
        declared_oids: &[u32],
        params: &[PgParam],
        max_rows: i32,
    ) -> Result<Result<PgQueryOutput, PgErrorInfo>, String> {
        let mut wire = Vec::new();

        // Parse
        let mut parse_body = Vec::new();
        parse_body.extend_from_slice(stmt_name.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&(declared_oids.len() as i16).to_be_bytes());
        for &oid in declared_oids {
            parse_body.extend_from_slice(&(oid as i32).to_be_bytes());
        }
        wire.extend_from_slice(&pg_msg(b'P', &parse_body));

        // Describe Statement
        let mut desc_stmt = vec![b'S'];
        desc_stmt.extend_from_slice(stmt_name.as_bytes());
        desc_stmt.push(0);
        wire.extend_from_slice(&pg_msg(b'D', &desc_stmt));

        // Bind (per-parameter format codes: 0 = text, 1 = binary; result format = text)
        let mut bind_body = Vec::new();
        bind_body.extend_from_slice(portal_name.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(stmt_name.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            let fmt: i16 = if p.is_binary() { 1 } else { 0 };
            bind_body.extend_from_slice(&fmt.to_be_bytes());
        }
        bind_body.extend_from_slice(&(params.len() as i16).to_be_bytes());
        for p in params {
            match p {
                PgParam::Null => bind_body.extend_from_slice(&(-1_i32).to_be_bytes()),
                PgParam::Text(b) | PgParam::Binary(b) => {
                    bind_body.extend_from_slice(&(b.len() as i32).to_be_bytes());
                    bind_body.extend_from_slice(b);
                }
            }
        }
        bind_body.extend_from_slice(&0_i16.to_be_bytes()); // all text results
        wire.extend_from_slice(&pg_msg(b'B', &bind_body));

        // Describe Portal
        let mut desc_portal = vec![b'P'];
        desc_portal.extend_from_slice(portal_name.as_bytes());
        desc_portal.push(0);
        wire.extend_from_slice(&pg_msg(b'D', &desc_portal));

        // First Execute + Flush
        let mut exec_body = Vec::new();
        exec_body.extend_from_slice(portal_name.as_bytes());
        exec_body.push(0);
        exec_body.extend_from_slice(&max_rows.to_be_bytes());
        wire.extend_from_slice(&pg_msg(b'E', &exec_body));
        wire.extend_from_slice(&pg_msg(b'H', &[]));

        self.write_all(&wire).await?;

        let mut cols = Vec::new();
        let mut param_oids = Vec::new();
        let mut rows = Vec::new();
        let mut suspended_count = 0usize;
        let mut pg_err = None;

        loop {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'1' | b'2' | b'n' | b'N' | b'S' => {}
                b't' => param_oids = parse_param_desc(&body)?,
                b'T' => cols = parse_row_desc(&body)?,
                b'D' => rows.push(parse_data_row(&body)?),
                b's' => {
                    suspended_count += 1;
                    let mut next = pg_msg(b'E', &exec_body);
                    next.extend_from_slice(&pg_msg(b'H', &[]));
                    self.write_all(&next).await?;
                }
                b'C' | b'I' => break,
                b'E' => {
                    pg_err = Some(parse_pg_error(&body));
                    break;
                }
                other => return Err(format!("unexpected extended query tag '{}'", other as char)),
            }
        }

        // Always close named resources & Sync back to ReadyForQuery.
        let mut finish = Vec::new();
        if !portal_name.is_empty() && pg_err.is_none() {
            let mut close_p = vec![b'P'];
            close_p.extend_from_slice(portal_name.as_bytes());
            close_p.push(0);
            finish.extend_from_slice(&pg_msg(b'C', &close_p));
        }
        if !stmt_name.is_empty() && pg_err.is_none() {
            let mut close_s = vec![b'S'];
            close_s.extend_from_slice(stmt_name.as_bytes());
            close_s.push(0);
            finish.extend_from_slice(&pg_msg(b'C', &close_s));
        }
        finish.extend_from_slice(&pg_msg(b'S', &[]));
        self.write_all(&finish).await?;

        loop {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'3' | b'N' | b'S' => {}
                b'E' => {
                    if pg_err.is_none() {
                        pg_err = Some(parse_pg_error(&body));
                    }
                }
                b'Z' => {
                    return match pg_err {
                        Some(err) => Ok(Err(err)),
                        None => Ok(Ok(PgQueryOutput {
                            cols,
                            param_oids,
                            rows,
                            suspended_count,
                        })),
                    };
                }
                other => return Err(format!("unexpected sync tag '{}'", other as char)),
            }
        }
    }

    /// Executes a portal with `max_rows = 1`, confirms `PortalSuspended`, and drops the socket
    /// abruptly without closing or syncing to stress server `portal_pool` release on disconnect.
    pub async fn execute_suspended_then_disconnect(mut self, sql: &str) -> Result<(), String> {
        let mut wire = Vec::new();
        let mut parse_body = vec![0];
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&0_i16.to_be_bytes());
        wire.extend_from_slice(&pg_msg(b'P', &parse_body));

        let mut bind_body = vec![0, 0];
        bind_body.extend_from_slice(&0_i16.to_be_bytes());
        bind_body.extend_from_slice(&0_i16.to_be_bytes());
        bind_body.extend_from_slice(&0_i16.to_be_bytes());
        wire.extend_from_slice(&pg_msg(b'B', &bind_body));

        let mut exec_body = vec![0];
        exec_body.extend_from_slice(&1_i32.to_be_bytes());
        wire.extend_from_slice(&pg_msg(b'E', &exec_body));
        wire.extend_from_slice(&pg_msg(b'H', &[]));

        self.write_all(&wire).await?;
        let mut saw_suspended = false;
        while !saw_suspended {
            let (tag, body) = self.read_frame().await?;
            match tag {
                b'1' | b'2' | b'T' | b'D' | b'N' | b'S' => {}
                b's' => saw_suspended = true,
                b'C' => break,
                b'E' => {
                    let e = parse_pg_error(&body);
                    return Err(format!(
                        "unexpected PG error before disconnect: {}",
                        e.message
                    ));
                }
                other => {
                    return Err(format!(
                        "unexpected tag '{}' before disconnect",
                        other as char
                    ));
                }
            }
        }
        drop(self.stream);
        Ok(())
    }
}
