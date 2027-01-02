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

//! Independent PostgreSQL Wire Protocol v3.0 raw TCP client for differential
//! fuzzing of Simple Query, Extended Query (`Parse`/`Bind`/`Describe`/`Execute`
//! with `PortalSuspended`), unnamed/named portal lifecycle, and abrupt client
//! disconnects.

use std::net::SocketAddr;

use goose_ir::ScalarValue;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use crate::http_parse::TableResult;

const PROTOCOL_V3: i32 = 3 << 16;

pub struct PgClient {
    stream: TcpStream,
}

#[derive(Debug)]
pub struct PgFrame {
    pub tag: u8,
    pub body: Vec<u8>,
}

#[derive(Debug)]
pub struct PgQueryResult {
    pub cols: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
    pub suspended_count: usize,
}

fn build_msg(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + payload.len());
    buf.push(tag);
    buf.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    buf.extend_from_slice(payload);
    buf
}

fn parse_row_description(body: &[u8]) -> Result<Vec<String>, String> {
    if body.len() < 2 {
        return Err("truncated RowDescription".to_owned());
    }
    let count = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut cols = Vec::with_capacity(count);
    for _ in 0..count {
        let nul = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| "unterminated column name in RowDescription".to_owned())?;
        let name = std::str::from_utf8(&rest[..nul])
            .map_err(|e| e.to_string())?
            .to_owned();
        if rest.len() < nul + 1 + 18 {
            return Err("truncated column metadata in RowDescription".to_owned());
        }
        cols.push(name);
        rest = &rest[nul + 1 + 18..];
    }
    if !rest.is_empty() {
        return Err(format!("trailing {} bytes in RowDescription", rest.len()));
    }
    Ok(cols)
}

fn parse_data_row(body: &[u8]) -> Result<Vec<Option<String>>, String> {
    if body.len() < 2 {
        return Err("truncated DataRow".to_owned());
    }
    let count = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut rest = &body[2..];
    let mut cells = Vec::with_capacity(count);
    for _ in 0..count {
        if rest.len() < 4 {
            return Err("truncated DataRow field length".to_owned());
        }
        let len = i32::from_be_bytes(rest[..4].try_into().unwrap());
        rest = &rest[4..];
        if len < 0 {
            cells.push(None);
        } else {
            let n = len as usize;
            if rest.len() < n {
                return Err("truncated DataRow field payload".to_owned());
            }
            let s = std::str::from_utf8(&rest[..n])
                .map_err(|e| format!("invalid UTF-8 in DataRow: {e}"))?
                .to_owned();
            cells.push(Some(s));
            rest = &rest[n..];
        }
    }
    if !rest.is_empty() {
        return Err(format!("trailing {} bytes in DataRow", rest.len()));
    }
    Ok(cells)
}

fn error_text(body: &[u8]) -> String {
    String::from_utf8_lossy(body)
        .trim_end_matches('\0')
        .replace('\0', " | ")
}

impl PgClient {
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
            let msg = client.read_frame().await?;
            match msg.tag {
                b'R' => {
                    if msg.body.len() < 4 {
                        return Err("truncated Authentication frame".to_owned());
                    }
                    let code = i32::from_be_bytes(msg.body[..4].try_into().unwrap());
                    if code == 3 {
                        let mut p = password.as_bytes().to_vec();
                        p.push(0);
                        client.write_raw(&build_msg(b'p', &p)).await?;
                    } else if code != 0 {
                        return Err(format!("unexpected PG auth code {code}"));
                    }
                }
                b'S' | b'K' => {}
                b'Z' => return Ok(client),
                b'E' => return Err(format!("PG startup error: {}", error_text(&msg.body))),
                other => {
                    return Err(format!(
                        "unexpected frame '{}' during startup",
                        other as char
                    ));
                }
            }
        }
    }

    pub async fn write_raw(&mut self, bytes: &[u8]) -> Result<(), String> {
        self.stream
            .write_all(bytes)
            .await
            .map_err(|e| format!("pg write failed: {e}"))?;
        self.stream
            .flush()
            .await
            .map_err(|e| format!("pg flush failed: {e}"))
    }

    pub async fn read_frame(&mut self) -> Result<PgFrame, String> {
        let mut hdr = [0u8; 5];
        self.stream
            .read_exact(&mut hdr)
            .await
            .map_err(|e| format!("pg read header failed: {e}"))?;
        let tag = hdr[0];
        let len = i32::from_be_bytes(hdr[1..5].try_into().unwrap());
        if len < 4 {
            return Err(format!("invalid PG frame length {len}"));
        }
        let mut body = vec![0u8; (len - 4) as usize];
        self.stream
            .read_exact(&mut body)
            .await
            .map_err(|e| format!("pg read body failed: {e}"))?;
        Ok(PgFrame { tag, body })
    }

    pub async fn simple_query(&mut self, sql: &str) -> Result<PgQueryResult, String> {
        let mut payload = sql.as_bytes().to_vec();
        payload.push(0);
        self.write_raw(&build_msg(b'Q', &payload)).await?;

        let mut cols = Vec::new();
        let mut rows = Vec::new();
        loop {
            let msg = self.read_frame().await?;
            match msg.tag {
                b'T' => cols = parse_row_description(&msg.body)?,
                b'D' => rows.push(parse_data_row(&msg.body)?),
                b'C' | b'I' | b'N' => {}
                b'Z' => {
                    return Ok(PgQueryResult {
                        cols,
                        rows,
                        suspended_count: 0,
                    });
                }
                b'E' => {
                    let err = error_text(&msg.body);
                    loop {
                        if self.read_frame().await?.tag == b'Z' {
                            break;
                        }
                    }
                    return Err(format!("PG simple query error: {err}"));
                }
                other => return Err(format!("unexpected simple query frame '{}'", other as char)),
            }
        }
    }

    /// Runs `Parse -> Bind -> Describe('P') -> Execute(max_rows)` in a loop
    /// handling `PortalSuspended ('s')` until `CommandComplete ('C')`, then `Sync`.
    pub async fn extended_query_paged(
        &mut self,
        stmt_name: &str,
        portal_name: &str,
        sql: &str,
        max_rows: i32,
    ) -> Result<PgQueryResult, String> {
        let mut batch = Vec::new();
        // Parse
        let mut parse_body = Vec::new();
        parse_body.extend_from_slice(stmt_name.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&0i16.to_be_bytes());
        batch.extend_from_slice(&build_msg(b'P', &parse_body));

        // Bind
        let mut bind_body = Vec::new();
        bind_body.extend_from_slice(portal_name.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(stmt_name.as_bytes());
        bind_body.push(0);
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // param format count
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // param value count
        bind_body.extend_from_slice(&0i16.to_be_bytes()); // result format count (all text)
        batch.extend_from_slice(&build_msg(b'B', &bind_body));

        // Describe Portal
        let mut desc_body = vec![b'P'];
        desc_body.extend_from_slice(portal_name.as_bytes());
        desc_body.push(0);
        batch.extend_from_slice(&build_msg(b'D', &desc_body));

        // First Execute + Flush
        let mut exec_body = Vec::new();
        exec_body.extend_from_slice(portal_name.as_bytes());
        exec_body.push(0);
        exec_body.extend_from_slice(&max_rows.to_be_bytes());
        batch.extend_from_slice(&build_msg(b'E', &exec_body));
        batch.extend_from_slice(&build_msg(b'H', &[]));
        self.write_raw(&batch).await?;

        let mut cols = Vec::new();
        let mut rows = Vec::new();
        let mut suspended_count = 0usize;
        let mut saw_parse = false;
        let mut saw_bind = false;

        loop {
            let msg = self.read_frame().await?;
            match msg.tag {
                b'1' => saw_parse = true,
                b'2' => saw_bind = true,
                b'T' => cols = parse_row_description(&msg.body)?,
                b'n' => {}
                b'D' => rows.push(parse_data_row(&msg.body)?),
                b's' => {
                    suspended_count += 1;
                    let mut next = Vec::new();
                    next.extend_from_slice(&build_msg(b'E', &exec_body));
                    next.extend_from_slice(&build_msg(b'H', &[]));
                    self.write_raw(&next).await?;
                }
                b'C' => {
                    self.write_raw(&build_msg(b'S', &[])).await?;
                }
                b'Z' => {
                    if !saw_parse || !saw_bind {
                        return Err(format!(
                            "missing ParseComplete/BindComplete (parse={saw_parse}, bind={saw_bind})"
                        ));
                    }
                    return Ok(PgQueryResult {
                        cols,
                        rows,
                        suspended_count,
                    });
                }
                b'E' => {
                    let err = error_text(&msg.body);
                    let _ = self.write_raw(&build_msg(b'S', &[])).await;
                    loop {
                        if self.read_frame().await?.tag == b'Z' {
                            break;
                        }
                    }
                    return Err(format!("PG extended query error: {err}"));
                }
                other => {
                    return Err(format!(
                        "unexpected extended query frame '{}'",
                        other as char
                    ));
                }
            }
        }
    }

    /// Opens a suspended portal (`max_rows = 1`) and returns once `PortalSuspended ('s')`
    /// is observed, leaving the portal pinned on the server until closed, synced, or dropped.
    pub async fn open_suspended_portal(
        &mut self,
        portal_name: &str,
        sql: &str,
    ) -> Result<(), String> {
        let mut batch = Vec::new();
        let mut parse_body = Vec::new();
        parse_body.push(0); // unnamed stmt
        parse_body.extend_from_slice(sql.as_bytes());
        parse_body.push(0);
        parse_body.extend_from_slice(&0i16.to_be_bytes());
        batch.extend_from_slice(&build_msg(b'P', &parse_body));

        let mut bind_body = Vec::new();
        bind_body.extend_from_slice(portal_name.as_bytes());
        bind_body.push(0);
        bind_body.push(0); // unnamed stmt
        bind_body.extend_from_slice(&0i16.to_be_bytes());
        bind_body.extend_from_slice(&0i16.to_be_bytes());
        bind_body.extend_from_slice(&0i16.to_be_bytes());
        batch.extend_from_slice(&build_msg(b'B', &bind_body));

        let mut exec_body = Vec::new();
        exec_body.extend_from_slice(portal_name.as_bytes());
        exec_body.push(0);
        exec_body.extend_from_slice(&1i32.to_be_bytes());
        batch.extend_from_slice(&build_msg(b'E', &exec_body));
        batch.extend_from_slice(&build_msg(b'H', &[]));
        self.write_raw(&batch).await?;

        loop {
            let msg = self.read_frame().await?;
            match msg.tag {
                b'1' | b'2' | b'T' | b'D' => {}
                b's' => return Ok(()),
                b'C' => return Err("expected PortalSuspended, got CommandComplete".to_owned()),
                b'E' => {
                    return Err(format!(
                        "open_suspended_portal error: {}",
                        error_text(&msg.body)
                    ));
                }
                other => return Err(format!("unexpected frame '{}'", other as char)),
            }
        }
    }

    pub async fn close_portal_and_sync(&mut self, portal_name: &str) -> Result<(), String> {
        let mut close_body = vec![b'P'];
        close_body.extend_from_slice(portal_name.as_bytes());
        close_body.push(0);
        let mut batch = build_msg(b'C', &close_body);
        batch.extend_from_slice(&build_msg(b'S', &[]));
        self.write_raw(&batch).await?;
        loop {
            let msg = self.read_frame().await?;
            match msg.tag {
                b'3' => {}
                b'Z' => return Ok(()),
                b'E' => return Err(format!("close portal error: {}", error_text(&msg.body))),
                other => return Err(format!("unexpected frame '{}'", other as char)),
            }
        }
    }

    pub async fn sync(&mut self) -> Result<(), String> {
        self.write_raw(&build_msg(b'S', &[])).await?;
        let msg = self.read_frame().await?;
        match msg.tag {
            b'Z' => Ok(()),
            b'E' => Err(format!("sync error: {}", error_text(&msg.body))),
            other => Err(format!("unexpected frame '{}' during sync", other as char)),
        }
    }

    pub async fn terminate(mut self) {
        let _ = self.write_raw(&build_msg(b'X', &[])).await;
    }
}

fn pg_expected_text(v: &ScalarValue) -> Option<String> {
    match v {
        ScalarValue::Null(_) => None,
        ScalarValue::Boolean(b) => Some(if *b { "t" } else { "f" }.to_owned()),
        ScalarValue::Utf8(s) => Some(s.clone()),
        ScalarValue::Variant(var) => Some(var.to_json_string()),
        ScalarValue::Date32(_) => {
            let s = v.to_string();
            Some(s.strip_prefix('+').unwrap_or(&s).to_owned())
        }
        ScalarValue::TimestampMicros(_) => {
            let s = format!("{v}+00");
            Some(s.strip_prefix('+').unwrap_or(&s).to_owned())
        }
        ScalarValue::Float32(f) => Some(pg_float_text(f64::from(*f), f)),
        ScalarValue::Float64(f) => Some(pg_float_text(*f, f)),
        other => Some(other.to_string()),
    }
}

fn pg_float_text(wide: f64, value: &(impl std::fmt::Display + std::fmt::LowerExp)) -> String {
    let mag = wide.abs();
    if wide.is_infinite() {
        if wide > 0.0 { "Infinity" } else { "-Infinity" }.to_owned()
    } else if mag != 0.0 && !(1e-4..1e15).contains(&mag) && !wide.is_nan() {
        format!("{value:e}")
    } else {
        value.to_string()
    }
}

pub fn verify_pg_result(res: &PgQueryResult, gt: &TableResult) -> Result<(), String> {
    if res.cols != gt.cols {
        return Err(format!("PG cols {:?} != {:?}", res.cols, gt.cols));
    }
    if res.rows.len() != gt.rows.len() {
        return Err(format!(
            "PG row count {} != expected {}",
            res.rows.len(),
            gt.rows.len()
        ));
    }
    for (r, row) in res.rows.iter().enumerate() {
        if row.len() != gt.cols.len() {
            return Err(format!("PG row {r} width mismatch"));
        }
        for (c, cell) in row.iter().enumerate() {
            let exp = pg_expected_text(&gt.rows[r][c]);
            if cell != &exp {
                return Err(format!("PG ({r},{c}): got {cell:?}, expected {exp:?}"));
            }
        }
    }
    Ok(())
}
