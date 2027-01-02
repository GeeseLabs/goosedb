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

//! Independent HTTP/1.1, chunked-encoding, RFC 8259 JSON, RFC 4180 CSV/TSV
//! parsers and differential cell verifiers for control-plane protocol fuzzing.

use std::collections::HashMap;
use std::net::SocketAddr;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::RowVector;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

// ---------------------------------------------------------------------------
// Ground-truth table representation
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct TableResult {
    pub cols: Vec<String>,
    pub types: Vec<DataType>,
    pub rows: Vec<Vec<ScalarValue>>,
}

impl TableResult {
    pub fn from_batches(cols: Vec<String>, types: Vec<DataType>, batches: &[RowVector]) -> Self {
        let mut rows = Vec::new();
        for b in batches {
            let compact = b.compact();
            for r in 0..compact.num_rows {
                rows.push(compact.get_row(r));
            }
        }
        Self { cols, types, rows }
    }
}

// ---------------------------------------------------------------------------
// Independent HTTP/1.1 raw TCP client & chunked decoder
// ---------------------------------------------------------------------------

#[derive(Debug)]
pub struct RawHttpResponse {
    pub status: u16,
    pub headers: HashMap<String, String>,
    pub body: Vec<u8>,
    pub was_chunked: bool,
}

pub async fn raw_http_request(
    addr: SocketAddr,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<&[u8]>,
) -> Result<RawHttpResponse, String> {
    let mut stream = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("tcp connect failed: {e}"))?;

    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n");
    for (k, v) in headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    if let Some(b) = body {
        req.push_str(&format!("Content-Length: {}\r\n", b.len()));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .await
        .map_err(|e| format!("http write headers failed: {e}"))?;
    if let Some(b) = body {
        stream
            .write_all(b)
            .await
            .map_err(|e| format!("http write body failed: {e}"))?;
    }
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

pub fn parse_http_response(raw: &[u8]) -> Result<RawHttpResponse, String> {
    let hdr_end = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| "missing HTTP header terminator \\r\\n\\r\\n".to_owned())?;
    let head_str = std::str::from_utf8(&raw[..hdr_end])
        .map_err(|e| format!("invalid UTF-8 in HTTP headers: {e}"))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| "empty HTTP response".to_owned())?;
    let mut parts = status_line.split_whitespace();
    let proto = parts
        .next()
        .ok_or_else(|| format!("malformed status line: {status_line:?}"))?;
    if !proto.starts_with("HTTP/1.") {
        return Err(format!("unexpected HTTP protocol: {proto:?}"));
    }
    let status: u16 = parts
        .next()
        .ok_or_else(|| format!("missing status code: {status_line:?}"))?
        .parse()
        .map_err(|e| format!("invalid status code in {status_line:?}: {e}"))?;

    let mut headers = HashMap::new();
    for line in lines {
        let (k, v) = line
            .split_once(':')
            .ok_or_else(|| format!("malformed header line: {line:?}"))?;
        headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
    }

    let body_raw = &raw[hdr_end + 4..];
    let is_chunked = headers
        .get("transfer-encoding")
        .is_some_and(|v| v.to_ascii_lowercase().contains("chunked"));
    let body = if is_chunked {
        decode_chunked(body_raw)?
    } else if let Some(cl) = headers.get("content-length") {
        let expected: usize = cl
            .parse()
            .map_err(|e| format!("invalid Content-Length {cl:?}: {e}"))?;
        if body_raw.len() != expected {
            return Err(format!(
                "Content-Length mismatch: header={expected}, actual={}",
                body_raw.len()
            ));
        }
        body_raw.to_vec()
    } else {
        body_raw.to_vec()
    };

    Ok(RawHttpResponse {
        status,
        headers,
        body,
        was_chunked: is_chunked,
    })
}

pub fn decode_chunked(data: &[u8]) -> Result<Vec<u8>, String> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    loop {
        let rel_crlf = data[pos..]
            .windows(2)
            .position(|w| w == b"\r\n")
            .ok_or_else(|| format!("unterminated chunk size line at offset {pos}"))?;
        let size_line = std::str::from_utf8(&data[pos..pos + rel_crlf])
            .map_err(|e| format!("invalid UTF-8 chunk size: {e}"))?;
        let size_hex = size_line.split(';').next().unwrap_or("").trim();
        let chunk_len = usize::from_str_radix(size_hex, 16)
            .map_err(|e| format!("invalid chunk size {size_hex:?}: {e}"))?;
        pos += rel_crlf + 2;
        if chunk_len == 0 {
            if data.get(pos..pos + 2) != Some(b"\r\n") {
                return Err(format!(
                    "missing final CRLF after 0-length chunk at offset {pos}"
                ));
            }
            pos += 2;
            if pos != data.len() {
                return Err(format!(
                    "trailing {} bytes after terminating chunk",
                    data.len() - pos
                ));
            }
            return Ok(out);
        }
        if pos + chunk_len + 2 > data.len() {
            return Err(format!(
                "truncated chunk of {chunk_len} bytes at offset {pos} (len={})",
                data.len()
            ));
        }
        out.extend_from_slice(&data[pos..pos + chunk_len]);
        pos += chunk_len;
        if &data[pos..pos + 2] != b"\r\n" {
            return Err(format!("missing CRLF after chunk payload at offset {pos}"));
        }
        pos += 2;
    }
}

// ---------------------------------------------------------------------------
// Independent RFC 8259 JSON parser
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub enum JVal {
    Null,
    Bool(bool),
    Num(String),
    Str(String),
    Arr(Vec<JVal>),
    Obj(Vec<(String, JVal)>),
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len()
            && matches!(self.bytes[self.pos], b' ' | b'\t' | b'\r' | b'\n')
        {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_val(&mut self) -> Result<JVal, String> {
        self.skip_ws();
        match self.peek() {
            Some(b'n') => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"null") {
                    self.pos += 4;
                    Ok(JVal::Null)
                } else {
                    Err(format!("invalid literal at {}", self.pos))
                }
            }
            Some(b't') => {
                if self.bytes.get(self.pos..self.pos + 4) == Some(b"true") {
                    self.pos += 4;
                    Ok(JVal::Bool(true))
                } else {
                    Err(format!("invalid literal at {}", self.pos))
                }
            }
            Some(b'f') => {
                if self.bytes.get(self.pos..self.pos + 5) == Some(b"false") {
                    self.pos += 5;
                    Ok(JVal::Bool(false))
                } else {
                    Err(format!("invalid literal at {}", self.pos))
                }
            }
            Some(b'"') => self.parse_str().map(JVal::Str),
            Some(b'[') => self.parse_arr(),
            Some(b'{') => self.parse_obj(),
            Some(b'-' | b'0'..=b'9') => self.parse_num(),
            other => Err(format!("unexpected byte {other:?} at {}", self.pos)),
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, String> {
        let slice = self
            .bytes
            .get(self.pos..self.pos + 4)
            .ok_or_else(|| "truncated \\u escape".to_owned())?;
        let s = std::str::from_utf8(slice).map_err(|e| e.to_string())?;
        let v = u16::from_str_radix(s, 16).map_err(|e| format!("invalid \\u escape {s:?}: {e}"))?;
        self.pos += 4;
        Ok(v)
    }

    fn parse_str(&mut self) -> Result<String, String> {
        if self.peek() != Some(b'"') {
            return Err(format!("expected '\"' at {}", self.pos));
        }
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            match b {
                b'"' => {
                    self.pos += 1;
                    return Ok(out);
                }
                b'\\' => {
                    self.pos += 1;
                    let esc = self.peek().ok_or_else(|| "truncated escape".to_owned())?;
                    self.pos += 1;
                    match esc {
                        b'"' => out.push('"'),
                        b'\\' => out.push('\\'),
                        b'/' => out.push('/'),
                        b'b' => out.push('\x08'),
                        b'f' => out.push('\x0c'),
                        b'n' => out.push('\n'),
                        b'r' => out.push('\r'),
                        b't' => out.push('\t'),
                        b'u' => {
                            let hi = self.parse_hex4()?;
                            if (0xD800..=0xDBFF).contains(&hi) {
                                if self.bytes.get(self.pos..self.pos + 2) != Some(b"\\u") {
                                    return Err("unpaired high surrogate".to_owned());
                                }
                                self.pos += 2;
                                let lo = self.parse_hex4()?;
                                if !(0xDC00..=0xDFFF).contains(&lo) {
                                    return Err("invalid low surrogate".to_owned());
                                }
                                let cp = 0x10000
                                    + (((u32::from(hi) - 0xD800) << 10) | (u32::from(lo) - 0xDC00));
                                let ch = char::from_u32(cp)
                                    .ok_or_else(|| "invalid unicode scalar".to_owned())?;
                                out.push(ch);
                            } else {
                                let ch = char::from_u32(u32::from(hi))
                                    .ok_or_else(|| "invalid unicode scalar".to_owned())?;
                                out.push(ch);
                            }
                        }
                        other => return Err(format!("invalid escape \\{}", other as char)),
                    }
                }
                0x00..=0x1F => {
                    return Err(format!(
                        "unescaped control byte 0x{b:02x} in JSON string at {}",
                        self.pos
                    ));
                }
                _ => {
                    let s = std::str::from_utf8(&self.bytes[self.pos..])
                        .map_err(|e| format!("invalid UTF-8 in JSON string: {e}"))?;
                    let ch = s.chars().next().unwrap();
                    out.push(ch);
                    self.pos += ch.len_utf8();
                }
            }
        }
        Err("unterminated JSON string".to_owned())
    }

    fn parse_num(&mut self) -> Result<JVal, String> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                while matches!(self.peek(), Some(b'0'..=b'9')) {
                    self.pos += 1;
                }
            }
            _ => return Err(format!("invalid JSON number at {}", self.pos)),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!("expected digit after '.' at {}", self.pos));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !matches!(self.peek(), Some(b'0'..=b'9')) {
                return Err(format!("expected digit in exponent at {}", self.pos));
            }
            while matches!(self.peek(), Some(b'0'..=b'9')) {
                self.pos += 1;
            }
        }
        let s = std::str::from_utf8(&self.bytes[start..self.pos])
            .map_err(|e| e.to_string())?
            .to_owned();
        Ok(JVal::Num(s))
    }

    fn parse_arr(&mut self) -> Result<JVal, String> {
        self.pos += 1;
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JVal::Arr(items));
        }
        loop {
            items.push(self.parse_val()?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JVal::Arr(items));
                }
                other => return Err(format!("expected ',' or ']' at {} got {other:?}", self.pos)),
            }
        }
    }

    fn parse_obj(&mut self) -> Result<JVal, String> {
        self.pos += 1;
        let mut kvs = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JVal::Obj(kvs));
        }
        loop {
            self.skip_ws();
            let k = self.parse_str()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(format!("expected ':' at {}", self.pos));
            }
            self.pos += 1;
            let v = self.parse_val()?;
            kvs.push((k, v));
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    return Ok(JVal::Obj(kvs));
                }
                other => {
                    return Err(format!(
                        "expected ',' or '}}' at {} got {other:?}",
                        self.pos
                    ));
                }
            }
        }
    }
}

pub fn parse_json(bytes: &[u8]) -> Result<JVal, String> {
    let mut p = JsonParser { bytes, pos: 0 };
    let v = p.parse_val()?;
    p.skip_ws();
    if p.pos != bytes.len() {
        return Err(format!(
            "trailing JSON bytes at offset {} (len={})",
            p.pos,
            bytes.len()
        ));
    }
    Ok(v)
}

// ---------------------------------------------------------------------------
// Independent RFC 4180 CSV / TSV parser preserving quoted vs. unquoted fields
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelimField {
    pub value: String,
    pub quoted: bool,
}

pub fn parse_delimited(text: &str, delim: char) -> Result<Vec<Vec<DelimField>>, String> {
    let chars: Vec<char> = text.chars().collect();
    let mut rows = Vec::new();
    let mut i = 0usize;
    while i < chars.len() {
        let mut row = Vec::new();
        loop {
            if i < chars.len() && chars[i] == '"' {
                i += 1;
                let mut val = String::new();
                let mut closed = false;
                while i < chars.len() {
                    if chars[i] == '"' {
                        if chars.get(i + 1) == Some(&'"') {
                            val.push('"');
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        val.push(chars[i]);
                        i += 1;
                    }
                }
                if !closed {
                    return Err("unterminated quoted field in delimited output".to_owned());
                }
                row.push(DelimField {
                    value: val,
                    quoted: true,
                });
            } else {
                let mut val = String::new();
                while i < chars.len() && chars[i] != delim && chars[i] != '\r' && chars[i] != '\n' {
                    val.push(chars[i]);
                    i += 1;
                }
                row.push(DelimField {
                    value: val,
                    quoted: false,
                });
            }

            if chars.get(i) == Some(&delim) {
                i += 1;
                continue;
            }
            if chars.get(i) == Some(&'\r') {
                i += 1;
            }
            if chars.get(i) == Some(&'\n') {
                i += 1;
            }
            break;
        }
        rows.push(row);
    }
    Ok(rows)
}

// ---------------------------------------------------------------------------
// Differential cell & response verifiers
// ---------------------------------------------------------------------------

const MAX_SAFE_JSON_INT: u64 = (1 << 53) - 1;

fn expected_wire_jval(scalar: &ScalarValue) -> Result<JVal, String> {
    match scalar {
        ScalarValue::Null(_) => Ok(JVal::Null),
        ScalarValue::Boolean(b) => Ok(JVal::Bool(*b)),
        ScalarValue::Int8(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::Int16(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::Int32(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::UInt8(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::UInt16(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::UInt32(v) => Ok(JVal::Num(v.to_string())),
        ScalarValue::Int64(v) => {
            if v.unsigned_abs() > MAX_SAFE_JSON_INT {
                Ok(JVal::Str(v.to_string()))
            } else {
                Ok(JVal::Num(v.to_string()))
            }
        }
        ScalarValue::UInt64(v) => {
            if *v > MAX_SAFE_JSON_INT {
                Ok(JVal::Str(v.to_string()))
            } else {
                Ok(JVal::Num(v.to_string()))
            }
        }
        ScalarValue::Float32(v) => {
            let f = f64::from(*v);
            if f.is_nan() {
                Ok(JVal::Str("NaN".to_owned()))
            } else if f.is_infinite() {
                Ok(JVal::Str(
                    if f.is_sign_negative() {
                        "-Infinity"
                    } else {
                        "Infinity"
                    }
                    .to_owned(),
                ))
            } else {
                Ok(JVal::Num(f.to_string()))
            }
        }
        ScalarValue::Float64(v) => {
            if v.is_nan() {
                Ok(JVal::Str("NaN".to_owned()))
            } else if v.is_infinite() {
                Ok(JVal::Str(
                    if v.is_sign_negative() {
                        "-Infinity"
                    } else {
                        "Infinity"
                    }
                    .to_owned(),
                ))
            } else {
                Ok(JVal::Num(v.to_string()))
            }
        }
        ScalarValue::Utf8(s) => Ok(JVal::Str(s.clone())),
        ScalarValue::Decimal128(..) | ScalarValue::Date32(_) | ScalarValue::TimestampMicros(_) => {
            Ok(JVal::Str(scalar.to_string()))
        }
        ScalarValue::Variant(v) => {
            let json = v.to_json_string();
            if json == "null" || json.starts_with('"') {
                Ok(JVal::Str(json))
            } else {
                parse_json(json.as_bytes())
            }
        }
        other => Ok(JVal::Str(other.to_string())),
    }
}

fn jval_to_delim_expected(v: &JVal) -> String {
    match v {
        JVal::Null => String::new(),
        JVal::Bool(b) => b.to_string(),
        JVal::Num(n) => n.clone(),
        JVal::Str(s) => s.clone(),
        JVal::Arr(items) => {
            let mut out = String::from("[");
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&format_jval_compact(item));
            }
            out.push(']');
            out
        }
        JVal::Obj(kvs) => {
            let mut out = String::from("{");
            for (i, (k, val)) in kvs.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(k).unwrap());
                out.push(':');
                out.push_str(&format_jval_compact(val));
            }
            out.push('}');
            out
        }
    }
}

fn format_jval_compact(v: &JVal) -> String {
    match v {
        JVal::Null => "null".to_owned(),
        JVal::Bool(b) => b.to_string(),
        JVal::Num(n) => n.clone(),
        JVal::Str(s) => serde_json::to_string(s).unwrap(),
        JVal::Arr(_) | JVal::Obj(_) => jval_to_delim_expected(v),
    }
}

fn check_jval_eq(actual: &JVal, expected: &JVal) -> Result<(), String> {
    match (actual, expected) {
        (JVal::Null, JVal::Null) => Ok(()),
        (JVal::Bool(a), JVal::Bool(b)) if a == b => Ok(()),
        (JVal::Str(a), JVal::Str(b)) if a == b => Ok(()),
        (JVal::Num(a), JVal::Num(b)) => {
            if a == b {
                return Ok(());
            }
            let fa: f64 = a.parse().map_err(|e| format!("bad num {a}: {e}"))?;
            let fb: f64 = b.parse().map_err(|e| format!("bad num {b}: {e}"))?;
            if (fa - fb).abs() <= 1e-12 * fa.abs().max(fb.abs()).max(1.0) {
                Ok(())
            } else {
                Err(format!("JSON number mismatch: actual={a}, expected={b}"))
            }
        }
        (JVal::Arr(a), JVal::Arr(b)) if a.len() == b.len() => {
            for (x, y) in a.iter().zip(b.iter()) {
                check_jval_eq(x, y)?;
            }
            Ok(())
        }
        (JVal::Obj(a), JVal::Obj(b)) if a.len() == b.len() => {
            let amap: HashMap<&str, &JVal> = a.iter().map(|(k, v)| (k.as_str(), v)).collect();
            for (k, v) in b {
                let av = amap
                    .get(k.as_str())
                    .ok_or_else(|| format!("missing object key {k:?}"))?;
                check_jval_eq(av, v)?;
            }
            Ok(())
        }
        _ => Err(format!(
            "JSON cell mismatch: actual={actual:?}, expected={expected:?}"
        )),
    }
}

pub fn verify_query_endpoint_json(body: &[u8], gt: &TableResult) -> Result<(), String> {
    let JVal::Obj(kvs) = parse_json(body)? else {
        return Err("query response root is not a JSON object".to_owned());
    };
    let map: HashMap<&str, &JVal> = kvs.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let Some(JVal::Arr(cols_arr)) = map.get("columns") else {
        return Err("missing columns array".to_owned());
    };
    let mut got_cols = Vec::with_capacity(cols_arr.len());
    for c in cols_arr {
        let JVal::Str(name) = c else {
            return Err(format!("expected column name string, got {c:?}"));
        };
        got_cols.push(name.clone());
    }
    if got_cols != gt.cols {
        return Err(format!("columns mismatch: {got_cols:?} != {:?}", gt.cols));
    }
    if let Some(JVal::Arr(types_arr)) = map.get("types")
        && types_arr.len() != gt.types.len()
    {
        return Err(format!(
            "types length mismatch: {} != {}",
            types_arr.len(),
            gt.types.len()
        ));
    }
    if map.get("truncated") != Some(&&JVal::Bool(false)) {
        return Err(format!(
            "expected truncated=false, got {:?}",
            map.get("truncated")
        ));
    }
    let Some(JVal::Arr(rows_arr)) = map.get("rows") else {
        return Err("missing rows array".to_owned());
    };
    if rows_arr.len() != gt.rows.len() {
        return Err(format!(
            "row count mismatch: got {}, expected {}",
            rows_arr.len(),
            gt.rows.len()
        ));
    }
    for (r, jr) in rows_arr.iter().enumerate() {
        let JVal::Arr(cells) = jr else {
            return Err(format!("row {r} is not a JSON array"));
        };
        if cells.len() != gt.cols.len() {
            return Err(format!("row {r} width mismatch"));
        }
        for (c, cell) in cells.iter().enumerate() {
            let exp = expected_wire_jval(&gt.rows[r][c])?;
            check_jval_eq(cell, &exp).map_err(|e| format!("query json ({r},{c}): {e}"))?;
        }
    }
    Ok(())
}

pub fn verify_job_results_format(fmt: &str, body: &[u8], gt: &TableResult) -> Result<(), String> {
    match fmt {
        "json" => {
            let JVal::Obj(kvs) = parse_json(body)? else {
                return Err("job JSON results root is not an object".to_owned());
            };
            let map: HashMap<&str, &JVal> = kvs.iter().map(|(k, v)| (k.as_str(), v)).collect();
            let Some(JVal::Num(rc)) = map.get("row_count") else {
                return Err("missing row_count".to_owned());
            };
            let Some(JVal::Arr(rows_arr)) = map.get("rows") else {
                return Err("missing rows".to_owned());
            };
            if rc.parse::<usize>().ok() != Some(gt.rows.len()) || rows_arr.len() != gt.rows.len() {
                return Err(format!(
                    "job JSON row_count={rc}, len={} != expected {}",
                    rows_arr.len(),
                    gt.rows.len()
                ));
            }
            for (r, jr) in rows_arr.iter().enumerate() {
                let JVal::Arr(cells) = jr else {
                    return Err(format!("job JSON row {r} is not an array"));
                };
                if cells.len() != gt.cols.len() {
                    return Err(format!("job JSON row {r} width mismatch"));
                }
                for (c, cell) in cells.iter().enumerate() {
                    let exp = expected_wire_jval(&gt.rows[r][c])?;
                    check_jval_eq(cell, &exp).map_err(|e| format!("job json ({r},{c}): {e}"))?;
                }
            }
            Ok(())
        }
        "ndjson" => {
            let text = std::str::from_utf8(body).map_err(|e| e.to_string())?;
            let trimmed = text.strip_suffix('\n').unwrap_or(text);
            let lines: Vec<&str> = if trimmed.is_empty() {
                Vec::new()
            } else {
                trimmed.split('\n').collect()
            };
            if lines.len() != gt.rows.len() {
                return Err(format!(
                    "NDJSON lines {} != expected {}",
                    lines.len(),
                    gt.rows.len()
                ));
            }
            for (r, line) in lines.iter().enumerate() {
                let JVal::Obj(kvs) = parse_json(line.as_bytes())? else {
                    return Err(format!("NDJSON row {r} is not an object"));
                };
                let fmap: HashMap<&str, &JVal> = kvs.iter().map(|(k, v)| (k.as_str(), v)).collect();
                if fmap.len() != gt.cols.len() {
                    return Err(format!("NDJSON row {r} field count mismatch"));
                }
                for (c, col_name) in gt.cols.iter().enumerate() {
                    let jv = fmap
                        .get(col_name.as_str())
                        .ok_or_else(|| format!("NDJSON row {r} missing col {col_name:?}"))?;
                    let exp = expected_wire_jval(&gt.rows[r][c])?;
                    check_jval_eq(jv, &exp).map_err(|e| format!("ndjson ({r},{c}): {e}"))?;
                }
            }
            Ok(())
        }
        "csv" | "tsv" => {
            let delim = if fmt == "tsv" { '\t' } else { ',' };
            let text = std::str::from_utf8(body).map_err(|e| e.to_string())?;
            let parsed = parse_delimited(text, delim)?;
            let hdr: Vec<String> = parsed
                .first()
                .ok_or_else(|| format!("{fmt} missing header row"))?
                .iter()
                .map(|f| f.value.clone())
                .collect();
            if hdr != gt.cols {
                return Err(format!("{fmt} header {hdr:?} != {:?}", gt.cols));
            }
            if parsed.len() - 1 != gt.rows.len() {
                return Err(format!(
                    "{fmt} row count {} != expected {}",
                    parsed.len() - 1,
                    gt.rows.len()
                ));
            }
            for (r, row) in parsed[1..].iter().enumerate() {
                if row.len() != gt.cols.len() {
                    return Err(format!("{fmt} row {r} width mismatch"));
                }
                for (c, field) in row.iter().enumerate() {
                    let val = &gt.rows[r][c];
                    if matches!(val, ScalarValue::Null(_)) {
                        if field.quoted || !field.value.is_empty() {
                            return Err(format!(
                                "{fmt} ({r},{c}): SQL NULL must serialize as unquoted empty, got {field:?}"
                            ));
                        }
                    } else {
                        let wire_jv = expected_wire_jval(val)?;
                        let exp = jval_to_delim_expected(&wire_jv);
                        if exp.is_empty() && !field.quoted {
                            return Err(format!(
                                "{fmt} ({r},{c}): empty string must be quoted to distinguish from NULL"
                            ));
                        }
                        if matches!(wire_jv, JVal::Obj(_) | JVal::Arr(_)) {
                            let got_jv = parse_json(field.value.as_bytes()).map_err(|e| {
                                format!("{fmt} ({r},{c}): invalid JSON in variant cell: {e}")
                            })?;
                            check_jval_eq(&got_jv, &wire_jv)
                                .map_err(|e| format!("{fmt} ({r},{c}): {e}"))?;
                        } else if matches!(wire_jv, JVal::Num(_)) && field.value != exp {
                            let fa: f64 = field.value.parse().map_err(|e| {
                                format!("{fmt} ({r},{c}): bad float {:?}: {e}", field.value)
                            })?;
                            let fb: f64 = exp.parse().map_err(|e| {
                                format!("{fmt} ({r},{c}): bad expected float {exp:?}: {e}")
                            })?;
                            if (fa - fb).abs() > 1e-12 * fa.abs().max(fb.abs()).max(1.0) {
                                return Err(format!(
                                    "{fmt} ({r},{c}): got {:?}, expected {exp:?}",
                                    field.value
                                ));
                            }
                        } else if field.value != exp {
                            return Err(format!(
                                "{fmt} ({r},{c}): got {:?}, expected {exp:?}",
                                field.value
                            ));
                        }
                    }
                }
            }
            Ok(())
        }
        other => Err(format!("unknown format {other:?}")),
    }
}
