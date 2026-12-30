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

//! HTTP transport, affinity checks, bounded body decoding, error redaction, and OAuth2 exchange.

use reqwest::Client;
use reqwest::Method;
use serde_json::Value;

use crate::client::Remote;
use crate::error::CliError;

pub(crate) const COORDINATOR_HEADER: &str = "X-Goose-Coordinator-Id";
const STATE_HEADER: &str = "X-Goose-State-Id";

const MAX_SUCCESS_JSON_BYTES: usize = 64 * 1024 * 1024;
const MAX_ERROR_BODY_BYTES: usize = 16 * 1024;
const MAX_OAUTH2_RESPONSE_BYTES: usize = 1024 * 1024;

pub(crate) enum BoundedBodyError {
    TooLarge,
    Transport(reqwest::Error),
}

/// Reads an HTTP response body up to `limit` bytes. When `truncate_on_limit` is true (used for
/// non-2xx diagnostic snippets), excess bytes are ignored rather than failing.
pub(crate) async fn read_bounded_body(
    response: &mut reqwest::Response,
    limit: usize,
    truncate_on_limit: bool,
) -> Result<Vec<u8>, BoundedBodyError> {
    let mut body = Vec::new();
    loop {
        match response.chunk().await {
            Ok(Some(chunk)) if chunk.len() <= limit.saturating_sub(body.len()) => {
                body.extend_from_slice(&chunk);
            }
            Ok(Some(chunk)) if truncate_on_limit => {
                let remaining = limit.saturating_sub(body.len());
                if remaining > 0 {
                    body.extend_from_slice(&chunk[..remaining]);
                }
                break;
            }
            Ok(Some(_)) => return Err(BoundedBodyError::TooLarge),
            Ok(None) => break,
            Err(_) if truncate_on_limit => break,
            Err(error) => return Err(BoundedBodyError::Transport(error)),
        }
    }
    Ok(body)
}

pub(crate) fn check_affinity(
    response: &reqwest::Response,
    coordinator: Option<&str>,
) -> exn::Result<(), CliError> {
    let Some(expected) = coordinator else {
        return Ok(());
    };
    let active_state = response
        .headers()
        .get(STATE_HEADER)
        .filter(|v| !v.is_empty());
    let active_coordinator = response
        .headers()
        .get(COORDINATOR_HEADER)
        .filter(|v| !v.is_empty());
    if active_state.is_some_and(|actual| actual == expected)
        || active_coordinator.is_some_and(|actual| actual == expected)
    {
        return Ok(());
    }
    if let Some(actual) = active_state.or(active_coordinator) {
        let active = actual.to_str().unwrap_or("<non-utf8>");
        exn::bail!(CliError::transport(format!(
            "HTTP 409: Coordinator changed while accessing a job (expected '{expected}', active '{active}'). Re-run the query on the active coordinator or check 'goose flock status'."
        )));
    }
    Ok(())
}

impl Remote {
    pub(crate) async fn call(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
    ) -> exn::Result<Value, CliError> {
        self.call_on(method, path, body, None).await
    }

    pub async fn call_on(
        &self,
        method: Method,
        path: &str,
        body: Option<&Value>,
        coordinator: Option<&str>,
    ) -> exn::Result<Value, CliError> {
        let job_path = path
            .split('?')
            .next()
            .and_then(|p| p.strip_prefix("/api/v1/jobs/"))
            .filter(|_| method == Method::GET);
        let status_id = job_path.filter(|id| goose_control::jobs::is_valid_job_id(id));
        let results = job_path
            .and_then(|p| p.strip_suffix("/results"))
            .is_some_and(goose_control::jobs::is_valid_job_id);
        let mut req = self.http.request(method, format!("{}{path}", self.base));
        if let Some(b) = body {
            req = req.json(b);
        }
        self.send(req, coordinator, status_id, results).await
    }

    pub(crate) async fn upload(
        &self,
        mut file: std::fs::File,
        format: &str,
        coordinator: Option<&str>,
    ) -> exn::Result<(String, String, String), CliError> {
        let expected_sha256 = hash_seekable_file(&mut file)?;
        // Uploads can legitimately outlive the control client's response deadline.
        let http = goose_io::build_http_client(|| {
            Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(std::time::Duration::from_secs(15))
        })
        .map_err(|e| request_error(&self.base, e))?;
        let mut req = http
            .post(format!("{}/api/v1/uploads?format={format}", self.base))
            .body(tokio::fs::File::from_std(file));
        if let Some(ref digest) = expected_sha256 {
            req = req.header("X-Content-SHA256", digest);
        }
        let record = self.send(req, coordinator, None, false).await?;
        let id = record["upload_id"]
            .as_str()
            .filter(|id| id.starts_with("upl_") && goose_control::jobs::is_valid_job_id(id))
            .ok_or_else(|| CliError::transport("Invalid upload ID"))?;
        let owner = record["coordinator_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| CliError::transport("Missing upload coordinator"))?;
        let server_sha256 = record["sha256"]
            .as_str()
            .filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
            .ok_or_else(|| CliError::transport("Missing or invalid upload sha256 digest"))?;
        if let Some(ref expected) = expected_sha256
            && !server_sha256.eq_ignore_ascii_case(expected)
        {
            exn::bail!(CliError::transport(format!(
                "Upload SHA-256 verification failed: expected {expected}, got {server_sha256}"
            )));
        }
        Ok((id.into(), owner.into(), server_sha256.to_ascii_lowercase()))
    }

    async fn send(
        &self,
        mut req: reqwest::RequestBuilder,
        coordinator: Option<&str>,
        status_id: Option<&str>,
        results: bool,
    ) -> exn::Result<Value, CliError> {
        if let Some(coordinator) = coordinator {
            req = req.header(COORDINATOR_HEADER, coordinator);
        }
        if let Some(t) = &self.token {
            req = req.bearer_auth(t);
        }
        // Only job status GETs can be replayed. Keep affinity and authentication
        // on every attempt and surface the final response through the normal parser.
        if let Some(id) = status_id {
            for retry in 0..3 {
                let Some(attempt) = req.try_clone() else {
                    break;
                };
                if let Some(record) = self
                    .send_once(attempt, coordinator, Some(id), results, true)
                    .await?
                {
                    return Ok(record);
                }
                Self::poll_delay(retry).await;
            }
        }
        Ok(self
            .send_once(req, coordinator, status_id, results, false)
            .await?
            .expect("final attempt cannot request a retry"))
    }

    async fn send_once(
        &self,
        req: reqwest::RequestBuilder,
        coordinator: Option<&str>,
        status_id: Option<&str>,
        results: bool,
        retry: bool,
    ) -> exn::Result<Option<Value>, CliError> {
        let mut response = match req.send().await {
            Err(e) if retry && (e.is_timeout() || e.is_connect() || e.is_request()) => {
                return Ok(None);
            }
            Err(e) => return Err(request_error(&self.base, e).into()),
            Ok(response) => response,
        };
        let status = response.status();
        if retry && status.is_server_error() {
            return Ok(None);
        }
        if status != reqwest::StatusCode::OK || (status_id.is_none() && !results) {
            check_affinity(&response, coordinator)?;
        }
        let limit = if status.is_success() {
            MAX_SUCCESS_JSON_BYTES
        } else {
            MAX_ERROR_BODY_BYTES
        };
        let body = match read_bounded_body(&mut response, limit, !status.is_success()).await {
            Ok(body) => body,
            Err(BoundedBodyError::TooLarge) => exn::bail!(CliError::transport(
                "Coordinator response exceeds the size limit"
            )),
            Err(BoundedBodyError::Transport(_)) if retry => return Ok(None),
            Err(BoundedBodyError::Transport(error)) => {
                return Err(request_error(&self.base, error).into());
            }
        };
        let json = serde_json::from_slice::<Value>(&body);
        if !status.is_success() {
            return Err(parse_http_error(status, &body, None).into());
        }
        if body.is_empty() && status.as_u16() == 204 {
            return Ok(Some(Value::Null));
        }
        let record = json
            .map_err(|_| CliError::transport(format!("Invalid JSON response (HTTP {status})")))?;
        if let Some(id) = status_id
            && record["job_id"].as_str() != Some(id)
        {
            exn::bail!(CliError::transport(
                "Unexpected job ID from the coordinator"
            ));
        }
        Ok(Some(record))
    }
}

fn hash_seekable_file(file: &mut std::fs::File) -> exn::Result<Option<String>, CliError> {
    use std::io::Read as _;
    use std::io::Seek as _;
    use std::io::SeekFrom;

    if file.stream_position().is_err() || file.seek(SeekFrom::Start(0)).is_err() {
        return Ok(None);
    }
    let mut hasher = goose_control::StreamingSha256::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| CliError::invalid_arg(format!("Cannot hash upload input: {e}")))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|e| CliError::invalid_arg(format!("Cannot rewind upload input: {e}")))?;
    Ok(Some(hasher.finalize_hex()))
}

pub(crate) fn request_error(base: &str, error: reqwest::Error) -> CliError {
    use std::error::Error as _;

    let endpoint = goose_io::redact_uri(base);
    let is_connect = error.is_connect();
    let is_timeout = error.is_timeout();
    let mut cause = None;
    let mut current = error.source();
    while let Some(source) = current {
        cause = Some(source.to_string());
        current = source.source();
    }
    let summary = error.without_url().to_string();
    let detail = match cause {
        Some(root) if !root.is_empty() => format!("{summary}: {root}"),
        _ => summary,
    };
    if is_connect {
        CliError::transport(format!("Cannot connect to {endpoint}: {detail}"))
    } else if is_timeout {
        CliError::transport(format!("Request to {endpoint} timed out: {detail}"))
    } else {
        CliError::transport(format!("Request to {endpoint} failed: {detail}"))
    }
}

pub fn parse_http_error(
    status: reqwest::StatusCode,
    body: &[u8],
    fallback: Option<&str>,
) -> CliError {
    const MAX_HTTP_ERROR_SNIPPET_CHARS: usize = 2048;
    let parsed = serde_json::from_slice::<Value>(body).ok();
    let code = parsed.as_ref().and_then(|value| {
        value["error"]["code"]
            .as_str()
            .or_else(|| value["error_code"].as_str())
    });
    let detail = parsed.as_ref().and_then(|value| {
        value["error"]["message"]
            .as_str()
            .or_else(|| value["error"].as_str())
    });
    let raw = String::from_utf8_lossy(body);
    let detail = detail.unwrap_or(raw.trim());
    let detail = goose_io::redact_uri_in_text(detail);
    let snippet: String = detail
        .chars()
        .filter(|ch| !ch.is_control())
        .take(MAX_HTTP_ERROR_SNIPPET_CHARS)
        .collect();
    let message = if !snippet.is_empty() {
        format!("HTTP {status}: {snippet}")
    } else if let Some(fallback) = fallback {
        fallback.to_owned()
    } else {
        format!("HTTP {status}")
    };
    let mut err = CliError::from_code_or_status(code, status.as_u16(), message);
    if status.as_u16() == 403 && snippet.contains("Local path is outside the configured roots") {
        err.message.push_str("\nHint: file paths inside remote SQL resolve on the server; bind local files with '--input <name>=<local_path>' or run 'goose copy <local_path> <target_table>'.");
    }
    if let Some(body) = parsed.as_ref() {
        err = err.with_remote_location(body).with_remote_detail(body);
        if status.as_u16() == 404
            && (snippet.contains("Worker '")
                || snippet.contains("Unknown worker")
                || snippet.contains("Unknown job")
                || snippet.contains("Job '"))
            && let Some(hint) = body["error"]["hint"]
                .as_str()
                .map(str::trim)
                .filter(|h| !h.is_empty() && *h != "Check the resource path or identifier.")
        {
            err = err.with_remote_hint(hint);
        }
    }
    err
}

fn percent_encode_form(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for byte in input.bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(byte as char);
            }
            _ => {
                use std::fmt::Write as _;
                let _ = write!(out, "%{byte:02X}");
            }
        }
    }
    out
}

pub async fn fetch_oauth2_token(
    creds: &goose_io::iceberg::rest_client::OAuthClientCredentials,
) -> exn::Result<String, CliError> {
    let token_url = creds
        .token_endpoint
        .as_deref()
        .ok_or_else(|| CliError::invalid_arg("OAuth2 auth requires token_url"))?;
    let mut form = format!(
        "grant_type=client_credentials&client_id={}&client_secret={}",
        percent_encode_form(&creds.client_id),
        percent_encode_form(&creds.client_secret)
    );
    if let Some(scope) = creds.scope.as_deref() {
        form.push_str("&scope=");
        form.push_str(&percent_encode_form(scope));
    }
    if let Some(audience) = creds.audience.as_deref() {
        form.push_str("&audience=");
        form.push_str(&percent_encode_form(audience));
    }
    let http = goose_io::build_http_client(|| {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(std::time::Duration::from_secs(15))
            .read_timeout(std::time::Duration::from_secs(30))
    })
    .map_err(|e| request_error(token_url, e))?;
    let mut response = http
        .post(token_url)
        .header(reqwest::header::ACCEPT, "application/json")
        .header(
            reqwest::header::CONTENT_TYPE,
            "application/x-www-form-urlencoded",
        )
        .body(form)
        .send()
        .await
        .map_err(|e| request_error(token_url, e))?;
    let status = response.status();
    let limit = if status.is_success() {
        MAX_OAUTH2_RESPONSE_BYTES
    } else {
        MAX_ERROR_BODY_BYTES
    };
    let body = match read_bounded_body(&mut response, limit, !status.is_success()).await {
        Ok(body) => body,
        Err(BoundedBodyError::TooLarge) => exn::bail!(CliError::transport(
            "OAuth2 token response exceeds the size limit"
        )),
        Err(BoundedBodyError::Transport(e)) => return Err(request_error(token_url, e).into()),
    };
    if !status.is_success() {
        exn::bail!(parse_http_error(
            status,
            &body,
            Some("OAuth2 token request failed")
        ));
    }
    let parsed: Value = serde_json::from_slice(&body)
        .map_err(|e| CliError::transport(format!("Invalid OAuth2 token response: {e}")))?;
    parsed
        .get("access_token")
        .and_then(Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| CliError::transport("OAuth2 token response missing access_token").into())
}
