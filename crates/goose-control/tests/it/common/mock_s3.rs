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

use std::collections::BTreeSet;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::RwLock;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use asyncband::event::ManualResetEvent;
use asyncband::shutdown as async_shutdown;
use parking_lot::Mutex;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;

#[derive(Default)]
pub struct MockS3Server {
    pub objects: RwLock<HashMap<String, Vec<u8>>>,
    pub get_counts: RwLock<HashMap<String, usize>>,
    pub head_counts: RwLock<HashMap<String, usize>>,
    pub put_counts: RwLock<HashMap<String, usize>>,
    pub delete_counts: RwLock<HashMap<String, usize>>,
    pub deny_delete: RwLock<BTreeSet<String>>,
    pub get_requests: AtomicUsize,
    pub head_requests: AtomicUsize,
    pub put_requests: AtomicUsize,
    /// Matching PUTs consume responses in order. None stalls until the client cancels.
    pub put_errors: Mutex<Vec<(&'static str, Option<&'static str>)>>,
    /// Commit the next PUT to this key but omit its response ETag.
    pub omit_put_etag: Mutex<Option<String>>,
    /// Matching HEADs consume error statuses in order.
    pub head_errors: Mutex<Vec<(&'static str, &'static str)>>,
    pub sibling: Mutex<Option<Arc<StalledPut>>>,
    pub delete_requests: AtomicUsize,
    pub bytes_served: AtomicU64,
    pub signed_with_session_token: AtomicUsize,
    pub cas_conflicts_injected: AtomicUsize,
    pub if_match_requests: AtomicUsize,
    pub if_match_conflicts: AtomicUsize,
    pub if_none_match_requests: AtomicUsize,
    pub if_none_match_conflicts: AtomicUsize,
    pub cas_inject_once: RwLock<Option<(String, Vec<u8>)>>,
    pub expected_session_token: RwLock<String>,
    pub forced_etag: Option<String>,
    pub get_log: RwLock<Vec<String>>,
    pub get_ranges: RwLock<Vec<(String, Option<String>)>>,
    pub data_get_delay: RwLock<Duration>,
    /// Runs before each LIST is answered, with the requested prefix.
    pub on_list: Mutex<Option<Arc<ListHook>>>,
    list_barrier: Mutex<Option<Arc<ListBarrier>>>,
    gate: Mutex<Option<Arc<RequestGate>>>,
}

pub type ListHook = dyn Fn(&MockS3Server, &str) + Send + Sync;

/// Holds LIST requests until `expected` of them are waiting at once.
struct ListBarrier {
    expected: usize,
    arrived: AtomicUsize,
    full: ManualResetEvent,
}

#[derive(Default)]
pub struct StalledPut {
    entered: ManualResetEvent,
    pub rejection_started: std::sync::atomic::AtomicBool,
    pub closed_before_rejection: std::sync::atomic::AtomicBool,
    pub rejected: ManualResetEvent,
    pub cancelled: ManualResetEvent,
}

pub struct RequestGate {
    method: &'static str,
    prefix: String,
    entered: ManualResetEvent,
    pub release: ManualResetEvent,
}

impl RequestGate {
    pub async fn wait(&self) {
        tokio::time::timeout(Duration::from_secs(5), self.entered.wait())
            .await
            .expect("expected object request");
    }
}

impl MockS3Server {
    pub fn new(objects: HashMap<String, Vec<u8>>) -> Self {
        Self {
            objects: RwLock::new(objects),
            ..Default::default()
        }
    }

    pub fn pause_next(&self, method: &'static str, prefix: impl Into<String>) -> Arc<RequestGate> {
        let gate = Arc::new(RequestGate {
            method,
            prefix: prefix.into(),
            entered: Default::default(),
            release: Default::default(),
        });
        *self.gate.lock() = Some(gate.clone());
        gate
    }

    /// Answers no LIST until `expected` are in flight together. A client that lists serially
    /// is refused instead.
    pub fn require_concurrent_lists(&self, expected: usize) {
        *self.list_barrier.lock() = Some(Arc::new(ListBarrier {
            expected,
            arrived: AtomicUsize::new(0),
            full: Default::default(),
        }));
    }

    pub fn with_forced_etag(mut self, etag: impl Into<String>) -> Self {
        self.forced_etag = Some(etag.into());
        self
    }

    fn etag(&self, data: &[u8]) -> String {
        self.forced_etag
            .clone()
            .unwrap_or_else(|| format!("\"{}\"", &blake3::hash(data).to_hex()[..16]))
    }

    pub fn clear_get_log(&self) {
        self.get_log.write().unwrap().clear();
    }

    pub fn recorded_gets(&self) -> Vec<String> {
        self.get_log.read().unwrap().clone()
    }

    pub fn clear_counts(&self) {
        self.get_counts.write().unwrap().clear();
        self.head_counts.write().unwrap().clear();
        self.put_counts.write().unwrap().clear();
        self.delete_counts.write().unwrap().clear();
    }

    pub fn snapshot_get_counts(&self) -> HashMap<String, usize> {
        self.get_counts.read().unwrap().clone()
    }

    pub fn snapshot_put_counts(&self) -> HashMap<String, usize> {
        self.put_counts.read().unwrap().clone()
    }

    pub fn insert(&self, key: impl Into<String>, bytes: Vec<u8>) {
        self.objects.write().unwrap().insert(key.into(), bytes);
    }

    pub fn keys_with_prefix(&self, prefix: &str) -> Vec<String> {
        let mut keys: Vec<String> = self
            .objects
            .read()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        keys.sort();
        keys
    }

    pub fn set_data_get_delay(&self, delay: Duration) {
        *self.data_get_delay.write().unwrap() = delay;
    }

    pub fn count_puts_with_prefix(&self, prefix: &str) -> usize {
        self.put_counts
            .read()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(_, c)| *c)
            .sum()
    }
}

pub async fn start(
    state: Arc<MockS3Server>,
    bucket: &'static str,
    access_and_token: Option<(&'static str, &'static str)>,
) -> (
    SocketAddr,
    async_shutdown::Shutdown,
    tokio::task::JoinHandle<()>,
) {
    let access_key = access_and_token.map(|(key, token)| {
        *state.expected_session_token.write().unwrap() = token.to_owned();
        key
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, guard) = async_shutdown::new();
    let rx = guard.watch();

    let handle = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = rx.shutdown_requested() => break,
                Ok((mut sock, _)) = listener.accept() => {
                    let st = Arc::clone(&state);
                    tokio::spawn(async move {
                        handle_s3_conn(&mut sock, &st, bucket, access_key).await;
                    });
                }
            }
        }
    });
    (addr, shutdown, handle)
}

async fn handle_s3_conn(
    sock: &mut tokio::net::TcpStream,
    state: &MockS3Server,
    expected_bucket: &str,
    access_key: Option<&str>,
) {
    let mut buf = Vec::with_capacity(16 * 1024);
    let mut tmp = [0u8; 8192];
    loop {
        let header_end = loop {
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos;
            }
            match sock.read(&mut tmp).await {
                Ok(0) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => return,
            }
        };
        let header_str = String::from_utf8_lossy(&buf[..header_end]).into_owned();
        let mut lines = header_str.split("\r\n");
        let Some(req_line) = lines.next() else {
            return;
        };
        let mut parts = req_line.split_whitespace();
        let method = parts.next().unwrap_or("").to_ascii_uppercase();
        let target = parts.next().unwrap_or("/").to_owned();

        let mut headers = HashMap::new();
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
            }
        }
        let content_len = headers
            .get("content-length")
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(0);
        let body_start = header_end + 4;
        while buf.len() < body_start + content_len {
            match sock.read(&mut tmp).await {
                Ok(0) => return,
                Ok(n) => buf.extend_from_slice(&tmp[..n]),
                Err(_) => return,
            }
        }
        let body = buf[body_start..body_start + content_len].to_vec();
        buf.drain(..body_start + content_len);

        let auth = headers
            .get("authorization")
            .map(String::as_str)
            .unwrap_or("");
        let sec_tok = headers
            .get("x-amz-security-token")
            .map(String::as_str)
            .unwrap_or("");
        if access_key.is_some_and(|key| {
            !auth.starts_with(&format!("AWS4-HMAC-SHA256 Credential={key}/"))
                || sec_tok != state.expected_session_token.read().unwrap().as_str()
        }) {
            let xml = "<Error><Code>AccessDenied</Code></Error>";
            let resp = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
                xml.len()
            );
            let _ = sock.write_all(resp.as_bytes()).await;
            return;
        }

        if access_key.is_some() {
            state
                .signed_with_session_token
                .fetch_add(1, Ordering::Relaxed);
        }

        let (path_only, query) = match target.split_once('?') {
            Some((p, q)) => (p, Some(q)),
            None => (target.as_str(), None),
        };
        let trimmed = path_only.trim_start_matches('/');
        let (bucket, raw_key) = trimmed.split_once('/').unwrap_or((trimmed, ""));
        let obj_key = goose_io::percent::decode_lossy(raw_key);
        if bucket != expected_bucket {
            let xml = "<Error><Code>NoSuchBucket</Code></Error>";
            let resp = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        let gate = state
            .gate
            .lock()
            .take_if(|g| method == g.method && obj_key.starts_with(g.prefix.as_str()));
        if let Some(gate) = gate {
            gate.entered.set();
            if tokio::time::timeout(Duration::from_secs(15), gate.release.wait())
                .await
                .is_err()
            {
                return;
            }
        }

        // Batch DeleteObjects (`POST /bucket?delete`) used by OpenDAL `remove_all`.
        if method == "POST" && query.is_some_and(|q| q.contains("delete")) {
            let xml_in = String::from_utf8_lossy(&body);
            let mut deleted_xml = String::new();
            let mut cursor = xml_in.as_ref();
            while let Some(start) = cursor.find("<Key>") {
                let after = &cursor[start + 5..];
                let Some(end) = after.find("</Key>") else {
                    break;
                };
                let key = after[..end].to_owned();
                cursor = &after[end + 6..];
                state.objects.write().unwrap().remove(&key);
                *state
                    .delete_counts
                    .write()
                    .unwrap()
                    .entry(key.clone())
                    .or_insert(0) += 1;
                deleted_xml.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
            }
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">{deleted_xml}</DeleteResult>"
            );
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        if method == "PUT" {
            state.put_requests.fetch_add(1, Ordering::Relaxed);
            let failure = {
                let mut errors = state.put_errors.lock();
                errors
                    .iter()
                    .position(|(suffix, _)| obj_key.ends_with(suffix))
                    .map(|i| {
                        (
                            errors.remove(i).1,
                            errors.iter().filter(|(_, s)| s.is_some()).count(),
                        )
                    })
            };
            if let Some((status, remaining)) = failure {
                let sibling = state.sibling.lock().clone();
                let Some(status) = status else {
                    if let Some(stall) = &sibling {
                        stall.entered.set();
                    }
                    let closed = sock.read(&mut tmp).await;
                    if let Some(stall) = sibling {
                        assert!(!matches!(closed, Ok(n) if n > 0));
                        if !stall
                            .rejection_started
                            .load(std::sync::atomic::Ordering::Acquire)
                        {
                            stall
                                .closed_before_rejection
                                .store(true, std::sync::atomic::Ordering::Release);
                        }
                        stall.cancelled.set();
                    }
                    return;
                };
                if let Some(stall) = &sibling {
                    tokio::time::timeout(Duration::from_secs(10), stall.entered.wait())
                        .await
                        .expect("sibling PUT never started");
                    stall
                        .rejection_started
                        .store(true, std::sync::atomic::Ordering::Release);
                }
                let body = format!("exchange write rejected {remaining}");
                let hint = if status.starts_with("503") {
                    "Retry-After: 600\r\n"
                } else {
                    ""
                };
                let reply = format!(
                    "HTTP/1.1 {status}\r\n{hint}Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(reply.as_bytes()).await.is_ok()
                    && let Some(stall) = sibling
                {
                    stall.rejected.set();
                }
                return;
            }
            let copy = headers.get("x-amz-copy-source");
            let body = if let Some(source) = copy {
                let key = goose_io::percent::decode_lossy(source.trim_start_matches('/'));
                let data = key
                    .split_once('/')
                    .filter(|(b, _)| *b == bucket)
                    .and_then(|(_, key)| state.objects.read().unwrap().get(key).cloned());
                let Some(data) = data else {
                    let _ = sock
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    continue;
                };
                data
            } else {
                body
            };
            let if_none_match = headers
                .get("if-none-match")
                .is_some_and(|v| v.trim() == "*");
            let if_match = headers.get("if-match").map(|v| v.trim().to_owned());
            if if_none_match {
                state.if_none_match_requests.fetch_add(1, Ordering::Relaxed);
                let injected = {
                    let mut hook = state.cas_inject_once.write().unwrap();
                    if hook.as_ref().is_some_and(|(k, _)| k == &obj_key) {
                        hook.take().map(|(_, bytes)| bytes)
                    } else {
                        None
                    }
                };
                if let Some(competing_bytes) = injected {
                    state
                        .objects
                        .write()
                        .unwrap()
                        .insert(obj_key.clone(), competing_bytes);
                    state.cas_conflicts_injected.fetch_add(1, Ordering::Relaxed);
                    state
                        .if_none_match_conflicts
                        .fetch_add(1, Ordering::Relaxed);
                    let xml = "<Error><Code>PreconditionFailed</Code><Message>Conditional write conflict</Message></Error>";
                    let resp = format!(
                        "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                        xml.len()
                    );
                    if sock.write_all(resp.as_bytes()).await.is_err() {
                        return;
                    }
                    continue;
                }
            }
            if if_match.is_some() {
                state.if_match_requests.fetch_add(1, Ordering::Relaxed);
            }
            let conflict = {
                let mut objs = state.objects.write().unwrap();
                if if_none_match && objs.contains_key(&obj_key) {
                    state
                        .if_none_match_conflicts
                        .fetch_add(1, Ordering::Relaxed);
                    true
                } else if let Some(expected_etag) = if_match.as_deref() {
                    let matched = objs
                        .get(&obj_key)
                        .is_some_and(|current| state.etag(current) == expected_etag);
                    if !matched {
                        state.if_match_conflicts.fetch_add(1, Ordering::Relaxed);
                        true
                    } else {
                        objs.insert(obj_key.clone(), body.clone());
                        false
                    }
                } else {
                    objs.insert(obj_key.clone(), body.clone());
                    false
                }
            };
            if conflict {
                let xml = "<Error><Code>PreconditionFailed</Code></Error>";
                let resp = format!(
                    "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                    xml.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
            let etag = state.etag(&body);
            let omit_etag = state
                .omit_put_etag
                .lock()
                .take_if(|k| *k == obj_key)
                .is_some();
            *state
                .put_counts
                .write()
                .unwrap()
                .entry(obj_key)
                .or_insert(0) += 1;
            let xml = if copy.is_some() {
                format!(
                    "<CopyObjectResult><ETag>{etag}</ETag><LastModified>2026-01-01T00:00:00Z</LastModified></CopyObjectResult>"
                )
            } else {
                String::new()
            };
            let etag_header = if omit_etag {
                String::new()
            } else {
                format!("ETag: {etag}\r\n")
            };
            let resp = format!(
                "HTTP/1.1 200 OK\r\n{etag_header}Content-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        if method == "DELETE" {
            let deny = state.deny_delete.read().unwrap().contains(&obj_key);
            if deny {
                let body = "<Error><Code>AccessDenied</Code></Error>";
                let response = format!(
                    "HTTP/1.1 403 Forbidden\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{body}",
                    body.len()
                );
                if sock.write_all(response.as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
            let if_match = headers.get("if-match").map(String::as_str);
            if if_match.is_some() {
                state.if_match_requests.fetch_add(1, Ordering::Relaxed);
            }
            let conflict = {
                let mut objs = state.objects.write().unwrap();
                if let Some(expected_etag) = if_match {
                    let matched = objs
                        .get(&obj_key)
                        .is_some_and(|current| state.etag(current) == expected_etag);
                    if !matched {
                        state.if_match_conflicts.fetch_add(1, Ordering::Relaxed);
                        true
                    } else {
                        objs.remove(&obj_key);
                        false
                    }
                } else {
                    objs.remove(&obj_key);
                    false
                }
            };
            if conflict {
                let xml = "<Error><Code>PreconditionFailed</Code></Error>";
                let resp = format!(
                    "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                    xml.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
            state.delete_requests.fetch_add(1, Ordering::Relaxed);
            *state
                .delete_counts
                .write()
                .unwrap()
                .entry(obj_key)
                .or_insert(0) += 1;
            let resp = "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n";
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        if method == "GET" && query.is_some_and(|q| q.contains("list-type=2")) {
            let mut prefix = String::new();
            let mut delimiter = String::new();
            if let Some(q) = query {
                for kv in q.split('&') {
                    if let Some(v) = kv.strip_prefix("prefix=") {
                        prefix = goose_io::percent::decode_lossy(v);
                    } else if let Some(v) = kv.strip_prefix("delimiter=") {
                        delimiter = goose_io::percent::decode_lossy(v);
                    }
                }
            }
            let barrier = state.list_barrier.lock().clone();
            if let Some(barrier) = barrier {
                if barrier.arrived.fetch_add(1, Ordering::AcqRel) + 1 == barrier.expected {
                    barrier.full.set();
                }
                if tokio::time::timeout(Duration::from_secs(5), barrier.full.wait())
                    .await
                    .is_err()
                {
                    // A retried request would count twice, so refuse with a status that is final.
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
                    return;
                }
            }
            let hook = state.on_list.lock().clone();
            if let Some(hook) = hook {
                hook(state, &prefix);
            }
            let (contents_xml, common_prefixes_xml) = {
                let objs = state.objects.read().unwrap();
                let mut matching: Vec<&String> =
                    objs.keys().filter(|k| k.starts_with(&prefix)).collect();
                matching.sort();
                let mut contents = String::new();
                let mut common_prefixes = BTreeSet::new();
                for k in matching {
                    let rest = &k[prefix.len()..];
                    if !delimiter.is_empty()
                        && let Some(pos) = rest.find(&delimiter)
                    {
                        common_prefixes.insert(format!("{prefix}{}", &rest[..=pos]));
                        continue;
                    }
                    let sz = objs[k].len();
                    let etag = state.etag(&objs[k]);
                    contents.push_str(&format!(
                        "<Contents><Key>{k}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified><Size>{sz}</Size><ETag>{etag}</ETag></Contents>"
                    ));
                }
                let mut cp_xml = String::new();
                for cp in common_prefixes {
                    cp_xml.push_str(&format!(
                        "<CommonPrefixes><Prefix>{cp}</Prefix></CommonPrefixes>"
                    ));
                }
                (contents, cp_xml)
            };
            let xml = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
                 <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">\
                 <Name>{expected_bucket}</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>\
                 {contents_xml}{common_prefixes_xml}</ListBucketResult>"
            );
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        if method == "HEAD" {
            let failure = {
                let mut errors = state.head_errors.lock();
                errors
                    .iter()
                    .position(|(suffix, _)| obj_key.ends_with(suffix))
                    .map(|i| errors.remove(i).1)
            };
            if let Some(status) = failure {
                state.head_requests.fetch_add(1, Ordering::Relaxed);
                let reply =
                    format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                let _ = sock.write_all(reply.as_bytes()).await;
                return;
            }
        }

        let maybe_data = state.objects.read().unwrap().get(&obj_key).cloned();
        let Some(data) = maybe_data else {
            let xml = "<Error><Code>NoSuchKey</Code></Error>";
            let resp = format!(
                "HTTP/1.1 404 Not Found\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        };
        let etag = state.etag(&data);
        if method == "HEAD" {
            state.head_requests.fetch_add(1, Ordering::Relaxed);
            *state
                .head_counts
                .write()
                .unwrap()
                .entry(obj_key)
                .or_insert(0) += 1;
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n\r\n",
                data.len()
            );
            if sock.write_all(resp.as_bytes()).await.is_err() {
                return;
            }
            continue;
        }

        if method == "GET" {
            if let Some(expected_etag) = headers.get("if-match").map(|v| v.trim())
                && expected_etag != etag
            {
                let xml = "<Error><Code>PreconditionFailed</Code></Error>";
                let resp = format!(
                    "HTTP/1.1 412 Precondition Failed\r\nContent-Type: application/xml\r\nContent-Length: {}\r\n\r\n{xml}",
                    xml.len()
                );
                if sock.write_all(resp.as_bytes()).await.is_err() {
                    return;
                }
                continue;
            }
            state.get_requests.fetch_add(1, Ordering::Relaxed);
            state.get_log.write().unwrap().push(obj_key.clone());
            state
                .get_ranges
                .write()
                .unwrap()
                .push((obj_key.clone(), headers.get("range").cloned()));
            let is_data_obj = obj_key.ends_with(".parquet");
            if is_data_obj {
                let delay = *state.data_get_delay.read().unwrap();
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
            }

            *state
                .get_counts
                .write()
                .unwrap()
                .entry(obj_key)
                .or_insert(0) += 1;
            if let Some(range) = headers.get("range").and_then(|r| r.strip_prefix("bytes="))
                && let Some((s, e)) = range.split_once('-')
            {
                let start = s.parse::<usize>().unwrap_or(0);
                let end = if e.is_empty() {
                    data.len().saturating_sub(1)
                } else {
                    e.parse::<usize>()
                        .unwrap_or(data.len().saturating_sub(1))
                        .min(data.len().saturating_sub(1))
                };
                let slice = if start <= end && start < data.len() {
                    &data[start..=end]
                } else {
                    &[]
                };
                state
                    .bytes_served
                    .fetch_add(slice.len() as u64, Ordering::Relaxed);
                let hdr = format!(
                    "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nETag: {etag}\r\n\r\n",
                    slice.len(),
                    data.len()
                );
                if sock.write_all(hdr.as_bytes()).await.is_err()
                    || sock.write_all(slice).await.is_err()
                {
                    return;
                }
                continue;
            }
            state
                .bytes_served
                .fetch_add(data.len() as u64, Ordering::Relaxed);
            let hdr = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: {etag}\r\nAccept-Ranges: bytes\r\n\r\n",
                data.len()
            );
            if sock.write_all(hdr.as_bytes()).await.is_err() || sock.write_all(&data).await.is_err()
            {
                return;
            }
        }
    }
}
