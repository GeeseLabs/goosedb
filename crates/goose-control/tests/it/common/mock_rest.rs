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

use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use goose_io::test_utils::aws_credentials::sigv4::SigV4Verifier;
use parking_lot::Mutex;
use serde_json::Value;
use serde_json::json;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

use super::mock_s3::MockS3Server;

pub struct MockIcebergRestServer {
    pub addr: SocketAddr,
    task: JoinHandle<()>,
}

impl MockIcebergRestServer {
    /// Serves `reply(address, method, path, request)`. The request text holds the head and
    /// the body.
    pub async fn start(
        reply: impl Fn(SocketAddr, &str, &str, &str) -> (u16, String) + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let reply = Arc::new(reply);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let reply = Arc::clone(&reply);
                tokio::spawn(async move {
                    let mut socket = BufReader::new(socket);
                    let mut request = String::new();
                    loop {
                        let start = request.len();
                        if socket.read_line(&mut request).await.unwrap_or(0) == 0 {
                            return;
                        }
                        if &request[start..] == "\r\n" {
                            break;
                        }
                    }
                    let length = request.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().unwrap())
                    });
                    let mut body = vec![0; length.unwrap_or(0)];
                    if socket.read_exact(&mut body).await.is_err() {
                        return;
                    }
                    request.push_str(&String::from_utf8(body).unwrap());
                    let mut line = request
                        .lines()
                        .next()
                        .unwrap_or_default()
                        .split_whitespace();
                    let method = line.next().unwrap_or_default();
                    let path = line.next().unwrap_or("/");
                    let (status, body) = reply(addr, method, path, &request);
                    let response = format!(
                        "HTTP/1.1 {status} OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.get_mut().write_all(response.as_bytes()).await;
                });
            }
        });
        Self { addr, task }
    }
}

impl Drop for MockIcebergRestServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Where the tables of a [`MockRestCatalog`] live.
pub enum TableStorage {
    /// `credentials` are vended with every table, unless null.
    S3 {
        server: Arc<MockS3Server>,
        bucket: &'static str,
        credentials: Value,
    },
    Local(PathBuf),
}

/// How the catalog treats one table commit.
pub enum CommitFault {
    /// Replies with this status and applies nothing.
    Reject(u16),
    /// Runs as a concurrent client before the catalog checks the commit.
    Race(Box<dyn FnOnce() + Send>),
    /// Applies the commit, then replies with a server error.
    LoseResponse,
}

type Reply = (u16, Value);

#[derive(Default)]
struct CatalogState {
    namespaces: BTreeSet<String>,
    /// `(metadata location, metadata)` by namespace and name, as they appear in paths.
    tables: BTreeMap<(String, String), (String, Value)>,
    faults: VecDeque<CommitFault>,
    after_create: Option<Box<dyn FnOnce() + Send>>,
    commits: usize,
    sequence: usize,
    /// `METHOD path?query` and body of every request that may change the catalog.
    changes: Vec<(String, Value)>,
}

/// An in-memory REST catalog that checks commit requirements and applies metadata updates.
pub struct MockRestCatalog {
    storage: TableStorage,
    signer: Option<SigV4Verifier>,
    /// Behaves like a catalog that owns table storage: it refuses staged creations and
    /// locations chosen by clients, and drops tables only with their data.
    owns_storage: bool,
    state: Mutex<CatalogState>,
}

impl MockRestCatalog {
    pub fn new(storage: TableStorage) -> Arc<Self> {
        Arc::new(Self {
            storage,
            signer: None,
            owns_storage: false,
            state: Default::default(),
        })
    }

    /// A catalog of the AWS service in `signer`, which refuses requests it did not sign.
    pub fn signed(storage: TableStorage, signer: SigV4Verifier) -> Arc<Self> {
        Arc::new(Self {
            storage,
            signer: Some(signer),
            owns_storage: false,
            state: Default::default(),
        })
    }

    pub fn owning_storage(storage: TableStorage, signer: Option<SigV4Verifier>) -> Arc<Self> {
        Arc::new(Self {
            storage,
            signer,
            owns_storage: true,
            state: Default::default(),
        })
    }

    /// Changing requests received since the last call, without the route prefix.
    pub fn take_changes(&self) -> Vec<(String, Value)> {
        std::mem::take(&mut self.state.lock().changes)
    }

    /// Route prefix of the catalog, and the part of its configuration that advertises it.
    fn prefix(&self) -> Option<(&'static str, &'static str)> {
        let signer = self.signer.as_ref()?;
        Some(match signer.service.as_str() {
            "s3tables" => (
                "arn%3Aaws%3As3tables%3Aeu-west-1%3A111122223333%3Abucket%2Flake",
                "defaults",
            ),
            _ => ("catalogs/111122223333", "overrides"),
        })
    }

    pub async fn start(self: &Arc<Self>) -> MockIcebergRestServer {
        let catalog = Arc::clone(self);
        MockIcebergRestServer::start(move |_, method, path, request| {
            if let Some(signer) = &catalog.signer
                && let Err(mismatch) = signer.verify(request)
            {
                // AWS explains a mismatch by quoting what it signed.
                let error = json!({"type": "SignatureDoesNotMatch", "message": request});
                return (
                    403,
                    json!({"error": error, "mismatch": mismatch}).to_string(),
                );
            }
            let (head, body) = request.split_once("\r\n\r\n").unwrap();
            let body = serde_json::from_str(body).unwrap_or(Value::Null);
            // A racing client blocks until its own requests are served.
            let (status, body) =
                tokio::task::block_in_place(|| catalog.reply(method, path, head, &body));
            (status, body.to_string())
        })
        .await
    }

    /// Run a rival after publication but before returning the next creation response.
    pub fn after_create(&self, rival: impl FnOnce() + Send + 'static) {
        self.state.lock().after_create = Some(Box::new(rival));
    }

    /// Queues treatments for the next table commits.
    pub fn inject(&self, faults: impl IntoIterator<Item = CommitFault>) {
        self.state.lock().faults.extend(faults);
    }

    /// Table commits received since the last call. Drops the faults that no commit consumed.
    pub fn take_commits(&self) -> usize {
        let mut state = self.state.lock();
        state.faults.clear();
        std::mem::take(&mut state.commits)
    }

    pub fn namespaces(&self) -> Vec<String> {
        self.state.lock().namespaces.iter().cloned().collect()
    }

    /// Metadata location and metadata of a table.
    pub fn table(&self, namespace: &str, name: &str) -> Option<(String, Value)> {
        let key = (namespace.to_owned(), name.to_owned());
        self.state.lock().tables.get(&key).cloned()
    }

    fn root(&self) -> String {
        match &self.storage {
            TableStorage::S3 { bucket, .. } => format!("s3://{bucket}/warehouse"),
            TableStorage::Local(root) => format!("file://{}", root.display()),
        }
    }

    /// Status and body for one request. `head` holds the request line and headers.
    pub fn reply(&self, method: &str, path: &str, head: &str, body: &Value) -> (u16, Value) {
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        let mut route = path.trim_start_matches("/v1/");
        if let Some((prefix, section)) = self.prefix() {
            if route == "config" {
                assert!(query.starts_with("warehouse="), "{query}");
                return (200, json!({section: {"prefix": prefix}}));
            }
            let Some(rest) = route.strip_prefix(prefix).and_then(|r| r.strip_prefix('/')) else {
                return refuse(404, "Unknown catalog prefix");
            };
            route = rest;
        }
        if method != "GET" {
            let target = if query.is_empty() {
                format!("{method} {route}")
            } else {
                format!("{method} {route}?{query}")
            };
            self.state.lock().changes.push((target, body.clone()));
        }
        let parts: Vec<&str> = route.split('/').collect();
        let delegated = head
            .to_ascii_lowercase()
            .contains("x-iceberg-access-delegation: vended-credentials");
        match (method, parts.as_slice()) {
            ("GET", ["config"]) => (200, json!({})),
            ("GET", ["namespaces"]) => {
                let levels = |ns: &String| ns.split("%1F").map(str::to_owned).collect::<Vec<_>>();
                let namespaces: Vec<_> = self.state.lock().namespaces.iter().map(levels).collect();
                (200, json!({"namespaces": namespaces}))
            }
            ("POST", ["namespaces"]) => {
                let levels: Vec<String> =
                    serde_json::from_value(body["namespace"].clone()).unwrap();
                match self.state.lock().namespaces.insert(levels.join("%1F")) {
                    true => (200, body.clone()),
                    false => refuse(409, "Namespace already exists"),
                }
            }
            ("DELETE", ["namespaces", ns]) => {
                let mut state = self.state.lock();
                if state.tables.keys().any(|key| key.0 == *ns) {
                    return refuse(409, "Namespace is not empty");
                }
                match state.namespaces.remove(*ns) {
                    true => (204, Value::Null),
                    false => refuse(404, "Namespace does not exist"),
                }
            }
            ("POST", ["tables", "rename"]) => {
                let key = |id: &Value| {
                    let levels: Vec<String> =
                        serde_json::from_value(id["namespace"].clone()).unwrap();
                    (levels.join("%1F"), id["name"].as_str().unwrap().to_owned())
                };
                let (from, to) = (key(&body["source"]), key(&body["destination"]));
                let mut state = self.state.lock();
                if !state.namespaces.contains(&to.0) {
                    return refuse(404, "Namespace does not exist");
                }
                if state.tables.contains_key(&to) {
                    return refuse(409, "Table already exists");
                }
                match state.tables.remove(&from) {
                    Some(table) => {
                        state.tables.insert(to, table);
                        (204, Value::Null)
                    }
                    None => refuse(404, "Table does not exist"),
                }
            }
            ("GET", ["namespaces", ns, "tables"]) => {
                let state = self.state.lock();
                if !state.namespaces.contains(*ns) {
                    return refuse(404, "Namespace does not exist");
                }
                let levels: Vec<&str> = ns.split("%1F").collect();
                let names = state.tables.keys().filter(|key| key.0 == *ns);
                let ids: Vec<_> = names
                    .map(|key| json!({"namespace": levels, "name": key.1}))
                    .collect();
                (200, json!({"identifiers": ids}))
            }
            ("POST", ["namespaces", ns, "tables"]) => {
                assert!(delegated, "creation requests storage credentials");
                self.create(ns, body)
            }
            ("GET", ["namespaces", ns, "tables", name]) => {
                assert!(delegated, "loading requests storage credentials");
                match self.table(ns, name) {
                    Some((location, metadata)) => (200, self.loaded(Some(&location), &metadata)),
                    None => refuse(404, "Table does not exist"),
                }
            }
            ("POST", ["namespaces", ns, "tables", name]) => {
                let mut state = self.state.lock();
                state.commits += 1;
                let fault = state.faults.pop_front();
                drop(state);
                match fault {
                    Some(CommitFault::Reject(status)) => return refuse(status, "Injected"),
                    Some(CommitFault::Race(client)) => {
                        std::thread::spawn(client).join().unwrap();
                    }
                    Some(CommitFault::LoseResponse) => {
                        let (status, body) = self.commit(ns, name, body);
                        assert_eq!(status, 200, "{body}");
                        return refuse(500, "Injected");
                    }
                    None => {}
                }
                self.commit(ns, name, body)
            }
            ("DELETE", ["namespaces", ns, "tables", name]) => {
                let key = ((*ns).to_owned(), (*name).to_owned());
                if self.owns_storage && query != "purgeRequested=true" {
                    return refuse(400, "The table must be purged");
                }
                match self.state.lock().tables.remove(&key) {
                    Some((_, metadata)) => {
                        if query == "purgeRequested=true" {
                            self.purge(metadata["location"].as_str().unwrap());
                        }
                        (204, Value::Null)
                    }
                    None => refuse(404, "Table does not exist"),
                }
            }
            _ => refuse(404, "No such endpoint"),
        }
    }

    fn loaded(&self, location: Option<&str>, metadata: &Value) -> Value {
        let mut loaded = json!({"metadata": metadata});
        if let Some(location) = location {
            loaded["metadata-location"] = json!(location);
        }
        if let TableStorage::S3 { credentials, .. } = &self.storage
            && !credentials.is_null()
        {
            loaded["storage-credentials"] =
                json!([{"prefix": metadata["location"], "config": credentials}]);
        }
        loaded
    }

    fn create(&self, ns: &str, request: &Value) -> Reply {
        let name = request["name"].as_str().unwrap();
        if self.owns_storage {
            if request["stage-create"] == true {
                return refuse(400, "Staged creation is not supported");
            }
            if !request["location"].is_null() {
                return refuse(400, "The location cannot be specified");
            }
        }
        let mut state = self.state.lock();
        if !state.namespaces.contains(ns) {
            return refuse(404, "Namespace does not exist");
        }
        if state.tables.contains_key(&(ns.to_owned(), name.to_owned())) {
            return refuse(409, "Table already exists");
        }
        state.sequence += 1;
        let uuid = format!("00000000-0000-4000-8000-{:012}", state.sequence);
        drop(state);
        let location = request["location"].as_str().map_or_else(
            || format!("{}/{ns}/{name}-{}", self.root(), &uuid[24..]),
            str::to_owned,
        );
        let mut properties = request["properties"].clone();
        let version = properties
            .as_object_mut()
            .and_then(|properties| properties.remove("format-version"))
            .map_or(2, |version| version.as_str().unwrap().parse().unwrap());
        let spec = match &request["partition-spec"] {
            Value::Null => json!({"spec-id": 0, "fields": []}),
            spec => spec.clone(),
        };
        let order = match &request["write-order"] {
            Value::Null => json!({"order-id": 0, "fields": []}),
            order => order.clone(),
        };
        let updates = json!([
            {"action": "assign-uuid", "uuid": uuid},
            {"action": "upgrade-format-version", "format-version": version},
            {"action": "set-location", "location": location},
            {"action": "add-schema", "schema": request["schema"]},
            {"action": "set-current-schema", "schema-id": -1},
            {"action": "add-spec", "spec": spec},
            {"action": "set-default-spec", "spec-id": -1},
            {"action": "add-sort-order", "sort-order": order},
            {"action": "set-default-sort-order", "sort-order-id": -1},
            {"action": "set-properties", "updates": properties},
        ]);
        if request["stage-create"] == true {
            return match updated(None, &updates) {
                Ok(metadata) => (200, self.loaded(None, &metadata)),
                Err(reply) => reply,
            };
        }
        let reply = self.publish(ns, name, &json!([{"type": "assert-create"}]), &updates);
        let rival = self.state.lock().after_create.take();
        if let Some(rival) = rival {
            std::thread::spawn(rival).join().unwrap();
        }
        reply
    }

    fn commit(&self, ns: &str, name: &str, request: &Value) -> Reply {
        assert_eq!(request["identifier"]["name"], name);
        self.publish(ns, name, &request["requirements"], &request["updates"])
    }

    fn publish(&self, ns: &str, name: &str, requirements: &Value, updates: &Value) -> Reply {
        let mut state = self.state.lock();
        let key = (ns.to_owned(), name.to_owned());
        let current = state.tables.get(&key).map(|(_, metadata)| metadata);
        let requirements = requirements.as_array().unwrap();
        if current.is_none() && requirements.iter().all(|r| r["type"] != "assert-create") {
            return refuse(404, "Table does not exist");
        }
        if let Some(failed) = requirements.iter().find(|r| !holds(r, current)) {
            return refuse(409, &format!("Requirement failed: {failed}"));
        }
        let metadata = match updated(current, updates) {
            Ok(metadata) => metadata,
            Err(reply) => return reply,
        };
        state.sequence += 1;
        let location = format!(
            "{}/metadata/{:05}-{}.metadata.json",
            metadata["location"].as_str().unwrap(),
            state.sequence,
            goose_io::new_run_id(),
        );
        self.write(&location, metadata.to_string().into_bytes());
        let loaded = self.loaded(Some(&location), &metadata);
        state.tables.insert(key, (location, metadata));
        (200, loaded)
    }

    fn write(&self, location: &str, bytes: Vec<u8>) {
        match &self.storage {
            TableStorage::S3 { server, bucket, .. } => {
                let key = location.strip_prefix(&format!("s3://{bucket}/")).unwrap();
                server.insert(key, bytes);
            }
            TableStorage::Local(_) => {
                let path = PathBuf::from(location.strip_prefix("file://").unwrap());
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, bytes).unwrap();
            }
        }
    }

    fn purge(&self, location: &str) {
        match &self.storage {
            TableStorage::S3 { server, bucket, .. } => {
                let prefix = location.strip_prefix(&format!("s3://{bucket}/")).unwrap();
                let mut objects = server.objects.write().unwrap();
                objects.retain(|key, _| !key.starts_with(&format!("{prefix}/")));
            }
            TableStorage::Local(_) => {
                std::fs::remove_dir_all(location.strip_prefix("file://").unwrap()).unwrap();
            }
        }
    }
}

fn refuse(status: u16, message: &str) -> Reply {
    let error = json!({"message": message, "type": "MockException", "code": status});
    (status, json!({"error": error}))
}

fn holds(requirement: &Value, current: Option<&Value>) -> bool {
    let kind = requirement["type"].as_str().unwrap();
    let Some(current) = current else {
        return kind == "assert-create";
    };
    let field = match kind {
        "assert-create" => return false,
        "assert-table-uuid" => return requirement["uuid"] == current["table-uuid"],
        "assert-ref-snapshot-id" => {
            let name = requirement["ref"].as_str().unwrap();
            return requirement["snapshot-id"] == current["refs"][name]["snapshot-id"];
        }
        "assert-last-assigned-field-id" => "last-column-id",
        "assert-last-assigned-partition-id" => "last-partition-id",
        "assert-current-schema-id" => "current-schema-id",
        "assert-default-spec-id" => "default-spec-id",
        "assert-default-sort-order-id" => "default-sort-order-id",
        _ => panic!("unknown requirement {kind}"),
    };
    requirement[kind.trim_start_matches("assert-")] == current[field]
}

fn max_id(value: &Value, keys: &[&str]) -> i64 {
    match value {
        Value::Object(map) => map
            .iter()
            .map(|(key, value)| match value.as_i64() {
                Some(id) if keys.contains(&key.as_str()) => id,
                _ => max_id(value, keys),
            })
            .max()
            .unwrap_or(0),
        Value::Array(items) => items.iter().map(|v| max_id(v, keys)).max().unwrap_or(0),
        _ => 0,
    }
}

/// Applies metadata updates in order, as a catalog server does.
fn updated(current: Option<&Value>, updates: &Value) -> Result<Value, Reply> {
    let mut md = current.cloned().unwrap_or_else(|| {
        json!({
            "format-version": 1, "last-sequence-number": 0, "last-column-id": 0,
            "last-partition-id": 999, "schemas": [], "partition-specs": [], "sort-orders": [],
            "properties": {}, "snapshots": [], "refs": {}, "snapshot-log": [],
        })
    });
    let push = |md: &mut Value, collection: &str, item: &Value| {
        md[collection].as_array_mut().unwrap().push(item.clone());
    };
    // A definition equal to an earlier one keeps the earlier ID, whatever ID the update names.
    let mut added = BTreeMap::new();
    let define = |md: &mut Value,
                  added: &mut BTreeMap<&str, Value>,
                  collection: &'static str,
                  id: &str,
                  item: &Value| {
        let known = md[collection].as_array().unwrap();
        let same = known.iter().find(|known| known["fields"] == item["fields"]);
        let assigned = same.unwrap_or(item)[id].clone();
        if same.is_none() {
            push(md, collection, item);
        }
        added.insert(collection, assigned);
    };
    for update in updates.as_array().unwrap() {
        match update["action"].as_str().unwrap() {
            "assign-uuid" => md["table-uuid"] = update["uuid"].clone(),
            "upgrade-format-version" => {
                md["format-version"] = update["format-version"].clone();
                if md["format-version"] == 3 {
                    md["next-row-id"] = json!(0);
                }
            }
            "set-location" => md["location"] = update["location"].clone(),
            "add-schema" => {
                define(
                    &mut md,
                    &mut added,
                    "schemas",
                    "schema-id",
                    &update["schema"],
                );
                let ids = ["id", "element-id", "key-id", "value-id"];
                let last = md["last-column-id"].as_i64().unwrap();
                md["last-column-id"] = json!(last.max(max_id(&update["schema"]["fields"], &ids)));
            }
            "add-spec" => {
                define(
                    &mut md,
                    &mut added,
                    "partition-specs",
                    "spec-id",
                    &update["spec"],
                );
                let last = md["last-partition-id"].as_i64().unwrap();
                md["last-partition-id"] = json!(last.max(max_id(&update["spec"], &["field-id"])));
            }
            "add-sort-order" => {
                define(
                    &mut md,
                    &mut added,
                    "sort-orders",
                    "order-id",
                    &update["sort-order"],
                );
            }
            action @ ("set-current-schema" | "set-default-spec" | "set-default-sort-order") => {
                let (collection, id, field) = match action {
                    "set-current-schema" => ("schemas", "schema-id", "current-schema-id"),
                    "set-default-spec" => ("partition-specs", "spec-id", "default-spec-id"),
                    _ => ("sort-orders", "order-id", "default-sort-order-id"),
                };
                let requested = &update[field
                    .trim_start_matches("current-")
                    .trim_start_matches("default-")];
                let requested = match requested.as_i64().unwrap() {
                    -1 => added.get(collection).unwrap_or(requested),
                    _ => requested,
                };
                let items = md[collection].as_array().unwrap();
                let chosen = items.iter().find(|item| item[id] == *requested);
                let Some(chosen) = chosen else {
                    return Err(refuse(400, &format!("Unknown {id} {requested}")));
                };
                md[field] = chosen[id].clone();
            }
            "set-properties" => {
                for (key, value) in update["updates"].as_object().unwrap() {
                    md["properties"][key] = value.clone();
                }
            }
            "remove-properties" => {
                for key in update["removals"].as_array().unwrap() {
                    let properties = md["properties"].as_object_mut().unwrap();
                    properties.remove(key.as_str().unwrap());
                }
            }
            "add-snapshot" => {
                let snapshot = &update["snapshot"];
                let sequence = snapshot["sequence-number"].as_i64().unwrap();
                if sequence <= md["last-sequence-number"].as_i64().unwrap() {
                    return Err(refuse(400, "Snapshot sequence number is not newer"));
                }
                if md["format-version"] == 3 {
                    if snapshot["first-row-id"] != md["next-row-id"] {
                        return Err(refuse(400, "Snapshot reassigns row ids"));
                    }
                    let first = md["next-row-id"].as_i64().unwrap();
                    let added = snapshot["added-rows"].as_i64().unwrap();
                    md["next-row-id"] = json!(first + added);
                }
                md["last-sequence-number"] = json!(sequence);
                push(&mut md, "snapshots", snapshot);
            }
            "set-snapshot-ref" => {
                let id = &update["snapshot-id"];
                let snapshots = md["snapshots"].as_array().unwrap();
                let Some(snapshot) = snapshots.iter().find(|s| s["snapshot-id"] == *id) else {
                    return Err(refuse(400, "Reference to an unknown snapshot"));
                };
                let entry = json!({"snapshot-id": id, "timestamp-ms": snapshot["timestamp-ms"]});
                let name = update["ref-name"].as_str().unwrap();
                let mut reference = update.clone();
                let fields = reference.as_object_mut().unwrap();
                fields.retain(|key, _| key != "action" && key != "ref-name");
                md["refs"][name] = reference;
                if name == "main" {
                    md["current-snapshot-id"] = id.clone();
                    push(&mut md, "snapshot-log", &entry);
                }
            }
            "remove-snapshot-ref" => {
                let refs = md["refs"].as_object_mut().unwrap();
                let name = update["ref-name"].as_str().unwrap();
                refs.remove(name);
                if name == "main" {
                    md.as_object_mut().unwrap().remove("current-snapshot-id");
                }
            }
            "remove-snapshots" => {
                let expired = update["snapshot-ids"].as_array().unwrap();
                for collection in ["snapshots", "snapshot-log"] {
                    let entries = md[collection].as_array_mut().unwrap();
                    entries.retain(|entry| !expired.contains(&entry["snapshot-id"]));
                }
            }
            action => return Err(refuse(400, &format!("Unknown update {action}"))),
        }
    }
    let now = goose_ir::GlobalContext::current().now_system_time();
    let now = now.duration_since(std::time::UNIX_EPOCH).unwrap();
    md["last-updated-ms"] = json!(now.as_millis() as u64);
    Ok(md)
}
