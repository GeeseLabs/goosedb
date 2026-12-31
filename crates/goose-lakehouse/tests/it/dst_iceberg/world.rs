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

//! A seeded world for protocol simulation: an object store and an Iceberg REST catalog behind
//! one loopback server that admits a single client request at a time.
//!
//! Every actor is one writer or maintenance process with its own credentials, context and
//! caches. A request waits until each actor either waits as well or has finished, then the seed
//! picks which one proceeds and whether it fails. The order of effects therefore depends only on
//! the seed, never on thread timing, although the production client, its retries and its
//! conditional writes are the real ones.

use std::collections::BTreeMap;
use std::collections::HashMap;
use std::collections::HashSet;
use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_io::credentials::StorageCredentials;
use goose_ir::GlobalContext;
use goose_ir::runtime::EntropyDomain;
use goose_ir::runtime::SimRuntime;
use goose_ir::runtime::SplitMix64;
use goose_lakehouse::iceberg::rest_client::IcebergRestClient;
use parking_lot::Condvar;
use parking_lot::Mutex;
use serde_json::Value;

use super::mock_rest::MockRestCatalog;
use super::mock_rest::TableStorage;
use crate::remote_storage::mock_s3::MockS3Server;

pub const BUCKET: &str = "simulated-lake";
/// Wall clock of every world at virtual time zero.
pub const EPOCH_MS: i64 = 1_790_000_000_000;
/// Virtual time that passes for each request, at most.
const MAX_STEP_MS: u64 = 20;
/// Real time after which a waiting request reports a stuck world instead of hanging the suite.
const STUCK: Duration = Duration::from_secs(20);

/// What a request does to the table, as far as fault injection is concerned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Op {
    Read,
    List,
    /// Writes an object nothing refers to yet.
    Upload,
    /// Makes a snapshot visible: a metadata file, a catalog pointer or a catalog commit.
    Publish,
    Delete,
}

/// How a request fails. The `Applied` faults take effect first and only lose the answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fault {
    Refuse(u16),
    RefuseApplied(u16),
    Drop,
    DropApplied,
}

/// One admitted request, for replay comparison and failure reports.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Step {
    pub actor: usize,
    pub op: Op,
    pub object: String,
    pub fault: Option<Fault>,
}

/// An actor, the operation and object suffix of its request, and how that request fails.
pub type ScriptedFault = (usize, Op, &'static str, Fault);

/// Where faults come from.
#[derive(Clone, Default)]
pub enum Faults {
    #[default]
    None,
    /// Drawn from the seed, at most this many for each actor.
    Seeded(usize),
    /// The entries of an actor hit its requests in order: each waits for the next request whose
    /// operation and object suffix match. The actor runs alone until its last fault, then stalls
    /// until the others are done.
    Script(Vec<ScriptedFault>),
}

struct Schedule {
    order: SplitMix64,
    draws: SplitMix64,
    faults: Faults,
    /// Remaining seeded faults of each actor.
    budget: Vec<usize>,
    /// Requests that wait for admission, by ticket.
    waiting: BTreeMap<u64, usize>,
    next_ticket: u64,
    /// The request being served. The next one is admitted once its effect is complete.
    admitted: Option<u64>,
    /// Actors that wait for this many more admissions. A fair order rarely lets one client
    /// finish a whole commit while another is stuck between two requests.
    paused: BTreeMap<usize, u64>,
    /// Actors that still run.
    live: HashSet<usize>,
    clocks: Vec<Arc<SimRuntime>>,
    now_ms: u64,
    trace: Vec<Step>,
}

impl Schedule {
    /// Admits a request once every live actor waits for one.
    fn admit(&mut self) {
        let mut ready: Vec<usize> = self.waiting.values().copied().collect();
        ready.sort_unstable();
        ready.dedup();
        if self.admitted.is_some() || ready.is_empty() || ready.len() < self.live.len() {
            return;
        }
        self.paused.retain(|_, admissions| {
            *admissions -= 1;
            *admissions > 0
        });
        if let Faults::Script(script) = &self.faults
            && let Some((next, ..)) = script.first()
            && ready.contains(next)
        {
            ready = vec![*next];
        }
        if ready.iter().any(|actor| !self.paused.contains_key(actor)) {
            ready.retain(|actor| !self.paused.contains_key(actor));
        }
        let actor = ready[self.order.below(ready.len() as u64) as usize];
        self.admitted = self
            .waiting
            .iter()
            .find(|(_, waiting)| **waiting == actor)
            .map(|(ticket, _)| *ticket);
        self.now_ms += 1 + self.order.below(MAX_STEP_MS);
        for clock in &self.clocks {
            clock.advance_to(self.now_ms * 1_000_000);
        }
    }

    fn fault(&mut self, actor: usize, op: Op, object: &str, rest: bool) -> Option<Fault> {
        match &mut self.faults {
            Faults::None => None,
            Faults::Script(script) => {
                let next = script.iter().position(|(who, ..)| *who == actor)?;
                let (_, what, suffix, _) = script[next];
                (what == op && object.ends_with(suffix)).then(|| script.remove(next).3)
            }
            Faults::Seeded(_) => {
                if self.budget[actor] == 0 {
                    return None;
                }
                let rate = match op {
                    Op::Publish => 400_000,
                    Op::Upload => 120_000,
                    Op::Read | Op::List | Op::Delete => 40_000,
                };
                if !self.draws.chance(rate) {
                    return None;
                }
                self.budget[actor] -= 1;
                let choices: &[Fault] = match op {
                    Op::Read | Op::List => &[Fault::Refuse(500), Fault::Refuse(503), Fault::Drop],
                    // Cleanup is best effort: the client does not repeat a deletion that never
                    // arrived, and `remove_orphans` collects the object later.
                    Op::Delete => &[
                        Fault::Refuse(503),
                        Fault::RefuseApplied(503),
                        Fault::DropApplied,
                    ],
                    Op::Upload => &[
                        Fault::Refuse(403),
                        Fault::Refuse(500),
                        Fault::Refuse(503),
                        Fault::RefuseApplied(500),
                        Fault::Drop,
                        Fault::DropApplied,
                    ],
                    // A gateway that replays a commit answers 409 for the copy that lost to
                    // its own first delivery. An object store answers a replay by itself.
                    Op::Publish if rest => &[
                        Fault::Refuse(409),
                        Fault::Refuse(500),
                        Fault::Refuse(503),
                        Fault::RefuseApplied(409),
                        Fault::RefuseApplied(500),
                        Fault::RefuseApplied(503),
                        Fault::Drop,
                        Fault::DropApplied,
                    ],
                    Op::Publish => &[
                        Fault::Refuse(409),
                        Fault::Refuse(412),
                        Fault::Refuse(500),
                        Fault::Refuse(503),
                        Fault::RefuseApplied(500),
                        Fault::RefuseApplied(503),
                        Fault::Drop,
                        Fault::DropApplied,
                    ],
                };
                Some(choices[self.draws.below(choices.len() as u64) as usize])
            }
        }
    }
}

struct Request {
    method: String,
    target: String,
    head: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// A response. Bodies of `HEAD` answers only supply their length.
struct Response {
    status: u16,
    headers: String,
    body: Vec<u8>,
}

impl Response {
    fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: String::new(),
            body: body.into(),
        }
    }

    fn header(mut self, name: &str, value: impl std::fmt::Display) -> Self {
        self.headers.push_str(&format!("{name}: {value}\r\n"));
        self
    }
}

#[derive(Default)]
struct ObjectInfo {
    modified_ms: i64,
    /// The actor that wrote the object. The catalog and the harness have no number.
    owner: Option<usize>,
}

pub struct World {
    pub seed: u64,
    pub objects: Arc<MockS3Server>,
    pub catalog: Arc<MockRestCatalog>,
    addr: SocketAddr,
    schedule: Mutex<Schedule>,
    turn: Condvar,
    info: Mutex<HashMap<String, ObjectInfo>>,
    /// Deleted objects with their age at deletion.
    deleted: Mutex<Vec<(usize, String, i64)>>,
    conflicts: AtomicUsize,
    closed: AtomicBool,
    operator_clock: Arc<SimRuntime>,
    operator_context: Mutex<Option<Arc<GlobalContext>>>,
}

impl World {
    pub fn start(seed: u64, faults: Faults) -> Arc<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let objects = Arc::new(MockS3Server::default());
        let storage = TableStorage::S3 {
            server: Arc::clone(&objects),
            bucket: BUCKET,
            credentials: Value::Null,
        };
        let operator_clock = SimRuntime::from_seed(SplitMix64::mix(seed ^ 0x4F50_4552_4154_4F52));
        let operator_context = GlobalContext::isolated()
            .unix_micros(EPOCH_MS * 1_000)
            .parallelism(1)
            .simulation(Arc::clone(&operator_clock))
            .build();
        let world = Arc::new(Self {
            seed,
            objects,
            catalog: MockRestCatalog::new(storage),
            addr: listener.local_addr().unwrap(),
            schedule: Mutex::new(Schedule {
                order: SplitMix64::new(EntropyDomain::Scheduler.derive_seed(seed)),
                draws: SplitMix64::new(EntropyDomain::Faults.derive_seed(seed)),
                faults,
                budget: Vec::new(),
                waiting: BTreeMap::new(),
                next_ticket: 0,
                admitted: None,
                paused: BTreeMap::new(),
                live: HashSet::new(),
                clocks: Vec::new(),
                now_ms: 0,
                trace: Vec::new(),
            }),
            turn: Condvar::new(),
            info: Mutex::default(),
            deleted: Mutex::default(),
            conflicts: AtomicUsize::new(0),
            closed: AtomicBool::new(false),
            operator_clock,
            operator_context: Mutex::new(Some(operator_context)),
        });
        let server = Arc::clone(&world);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if server.closed.load(Ordering::Acquire) {
                    break;
                }
                let Ok(stream) = stream else {
                    continue;
                };
                let server = Arc::clone(&server);
                std::thread::spawn(move || server.serve(stream));
            }
        });
        world
    }

    /// Stops accepting connections, which releases the port and the listener thread.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        // Drop the persistent operator context (and its keep-alive HTTP pool) before waking the
        // listener so idle keep-alive server threads observe EOF promptly.
        *self.operator_context.lock() = None;
        let _ = TcpStream::connect(self.addr);
    }

    /// Runs one closure for each actor in lockstep and returns their results in order.
    pub fn run<T: Send>(&self, actors: Vec<Box<dyn FnOnce() -> T + Send + '_>>) -> Vec<T> {
        let clocks: Vec<_> = (0..actors.len())
            .map(|actor| SimRuntime::from_seed(SplitMix64::mix(self.seed ^ (actor as u64 + 1))))
            .collect();
        {
            let mut schedule = self.schedule.lock();
            let now_ns = schedule.now_ms * 1_000_000;
            clocks.iter().for_each(|clock| {
                clock.advance_to(now_ns);
            });
            let budget = match schedule.faults {
                Faults::Seeded(budget) => budget,
                _ => 0,
            };
            schedule.budget = vec![budget; actors.len()];
            schedule.live = (0..actors.len()).collect();
            schedule.clocks.clone_from(&clocks);
        }
        std::thread::scope(|scope| {
            let threads: Vec<_> = actors
                .into_iter()
                .zip(clocks)
                .enumerate()
                .map(|(actor, (body, clock))| {
                    scope.spawn(move || {
                        let _finished = Finished { world: self, actor };
                        let context = GlobalContext::isolated()
                            .unix_micros(EPOCH_MS * 1_000)
                            .parallelism(1)
                            .simulation(clock)
                            .build();
                        let _context = context.enter();
                        body()
                    })
                })
                .collect();
            threads
                .into_iter()
                .map(|thread| match thread.join() {
                    Ok(result) => result,
                    Err(panic) => std::panic::resume_unwind(panic),
                })
                .collect()
        })
    }

    /// Runs `body` as the operator: no other client, no faults, and the current virtual time.
    ///
    /// Reuses a single per-world isolated `GlobalContext` (and its persistent HTTP keep-alive
    /// client) so high-iteration fuzzers do not churn thousands of `reqwest::Client` pools and
    /// ephemeral loopback sockets.
    pub fn operate<T>(&self, body: impl FnOnce() -> T) -> T {
        self.operator_clock
            .advance_to(self.schedule.lock().now_ms * 1_000_000);
        let context = self
            .operator_context
            .lock()
            .clone()
            .expect("World::operate called after World::close");
        let _context = context.enter();
        body()
    }

    /// Storage credentials that identify `actor`, or the operator.
    pub fn credentials(&self, actor: Option<usize>) -> StorageCredentials {
        StorageCredentials::from_properties(
            format!("s3://{BUCKET}"),
            HashMap::from([
                ("s3.endpoint".into(), format!("http://{}", self.addr)),
                ("s3.region".into(), "us-east-1".into()),
                ("s3.access-key-id".into(), identity(actor)),
                ("s3.secret-access-key".into(), "fixture".into()),
                ("s3.path-style-access".into(), "true".into()),
            ]),
        )
        .unwrap()
    }

    pub fn rest_client(&self, actor: Option<usize>) -> IcebergRestClient {
        IcebergRestClient::new(format!("http://{}", self.addr)).with_bearer_token(identity(actor))
    }

    pub fn trace(&self) -> Vec<Step> {
        self.schedule.lock().trace.clone()
    }

    /// Scripted faults that no request triggered.
    pub fn unused_faults(&self) -> Vec<ScriptedFault> {
        match &self.schedule.lock().faults {
            Faults::Script(script) => script.clone(),
            _ => Vec::new(),
        }
    }

    /// Current virtual wall clock.
    pub fn now_ms(&self) -> i64 {
        EPOCH_MS + self.schedule.lock().now_ms as i64
    }

    pub fn advance_ms(&self, by: u64) {
        self.schedule.lock().now_ms += by;
    }

    /// Stores an object that no snapshot refers to.
    pub fn plant(&self, key: &str, modified_ms: i64) {
        self.seed_object(key, b"unreferenced".to_vec(), modified_ms);
    }

    /// Seeds an initial object with explicit payload and modification timestamp.
    pub fn seed_object(&self, key: &str, bytes: Vec<u8>, modified_ms: i64) {
        self.objects.insert(key, bytes);
        self.info.lock().insert(
            key.to_owned(),
            ObjectInfo {
                modified_ms,
                owner: None,
            },
        );
    }

    pub fn owner(&self, key: &str) -> Option<usize> {
        self.info.lock().get(key).and_then(|info| info.owner)
    }

    /// Publications that lost to another one, not counting injected refusals.
    pub fn conflicts(&self) -> usize {
        self.conflicts.load(Ordering::Relaxed)
    }

    /// Objects `actor` deleted, with their age at that moment.
    pub fn deleted_by(&self, actor: usize) -> Vec<(String, i64)> {
        let deleted = self.deleted.lock();
        let own = deleted.iter().filter(|(who, ..)| *who == actor);
        own.map(|(_, key, age)| (key.clone(), *age)).collect()
    }

    /// Waits for admission and draws the fault of the request.
    fn enter(&self, actor: usize, op: Op, object: String) -> Option<Fault> {
        let mut schedule = self.schedule.lock();
        let ticket = schedule.next_ticket;
        schedule.next_ticket += 1;
        schedule.waiting.insert(ticket, actor);
        schedule.admit();
        self.turn.notify_all();
        while schedule.admitted != Some(ticket) {
            let stuck = self.turn.wait_for(&mut schedule, STUCK).timed_out();
            assert!(
                !stuck,
                "seed {}: no request was admitted, waiting {:?}, live {:?}",
                self.seed, schedule.waiting, schedule.live,
            );
        }
        schedule.waiting.remove(&ticket);
        let rest = object.starts_with("/v1/");
        let fault = schedule.fault(actor, op, &object, rest);
        let scripted = matches!(schedule.faults, Faults::Script(_));
        let pause = if fault.is_some() { 500_000 } else { 40_000 };
        let last = matches!(&schedule.faults, Faults::Script(script) if script.is_empty());
        if fault.is_some() && last {
            schedule.paused.insert(actor, u64::MAX);
        } else if !scripted && schedule.order.chance(pause) {
            let admissions = 4 + schedule.order.below(120);
            schedule.paused.insert(actor, admissions);
        }
        schedule.trace.push(Step {
            actor,
            op,
            object: shape(&object),
            fault,
        });
        fault
    }

    /// Lets the next request in after the admitted one took effect.
    fn leave(&self) {
        let mut schedule = self.schedule.lock();
        schedule.admitted = None;
        schedule.admit();
        self.turn.notify_all();
    }

    fn serve(&self, mut stream: TcpStream) {
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_millis(250)));
        let mut pending = Vec::new();
        while let Some(request) = read_request(&mut stream, &mut pending, &self.closed) {
            let client_wants_close = request
                .headers
                .get("connection")
                .is_some_and(|v| v.eq_ignore_ascii_case("close"));
            let path = request.target.split('?').next().unwrap_or_default();
            let object = path
                .strip_prefix(&format!("/{BUCKET}/"))
                .map_or_else(|| path.to_owned(), goose_io::percent::decode_lossy);
            let op = classify(&request, &object);
            // Data files never change, so reading them has no order to explore.
            let actor =
                actor_of(&request).filter(|_| op != Op::Read || !object.ends_with(".parquet"));
            let fault = actor.and_then(|actor| self.enter(actor, op, object.clone()));
            let apply = || {
                if object.starts_with("/v1/") {
                    self.serve_catalog(&request)
                } else {
                    self.serve_object(&request, &object)
                }
            };
            let applied = match fault {
                Some(Fault::Refuse(_) | Fault::Drop) => None,
                None | Some(Fault::RefuseApplied(_) | Fault::DropApplied) => Some(apply()),
            };
            if actor.is_some() {
                self.leave();
            }
            let response = match (fault, applied) {
                (Some(Fault::Refuse(status) | Fault::RefuseApplied(status)), _) => refusal(status),
                (None, Some(response)) => {
                    if op == Op::Publish && matches!(response.status, 409 | 412) {
                        self.conflicts.fetch_add(1, Ordering::Relaxed);
                    }
                    response
                }
                // Drop / DropApplied intentionally terminates the TCP connection without a reply.
                _ => return,
            };
            let connection = if client_wants_close || self.closed.load(Ordering::Acquire) {
                "close"
            } else {
                "keep-alive"
            };
            let mut head = format!(
                "HTTP/1.1 {} Simulated\r\n{}Content-Length: {}\r\nConnection: {connection}\r\n\r\n",
                response.status,
                response.headers,
                response.body.len(),
            )
            .into_bytes();
            if request.method != "HEAD" {
                head.extend(response.body);
            }
            if stream.write_all(&head).is_err() || connection == "close" {
                return;
            }
        }
    }

    fn serve_catalog(&self, request: &Request) -> Response {
        let body = serde_json::from_slice(&request.body).unwrap_or(Value::Null);
        let (status, reply) =
            self.catalog
                .reply(&request.method, &request.target, &request.head, &body);
        // The catalog wrote its metadata file directly to the object store.
        let modified_ms = self.now_ms();
        let mut info = self.info.lock();
        for key in self.objects.objects.read().unwrap().keys() {
            info.entry(key.clone()).or_insert(ObjectInfo {
                modified_ms,
                owner: None,
            });
        }
        Response::new(status, reply.to_string()).header("Content-Type", "application/json")
    }

    fn serve_object(&self, request: &Request, key: &str) -> Response {
        let etag = |bytes: &[u8]| format!("\"{}\"", &blake3::hash(bytes).to_hex()[..16]);
        let now = self.now_ms();
        match request.method.as_str() {
            "PUT" => {
                let mut objects = self.objects.objects.write().unwrap();
                let current = objects.get(key).map(|bytes| etag(bytes));
                let create = request.headers.contains_key("if-none-match");
                let expected = request.headers.get("if-match");
                if (create && current.is_some())
                    || expected.is_some_and(|tag| current.as_ref() != Some(tag))
                {
                    return refusal(412);
                }
                let tag = etag(&request.body);
                objects.insert(key.to_owned(), request.body.clone());
                self.info.lock().insert(
                    key.to_owned(),
                    ObjectInfo {
                        modified_ms: now,
                        owner: actor_of(request),
                    },
                );
                Response::new(200, "").header("ETag", tag)
            }
            "DELETE" => {
                self.remove(request, key, now);
                Response::new(204, "")
            }
            "POST" => {
                let body = String::from_utf8_lossy(&request.body);
                for entry in body.split("<Key>").skip(1) {
                    self.remove(request, entry.split("</Key>").next().unwrap(), now);
                }
                Response::new(200, "<DeleteResult></DeleteResult>")
            }
            _ if request.target.contains("list-type=2") => self.list(&request.target),
            _ => {
                let objects = self.objects.objects.read().unwrap();
                let Some(bytes) = objects.get(key) else {
                    return refusal(404);
                };
                let tag = etag(bytes);
                if request
                    .headers
                    .get("if-match")
                    .is_some_and(|expected| *expected != tag)
                {
                    return refusal(412);
                }
                let range = request.headers.get("range").and_then(|range| {
                    let (start, end) = range.strip_prefix("bytes=")?.split_once('-')?;
                    let last = bytes.len() - 1;
                    let end = end.parse().unwrap_or(last).min(last);
                    Some((start.parse::<usize>().ok()?, end))
                });
                match range {
                    Some((start, end)) => Response::new(206, &bytes[start..=end]).header(
                        "Content-Range",
                        format_args!("bytes {start}-{end}/{}", bytes.len()),
                    ),
                    None => Response::new(200, bytes.clone()),
                }
                .header("ETag", tag)
            }
        }
    }

    fn remove(&self, request: &Request, key: &str, now: i64) {
        self.objects.objects.write().unwrap().remove(key);
        let info = self.info.lock().remove(key);
        if let (Some(actor), Some(info)) = (actor_of(request), info) {
            let age = now - info.modified_ms;
            self.deleted.lock().push((actor, key.to_owned(), age));
        }
    }

    fn list(&self, target: &str) -> Response {
        let query = |name: &str| {
            let (_, query) = target.split_once('?')?;
            let value = query.split('&').find_map(|pair| pair.strip_prefix(name))?;
            Some(goose_io::percent::decode_lossy(value))
        };
        let prefix = query("prefix=").unwrap_or_default();
        let delimiter = query("delimiter=").filter(|delimiter| !delimiter.is_empty());
        let mut folders = std::collections::BTreeSet::new();
        let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
        let objects = self.objects.objects.read().unwrap();
        for key in self.objects.keys_with_prefix(&prefix) {
            let rest = &key[prefix.len()..];
            if let Some(end) = delimiter.as_ref().and_then(|d| rest.find(d.as_str())) {
                folders.insert(key[..=prefix.len() + end].to_owned());
                continue;
            }
            let modified = self.info.lock()[&key].modified_ms;
            let modified = jiff::Timestamp::from_millisecond(modified).unwrap();
            xml.push_str(&format!(
                "<Contents><Key>{key}</Key><LastModified>{modified}</LastModified><Size>{}</Size></Contents>",
                objects[&key].len(),
            ));
        }
        for folder in folders {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{folder}</Prefix></CommonPrefixes>"
            ));
        }
        xml.push_str("</ListBucketResult>");
        Response::new(200, xml).header("Content-Type", "application/xml")
    }
}

/// Reports that an actor stopped, also when it panicked, so the others can go on.
struct Finished<'a> {
    world: &'a World,
    actor: usize,
}

impl Drop for Finished<'_> {
    fn drop(&mut self) {
        let mut schedule = self.world.schedule.lock();
        schedule.live.remove(&self.actor);
        schedule.admit();
        self.world.turn.notify_all();
    }
}

fn identity(actor: Option<usize>) -> String {
    actor.map_or_else(|| "operator".into(), |actor| format!("actor-{actor}"))
}

fn actor_of(request: &Request) -> Option<usize> {
    let (_, identity) = request.headers.get("authorization")?.split_once("actor-")?;
    let end = identity.find(|c: char| !c.is_ascii_digit());
    identity[..end.unwrap_or(identity.len())].parse().ok()
}

fn classify(request: &Request, object: &str) -> Op {
    match request.method.as_str() {
        "GET" if request.target.contains("list-type=2") => Op::List,
        "GET" | "HEAD" => Op::Read,
        "DELETE" => Op::Delete,
        "POST" if !object.starts_with("/v1/") => Op::Delete,
        "POST" => Op::Publish,
        _ if object.ends_with(".metadata.json") || object.contains("/_catalog/") => Op::Publish,
        _ => Op::Upload,
    }
}

/// The object without its random identifiers, which differ between runs of one seed.
fn shape(object: &str) -> String {
    let file = object.rsplit('/').next().unwrap_or_default();
    let (stem, extension) = file.split_once('.').unwrap_or((file, ""));
    let stem: String = stem.chars().take_while(|c| *c != '-').collect();
    format!("{stem}.{extension}")
}

fn refusal(status: u16) -> Response {
    let code = match status {
        403 => "AccessDenied",
        404 => "NoSuchKey",
        409 => "ConditionalRequestConflict",
        412 => "PreconditionFailed",
        503 => "SlowDown",
        _ => "InternalError",
    };
    Response::new(
        status,
        format!("<Error><Code>{code}</Code><Message>simulated</Message></Error>"),
    )
}

fn read_request(
    stream: &mut TcpStream,
    bytes: &mut Vec<u8>,
    closed: &AtomicBool,
) -> Option<Request> {
    let mut chunk = [0; 16 * 1024];
    let mut fill = |bytes: &mut Vec<u8>| loop {
        match stream.read(&mut chunk) {
            Ok(0) => return None,
            Ok(read) => {
                bytes.extend_from_slice(&chunk[..read]);
                return Some(());
            }
            Err(err)
                if matches!(
                    err.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if closed.load(Ordering::Acquire) {
                    return None;
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(_) => return None,
        }
    };
    let split = loop {
        if let Some(split) = bytes.windows(4).position(|window| window == b"\r\n\r\n") {
            break split;
        }
        fill(bytes)?;
    };
    let head = String::from_utf8(bytes[..split].to_vec()).ok()?;
    let mut line = head.lines().next()?.split_whitespace();
    let (method, target) = (line.next()?.to_owned(), line.next()?.to_owned());
    let headers: HashMap<String, String> = head
        .lines()
        .skip(1)
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.to_ascii_lowercase(), value.trim().to_owned()))
        .collect();
    let length = headers
        .get("content-length")
        .map_or(0, |length| length.parse().unwrap());
    let total = split + 4 + length;
    while bytes.len() < total {
        fill(bytes)?;
    }
    let body = bytes[split + 4..total].to_vec();
    bytes.drain(..total);
    Some(Request {
        method,
        target,
        headers,
        body,
        head,
    })
}
