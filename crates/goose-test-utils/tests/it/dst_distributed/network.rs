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

//! A cluster whose links are under test control. Every worker sits behind a relay that reads
//! each request frame, so a fault or a cancellation happens at a protocol event, such as the
//! second stage request to worker 1, and never after a delay.

use std::collections::BTreeMap;
use std::io::Read;
use std::io::Write;
use std::net::Shutdown;
use std::net::TcpListener;
use std::net::TcpStream;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;
use std::time::Duration;

use goose_distributed::WorkerNode;
use goose_distributed::protocol::WireMessage;
use goose_exec::ExecutionConfig;
use goose_vector::WorkerStorageProvider;
use parking_lot::Condvar;
use parking_lot::Mutex;

/// Membership polls that a silent worker may miss before its lease expires.
const LEASE_BEATS: usize = 3;
/// Fails a run that would otherwise block the suite. No check depends on its length.
pub const HUNG: Duration = Duration::from_secs(25);

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FaultKind {
    /// The worker dies when the request arrives.
    CrashBefore,
    /// The worker finishes the stage and dies before it replies.
    CrashAfter,
    /// The worker finishes the stage, but its reply is lost. The worker stays healthy.
    LoseReply,
    /// The worker falls silent with its connection open while it runs the stage. Its late reply
    /// leaves once its lease has expired and another worker has received a stage.
    Hang,
    /// As `Hang`, but the reply leaves only after the query has ended.
    HangPastQuery,
    /// As `HangPastQuery`, but heartbeats still arrive, so the lease never expires.
    Stuck,
}

/// Strikes when `node` receives its stage request number `stage`.
#[derive(Clone, Copy, Debug)]
pub struct Fault {
    pub node: usize,
    pub stage: usize,
    pub kind: FaultKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Request {
    OpenJob,
    RunStage,
    CancelJob,
    ClearJob,
    Fetch,
    Other,
}

impl Request {
    fn of(frame: &[u8]) -> Self {
        match WireMessage::decode(frame) {
            Ok(WireMessage::OpenJob { .. }) => Self::OpenJob,
            Ok(WireMessage::RunStage { .. }) => Self::RunStage,
            Ok(WireMessage::CancelJob { .. }) => Self::CancelJob,
            Ok(WireMessage::ClearJob { .. }) => Self::ClearJob,
            Ok(WireMessage::FetchShuffleChunk { .. } | WireMessage::FetchShuffleBatch { .. }) => {
                Self::Fetch
            }
            _ => Self::Other,
        }
    }
}

/// Sets `flag` at the first `request` to `node`, and holds the effect of that request until the
/// worker has been told to cancel. The query cannot finish first.
pub struct CancelAt {
    pub request: Request,
    pub node: usize,
    pub flag: Arc<AtomicBool>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Link {
    Up,
    /// Established connections stay open without traffic. New ones are refused.
    Silent,
    Down,
}

/// What happens to the next reply on a connection.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Deliver,
    Lose,
    Crash,
    HoldUntilCancelled,
    HoldWhileSilent,
}

struct Connection {
    client: Arc<TcpStream>,
    worker: Arc<TcpStream>,
    reply: Reply,
    /// The worker fell silent with this request and has not replied yet.
    zombie: bool,
}

struct NodeState {
    link: Link,
    heartbeats: bool,
    stages: usize,
    missed: usize,
    cancelled: bool,
    connections: BTreeMap<u64, Connection>,
}

struct State {
    nodes: Vec<NodeState>,
    faults: Vec<Fault>,
    struck: Vec<Fault>,
    cancel: Option<CancelAt>,
    requests: BTreeMap<Request, usize>,
    zombies: usize,
    zombie_replies: usize,
    finished: bool,
    closed: bool,
    next_connection: u64,
}

impl State {
    fn sever(&mut self, node: usize, keep: Option<u64>) {
        for (id, connection) in &self.nodes[node].connections {
            if Some(*id) != keep {
                let _ = connection.client.shutdown(Shutdown::Both);
                let _ = connection.worker.shutdown(Shutdown::Both);
            }
        }
    }

    fn crash(&mut self, node: usize) {
        self.nodes[node].link = Link::Down;
        self.sever(node, None);
    }

    fn lease_expired(&self, node: usize) -> bool {
        self.nodes[node].missed >= LEASE_BEATS
    }

    /// Returns whether the request still reaches the worker.
    fn strike(&mut self, id: u64, fault: Fault) -> bool {
        let node = fault.node;
        let Some(connection) = self.nodes[node].connections.get_mut(&id) else {
            return false;
        };
        match fault.kind {
            FaultKind::CrashBefore => {
                self.crash(node);
                return false;
            }
            FaultKind::CrashAfter => connection.reply = Reply::Crash,
            FaultKind::LoseReply => connection.reply = Reply::Lose,
            FaultKind::Hang | FaultKind::HangPastQuery | FaultKind::Stuck => {
                connection.zombie = true;
                connection.reply = Reply::HoldWhileSilent;
                self.zombies += 1;
                self.nodes[node].link = Link::Silent;
                self.nodes[node].heartbeats = fault.kind == FaultKind::Stuck;
                self.sever(node, Some(id));
            }
        }
        true
    }
}

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
}

pub struct Node {
    /// The relay, which is the only address that other nodes know.
    pub addr: String,
    pub worker: WorkerNode,
    accept: Option<JoinHandle<()>>,
}

pub struct Network {
    pub nodes: Vec<Node>,
    shared: Arc<Shared>,
}

/// What a query met on this network.
pub struct Observed {
    pub struck: Vec<Fault>,
    pub requests: BTreeMap<Request, usize>,
}

impl Network {
    pub fn start(
        config: &ExecutionConfig,
        storage: impl Fn(usize) -> Arc<dyn WorkerStorageProvider>,
        nodes: usize,
        faults: Vec<Fault>,
        cancel: Option<CancelAt>,
    ) -> Self {
        let shared = Arc::new(Shared {
            state: Mutex::new(State {
                nodes: (0..nodes)
                    .map(|_| NodeState {
                        link: Link::Up,
                        heartbeats: false,
                        stages: 0,
                        missed: 0,
                        cancelled: false,
                        connections: BTreeMap::new(),
                    })
                    .collect(),
                faults,
                struck: Vec::new(),
                cancel,
                requests: BTreeMap::new(),
                zombies: 0,
                zombie_replies: 0,
                finished: false,
                closed: false,
                next_connection: 0,
            }),
            changed: Condvar::new(),
        });
        let nodes = (0..nodes)
            .map(|node| {
                let worker =
                    WorkerNode::start_with_storage("127.0.0.1:0", config.clone(), storage(node))
                        .unwrap();
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                let upstream = worker.addr();
                let shared = shared.clone();
                let accept = std::thread::spawn(move || {
                    for client in listener.incoming() {
                        if shared.state.lock().closed {
                            break;
                        }
                        shared.connect(node, client.unwrap(), &upstream);
                    }
                });
                Node {
                    addr,
                    worker,
                    accept: Some(accept),
                }
            })
            .collect();
        Self { nodes, shared }
    }

    /// The workers whose lease is current. Each poll is one heartbeat interval.
    pub fn members(&self) -> Vec<(String, u64, String)> {
        let mut state = self.shared.state.lock();
        for node in &mut state.nodes {
            node.missed = match node.link {
                Link::Up => 0,
                Link::Silent if node.heartbeats => 0,
                Link::Silent | Link::Down => node.missed + 1,
            };
        }
        let live = (0..self.nodes.len()).filter(|node| !state.lease_expired(*node));
        live.map(|node| {
            let addr = self.nodes[node].addr.clone();
            (
                addr,
                self.nodes[node].worker.instance_id(),
                node.to_string(),
            )
        })
        .collect()
    }

    /// Blocks until a worker has been told to cancel its job.
    pub fn cancellation(&self) -> impl Fn() + Send + Sync + 'static {
        let shared = self.shared.clone();
        move || {
            let mut state = shared.state.lock();
            while !state.finished && !state.nodes.iter().any(|node| node.cancelled) {
                shared.changed.wait(&mut state);
            }
        }
    }

    /// Ends the first query: every silent worker resumes, and nothing strikes any more.
    pub fn finish(&self) -> Observed {
        let mut state = self.shared.state.lock();
        state.finished = true;
        state.faults.clear();
        state.cancel = None;
        for node in &mut state.nodes {
            if node.link == Link::Silent {
                node.link = Link::Up;
            }
        }
        self.shared.changed.notify_all();
        Observed {
            struck: state.struck.clone(),
            requests: state.requests.clone(),
        }
    }

    pub fn crashed(&self, node: usize) -> bool {
        self.shared.state.lock().nodes[node].link == Link::Down
    }

    /// The addresses of all workers that have not crashed.
    pub fn reachable(&self) -> Vec<String> {
        let nodes = self.nodes.iter().enumerate();
        nodes
            .filter(|(id, _)| !self.crashed(*id))
            .map(|(_, node)| node.addr.clone())
            .collect()
    }

    /// Blocks until every zombie has sent its late reply.
    pub fn await_zombies(&self) -> usize {
        let mut state = self.shared.state.lock();
        while state.zombies > 0 {
            let waited = self.shared.changed.wait_for(&mut state, HUNG);
            assert!(!waited.timed_out(), "a zombie never replies");
        }
        state.zombie_replies
    }

    pub fn describe(&self) -> String {
        let state = self.shared.state.lock();
        let nodes: Vec<_> = state
            .nodes
            .iter()
            .map(|n| (n.link == Link::Up, n.stages, n.missed, n.connections.len()))
            .collect();
        format!(
            "struck {:?}, requests {:?}, nodes (up, stages, missed, connections) {nodes:?}",
            state.struck, state.requests
        )
    }
}

impl Drop for Network {
    fn drop(&mut self) {
        self.finish();
        {
            let mut state = self.shared.state.lock();
            state.closed = true;
            for node in 0..self.nodes.len() {
                state.sever(node, None);
            }
        }
        // Each worker takes a moment to notice that it should stop.
        std::thread::scope(|scope| {
            for node in &mut self.nodes {
                scope.spawn(|| {
                    let _ = TcpStream::connect(&node.addr);
                    let _ = node.accept.take().unwrap().join();
                    node.worker.stop();
                });
            }
        });
    }
}

impl Shared {
    fn connect(self: &Arc<Self>, node: usize, client: TcpStream, upstream: &str) {
        let mut state = self.state.lock();
        if state.nodes[node].link != Link::Up {
            return;
        }
        let Ok(worker) = TcpStream::connect(upstream) else {
            return;
        };
        client.set_nodelay(true).unwrap();
        worker.set_nodelay(true).unwrap();
        let (client, worker) = (Arc::new(client), Arc::new(worker));
        let id = state.next_connection;
        state.next_connection += 1;
        let connection = Connection {
            client: client.clone(),
            worker: worker.clone(),
            reply: Reply::Deliver,
            zombie: false,
        };
        state.nodes[node].connections.insert(id, connection);
        drop(state);
        let (requests, replies) = (self.clone(), self.clone());
        let (from, to) = (client.clone(), worker.clone());
        std::thread::spawn(move || requests.relay_requests(node, id, &from, &to));
        std::thread::spawn(move || replies.relay_replies(node, id, &worker, &client));
    }

    fn relay_requests(&self, node: usize, id: u64, mut from: &TcpStream, mut to: &TcpStream) {
        loop {
            let mut frame = vec![0; 4];
            if from.read_exact(&mut frame).is_err() {
                break;
            }
            let length = u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize;
            frame.resize(4 + length, 0);
            if from.read_exact(&mut frame[4..]).is_err()
                || !self.admit(node, id, Request::of(&frame[4..]))
                || to.write_all(&frame).is_err()
            {
                break;
            }
            // The coordinator has hung up on a zombie, which still finishes its stage.
            let mut state = self.state.lock();
            let waiting = |state: &State| {
                let connection = state.nodes[node].connections.get(&id);
                connection.is_some_and(|c| c.zombie) && !state.closed
            };
            while waiting(&state) {
                self.changed.wait(&mut state);
            }
        }
        let _ = to.shutdown(Shutdown::Both);
    }

    /// Applies the fault or cancellation due at this request. Returns whether to forward it.
    fn admit(&self, node: usize, id: u64, request: Request) -> bool {
        let mut state = self.state.lock();
        *state.requests.entry(request).or_default() += 1;
        if request == Request::CancelJob {
            state.nodes[node].cancelled = true;
            self.changed.notify_all();
        }
        let cancels = |at: &mut CancelAt| at.request == request && at.node == node;
        if let Some(at) = state.cancel.take_if(cancels) {
            at.flag.store(true, Ordering::Release);
            match request {
                // The coordinator watches for a cancellation once every worker has answered.
                Request::OpenJob => {}
                Request::RunStage => {
                    if let Some(connection) = state.nodes[node].connections.get_mut(&id) {
                        connection.reply = Reply::HoldUntilCancelled;
                    }
                }
                _ => self.await_cancel(&mut state, node),
            }
        }
        let mut forward = true;
        if request == Request::RunStage {
            let stage = state.nodes[node].stages;
            state.nodes[node].stages += 1;
            for other in 0..state.nodes.len() {
                let resumes = state
                    .struck
                    .iter()
                    .any(|fault| fault.node == other && fault.kind == FaultKind::Hang);
                if other != node
                    && resumes
                    && state.nodes[other].link == Link::Silent
                    && state.lease_expired(other)
                {
                    state.nodes[other].link = Link::Up;
                    self.changed.notify_all();
                }
            }
            let due = state
                .faults
                .iter()
                .position(|f| f.node == node && f.stage == stage);
            if let Some(due) = due {
                let fault = state.faults.remove(due);
                state.struck.push(fault);
                forward = state.strike(id, fault);
            }
        }
        forward
    }

    fn await_cancel(&self, state: &mut parking_lot::MutexGuard<'_, State>, node: usize) {
        while !state.nodes[node].cancelled && !state.finished {
            self.changed.wait(state);
        }
    }

    fn relay_replies(&self, node: usize, id: u64, mut from: &TcpStream, mut to: &TcpStream) {
        let mut buffer = vec![0; 64 << 10];
        while let Ok(length @ 1..) = from.read(&mut buffer) {
            let mut state = self.state.lock();
            let connection = state.nodes[node].connections.get_mut(&id).unwrap();
            let late = std::mem::take(&mut connection.zombie);
            match std::mem::replace(&mut connection.reply, Reply::Deliver) {
                Reply::Deliver => {}
                Reply::Lose => break,
                Reply::Crash => {
                    state.crash(node);
                    break;
                }
                Reply::HoldUntilCancelled => self.await_cancel(&mut state, node),
                Reply::HoldWhileSilent => {
                    while state.nodes[node].link == Link::Silent {
                        self.changed.wait(&mut state);
                    }
                }
            }
            if late {
                state.zombies -= 1;
                state.zombie_replies += 1;
                self.changed.notify_all();
            }
            drop(state);
            // A zombie finds its connection closed. Keep draining the worker.
            let _ = to.write_all(&buffer[..length]);
        }
        let _ = from.shutdown(Shutdown::Both);
        let _ = to.shutdown(Shutdown::Both);
        let mut state = self.state.lock();
        let connection = state.nodes[node].connections.remove(&id).unwrap();
        state.zombies -= usize::from(connection.zombie);
        self.changed.notify_all();
    }
}
