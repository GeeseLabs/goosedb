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

use std::io::Read;
use std::io::Write;
use std::net::TcpListener as StdTcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use goose_distributed::protocol::WireMessage;
use goose_distributed::transport::send_rpc;

#[derive(Default)]
pub struct WorkerRpcCounts {
    pub total: AtomicUsize,
    pub ping: AtomicUsize,
    pub stage: AtomicUsize,
    pub sink: AtomicUsize,
}

pub struct CountingWorkerProxy {
    pub addr: String,
    pub counts: Arc<WorkerRpcCounts>,
    shutdown: Arc<AtomicBool>,
    task: Option<std::thread::JoinHandle<()>>,
}

impl Drop for CountingWorkerProxy {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Release);
        let _ = std::net::TcpStream::connect(&self.addr);
        if let Some(task) = self.task.take() {
            let _ = task.join();
        }
    }
}

pub fn start_counting_worker_proxy(target_addr: String) -> CountingWorkerProxy {
    let listener = StdTcpListener::bind("127.0.0.1:0").unwrap();
    let proxy_addr = listener.local_addr().unwrap().to_string();
    let shutdown = Arc::new(AtomicBool::new(false));
    let counts = Arc::new(WorkerRpcCounts::default());
    let counts_bg = Arc::clone(&counts);
    let shut_bg = Arc::clone(&shutdown);
    let handle = std::thread::spawn(move || {
        loop {
            if shut_bg.load(Ordering::Acquire) {
                break;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    if shut_bg.load(Ordering::Acquire) {
                        break;
                    }
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(10)));
                    let counts = Arc::clone(&counts_bg);
                    let target = target_addr.clone();
                    std::thread::spawn(move || {
                        loop {
                            let mut len_buf = [0u8; 4];
                            if stream.read_exact(&mut len_buf).is_err() {
                                break;
                            }
                            let len = u32::from_le_bytes(len_buf) as usize;
                            let mut payload = vec![0u8; len];
                            if stream.read_exact(&mut payload).is_err() {
                                break;
                            }
                            let Ok(msg) = WireMessage::decode(&payload) else {
                                break;
                            };
                            counts.total.fetch_add(1, Ordering::Relaxed);
                            match &msg {
                                WireMessage::Ping { .. } => {
                                    counts.ping.fetch_add(1, Ordering::Relaxed);
                                }
                                WireMessage::RunStage { .. } => {
                                    counts.stage.fetch_add(1, Ordering::SeqCst);
                                }
                                WireMessage::RunSinkStage { .. } => {
                                    counts.sink.fetch_add(1, Ordering::SeqCst);
                                }
                                _ => {}
                            }
                            let resp = send_rpc(&target, &msg)
                                .unwrap_or_else(|e| WireMessage::error(e.code, e.message.clone()));
                            let out = resp.encode();
                            if stream.write_all(&(out.len() as u32).to_le_bytes()).is_err()
                                || stream.write_all(&out).is_err()
                                || stream.flush().is_err()
                            {
                                break;
                            }
                        }
                    });
                }
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(_) => break,
            }
        }
    });
    CountingWorkerProxy {
        addr: proxy_addr,
        counts,
        shutdown,
        task: Some(handle),
    }
}
