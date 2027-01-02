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
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;

use parking_lot::Mutex;

use crate::error::ExecError;
use crate::metrics::ExecutionProfile;

type Profile = Option<Box<ExecutionProfile>>;
type Job = Box<dyn FnOnce() -> Profile + Send>;

pub struct Worker {
    jobs: mpsc::Sender<Job>,
    results: mpsc::Receiver<Profile>,
    thread: thread::JoinHandle<()>,
}

impl Worker {
    fn spawn() -> io::Result<Self> {
        let (jobs, queue) = mpsc::channel::<Job>();
        let (completed, results) = mpsc::channel();
        // Match the 8 MiB main-thread stack so deeply nested correlated/CTE plans never
        // overflow the 2 MiB default Rust thread stack in unoptimized builds.
        const RESULT_WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;
        let thread = thread::Builder::new()
            .name("goose-result".into())
            .stack_size(RESULT_WORKER_STACK_BYTES)
            .spawn(move || {
                for job in queue {
                    if completed.send(job()).is_err() {
                        break;
                    }
                }
            })?;
        Ok(Self {
            jobs,
            results,
            thread,
        })
    }

    fn stop(self) {
        drop(self.jobs);
        let _ = self.thread.join();
    }
}

/// A slow reader can park its producer on output credit. Limit the number
/// retained between streams, while letting each live stream make progress.
pub struct ResultWorkers {
    pub idle: Mutex<Vec<Worker>>,
    max_idle: usize,
}

impl ResultWorkers {
    pub fn new(max_idle: usize) -> Self {
        Self {
            idle: Mutex::new(Vec::new()),
            max_idle,
        }
    }

    pub fn start(
        self: &Arc<Self>,
        run: impl FnOnce() -> Profile + Send + 'static,
    ) -> io::Result<ResultProducer> {
        let idle = self.idle.lock().pop();
        let worker = match idle {
            Some(worker) => worker,
            None => Worker::spawn()?,
        };
        worker
            .jobs
            .send(Box::new(run))
            .map_err(|_| io::Error::other("Result worker stopped"))?;
        Ok(ResultProducer {
            worker: Some(worker),
            pool: self.clone(),
        })
    }
}

impl Drop for ResultWorkers {
    fn drop(&mut self) {
        for worker in self.idle.get_mut().drain(..) {
            worker.stop();
        }
    }
}

pub struct ResultProducer {
    worker: Option<Worker>,
    pool: Arc<ResultWorkers>,
}

impl Drop for ResultProducer {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            worker.stop();
        }
    }
}

impl ResultProducer {
    /// Waits for the job and returns what it reported. A worker that stopped before
    /// reporting, because its job panicked outside every panic boundary, is an error.
    pub fn finish(mut self) -> Result<Profile, ExecError> {
        let worker = self
            .worker
            .take()
            .expect("ResultProducer worker consumed only once");
        let pool = Arc::clone(&self.pool);
        let Ok(profile) = worker.results.recv() else {
            worker.stop();
            return Err(ExecError::internal(
                "Result producer stopped without reporting its outcome",
            ));
        };
        {
            let mut idle = pool.idle.lock();
            if idle.len() < pool.max_idle {
                idle.push(worker);
                return Ok(profile);
            }
        }
        worker.stop();
        Ok(profile)
    }
}
