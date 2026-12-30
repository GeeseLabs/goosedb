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
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use crate::scan_budget::ScanByteBudget;

/// A scan contributes once even when pruning leaves no ranges for this shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ScanInventory {
    pub scans: u64,
    pub bytes: Option<u64>,
}

impl Default for ScanInventory {
    fn default() -> Self {
        Self {
            scans: 0,
            bytes: Some(0),
        }
    }
}

impl ScanInventory {
    fn add(&mut self, bytes: Option<u64>) {
        self.scans += 1;
        self.bytes = self.bytes.zip(bytes).and_then(|(a, b)| a.checked_add(b));
    }
}

#[derive(Debug, Clone, Copy, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct ShardSnapshot {
    pub stage: u64,
    pub shard: u64,
    pub width: u64,
    pub plan: ScanInventory,
    pub completed: u64,
}

#[derive(Debug, Clone, Default, rkyv::Archive, rkyv::Serialize, rkyv::Deserialize)]
pub struct WorkerScanSnapshot {
    pub cpu: Option<(u64, u64)>,
    pub counters: [u64; 5],
    pub shards: Vec<ShardSnapshot>,
    pub mem_bytes: u64,
    pub live_disk_bytes: u64,
    pub s3_bytes_read: u64,
    pub prefetch_bytes: u64,
}

#[derive(Debug)]
struct Shard {
    width: u64,
    plan: Mutex<ScanInventory>,
    completed: AtomicU64,
}

impl Shard {
    fn merge_plan(&self, source: ScanInventory) {
        let mut plan = self.plan.lock().expect("scan inventory");
        if source.scans > plan.scans {
            *plan = source;
        }
    }

    fn snapshot(&self, stage: u64, shard: u64) -> ShardSnapshot {
        ShardSnapshot {
            stage,
            shard,
            width: self.width,
            plan: *self.plan.lock().expect("scan inventory"),
            completed: self.completed.load(Ordering::Relaxed),
        }
    }
}

#[derive(Debug)]
pub(crate) struct ShardAttempt {
    current: AtomicU64,
    plan: Mutex<ScanInventory>,
    shared: Arc<Shard>,
}

/// Tracks scan occurrences within the lifetime of one physical plan on one shard.
#[derive(Debug, Default)]
pub struct ScanOccurrences(Mutex<BTreeMap<usize, Arc<AtomicU64>>>);

impl ScanOccurrences {
    pub fn open(
        &self,
        occurrence: usize,
        budget: &ScanByteBudget,
        bytes: impl FnOnce() -> Option<u64>,
    ) -> ScanPass {
        let mut scans = self.0.lock().expect("physical scan occurrences");
        let high = scans.entry(occurrence).or_insert_with(|| {
            budget.register_scan_ranges(bytes);
            Arc::default()
        });
        ScanPass {
            completed: Arc::default(),
            high: high.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ScanPass {
    completed: Arc<AtomicU64>,
    high: Arc<AtomicU64>,
}

impl ScanPass {
    /// An alternative execution of the same scan, such as speculative grouping.
    pub fn replay(&self) -> Self {
        Self {
            completed: Arc::default(),
            high: self.high.clone(),
        }
    }

    pub fn complete(&self, budget: &ScanByteBudget, bytes: u64) {
        let end = self
            .completed
            .fetch_add(bytes, Ordering::Relaxed)
            .saturating_add(bytes);
        let prior = self.high.fetch_max(end, Ordering::Relaxed);
        if end > prior {
            budget.complete_scan_range(end - prior);
        }
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
enum ExpectedWork {
    #[default]
    Unplanned,
    Unknown,
    Known(usize),
}

// A new physical execution gets a distinct ID, including fallback from pipelined to batch.
// Equivalent retries within that execution keep their stage and logical shard identifiers.
#[derive(Debug, Default)]
pub(crate) struct ScanWork {
    expected: ExpectedWork,
    planned_bytes: Option<u64>,
    local: ScanInventory,
    stages: BTreeMap<(u64, u64), BTreeMap<u64, Arc<Shard>>>,
}

impl ScanWork {
    fn shard(&mut self, execution: u64, stage: u64, shard: u64, width: u64) -> &Arc<Shard> {
        self.stages
            .entry((execution, stage))
            .or_default()
            .entry(shard)
            .or_insert_with(|| {
                Arc::new(Shard {
                    width,
                    plan: Mutex::default(),
                    completed: AtomicU64::default(),
                })
            })
    }

    fn merge(&mut self, execution: u64, snapshot: ShardSnapshot) {
        let shard = self.shard(execution, snapshot.stage, snapshot.shard, snapshot.width);
        shard.merge_plan(snapshot.plan);
        shard
            .completed
            .fetch_max(snapshot.completed, Ordering::Relaxed);
    }

    pub(crate) fn checkpoint(&self) -> Self {
        let mut copy = Self {
            expected: self.expected,
            planned_bytes: self.planned_bytes,
            local: self.local,
            ..Self::default()
        };
        for (&(execution, stage), shards) in &self.stages {
            for (&id, shard) in shards {
                copy.merge(execution, shard.snapshot(stage, id));
            }
        }
        copy
    }

    fn totals(&self, local_done: u64) -> (u64, Option<u64>) {
        let mut done = local_done;
        let mut scans = self.local.scans;
        let mut total = self.local.bytes;
        for (&(_, stage), shards) in &self.stages {
            let mut stage_scans = None;
            let mut complete = true;
            for (&id, shard) in shards {
                let sample = shard.snapshot(stage, id);
                done = done.saturating_add(sample.completed);
                // A missing shard or a shard still planning another scan leaves the total unknown.
                if sample.width != shards.len() as u64
                    || stage_scans.is_some_and(|n| n != sample.plan.scans)
                {
                    complete = false;
                }
                stage_scans = Some(stage_scans.unwrap_or(0).max(sample.plan.scans));
                total = total
                    .zip(sample.plan.bytes)
                    .and_then(|(a, b)| a.checked_add(b));
            }
            if !complete && stage_scans.unwrap_or(0) > 0 {
                total = None;
            }
            scans = scans.saturating_add(stage_scans.unwrap_or(0));
        }
        (
            done,
            self.planned_bytes.or_else(|| {
                total.filter(
                    |_| matches!(self.expected, ExpectedWork::Known(n) if n as u64 == scans),
                )
            }),
        )
    }
}

impl ScanByteBudget {
    pub fn with_scan_shard(
        mut self,
        execution: u64,
        stage: u64,
        shard: usize,
        width: usize,
    ) -> Self {
        if let Some(p) = &self.progress {
            let shared = p
                .work
                .lock()
                .expect("query scan work")
                .shard(execution, stage, shard as u64, width as u64)
                .clone();
            self.shard_attempt = Some(Arc::new(ShardAttempt {
                current: AtomicU64::default(),
                plan: Mutex::default(),
                shared,
            }));
        }
        self
    }

    pub fn register_scan_plan(&self, scans: impl FnOnce() -> Option<usize>) {
        self.register_scan_inventory(|| scans().map(|count| (count, None)));
    }

    pub fn register_scan_inventory(
        &self,
        inventory: impl FnOnce() -> Option<(usize, Option<u64>)>,
    ) {
        if let Some(p) = &self.progress {
            let mut work = p.work.lock().expect("query scan work");
            // Additional statement or independently planned root: no single whole-query total.
            let plan = matches!(work.expected, ExpectedWork::Unplanned)
                .then(inventory)
                .flatten();
            work.expected = match plan {
                Some((count, _)) => ExpectedWork::Known(count),
                None => ExpectedWork::Unknown,
            };
            work.planned_bytes = plan.and_then(|(_, bytes)| bytes);
        }
    }

    pub fn register_scan_ranges(&self, bytes: impl FnOnce() -> Option<u64>) {
        if let Some(attempt) = &self.shard_attempt {
            let mut plan = attempt.plan.lock().expect("attempt inventory");
            plan.add(bytes());
            attempt.shared.merge_plan(*plan);
        } else if let Some(p) = &self.progress {
            p.work.lock().expect("query scan work").local.add(bytes());
        }
    }

    pub fn complete_scan_range(&self, bytes: u64) {
        if let Some(attempt) = &self.shard_attempt {
            let old = attempt.current.fetch_add(bytes, Ordering::Relaxed);
            attempt
                .shared
                .completed
                .fetch_max(old.saturating_add(bytes), Ordering::Relaxed);
        } else if let Some(p) = &self.progress {
            p.completed_scan_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
    }

    pub fn scan_bytes(&self) -> (u64, Option<u64>) {
        self.progress.as_ref().map_or((0, None), |p| {
            p.work
                .lock()
                .expect("query scan work")
                .totals(p.completed_scan_bytes.load(Ordering::Relaxed))
        })
    }

    pub fn worker_snapshot(&self) -> WorkerScanSnapshot {
        let [done, rows, bytes, spilled] = self.worker_progress();
        let shards = self.progress.as_ref().map_or_else(Vec::new, |p| {
            let work = p.work.lock().expect("query scan work");
            work.stages
                .iter()
                .flat_map(|(&(_, stage), shards)| {
                    shards
                        .iter()
                        .map(move |(&id, shard)| shard.snapshot(stage, id))
                })
                .filter(|s| s.plan.scans != 0 || s.completed != 0)
                .collect()
        });
        WorkerScanSnapshot {
            cpu: self.query_cpu(),
            counters: [
                done,
                rows,
                bytes,
                spilled,
                self.progress().unwrap_or_default().0,
            ],
            shards,
            mem_bytes: 0,
            live_disk_bytes: 0,
            s3_bytes_read: self.s3_bytes_read(),
            prefetch_bytes: self.prefetch_resident_bytes(),
        }
    }

    pub(crate) fn merge_shards(&self, execution: u64, shards: &[ShardSnapshot]) {
        if let Some(p) = &self.progress {
            let mut work = p.work.lock().expect("query scan work");
            for &shard in shards {
                work.merge(execution, shard);
            }
        }
    }
}
