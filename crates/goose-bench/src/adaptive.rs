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

//! Replay prepared component inputs under increasing memory budgets.
//! Physical counters must repeat exactly. Only release runs compare throughput.

use std::sync::Arc;

use fastant::Instant;
#[cfg(feature = "bench-internals")]
use goose_exec::HashAggMode;
use goose_exec::MemoryPool;
#[cfg(feature = "bench-internals")]
use goose_ir::DataType;
#[cfg(feature = "bench-internals")]
use goose_ir::Field;
use goose_ir::GlobalContext;
#[cfg(feature = "bench-internals")]
use goose_ir::Schema;
#[cfg(feature = "bench-internals")]
use goose_ir::hash::TableSet;
#[cfg(feature = "bench-internals")]
use goose_vector::RowVector;
#[cfg(feature = "bench-internals")]
use goose_vector::StringViewBuilder;
#[cfg(feature = "bench-internals")]
use goose_vector::Vector;

pub(crate) const MIB: usize = 1 << 20;

#[derive(Clone, Copy, Debug)]
pub enum PoolRegime {
    Tight(usize),
    Medium(usize),
    Ample(usize),
    Unbounded,
}

impl PoolRegime {
    pub fn label(self) -> &'static str {
        match self {
            Self::Tight(_) => "tight",
            Self::Medium(_) => "medium",
            Self::Ample(_) => "ample",
            Self::Unbounded => "unbounded",
        }
    }

    pub fn limit_bytes(self) -> usize {
        match self {
            Self::Tight(n) | Self::Medium(n) | Self::Ample(n) => n,
            Self::Unbounded => usize::MAX,
        }
    }

    pub(crate) fn pool(self) -> Arc<MemoryPool> {
        match self {
            Self::Tight(n) | Self::Medium(n) | Self::Ample(n) => MemoryPool::new(n),
            Self::Unbounded => MemoryPool::unbounded(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Work {
    pub owned_arena_pages: usize,
    pub pool_peak_bytes: usize,
    pub retained_output_bytes: usize,
    pub output_groups: usize,
}

pub struct Measurement {
    pub regime: PoolRegime,
    pub work: Work,
    pub median_ms: f64,
    pub rows_per_sec: f64,
    pub relative_throughput: f64,
}

pub trait ComponentBench {
    const ID: &'static str;
    type Output;

    fn rows(&self) -> usize;
    fn run(&self, pool: &Arc<MemoryPool>) -> Self::Output;
    fn measure_work(&self, output: Self::Output, pool: &MemoryPool) -> Work;
}

/// Warm up each regime, then alternate sweep direction to balance run order.
/// The last regime is the in-process unbounded reference.
pub fn sweep(
    bench: &impl ComponentBench,
    regimes: &[PoolRegime],
    samples: usize,
) -> Vec<Measurement> {
    assert!(samples > 0 && matches!(regimes.last(), Some(PoolRegime::Unbounded)));
    // Otherwise the host's automatic memory limit can cap even MemoryPool::unbounded().
    let _host = GlobalContext::isolated().build().enter();
    let mut timings = vec![Vec::new(); regimes.len()];
    let mut work = vec![None; regimes.len()];
    for round in 0..=samples {
        for i in 0..regimes.len() {
            let idx = if round % 2 == 0 {
                i
            } else {
                regimes.len() - i - 1
            };
            let pool = regimes[idx].pool();
            let start = Instant::now();
            let output = bench.run(&pool);
            let elapsed = start.elapsed().as_secs_f64();
            let counters = bench.measure_work(output, &pool);
            assert_eq!(pool.reserved_bytes(), 0);
            assert_eq!(
                *work[idx].get_or_insert(counters),
                counters,
                "{:?}",
                regimes[idx]
            );
            if round > 0 {
                timings[idx].push(elapsed);
            }
        }
    }
    let medians: Vec<_> = timings
        .iter()
        .map(|times| crate::stats::median_f64(times))
        .collect();
    let reference = medians[regimes.len() - 1];
    regimes
        .iter()
        .enumerate()
        .map(|(i, &regime)| Measurement {
            regime,
            work: work[i].unwrap(),
            median_ms: medians[i] * 1000.0,
            rows_per_sec: bench.rows() as f64 / medians[i],
            relative_throughput: reference / medians[i],
        })
        .collect()
}

#[cfg(feature = "bench-internals")]
pub struct Utf8AggPageBench {
    batches: Vec<RowVector>,
    ndv: usize,
    fanout: usize,
}

#[cfg(feature = "bench-internals")]
impl Utf8AggPageBench {
    pub fn new(high_ndv: bool, quick: bool, fanout: usize) -> Self {
        assert!(fanout.is_power_of_two());
        let (distinct, width) = if quick { (50_000, 96) } else { (500_000, 64) };
        let ndv = if high_ndv { distinct } else { 256 };
        let schema = Arc::new(Schema::new(vec![Field::new("url", DataType::Utf8, false)]));
        // Each slab is fresh. Two occurrences per key keep inserts at or below
        // the bounded pool's half-slab adoption threshold even at high NDV.
        let mut batches = Vec::new();
        for start in (0..distinct).step_by(512) {
            let end = distinct.min(start + 512);
            let rows = (end - start) * 2;
            let mut urls = StringViewBuilder::with_capacity_and_bytes(rows, rows * width);
            for i in start..end {
                let url = format!("https://example.org/{:0len$}", i % ndv, len = width - 20);
                urls.append_str(&url);
                urls.append_str(&url);
            }
            batches
                .push(RowVector::new(schema.clone(), vec![Vector::Flat(urls.finish())]).unwrap());
        }
        Self {
            batches,
            ndv,
            fanout,
        }
    }

    pub fn check_curve(&self, results: &[Measurement]) {
        assert_eq!(results.len(), POOLS.len());
        for pair in results.windows(2) {
            let a = pair[0].work.owned_arena_pages;
            let b = pair[1].work.owned_arena_pages;
            assert!(b <= a && a <= 2 * b, "page cliff {a} -> {b}");
        }
        let n = results.len();
        let ample = results[n - 2].work.owned_arena_pages;
        let unbounded = results[n - 1].work.owned_arena_pages;
        assert!(ample.abs_diff(unbounded) <= 4);
        if self.ndv > 256 && self.fanout == 512 {
            assert!(results[0].work.owned_arena_pages >= 8 * ample);
        }
    }
}

#[cfg(feature = "bench-internals")]
impl ComponentBench for Utf8AggPageBench {
    const ID: &'static str = "utf8-agg";
    type Output = (Vec<RowVector>, Vec<u32>);

    fn rows(&self) -> usize {
        self.batches.iter().map(|b| b.num_rows).sum()
    }

    fn run(&self, pool: &Arc<MemoryPool>) -> Self::Output {
        // Sparse keys exercise every physical partition. Dense keys replay
        // one hot table with the same share of headroom as a driver in the fanout.
        let (drivers, partitions) = if self.ndv == 256 {
            (1, self.fanout)
        } else {
            (self.fanout, 1)
        };
        HashAggMode::Single
            .utf8_aggregation(&self.batches[0].schema, pool.clone(), drivers, partitions)
            .unwrap()
            .replay_utf8(&self.batches)
            .unwrap()
    }

    fn measure_work(&self, (batches, pages): Self::Output, pool: &MemoryPool) -> Work {
        let output_groups = batches.iter().map(|b| b.num_rows).sum();
        assert_eq!(output_groups, self.ndv);
        if self.ndv == 256 {
            assert!(pages.iter().all(|&n| n <= 1));
            // Slot admission alone can reserve 12 KiB per partition for
            // 1,024 rows. Allow 4 KiB more per table plus shared scratch.
            assert!(pool.peak_bytes() < 128 * 1024 + self.fanout * 16 * 1024);
        }
        let owned_arena_pages = pages.iter().map(|&n| n as usize).sum();
        assert!(owned_arena_pages > 0);
        let mut seen = TableSet::default();
        let mut retained_output_bytes = 0;
        for batch in &batches {
            batch.visit_allocations(|id, bytes| {
                if seen.insert(id) {
                    retained_output_bytes += bytes;
                }
            });
        }
        Work {
            owned_arena_pages,
            pool_peak_bytes: pool.peak_bytes(),
            retained_output_bytes,
            output_groups,
        }
    }
}

pub const POOLS: [PoolRegime; 8] = [
    PoolRegime::Tight(128 * MIB),
    PoolRegime::Tight(256 * MIB),
    PoolRegime::Medium(512 * MIB),
    PoolRegime::Medium(1024 * MIB),
    PoolRegime::Medium(2048 * MIB),
    PoolRegime::Ample(4096 * MIB),
    PoolRegime::Ample(8192 * MIB),
    PoolRegime::Unbounded,
];
