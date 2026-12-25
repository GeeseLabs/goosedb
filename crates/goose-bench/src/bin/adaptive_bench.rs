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

//! Run with `cargo run --release -p goose-bench --bin adaptive_bench`.
//! Use `--quick` for a smaller sweep or `--compare` for the dense 8 GiB pair.
//! Add `--json [--filter SUBSTR] [--samples N]` for paired comparisons.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::env::consts::ARCH;
use std::env::consts::OS;
use std::hint::black_box;
use std::sync::Arc;

use fastant::Instant;
use goose_bench::adaptive::ComponentBench;
use goose_bench::adaptive::POOLS;
use goose_bench::adaptive::PoolRegime;
use goose_bench::adaptive::Utf8AggPageBench;
use goose_bench::adaptive::Work;
use goose_bench::adaptive::sweep;
use goose_exec::MemoryPool;
use goose_ir::hash::Xxh3_64;
use serde_json::json;

fn median(mut values: Vec<u64>) -> u64 {
    values.sort_unstable();
    values[(values.len() - 1) / 2].midpoint(values[values.len() / 2])
}

struct AnchorMetrics {
    src: Vec<u8>,
    dst: Vec<u8>,
    times: Vec<u64>,
    checksum: u64,
}

impl AnchorMetrics {
    fn new() -> Self {
        let mut anchor = Self {
            src: (0..=255).cycle().take(8 << 20).collect(),
            dst: vec![0; 8 << 20],
            times: Vec::new(),
            checksum: 0,
        };
        // Fault in the destination and warm the hash kernel before sampling.
        anchor.checksum = anchor.kernel();
        anchor
    }

    fn kernel(&mut self) -> u64 {
        self.dst.copy_from_slice(black_box(&self.src));
        let mut hash = Xxh3_64::new();
        for chunk in black_box(&self.dst).as_chunks::<{ 2 << 20 }>().0 {
            hash.update(chunk);
        }
        black_box(hash.digest())
    }

    fn sample(&mut self) {
        let start = Instant::now();
        let checksum = self.kernel();
        self.times.push(start.elapsed().as_nanos() as u64);
        assert_eq!(checksum, self.checksum);
    }
}

#[cfg(all(target_os = "linux", target_endian = "little"))]
mod pmu {
    use std::ffi::c_int;
    use std::ffi::c_long;
    use std::ffi::c_ulong;
    use std::fs::File;
    use std::io::Read;
    use std::os::fd::AsRawFd;
    use std::os::fd::FromRawFd;

    unsafe extern "C" {
        fn syscall(number: c_long, ...) -> c_long;
        fn ioctl(fd: c_int, request: c_ulong, ...) -> c_int;
    }

    // Linux perf_event_attr v0 (PERF_ATTR_SIZE_VER0 = 64). Both events count this thread in user
    // space.
    #[repr(C)]
    struct Attr {
        kind: u32,
        size: u32,
        config: u64,
        period: u64,
        sample_type: u64,
        read_format: u64,
        flags: u64,
        reserved: [u64; 2],
    }

    const _: () = assert!(size_of::<Attr>() == 64);

    const DISABLED: u64 = 1;
    const PINNED: u64 = 1 << 2;
    const EXCLUDE_KERNEL: u64 = 1 << 5;
    const EXCLUDE_HV: u64 = 1 << 6;
    const PERF_FLAG_FD_CLOEXEC: c_ulong = 8;
    const PERF_IOC_FLAG_GROUP: c_ulong = 1;
    const RESET: c_ulong = 0x2403;
    const ENABLE: c_ulong = 0x2400;
    const DISABLE: c_ulong = 0x2401;

    fn event(config: u64, group: c_int) -> Option<File> {
        let number = match super::ARCH {
            "x86_64" => 298,
            "aarch64" => 241,
            _ => return None,
        };
        let mut attr = Attr {
            kind: 0, // PERF_TYPE_HARDWARE
            size: size_of::<Attr>() as u32,
            config,
            period: 0,
            sample_type: 0,
            read_format: 0,
            // Pin and disable the leader per perf_event_open(2); members start with the leader.
            flags: EXCLUDE_KERNEL | EXCLUDE_HV | if group == -1 { DISABLED | PINNED } else { 0 },
            reserved: [0; 2],
        };
        // SAFETY: attr is writable for its declared size. pid=0, cpu=-1, FD_CLOEXEC.
        let fd = unsafe {
            syscall(
                number,
                &raw mut attr,
                0 as c_long,
                -1 as c_long,
                c_long::from(group),
                PERF_FLAG_FD_CLOEXEC,
            )
        };
        // SAFETY: a successful open transfers a new descriptor to File for closing.
        (fd >= 0).then(|| unsafe { File::from_raw_fd(fd as c_int) })
    }

    fn control(leader: &File, request: c_ulong) -> bool {
        // SAFETY: the group ioctls take the integer PERF_IOC_FLAG_GROUP.
        unsafe { ioctl(leader.as_raw_fd(), request, PERF_IOC_FLAG_GROUP) == 0 }
    }

    fn read(mut file: &File) -> Option<u64> {
        let mut bytes = [0; 8];
        file.read_exact(&mut bytes).ok()?;
        Some(u64::from_ne_bytes(bytes))
    }

    pub struct Counters {
        instructions: File,
        misses: Option<File>,
    }

    impl Counters {
        pub fn open() -> Option<Self> {
            let instructions = event(1, -1)?;
            let misses = event(3, instructions.as_raw_fd());
            Some(Self {
                instructions,
                misses,
            })
        }

        pub fn start(&self) -> bool {
            control(&self.instructions, RESET) && control(&self.instructions, ENABLE)
        }

        pub fn stop(&self) -> bool {
            control(&self.instructions, DISABLE)
        }

        pub fn counts(&self) -> Option<super::PmuSample> {
            let count = read(&self.instructions)?;
            (count > 0).then_some((count, self.misses.as_ref().and_then(read)))
        }
    }
}

#[cfg(not(all(target_os = "linux", target_endian = "little")))]
mod pmu {
    pub struct Counters;

    impl Counters {
        pub fn open() -> Option<Self> {
            None
        }
        pub fn start(&self) -> bool {
            false
        }
        pub fn stop(&self) -> bool {
            false
        }
        pub fn counts(&self) -> Option<super::PmuSample> {
            None
        }
    }
}

type PmuSample = (u64, Option<u64>);

// Keep the sweep's warmup, alternating order, pool isolation and work checks.
// Run the anchor in measure_work, outside both measurement windows.
struct Instrumented<'a> {
    bench: &'a Utf8AggPageBench,
    anchor: &'a RefCell<AnchorMetrics>,
    pmu: Option<pmu::Counters>,
    counts: RefCell<BTreeMap<usize, Vec<PmuSample>>>,
}

impl ComponentBench for Instrumented<'_> {
    const ID: &'static str = Utf8AggPageBench::ID;
    type Output = (<Utf8AggPageBench as ComponentBench>::Output, bool);

    fn rows(&self) -> usize {
        self.bench.rows()
    }

    fn run(&self, pool: &Arc<MemoryPool>) -> Self::Output {
        let active = self.pmu.as_ref().filter(|p| p.start());
        let output = self.bench.run(pool);
        (output, active.is_some_and(pmu::Counters::stop))
    }

    fn measure_work(&self, (output, counted): Self::Output, pool: &MemoryPool) -> Work {
        let work = self.bench.measure_work(output, pool);
        let mut samples = self.counts.borrow_mut();
        // The first visit to each pool is the sweep's untimed warmup.
        match samples.entry(pool.limit_bytes()) {
            Entry::Vacant(entry) => {
                entry.insert(Vec::new());
            }
            Entry::Occupied(mut entry) => {
                if counted && let Some(pair) = self.pmu.as_ref().and_then(pmu::Counters::counts) {
                    entry.get_mut().push(pair);
                }
                self.anchor.borrow_mut().sample();
            }
        }
        work
    }
}

fn main() {
    let mut quick = false;
    let mut compare = false;
    let mut check_throughput = false;
    let mut json = false;
    let mut filter = String::new();
    let mut samples = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--quick" => quick = true,
            "--compare" => compare = true,
            "--check-throughput" => check_throughput = true,
            "--json" => json = true,
            "--filter" => filter = args.next().expect("missing --filter value"),
            "--samples" => {
                samples = Some(
                    args.next()
                        .expect("missing --samples value")
                        .parse()
                        .expect("invalid sample count"),
                )
            }
            _ => panic!("unknown argument {arg}"),
        }
    }
    // Keep a median for differential runs even on the smaller quick dataset.
    let samples = samples.unwrap_or(if quick && !json { 1 } else { 5 });
    assert!(samples > 0, "--samples must be positive");
    let pools = if compare { &POOLS[6..] } else { &POOLS[..] };
    let anchor = json.then(|| RefCell::new(AnchorMetrics::new()));
    let mut cases = Vec::new();
    let mut matched = false;
    for (high, fanout) in [(false, 1), (false, 512), (true, 1), (true, 512)] {
        if compare && (!high || fanout != 1) {
            continue;
        }
        let ndv = if high { "high" } else { "low" };
        let id = format!("{}/{ndv}/fanout={fanout}", Utf8AggPageBench::ID);
        let matches = |regime: PoolRegime| format!("{id}/{regime:?}").contains(&filter);
        if !pools.iter().copied().any(matches) {
            continue;
        }
        matched = true;
        let bench = Utf8AggPageBench::new(high, quick, fanout);
        let mut counts = BTreeMap::new();
        let results = if let Some(anchor) = &anchor {
            let measured = Instrumented {
                bench: &bench,
                anchor,
                pmu: pmu::Counters::open(),
                counts: RefCell::default(),
            };
            let results = sweep(&measured, pools, samples);
            counts = measured.counts.into_inner();
            results
        } else {
            sweep(&bench, pools, samples)
        };
        for r in results.iter().filter(|r| matches(r.regime)) {
            if json {
                let limit = match r.regime {
                    PoolRegime::Tight(n) | PoolRegime::Medium(n) | PoolRegime::Ample(n) => n,
                    PoolRegime::Unbounded => usize::MAX,
                };
                let pairs = &counts[&limit];
                let pmu = pairs.len() == samples;
                let misses: Vec<u64> = pairs.iter().filter_map(|p| p.1).collect();
                let has_misses = pmu && misses.len() == samples;
                cases.push(json!({
                    "id": id, "regime": format!("{:?}", r.regime), "rows": bench.rows(),
                    "work": {
                        "owned_arena_pages": r.work.owned_arena_pages,
                        "pool_peak_bytes": r.work.pool_peak_bytes,
                        "retained_output_bytes": r.work.retained_output_bytes,
                        "output_groups": r.work.output_groups,
                    },
                    "retired_instructions": pmu.then(|| median(pairs.iter().map(|p| p.0).collect())),
                    "cache_misses": has_misses.then(|| median(misses)),
                    "median_ns": (r.median_ms * 1e6).round() as u64,
                    "rows_per_sec": r.rows_per_sec,
                }));
                continue;
            }
            println!(
                "{} rows={} fanout={fanout} {:?} {:.6} ms {:.2} rows/s {:.3}x {:?}",
                Utf8AggPageBench::ID,
                bench.rows(),
                r.regime,
                r.median_ms,
                r.rows_per_sec,
                r.relative_throughput,
                r.work
            );
        }
        if !compare {
            bench.check_curve(&results);
        }
        if check_throughput && high {
            assert!(results[results.len() - 2].relative_throughput >= 0.90);
        }
    }
    assert!(matched, "no cases match {filter:?}");
    if let Some(anchor) = anchor {
        let anchor = anchor.into_inner();
        let ns = median(anchor.times);
        assert!(ns > 0);
        let pmu = cases.iter().all(|c| c["retired_instructions"].is_u64());
        for case in &mut cases {
            case["anchor_normalized_cost"] = json!(case["median_ns"].as_f64().unwrap() / ns as f64);
            if !pmu {
                case["retired_instructions"] = json!(null);
                case["cache_misses"] = json!(null);
            }
        }
        println!(
            "{}",
            json!({
                "arch": ARCH, "os": OS, "pmu_available": pmu,
                "anchor_median_ns": ns, "anchor_checksum": anchor.checksum, "cases": cases,
            })
        );
    }
}
