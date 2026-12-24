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

use goose_bench::adaptive::ComponentBench;
use goose_bench::adaptive::POOLS;
use goose_bench::adaptive::Utf8AggPageBench;
use goose_bench::adaptive::sweep;

fn main() {
    let mut quick = false;
    let mut compare = false;
    let mut check_throughput = false;
    for arg in std::env::args().skip(1) {
        match arg.as_str() {
            "--quick" => quick = true,
            "--compare" => compare = true,
            "--check-throughput" => check_throughput = true,
            _ => panic!("unknown argument {arg}"),
        }
    }
    let samples = if quick { 1 } else { 5 };
    let pools = if compare { &POOLS[6..] } else { &POOLS[..] };
    for (high, fanout) in [(false, 1), (false, 512), (true, 1), (true, 512)] {
        if compare && (!high || fanout != 1) {
            continue;
        }
        let bench = Utf8AggPageBench::new(high, quick, fanout);
        let results = sweep(&bench, pools, samples);
        for r in &results {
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
}
