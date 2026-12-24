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

//! Deterministic physical work-counter and no-cliff smoothness verification for
//! `goose_bench::adaptive`. Deliberately checks only machine-invariant discrete counters
//! (`owned_arena_pages`, `pool_peak_bytes`, `output_groups`, and zero leaked reservations), never
//! wall-clock timings, so debug CI never flakes.

use goose_bench::adaptive::POOLS;
use goose_bench::adaptive::Utf8AggPageBench;
use goose_bench::adaptive::sweep;

#[test]
fn utf8_agg_page_bench_work_counters_are_deterministic_and_smooth() {
    for (high_ndv, fanout) in [(false, 512), (true, 1), (true, 512)] {
        let bench = Utf8AggPageBench::new(high_ndv, true, fanout);
        let results = sweep(&bench, &POOLS, 1);
        bench.check_curve(&results);
    }
}
