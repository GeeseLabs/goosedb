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

use goose_bench::adaptive::POOLS;
use goose_bench::primitives_sv::measure;

#[test]
fn deterministic_work() {
    let work: Vec<_> = measure(2).into_iter().map(|m| m.work).collect();
    for w in &work {
        assert!(w.branch_hits > 0, "{w:?}");
        assert_eq!(w.spilled_bytes, 0);
        if w.primitive_id == "vector_eval" {
            assert!(w.dict_materializations <= 1);
            assert_eq!(w.branch_hits, w.batches_emitted);
            let limit = if w.regime.contains("/dict") {
                64 << 10
            } else {
                128 << 10
            };
            assert!((1..=limit).contains(&w.pool_peak_bytes));
        }
        if w.primitive_id == "parquet_scan" {
            assert!(w.pruned_units > 0 && w.decoded_units > 0);
        }
    }
    for pair in work[..POOLS.len()].windows(2) {
        let [a, b] = pair else { unreachable!() };
        assert!(
            a.reservation_ops >= b.reservation_ops && a.reservation_ops <= 2 * b.reservation_ops
        );
        assert!(
            a.pool_peak_bytes <= b.pool_peak_bytes && b.pool_peak_bytes <= 2 * a.pool_peak_bytes
        );
    }
    let json = serde_json::to_string_pretty(&work).unwrap();
    assert_eq!(
        format!("{json}\n"),
        include_str!("snapshots/primitives_sv.json")
    );
}
