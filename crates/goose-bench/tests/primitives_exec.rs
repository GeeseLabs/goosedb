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
use goose_bench::primitives_exec::ExecPrimitiveSnapshot;
use goose_bench::primitives_exec::HashJoinRegimeBench;
use goose_bench::primitives_exec::RecursiveCteFixpointBench;
use goose_bench::primitives_exec::SortTopNRegimeBench;
use goose_bench::primitives_exec::utf8_snapshots;

fn check_curve(curve: &[ExecPrimitiveSnapshot]) {
    for pair in curve.windows(2) {
        let (a, b) = (&pair[0], &pair[1]);
        assert_eq!(a.output_rows, b.output_rows);
        assert!(a.pool_peak_bytes <= b.pool_peak_bytes, "{pair:?}");
        assert!(a.spilled_bytes >= b.spilled_bytes, "{pair:?}");
    }
    assert_eq!(curve.last().unwrap().spilled_bytes, 0);
}

#[test]
fn physical_work() {
    let joins = HashJoinRegimeBench::snapshots(true);
    let sorts = SortTopNRegimeBench::snapshots();
    let recursive = RecursiveCteFixpointBench::snapshots();
    let pages = utf8_snapshots();

    for suite in [&joins, &sorts, &recursive] {
        for curve in suite.chunk_by(|a, b| a.primitive_id == b.primitive_id) {
            check_curve(curve);
        }
    }
    // Each join kind and distribution has a tight/ample pair for each width.
    let (matrix, partitioned) = joins.split_at(16);
    assert_eq!(partitioned[0].output_rows, 4096);
    for [thin, narrow, thick, wide] in matrix.as_chunks::<4>().0 {
        assert!(thin.spilled_bytes > 0 && thick.spilled_bytes > 0);
        assert_eq!(narrow.input_rows, wide.input_rows);
        let extra = 4096 * (256 - 16);
        assert_eq!(
            wide.operator_specific_work - narrow.operator_specific_work,
            extra
        );
        // A single additional payload, allowing one batch of scratch at either width.
        assert!((wide.pool_peak_bytes - narrow.pool_peak_bytes).abs_diff(extra) <= 256 * 256);
    }
    let (top, sort) = sorts.split_at(2);
    for r in top {
        assert_eq!(r.output_rows, 32);
        assert_eq!(r.spilled_bytes, 0);
        assert!(r.pool_peak_bytes <= 32 * 3072);
    }
    assert!(sort[0].spilled_bytes > sort[1].spilled_bytes && sort[1].spilled_bytes > 0);
    assert!(sort[0].spill_events_or_runs > 1);
    for r in sort {
        assert_eq!(r.output_rows, r.input_rows);
    }
    for r in &recursive {
        assert_eq!(r.operator_specific_work, 5); // Four levels and the empty delta.
        assert_eq!(r.branch_hits, r.output_rows);
    }
    assert_eq!(recursive[4].output_rows, 7);
    assert_eq!(recursive[6].output_rows, 13);
    for curve in pages.chunk_by(|a, b| a.primitive_id == b.primitive_id) {
        assert_eq!(curve.len(), POOLS.len());
        for pair in curve.windows(2) {
            let a = pair[0].operator_specific_work;
            let b = pair[1].operator_specific_work;
            assert!(b <= a && a <= 2 * b, "{pair:?}");
        }
    }

    let mut lines = Vec::new();
    for r in joins.iter().chain(&sorts).chain(&recursive).chain(&pages) {
        assert!(r.branch_hits > 0 && r.batches_emitted > 0, "{r:?}");
        assert_eq!(r.spilled_bytes > 0, r.spill_events_or_runs > 0);
        lines.push(serde_json::to_string(r).unwrap());
    }
    let actual = format!("[\n{}\n]\n", lines.join(",\n"));
    assert_eq!(actual, include_str!("snapshots/primitives_exec.json"));
}
