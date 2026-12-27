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

use goose_ir::stats::reduction::JoinReduction;
use goose_ir::stats::reduction::ReductionWeights;
use goose_ir::stats::reduction::distinct_is_cheaper;
use goose_ir::stats::reduction::surviving_groups;

fn grouped_fact(rows: f64, groups: f64) -> JoinReduction {
    JoinReduction {
        rows,
        groups,
        joined_rows: rows,
        reduced_joined_rows: groups,
        key_width: 8,
        final_width: 160,
        payload_width: 160,
        expanded_state_width: 0,
        regroups: true,
        keeps_join_keys: false,
        cached_dimension: false,
        memory_limit: None,
    }
}

fn is_cheaper(reduction: JoinReduction) -> bool {
    reduction.is_cheaper(ReductionWeights::default())
}

#[test]
fn grouping_before_a_join_must_save_more_than_it_repeats() {
    // Attributes of the dimension repeat per fact row until the join output is grouped.
    let attributes = grouped_fact(600_000.0, 200_000.0);
    assert!(is_cheaper(attributes));

    // A GROUP BY that keeps the join key forms the same groups after the join.
    let same_groups = JoinReduction {
        keeps_join_keys: true,
        ..attributes
    };
    assert!(!is_cheaper(same_groups));
    let repetitive = JoinReduction {
        rows: 60_000_000.0,
        joined_rows: 60_000_000.0,
        ..same_groups
    };
    assert!(is_cheaper(repetitive));
    // Probing a dimension that stays in cache costs too little to be worth saving.
    assert!(!is_cheaper(JoinReduction {
        cached_dimension: true,
        ..repetitive
    }));
    // Without a second aggregate in the stage the same grouping only moves below the join.
    assert!(is_cheaper(JoinReduction {
        regroups: false,
        ..same_groups
    }));
    // Fan-out multiplies the rows that reach the final aggregate.
    assert!(is_cheaper(JoinReduction {
        joined_rows: 6_000_000.0,
        reduced_joined_rows: 2_000_000.0,
        ..same_groups
    }));

    // An extra table that spills costs more than the probes it saves.
    assert!(!is_cheaper(JoinReduction {
        rows: 6_000_000.0,
        joined_rows: 6_000_000.0,
        final_width: 8,
        memory_limit: Some(1 << 20),
        ..same_groups
    }));
    assert!(is_cheaper(JoinReduction {
        rows: 6_000_000.0,
        joined_rows: 6_000_000.0,
        final_width: 8,
        ..same_groups
    }));

    assert!(!is_cheaper(grouped_fact(600_000.0, 580_000.0)));
}

#[test]
fn distinct_and_filtered_group_estimates() {
    assert!(distinct_is_cheaper(1_000.0, 900.0, 8, 200));
    assert!(!distinct_is_cheaper(1_000.0, 1_000.0, 8, 200));
    assert!(!distinct_is_cheaper(1_000.0, 500.0, 200, 200));
    // Unfiltered inputs keep every group. One row per group survives like its row.
    assert_eq!(surviving_groups(10.0, 100.0, 100.0), 10.0);
    assert_eq!(surviving_groups(100.0, 10.0, 100.0), 100.0);
    let half = surviving_groups(50.0, 50.0, 100.0);
    assert!(
        half.to_bits().abs_diff(37.5_f64.to_bits()) <= 2,
        "expected 37.5 within 2 ULPs, got {half}"
    );
}
