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

use goose_exec::test_utils::operators::witness_groups::*;

#[test]
fn hash_partition_keeps_witness_home_slots_distributed() {
    let slots: Vec<_> = (0..4096).map(|_| (0_i64, Extrema::empty())).collect();
    let mut occupied = [false; 4096];
    let mut keys = 0;
    for key in (1_i64..)
        .filter(|&k| goose_ir::hash::hash_u64(k as u64) & 63 == 0)
        .take(2048)
    {
        let home = WitnessGroups::position(&slots, key);
        occupied[home] = true;
        keys += 1;
    }
    assert!(occupied.into_iter().filter(|&v| v).count() > keys / 2);
}
