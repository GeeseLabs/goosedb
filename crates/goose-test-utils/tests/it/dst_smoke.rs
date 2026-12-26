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

use goose_test_utils::dst;
use goose_test_utils::dst::Scenario;

#[test]
fn dst_smoke_16_seeds() {
    for seed in 0..16_u64 {
        for scenario in Scenario::ALL {
            if let Err(failure) = dst::run(seed, scenario) {
                panic!(
                    "DST FAILURE (seed={seed}, scenario={}):\n{failure}",
                    scenario.name()
                );
            }
        }
    }
}
