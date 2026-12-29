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

mod bench_diff;
mod policy_deps;
mod policy_globals;
mod policy_memory;
mod policy_source;
mod policy_unmanaged;

#[test]
fn external_harnesses_belong_to_one_layer() {
    for (target, expected) in [
        ("unit", "unit"),
        ("it", "integration"),
        ("bench_suite_tests", "integration"),
        ("behavior", "behavior"),
        ("custom_contract", "behavior"),
    ] {
        assert_eq!(
            x::workspace::external_test_layer(target),
            expected,
            "{target}"
        );
    }
}
