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

//! Optimizer rule defects found by plan verification. Debug builds verify the plan after
//! every rule; these entries keep the suites running until each rule is fixed. The test
//! `known_rule_violations_still_reproduce` fails once a defect is gone so its entry is removed.

use goose_optimizer::verify::KnownViolation;
use goose_optimizer::verify::tolerate_known_violations;

pub const KNOWN_RULE_VIOLATIONS: &[KnownViolation] = &[
    // Substituting a constant for an argument changes the derived result type of
    // functions whose type depends on literal arguments, without retyping the call.
    KnownViolation {
        rule: "EquivalencePropagation",
        error: "expression DATE_ADD(",
    },
];

pub fn register() {
    tolerate_known_violations(KNOWN_RULE_VIOLATIONS);
}
