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

use std::path::PathBuf;

use goose_common::ExecutionLimits;
use goose_common::SpillTargets;
use goose_common::clamp_limit;

#[test]
fn execution_limits_clamp_is_componentwise_meet() {
    let a = ExecutionLimits {
        max_scan_bytes: Some(1_000),
        max_memory_bytes: None,
        timeout_ms: Some(500),
        max_recursion_depth: Some(64),
    };
    let b = ExecutionLimits {
        max_scan_bytes: Some(2_000),
        max_memory_bytes: Some(4_096),
        timeout_ms: Some(250),
        max_recursion_depth: None,
    };
    let joined = a.clamp(b);
    assert_eq!(joined.max_scan_bytes, Some(1_000));
    assert_eq!(joined.max_memory_bytes, Some(4_096));
    assert_eq!(joined.timeout_ms, Some(250));
    assert_eq!(joined.max_recursion_depth, Some(64));
    assert_eq!(joined, b.clamp(a));
    assert!(joined.has_any());
    assert!(joined.has_scan_or_timeout());
    assert!(!ExecutionLimits::default().has_any());
}

#[test]
fn clamp_recursion_depth_rejects_zero_under_ceiling_or_restriction() {
    assert_eq!(
        ExecutionLimits::clamp_recursion_depth(Some(0), None, None),
        Some(0)
    );
    assert_eq!(
        ExecutionLimits::clamp_recursion_depth(Some(0), Some(32), None),
        Some(32)
    );
    assert_eq!(
        ExecutionLimits::clamp_recursion_depth(Some(0), None, Some(100)),
        Some(100)
    );
    assert_eq!(
        ExecutionLimits::clamp_recursion_depth(Some(10), Some(32), Some(100)),
        Some(10)
    );
    assert_eq!(clamp_limit(Some(5), Some(3)), Some(3));
    assert_eq!(clamp_limit(None, Some(3)), Some(3));
    assert!(!SpillTargets::default().is_enabled());
    assert!(SpillTargets::new(Some(PathBuf::from("/tmp")), None).is_enabled());
}
