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

use api::config::ByteSize;
use api::flock::profile::*;
use goose_cli::test_utils as api;

#[test]
fn capacity_counts_whole_nodes_and_uses_both_limits() {
    let small = lookup_profile("small").unwrap();
    assert_eq!(small.threads, 4);
    assert_eq!(small.memory_bytes, 8 * GIB);
    assert_eq!(max_local_nodes(8, Some(32 * GIB), 16, Some(63 * GIB)), 1);
    assert_eq!(max_local_nodes(8, Some(32 * GIB), 7, Some(64 * GIB)), 0);
    assert_eq!(max_local_nodes(8, Some(32 * GIB), 16, None), 2);
    assert_eq!(max_local_nodes(4, None, 16, Some(8 * GIB)), 4);
    assert!(lookup_profile("unknown").is_err());
    let host = goose_ir::GlobalContext::isolated().build();
    assert!(LocalFlockSpec::resolve(&host, None, Some(0), None, 0).is_err());
    assert!(LocalFlockSpec::resolve(&host, None, None, Some(ByteSize(0)), 0).is_err());
    assert!(LocalFlockSpec::resolve(&host, Some("unknown"), None, None, 1).is_err());
    assert!(LocalFlockSpec::resolve(&host, None, Some(1), None, 0).is_ok());
}

#[test]
fn byte_size_display_handles_zero_and_binary_units() {
    assert_eq!(ByteSize(0).to_string(), "0B");
    assert_eq!(ByteSize(1023).to_string(), "1023B");
    assert_eq!(ByteSize(512 << 20).to_string(), "512MiB");
    assert_eq!(ByteSize(1 << 40).to_string(), "1TiB");
}
