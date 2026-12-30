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

use goose_exec::ShuffleWireCompression;

use super::*;

#[test]
fn resolve_wire_compression_respects_policy_same_host_and_object_store() {
    let loopback = vec!["127.0.0.1:9001".to_string(), "[::1]:9002".to_string()];
    let same_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.5:9002".to_string()];
    let multi_lan_ip = vec!["10.0.1.5:9001".to_string(), "10.0.1.6:9002".to_string()];
    let hostnames = vec!["worker-0:9001".to_string(), "worker-1:9002".to_string()];
    let single_target = vec!["10.0.1.5:9001".to_string()];

    // Auto disables loopback and same-host IP pairs, delegates cross-host to worker-side
    // adaptive peer-link estimation, and always compresses object-store shuffle.
    assert_eq!(
        resolve_wire_compression(ShuffleWireCompression::Auto, false, &loopback, &loopback),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Auto,
            false,
            &same_lan_ip,
            &same_lan_ip
        ),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Auto,
            false,
            &multi_lan_ip,
            &multi_lan_ip
        ),
        ShuffleWireCompression::Auto
    );
    assert_eq!(
        resolve_wire_compression(ShuffleWireCompression::Auto, false, &hostnames, &hostnames),
        ShuffleWireCompression::Auto
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Auto,
            false,
            &multi_lan_ip,
            &single_target
        ),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Auto,
            true,
            &loopback,
            &single_target
        ),
        ShuffleWireCompression::Always
    );

    // Always compresses multi-target TCP even on loopback.
    assert_eq!(
        resolve_wire_compression(ShuffleWireCompression::Always, false, &loopback, &loopback),
        ShuffleWireCompression::Always
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Always,
            false,
            &multi_lan_ip,
            &single_target
        ),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Always,
            true,
            &loopback,
            &single_target
        ),
        ShuffleWireCompression::Always
    );

    // Never disables inter-worker TCP compression across hosts, while keeping object store
    // compressed.
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Never,
            false,
            &multi_lan_ip,
            &multi_lan_ip
        ),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(ShuffleWireCompression::Never, false, &hostnames, &hostnames),
        ShuffleWireCompression::Never
    );
    assert_eq!(
        resolve_wire_compression(
            ShuffleWireCompression::Never,
            true,
            &multi_lan_ip,
            &multi_lan_ip
        ),
        ShuffleWireCompression::Always
    );
}
