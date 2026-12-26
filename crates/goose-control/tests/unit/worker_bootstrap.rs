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

use goose_control::worker_bootstrap::*;

#[test]
fn explicit_loopback_advertises_the_configured_host() {
    for (configured, expected) in [
        ("127.0.0.1", "127.0.0.1"),
        (" ::1 ", "::1"),
        ("::ffff:127.0.0.1", "127.0.0.1"),
    ] {
        let host = goose_ir::GlobalContext::isolated()
            .env("POD_IP", configured)
            .build();
        let _scope = host.enter();
        assert_eq!(detect_advertise_host(None), expected);
    }
    let host = goose_ir::GlobalContext::isolated().build();
    let _scope = host.enter();
    assert_eq!(
        detect_advertise_host(Some("::ffff:127.0.0.1".parse().unwrap())),
        "127.0.0.1"
    );
}

#[test]
fn advertise_ip_excludes_unroutable_and_benchmark_ranges() {
    for ip in [
        "198.18.0.0",
        "198.19.255.255",
        "169.254.1.2",
        "127.0.0.1",
        "0.0.0.0",
        "::",
        "::1",
        "fe80::1",
        "febf::1",
        "::ffff:198.18.0.1",
    ] {
        assert!(!is_usable_advertise_ip(ip.parse().unwrap()), "{ip}");
    }
    for ip in [
        "198.17.255.255",
        "198.20.0.0",
        "10.0.1.5",
        "192.168.1.10",
        "2001:db8::1",
    ] {
        assert!(is_usable_advertise_ip(ip.parse().unwrap()), "{ip}");
    }
}
