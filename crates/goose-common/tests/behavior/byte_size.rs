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

use goose_common::parse_byte_size;

#[test]
fn parse_byte_size_covers_si_iec_decimals_underscores_and_boundaries() {
    for (raw, expected) in [
        ("0", 0),
        ("3", 3),
        ("500", 500),
        ("_5_", 5),
        ("1_234_567", 1_234_567),
        (" 42 ", 42),
        ("1B", 1),
        ("1 b", 1),
        ("1K", 1_000),
        ("1kB", 1_000),
        ("1KB", 1_000),
        ("2MB", 2_000_000),
        ("3GB", 3_000_000_000),
        ("4TB", 4_000_000_000_000),
        ("5PB", 5_000_000_000_000_000),
        ("6EB", 6_000_000_000_000_000_000),
        ("8P", 8_000_000_000_000_000),
        ("1Ki", 1 << 10),
        ("1KiB", 1 << 10),
        ("1.5Ki", 1_536),
        ("1.5KiB", 1_536),
        ("  7 KiB  ", 7 << 10),
        ("8 MiB", 8 << 20),
        ("9 GiB", 9 << 30),
        ("10 TiB", 10 << 40),
        ("11 PiB", 11 << 50),
        ("12 EiB", 12 << 60),
        ("1mib", 1_048_576),
        ("1.1 K", 1_100),
        ("1.2345 K", 1_235),
        ("1.2345m", 1_234_500),
        ("5.k", 5_000),
        ("0.0024KB", 2),
        ("0.0025KB", 3),
        ("0.4B", 0),
        ("0.5B", 1),
        ("18_446_744_073_709_551_581", 18_446_744_073_709_551_581),
        ("18_446_744_073_709_551_615", u64::MAX),
        ("18.446_744_073_709_551_615 EB", u64::MAX),
        ("1.000_000_000_000_000_001 EB", 1_000_000_000_000_000_001),
    ] {
        assert_eq!(
            parse_byte_size(raw).unwrap_or_else(|e| panic!("'{raw}': {e}")),
            expected,
            "input: {raw:?}"
        );
    }
}

#[test]
fn parse_byte_size_rejects_malformed_negative_and_overflow_inputs() {
    for bad in [
        "",
        " ",
        "  ",
        "__",
        "k",
        "kb",
        "KiB",
        ".",
        ".5k",
        "a",
        "a124GB",
        "-1",
        "-64MiB",
        "1,5",
        "1 234 567",
        "1 000 B",
        "1.2.3MiB",
        "IB",
        "iB",
        "1iB",
        "1 ZiB",
        "1 YiB",
        "1e2 KIB",
        "1E+6",
        "18_446_744_073_709_551_616",
        "18446744073709551615.5",
        "184467440737095516155",
        "18.446_744_073_709_551_616 EB",
        "19EB",
        "16EiB",
        "100000000000000000000",
    ] {
        assert!(
            parse_byte_size(bad).is_err(),
            "expected parse_byte_size to reject {bad:?}"
        );
    }
}
