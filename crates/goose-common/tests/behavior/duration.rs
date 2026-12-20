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

use std::time::Duration;

use goose_common::DurationSpec;

#[test]
fn duration_spec_parses_explicit_units_and_default_fallbacks() {
    assert_eq!(
        DurationSpec::parse_str("500ms").unwrap().as_duration(),
        Duration::from_millis(500)
    );
    assert_eq!(
        DurationSpec::parse_str(" 30 s ").unwrap().as_duration(),
        Duration::from_secs(30)
    );
    assert_eq!(
        DurationSpec::parse_str("5m").unwrap().as_duration(),
        Duration::from_secs(300)
    );
    assert_eq!(
        DurationSpec::parse_str("24h").unwrap().as_duration(),
        Duration::from_secs(86_400)
    );
    assert_eq!(
        DurationSpec::parse_str("2d").unwrap().as_duration(),
        Duration::from_secs(172_800)
    );
    assert_eq!(
        DurationSpec::parse_str("1500MS").unwrap().checked_millis(),
        Some(1500)
    );
    assert!(DurationSpec::parse_str("30").is_err());

    assert_eq!(
        DurationSpec::parse_secs("30").unwrap().as_duration(),
        Duration::from_secs(30)
    );
    assert_eq!(
        DurationSpec::parse_secs("5m").unwrap().as_duration(),
        Duration::from_secs(300)
    );
    assert_eq!(
        DurationSpec::parse_secs("500ms").unwrap().as_duration(),
        Duration::from_millis(500)
    );

    assert_eq!(
        DurationSpec::parse_millis("1000").unwrap().as_duration(),
        Duration::from_millis(1000)
    );
    assert_eq!(
        DurationSpec::parse_millis("30s").unwrap().checked_millis(),
        Some(30_000)
    );
    assert_eq!(
        DurationSpec::parse_millis("0").unwrap().as_duration(),
        Duration::ZERO
    );

    assert_eq!(DurationSpec::from_millis(0).to_string(), "0s");
    assert_eq!(DurationSpec::from_millis(500).to_string(), "500ms");
    assert_eq!(DurationSpec::from_secs(30).to_string(), "30s");
    assert_eq!(DurationSpec::from_secs(300).to_string(), "5m");
    assert_eq!(DurationSpec::from_secs(7_200).to_string(), "2h");
    assert_eq!(DurationSpec::from_secs(86_400).to_string(), "1d");

    for bad in [
        "",
        "   ",
        "-5s",
        "-1",
        "ms",
        "10ns",
        "1.5s",
        "99999999999999999999d",
        "10s extra",
    ] {
        assert!(
            DurationSpec::parse_str(bad).is_err(),
            "parse_str should reject '{bad}'"
        );
        assert!(
            DurationSpec::parse_secs(bad).is_err(),
            "parse_secs should reject '{bad}'"
        );
        assert!(
            DurationSpec::parse_millis(bad).is_err(),
            "parse_millis should reject '{bad}'"
        );
    }
}
