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

use goose_io::test_utils::range_source::*;
use goose_vector::TableSource;

#[test]
fn integer_bounds_use_last_generated_value() {
    for (kind, args, expected) in [
        ("range", "start=0&stop=9&step=3", Some((0, 6))),
        ("generate_series", "start=0&stop=9&step=3", Some((0, 9))),
        ("generate_series", "start=7&stop=-3&step=-4", Some((-1, 7))),
        ("range", "start=7&stop=-5&step=-4", Some((-1, 7))),
        ("range", "start=7&stop=7&step=-4", None),
        ("generate_series", "start=7&stop=7&step=-4", Some((7, 7))),
        ("range", "start=0&stop=9&step=-3", None),
        ("range", "start=0&stop=9&step=1&unit=day", None),
    ] {
        let source = RangeTableSource::from_scan_query("t", kind, args).unwrap();
        assert_eq!(source.integer_bounds(kind), expected);
        assert_eq!(source.integer_bounds("other"), None);
    }
}

#[test]
fn integer_bounds_at_i64_limits() {
    let (lo, hi) = (i64::MIN, i64::MAX);
    for (kind, start, stop, step, expected) in [
        ("range", lo, hi, 1, Some((lo, hi - 1))),
        ("range", hi, lo, -1, Some((lo + 1, hi))),
        ("range", lo, hi, hi, Some((lo, hi - 1))),
        ("range", hi, lo, -hi, Some((lo + 1, hi))),
        ("range", hi, lo, lo, Some((-1, hi))),
        ("generate_series", hi, lo, lo, Some((-1, hi))),
        ("generate_series", hi - 2, hi, 2, Some((hi - 2, hi))),
        ("generate_series", lo + 2, lo, -2, Some((lo, lo + 2))),
        ("range", lo, lo, lo, None),
        ("range", hi, hi, hi, None),
        ("generate_series", hi, lo, hi, None),
        ("generate_series", lo, hi, lo, None),
    ] {
        let args = format!("start={start}&stop={stop}&step={step}");
        let source = RangeTableSource::from_scan_query("t", kind, &args).unwrap();
        assert_eq!(
            source.integer_bounds(kind),
            expected.map(|(a, b)| (i128::from(a), i128::from(b))),
            "{args}"
        );
    }
    // The inclusive series would require 2^64 rows.
    let args = format!("start={lo}&stop={hi}&step=1");
    assert!(RangeTableSource::from_scan_query("t", "generate_series", &args).is_err());
}
