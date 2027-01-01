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

use std::collections::BTreeSet;

use goose_function::FuncRegistry;
use goose_ir::ScalarFunc;

#[path = "../../../benchmarks/ops_funcs/registry.rs"]
mod probes;

#[test]
fn checked_in_catalog_matches_generator() {
    assert_eq!(
        probes::catalog(),
        include_str!("../../../benchmarks/ops_funcs/registry.tsv")
    );
}

#[test]
fn all_default_entries_have_a_case() {
    let reg = FuncRegistry::get();
    let mut registered = BTreeSet::new();
    registered.extend(goose_function::test_utils::operator_names().map(|name| ("op", name)));
    for &func in ScalarFunc::ALL {
        if let Some(entry) = reg.scalar(func) {
            // Retired syntax has no SQL probe. Never exempt a SQL-callable function.
            if !entry.sql_callable
                && matches!(
                    func,
                    ScalarFunc::TimeBucket
                        | ScalarFunc::DateParse
                        | ScalarFunc::JsonExtractString
                        | ScalarFunc::JsonExtractScalar
                        | ScalarFunc::VariantGet
                        | ScalarFunc::VariantGetStr
                        | ScalarFunc::VariantGetField
                        | ScalarFunc::VariantGetFieldStr
                        | ScalarFunc::IsNullValue
                        | ScalarFunc::QuantifiedArray
                        | ScalarFunc::CurrentSetting
                )
            {
                continue;
            }
            registered.insert(("scalar", format!("{func:?}")));
        }
    }
    registered.extend(
        reg.aggregates()
            .map(|entry| ("agg", format!("{:?}", entry.func))),
    );
    registered.extend(
        reg.windows()
            .map(|entry| ("win", format!("{:?}", entry.func))),
    );
    let mut covered = BTreeSet::new();
    for row in include_str!("../../../benchmarks/ops_funcs/registry.tsv").lines() {
        let mut fields = row.split('\t').skip(1);
        let entry = (fields.next().unwrap(), fields.next().unwrap().to_owned());
        assert!(covered.insert(entry.clone()), "duplicate {entry:?}");
    }
    // Larger cases already present in the suite. Check their IDs too.
    let original = include_str!("../../../benchmarks/ops_funcs/cases.py");
    for (group, id, keys) in [
        ("scalar", "fn-str-lower-upper", "Lower Upper"),
        ("scalar", "fn-str-substr", "Substring"),
        ("scalar", "fn-str-concat", "Concat"),
        ("scalar", "fn-str-split-part", "SplitPart"),
        ("scalar", "fn-str-like-contains", "Like"),
        ("scalar", "fn-regex-matches", "RegexpMatches"),
        ("scalar", "fn-regex-replace", "RegexpReplace"),
        ("scalar", "fn-dt-date-trunc", "DateTrunc"),
        ("scalar", "fn-dt-date-add-diff", "DateAdd DateDiff"),
        ("scalar", "fn-dt-strptime", "Strptime"),
        ("scalar", "fn-math-bitwise", "Abs"),
        ("scalar", "fn-math-transcendental", "Floor Sqrt Ceil Ln"),
        ("agg", "op-agg-global-sum-min-max", "Sum Min Max"),
        ("agg", "op-agg-count-distinct-int", "Count"),
        ("agg", "fn-agg-approx-count-distinct", "ApproxCountDistinct"),
        ("agg", "fn-agg-percentile-cont", "PercentileCont"),
        ("agg", "fn-agg-string-agg", "StringAgg"),
        ("agg", "fn-agg-array-agg", "ArrayAgg"),
        ("win", "op-window-running-sum", "Sum"),
        ("win", "op-window-row-number-partitioned", "RowNumber"),
        ("win", "fn-win-lag-lead", "Lag Lead"),
        ("win", "fn-win-rank", "Rank"),
    ] {
        assert!(original.contains(&format!("id=\"{id}\"")), "missing {id}");
        for key in keys.split_whitespace() {
            assert!(covered.insert((group, key.to_owned())));
        }
    }

    let missing: Vec<_> = registered.difference(&covered).collect();
    let stale: Vec<_> = covered.difference(&registered).collect();
    assert!(
        missing.is_empty() && stale.is_empty(),
        "missing {missing:?}, stale {stale:?}"
    );
}
