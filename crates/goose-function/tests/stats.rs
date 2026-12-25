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

use goose_function::stats::ColumnStats;
use goose_function::stats::can_prune_with_filters;
use goose_function::stats::planning_stats;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::domain::ObservedDomain;
use goose_ir::domain::ProvenDomain;
use goose_ir::lit;

#[test]
fn floating_row_groups_require_complete_nan_counts() {
    let dt = DataType::Float64;
    let schema = Schema::new(vec![Field::new("f", dt.clone(), true)]);
    let group = |nan_count| ColumnStats {
        min: Some(ScalarValue::Float64(-1.0)),
        max: Some(ScalarValue::Float64(1.0)),
        null_count: Some(0),
        nan_count,
    };
    let plan = |a, b| planning_stats([Some((4, a)), Some((4, b))].into_iter()).unwrap();
    let finite = group(Some(0));
    for predicate in [col("f").gt(lit(1.0f64)), col("f").gte(lit(2.0f64))] {
        let (_, d) = ProvenDomain::from_predicate(&predicate, &schema).unwrap();
        let excluded = |s| {
            ObservedDomain::from_stats(&dt, &s, 8)
                .intersect(&d.to_observed())
                .is_empty()
        };
        for n in [None, Some(2), Some(0)] {
            let stats = plan(finite.clone(), group(n));
            assert_eq!(stats.nan_count, n);
            assert_eq!(excluded(stats), n == Some(0));
            assert_eq!(
                can_prune_with_filters(
                    std::slice::from_ref(&predicate),
                    &schema,
                    &[Some(group(n))]
                ),
                n == Some(0)
            );
        }
        for n in [0, 4] {
            let special = ColumnStats {
                min: None,
                max: None,
                null_count: Some(4 - n),
                nan_count: Some(n),
            };
            assert_eq!(excluded(plan(special.clone(), special)), n == 0);
        }
    }
}
