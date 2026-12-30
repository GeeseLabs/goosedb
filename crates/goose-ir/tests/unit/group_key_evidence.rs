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

use std::collections::HashMap;

use goose_ir::stats::Estimate;
use goose_ir::stats::Provenance;
use goose_ir::stats::cardinality::estimate_with_evidence;
use goose_ir::stats::cardinality::key_ndv_expr_with_ctes;
use goose_ir::*;

struct Stats(Estimate<u64>);

impl StatisticsProvider for Stats {
    fn table_stats(&self, _: &str) -> Option<TableStatistics> {
        Some(TableStatistics {
            num_rows: Some(Estimate::Exact {
                value: 1_000,
                source: Provenance::Catalog,
            }),
            ..Default::default()
        })
    }

    fn distinct_estimate(&self, _: &str, _: &str) -> Option<Estimate<u64>> {
        Some(self.0)
    }
}

#[test]
fn derived_and_case_keys_preserve_statistical_evidence() {
    let k = Field::new("k", DataType::Int32, false).with_id(next_column_id());
    let flag = Field::new("flag", DataType::Boolean, false).with_id(next_column_id());
    let scan = LogicalPlan::TableScan(TableScanSpec::new(
        "t",
        Schema::new(vec![k.clone(), flag.clone()]),
    ));
    let source = Provenance::Catalog;
    for (expr, expected) in [
        (cast(col_ref(&k), DataType::Int64), 80.0),
        (
            Expr::Case {
                operand: None,
                when_then: vec![(col_ref(&flag), col_ref(&k))],
                else_expr: None,
                data_type: DataType::Int32,
            },
            81.0,
        ),
    ] {
        let plan = LogicalPlan::Aggregate {
            input: Box::new(scan.clone()),
            schema: Schema::new(vec![expr.to_field(&scan.schema()).unwrap()]),
            group_exprs: vec![expr],
            aggr_exprs: vec![],
            grouping_sets: vec![],
            default_groups: vec![],
        };
        for ndv in [
            Estimate::Point { value: 80, source },
            Estimate::Sketch {
                point: 80,
                interval: Some((70, 90)),
                source,
            },
            Estimate::Capped {
                point: 80,
                point_source: source,
                limit: 100,
                limit_source: Provenance::LiteralDomain,
            },
        ] {
            let rows = estimate_with_evidence(&plan, Some(&Stats(ndv)), &HashMap::new(), |_| None);
            assert_eq!(
                rows.output,
                Estimate::Point {
                    value: expected,
                    source
                }
            );
        }
    }
}

#[test]
fn nullable_derived_domain_reserves_a_null_group_without_overflow() {
    let k = Field::new("k", DataType::Int32, true).with_id(next_column_id());
    let scan = LogicalPlan::TableScan(TableScanSpec::new("t", Schema::new(vec![k.clone()])));
    let key = cast(col_ref(&k), DataType::Int64);
    for (limit, expected) in [(0, 1), (100, 101), (u64::MAX, u64::MAX)] {
        let stats = Stats(Estimate::Upper {
            limit,
            source: Provenance::Catalog,
        });
        assert_eq!(
            key_ndv_expr_with_ctes(&scan, &key, &stats, &HashMap::new()),
            Some(expected)
        );
    }
}
