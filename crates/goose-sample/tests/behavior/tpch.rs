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

use goose_ir::ScalarValue;
use goose_sample::SampleDataset;
use goose_sample::SampleTableSource;
use goose_sample::order_line_ranges;
use goose_vector::TableSource;

fn source(table: &str, sf: f64, seed: u64) -> SampleTableSource {
    SampleTableSource::new(table, SampleDataset::Tpch, table, sf, seed).unwrap()
}

fn keys(table: &str, sf: f64, seed: u64, columns: &[usize]) -> Vec<Vec<ScalarValue>> {
    let source = source(table, sf, seed);
    let (morsels, _) = source
        .plan_morsels(goose_vector::ScanPlanRequest::new(Some(columns), &[], 1024))
        .unwrap();
    let mut rows = Vec::new();
    for morsel in morsels {
        for batch in source.read_morsel(&morsel, 1024).unwrap() {
            rows.extend((0..batch.num_rows).map(|i| batch.get_row(i)));
        }
    }
    assert_eq!(rows.len() as u64, source.generated_rows());
    rows
}

#[test]
fn every_line_can_be_located_from_its_order_and_index() {
    for count in 1..=128 {
        let sf = f64::from(count) / 1_500_000.0;
        for seed in [0, 42, u64::MAX] {
            let orders = keys("orders", sf, seed, &[0]);
            let lines = keys("lineitem", sf, seed, &[0, 3]);
            let mut next = 0;
            for (order, range) in order_line_ranges(sf, seed).enumerate() {
                assert_eq!(range.start, next);
                assert!((1..=7).contains(&(range.end - range.start)));
                next = range.end;
                for (i, row) in range.enumerate() {
                    assert_eq!(lines[row as usize][0], orders[order][0]);
                    assert_eq!(lines[row as usize][1], ScalarValue::Int32(i as i32 + 1));
                }
            }
            assert_eq!(next, lines.len() as u64);
        }
    }
}

#[test]
fn generated_keys_remain_valid_at_fractional_scales() {
    for sf in [0.000001, 0.0002, 0.0004, 0.0009, 0.01] {
        let suppliers = source("supplier", sf, 42).generated_rows() as i64;
        let customers = source("customer", sf, 42).generated_rows() as i64;
        let rows = keys("partsupp", sf, 42, &[0, 1]);
        assert_eq!(
            rows.len() as u64,
            source("part", sf, 42).generated_rows() * 4
        );
        for (i, group) in rows.as_chunks::<4>().0.iter().enumerate() {
            let mut seen = std::collections::HashSet::new();
            for row in group {
                let [ScalarValue::Int64(part), ScalarValue::Int64(supplier)] = row.as_slice()
                else {
                    panic!("expected integer keys")
                };
                assert_eq!(*part, i as i64 + 1);
                assert!((1..=suppliers).contains(supplier));
                if suppliers >= 4 {
                    assert!(seen.insert(*supplier));
                }
            }
        }
        for row in keys("orders", sf, 42, &[1]) {
            let ScalarValue::Int64(customer) = row[0] else {
                panic!("expected integer key")
            };
            assert!((1..=customers).contains(&customer));
            assert_ne!(customer % 3, 0);
        }
    }
}
