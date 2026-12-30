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

use std::sync::Arc;

use goose_bench::suite::BLINDSPOT_FLOAT_TOLERANCES;
use goose_bench::suite::CORE_FLOAT_TOLERANCES;
use goose_bench::suite::FloatTolerance;
use goose_bench::suite::benchmark_workloads;
use goose_bench::suite::test_utils::Signature;
use goose_bench::suite::test_utils::blindspot_workloads;
use goose_bench::suite::test_utils::bounded_columns;
use goose_bench::suite::test_utils::validate_tolerances;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_session::SessionContext;
use goose_test_utils::comparison::Comparison;
use goose_vector::RowVector;
use goose_vector::Vector;

/// A bound used only by these tests.
const TWO_ULPS: Comparison = Comparison::Ulp {
    max: 2,
    justification: "test bound for two parallel partial sums",
};

const VALUES: [f64; 4] = [320_000_000.0, f64::NAN, f64::INFINITY, 0.01];

fn schema() -> Schema {
    Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Float64, false),
    ])
}

/// Signs an unordered result with one row per `(id, amount)` pair.
fn signature(rows: &[(i64, f64)], bound_amount: bool) -> Signature {
    let schema = Arc::new(schema());
    let column = |data_type: &DataType, values: Vec<ScalarValue>| {
        Vector::from_scalars(data_type, &values).unwrap()
    };
    let batch = RowVector::new(
        schema,
        vec![
            column(
                &DataType::Int64,
                rows.iter().map(|&(id, _)| ScalarValue::Int64(id)).collect(),
            ),
            column(
                &DataType::Float64,
                rows.iter().map(|&(_, v)| ScalarValue::Float64(v)).collect(),
            ),
        ],
    )
    .unwrap();
    let plan = SessionContext::new()
        .query_logical_plan("SELECT 1")
        .unwrap();
    Signature::new(&plan, &batch, &[false, bound_amount])
}

fn rows(values: &[f64]) -> Vec<(i64, f64)> {
    values
        .iter()
        .copied()
        .zip(0..)
        .map(|(v, id)| (id, v))
        .collect()
}

fn shifted(value: f64, ulps: i64) -> f64 {
    f64::from_bits(value.to_bits().checked_add_signed(ulps).unwrap())
}

#[test]
fn result_signatures_reject_one_ulp_drift_by_default() {
    let base = signature(&rows(&VALUES), false);
    assert!(base.has_no_float_cells());
    assert_eq!(base.exact_checksum(), base.checksum());
    // Row order, NaN payloads and the sign of zero are not drift.
    let mut reordered = rows(&[VALUES[0], -f64::NAN, VALUES[2], VALUES[3]]);
    reordered.reverse();
    assert!(base.agrees(&signature(&reordered, false), None));
    let zero = signature(&rows(&[0.0]), false);
    assert!(zero.agrees(&signature(&rows(&[-0.0]), false), None));

    let mut drifted = VALUES;
    drifted[0] = shifted(VALUES[0], 1);
    let drifted = signature(&rows(&drifted), false);
    assert_ne!(base.checksum(), drifted.checksum());
    assert!(!base.agrees(&drifted, None));
    // A bound applies only to columns a workload declares, so it cannot loosen this one.
    assert!(!base.agrees(&drifted, Some(TWO_ULPS)));
    assert!(!base.agrees(&signature(&rows(&VALUES[..3]), false), None));
}

#[test]
fn declared_ulp_bound_accepts_only_drift_within_the_bound() {
    let base = signature(&rows(&VALUES), true);
    assert_ne!(base.exact_checksum(), base.checksum());
    let within = signature(
        &rows(&[
            shifted(VALUES[0], 2),
            VALUES[1],
            VALUES[2],
            shifted(VALUES[3], -2),
        ]),
        true,
    );
    assert_eq!(base.exact_checksum(), within.exact_checksum());
    assert!(base.agrees(&within, Some(TWO_ULPS)));
    // Without the declared bound the same drift fails.
    assert!(!base.agrees(&within, None));
    let beyond = signature(
        &rows(&[shifted(VALUES[0], 3), VALUES[1], VALUES[2], VALUES[3]]),
        true,
    );
    assert!(!base.agrees(&beyond, Some(TWO_ULPS)));

    // Exact cells, NaN, infinities and row counts stay exact under the bound.
    let mut ids = rows(&VALUES);
    ids[3].0 = 9;
    for other in [
        ids,
        rows(&[VALUES[0], VALUES[1], f64::NEG_INFINITY, VALUES[3]]),
        rows(&[VALUES[0], 1.0, VALUES[2], VALUES[3]]),
        rows(&VALUES[..3]),
    ] {
        assert!(
            !base.agrees(&signature(&other, true), Some(TWO_ULPS)),
            "{other:?}"
        );
    }
}

#[test]
fn rows_that_differ_only_in_bounded_cells_must_match_exactly() {
    // Pairing these rows would need an approximate order, so no drift is accepted.
    let base = signature(&[(1, 1.0), (1, 2.0)], true);
    assert!(base.has_no_float_cells());
    assert!(base.agrees(&signature(&[(1, 2.0), (1, 1.0)], true), Some(TWO_ULPS)));
    let drifted = signature(&[(1, shifted(1.0, 1)), (1, 2.0)], true);
    assert!(!base.agrees(&drifted, Some(TWO_ULPS)));
}

#[test]
fn tolerances_name_float_columns_of_known_workloads() {
    validate_tolerances(benchmark_workloads(), CORE_FLOAT_TOLERANCES).unwrap();
    validate_tolerances(blindspot_workloads(), BLINDSPOT_FLOAT_TOLERANCES).unwrap();
    let unknown = [FloatTolerance {
        workload: "missing",
        columns: &[0],
        comparison: TWO_ULPS,
    }];
    assert!(validate_tolerances(benchmark_workloads(), &unknown).is_err());
    let exact = [FloatTolerance {
        workload: "q01_scan_filter_prune",
        columns: &[0],
        comparison: Comparison::Exact,
    }];
    assert!(validate_tolerances(benchmark_workloads(), &exact).is_err());

    let schema = schema();
    let bound = |columns: &'static [usize]| FloatTolerance {
        workload: "w",
        columns,
        comparison: TWO_ULPS,
    };
    assert_eq!(
        bounded_columns("w", &schema, Some(&bound(&[1]))).unwrap(),
        [false, true]
    );
    assert!(bounded_columns("w", &schema, Some(&bound(&[0]))).is_err());
    assert!(bounded_columns("w", &schema, Some(&bound(&[2]))).is_err());
    assert_eq!(bounded_columns("w", &schema, None).unwrap(), [false, false]);
}
