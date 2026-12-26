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

use std::io;
use std::io::Read;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_test_kit::Comparison;
use goose_test_kit::ResultPolicy;
use goose_test_kit::TestDir;
use goose_test_kit::TruncatingReader;
use goose_test_kit::comparison::compare_rows;
use goose_test_kit::fault::budget_thresholds;
use goose_test_kit::fault::truncation_cutoffs;
use goose_test_kit::fixtures::SplitMixRng;
use goose_test_kit::fixtures::batches_to_rows;
use goose_test_kit::fixtures::row_batch;

#[test]
fn truncating_reader_and_threshold_matrices_work() {
    let payload: Vec<u8> = (0u8..48).collect();
    let cutoffs = truncation_cutoffs(payload.len());
    assert_eq!(cutoffs.first(), Some(&0));
    assert_eq!(cutoffs.last(), Some(&(payload.len() - 1)));
    assert!(truncation_cutoffs(0).is_empty());

    for &cutoff in &cutoffs {
        let mut cut = TruncatingReader::truncate_at(payload.as_slice(), cutoff).with_max_chunk(5);
        let mut out = Vec::new();
        cut.read_to_end(&mut out).unwrap();
        assert_eq!(out, &payload[..cutoff]);
        assert!(cut.fault_triggered());

        let mut fail = TruncatingReader::fail_at(
            payload.as_slice(),
            cutoff,
            io::ErrorKind::ConnectionReset,
            "peer cut",
        );
        let mut buf = [0u8; 64];
        let mut read_so_far = 0;
        let err = loop {
            match fail.read(&mut buf) {
                Ok(0) => panic!("expected error at cutoff {cutoff}"),
                Ok(n) => read_so_far += n,
                Err(e) => break e,
            }
        };
        assert_eq!(read_so_far, cutoff);
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
        assert!(fail.fault_triggered());
    }

    let budgets = budget_thresholds(64);
    assert_eq!(budgets.first(), Some(&0));
    assert_eq!(budgets.last(), Some(&64));
}

#[test]
fn comparison_and_fixtures_work_without_engine_deps() {
    let dir = TestDir::new("test-kit");
    assert!(dir.path().exists());

    let mut a = SplitMixRng::new(42);
    let mut b = SplitMixRng::new(42);
    assert_eq!(a.next_u64(), b.next_u64());
    assert!((10..20).contains(&a.gen_range(10, 20)));

    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Float64, true),
    ]);
    let batch = row_batch(
        &schema,
        &[
            vec![ScalarValue::Int64(1), ScalarValue::Int64(2)],
            vec![ScalarValue::Float64(0.0), ScalarValue::Float64(-0.0)],
        ],
    );
    let rows = batches_to_rows(&[batch]);
    assert_eq!(rows.len(), 2);
    compare_rows(&rows, &rows, &ResultPolicy::ordered()).unwrap();
    let policy = ResultPolicy::unordered().with_column(
        1,
        Comparison::Ulp {
            max: 1,
            justification: "unit test ulp check",
        },
    );
    compare_rows(&rows, &rows, &policy).unwrap();
}
