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

use goose_exec::error::ExecError;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::operators::distinct::*;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::SetOp;
use goose_vector::RowVector;
use goose_vector::Vector;

fn set_operation_with_drivers(
    left: &[RowVector],
    right: &[RowVector],
    op: SetOp,
    all: bool,
    schema: Arc<Schema>,
    batch_size: usize,
    _drivers: usize,
) -> exn::Result<Vec<RowVector>, ExecError> {
    let resources = SetResources {
        pool: None,
        spill: None,
        metrics: OperatorMetrics::new_arc(),
    };
    let input = |rows: &[RowVector]| -> exn::Result<BatchStream, ExecError> {
        let mut c = resources.collector(1);
        for b in rows {
            c.push(b.clone())?;
        }
        c.finish()
    };
    let left = input(left)?;
    let right = input(right)?;
    SetOperation {
        cancelled: None,
        parent_cancelled: None,
        resources: resources.clone(),
        schema,
        op,
        all,
        batch_size,
    }
    .evaluate(left, right, 0)?
    .into_batches()
}

#[test]
fn partitioned_set_stream_reports_rows_before_replay() {
    let resources = SetResources {
        pool: None,
        spill: Some(Arc::new(goose_io::DiskSpillRuntime::new(
            std::env::temp_dir(),
        ))),
        metrics: OperatorMetrics::new_arc(),
    };
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int32, false)]));
    let values = (0..64).map(ScalarValue::Int32).collect::<Vec<_>>();
    let column = Vector::from_scalars(&DataType::Int32, &values).unwrap();
    let mut input = resources.collector(1);
    input
        .push(RowVector::new(schema.clone(), vec![column]).unwrap())
        .unwrap();
    let op = SetOperation {
        cancelled: None,
        parent_cancelled: None,
        resources: resources.clone(),
        schema,
        op: SetOp::Intersect,
        all: false,
        batch_size: 8,
    };
    let input = input.finish().unwrap();
    let parts = op.partition_consuming(input, 1).unwrap();
    assert_eq!(parts.iter().map(|part| part.num_rows()).sum::<usize>(), 64);
    for part in parts {
        let rows = part.num_rows();
        let stream = part;
        assert_eq!(stream.num_rows(), rows);
        assert_eq!(
            stream
                .into_batches()
                .unwrap()
                .iter()
                .map(RowVector::active_rows)
                .sum::<usize>(),
            rows
        );
    }
}

#[test]
fn positional_sets_partition_nulls_duplicates_and_unmatched_keys() {
    let ty = DataType::Decimal(18, 2);
    let make = |right: bool| {
        let name = if right { "rhs" } else { "lhs" };
        let schema = Arc::new(Schema::new(vec![
            Field::new(name, DataType::Int32, false),
            Field::new(name, ty.clone(), true),
        ]));
        let mut k = Vec::new();
        let mut v = Vec::new();
        // Each key has two distinct rows on the left. The right has one matching NULL for half
        // of them.
        for i in 0..2048 {
            if right && i % 2 == 1 {
                continue;
            }
            let values = if right {
                vec![ScalarValue::Null(ty.clone())]
            } else {
                vec![
                    ScalarValue::Null(ty.clone()),
                    ScalarValue::Null(ty.clone()),
                    ScalarValue::Decimal128(7, 18, 2),
                ]
            };
            for val in values {
                k.push(ScalarValue::Int32(i));
                v.push(val);
            }
        }
        RowVector::new(
            schema,
            vec![
                Vector::from_scalars(&DataType::Int32, &k).unwrap(),
                Vector::from_scalars(&ty, &v).unwrap(),
            ],
        )
        .unwrap()
    };
    let left = make(false);
    let right = make(true);
    for (op, all, expected) in [
        (SetOp::Intersect, false, 1024),
        (SetOp::Intersect, true, 1024),
        (SetOp::Except, false, 3072),
        (SetOp::Except, true, 5120),
    ] {
        let result = set_operation_with_drivers(
            std::slice::from_ref(&left),
            std::slice::from_ref(&right),
            op,
            all,
            left.schema.clone(),
            128,
            4,
        )
        .unwrap();
        assert_eq!(result.iter().map(|b| b.num_rows).sum::<usize>(), expected);
        let mut counts = vec![[0; 2]; 2048];
        for b in result {
            assert!(b.num_rows <= 128);
            for r in 0..b.num_rows {
                let ScalarValue::Int32(k) = b.column(0).get_scalar(r) else {
                    panic!()
                };
                counts[k as usize][usize::from(b.column(1).is_null(r))] += 1;
            }
        }
        for (k, count) in counts.into_iter().enumerate() {
            let matched = usize::from(k % 2 == 0);
            assert_eq!(
                count,
                match (op, all) {
                    (SetOp::Intersect, _) => [0, matched],
                    (SetOp::Except, true) => [1, 2 - matched],
                    (SetOp::Except, false) => [1, 1 - matched],
                }
            );
        }
    }
    let zero = Arc::new(Schema::new(vec![]));
    for (n, expected) in [(0, 0), (5, 1)] {
        let b = RowVector::new_with_rows(zero.clone(), vec![], n).unwrap();
        let result =
            set_operation_with_drivers(&[b], &[], SetOp::Except, false, zero.clone(), 4, 1)
                .unwrap();
        assert_eq!(result.iter().map(|b| b.num_rows).sum::<usize>(), expected);
    }
}
