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
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::test_utils::operators::hash_join::filter::*;
use goose_exec::test_utils::spill_buffer::BatchStream;
use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::Vector;

fn ok_cancelled() -> exn::Result<(), ExecError> {
    Ok(())
}

#[test]
fn integer_membership_covers_both_widths_with_bounded_shared_storage() {
    let mut charge = MemoryReservation::new(None, "test");
    let mut remaining = 520;
    for (dt, keys, exact) in [
        (
            DataType::Int32,
            vec![ScalarValue::Int32(-5), ScalarValue::Int32(9)],
            true,
        ),
        (
            DataType::Int64,
            vec![ScalarValue::Int64(i64::MIN), ScalarValue::Int64(i64::MAX)],
            false,
        ),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), false)]));
        let column = Vector::from_scalars(&dt, &keys).unwrap();
        let batch = RowVector::new(schema, vec![column.clone()]).unwrap();
        let stream = BatchStream::from_references(vec![batch]);
        let ctx = RfBuildContext {
            num_drivers: 1,
            memory_pool: None,
            check_cancelled: &ok_cancelled,
        };
        let rf = integer_filter(&stream, 0, "k", &dt, remaining, &mut charge, &ctx)
            .unwrap()
            .unwrap();
        assert_eq!(rf.is_exact(), exact);
        assert_eq!(rf.eval_on_vector(&column, None).active_count(), keys.len());
        remaining -= rf.allocated_bytes();
        assert!(
            integer_filter(&stream, 0, "k", &dt, 0, &mut charge, &ctx)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(remaining, 0);
    assert_eq!(charge.bytes(), 520);
}

#[test]
fn parallel_integer_membership_matches_serial_with_nulls_and_selection() {
    use goose_vector::SelectivityVector;

    for dt in [DataType::Int64, DataType::Int32] {
        let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
        // 4 batches × 5,000 rows = 20,000 rows (>= 16,384 parallel threshold),
        // mixing dense, nullable, and selected batches.
        let mut batches = Vec::new();
        let mut expected = std::collections::HashSet::new();
        for bi in 0..4usize {
            let mut scalars = Vec::with_capacity(5000);
            for i in 0..5000usize {
                let raw = (bi * 7000 + i * 2) as i64 - 10_000;
                let is_null = bi % 2 == 1 && i % 11 == 0;
                if is_null {
                    scalars.push(ScalarValue::Null(dt.clone()));
                } else if dt == DataType::Int64 {
                    scalars.push(ScalarValue::Int64(raw));
                } else {
                    scalars.push(ScalarValue::Int32(raw as i32));
                }
            }
            let col = Vector::from_scalars(&dt, &scalars).unwrap();
            let mut batch = RowVector::new(schema.clone(), vec![col]).unwrap();
            if bi >= 2 {
                let mask: Vec<bool> = (0..5000).map(|i| i % 3 == 0).collect();
                batch.selection = Some(SelectivityVector::from_bitmap(
                    goose_vector::Bitmap::from_bools(&mask),
                ));
            }
            for row in batch.active_indices() {
                match batch.column(0).get_scalar(row) {
                    ScalarValue::Int64(v) => {
                        expected.insert(v);
                    }
                    ScalarValue::Int32(v) => {
                        expected.insert(i64::from(v));
                    }
                    _ => {}
                }
            }
            batches.push(batch);
        }

        let stream = BatchStream::from_references(batches);
        let mut charge_s = MemoryReservation::new(None, "serial");
        let mut charge_p = MemoryReservation::new(None, "parallel");
        let ctx_s = RfBuildContext {
            num_drivers: 1,
            memory_pool: None,
            check_cancelled: &ok_cancelled,
        };
        let ctx_p = RfBuildContext {
            num_drivers: 4,
            memory_pool: None,
            check_cancelled: &ok_cancelled,
        };
        let rf_s = integer_filter(&stream, 0, "k", &dt, 1 << 20, &mut charge_s, &ctx_s)
            .unwrap()
            .unwrap();
        let rf_p = integer_filter(&stream, 0, "k", &dt, 1 << 20, &mut charge_p, &ctx_p)
            .unwrap()
            .unwrap();
        assert!(rf_s.is_exact());
        assert!(rf_p.is_exact());
        assert_eq!(charge_s.bytes(), charge_p.bytes());

        // Probe every integer in the full domain plus out-of-range sentinels.
        let probe_vals: Vec<ScalarValue> = (-10_005..=32_005i64)
            .map(|v| {
                if dt == DataType::Int64 {
                    ScalarValue::Int64(v)
                } else {
                    ScalarValue::Int32(v as i32)
                }
            })
            .collect();
        let probe_vec = Vector::from_scalars(&dt, &probe_vals).unwrap();
        let sel_s = rf_s.eval_on_vector(&probe_vec, None);
        let sel_p = rf_p.eval_on_vector(&probe_vec, None);
        assert_eq!(sel_s.active_count(), expected.len());
        assert_eq!(sel_p.active_count(), expected.len());
        for (idx, val) in (-10_005..=32_005i64).enumerate() {
            assert_eq!(sel_p.is_selected(idx), expected.contains(&val));
            assert_eq!(sel_s.is_selected(idx), sel_p.is_selected(idx));
        }
    }
}

#[test]
fn parallel_bloom_integer_filter_matches_serial_and_uses_range_block() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));

    // Wide uniform span (200M) with 24,000 keys exceeds 256 KiB exact budget -> Bloom with
    // RangeBlock, built in parallel on 4 drivers.
    let mut batches = Vec::new();
    let mut present = Vec::new();
    for bi in 0..4usize {
        let mut vals = Vec::with_capacity(6_000);
        for i in 0..6_000usize {
            let k = ((bi * 6_000 + i) as i64) * 8_000 + 1;
            vals.push(k);
            present.push(k);
        }
        let col = Vector::Flat(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::from_slice(&vals),
            nulls: None,
        });
        batches.push(RowVector::new(schema.clone(), vec![col]).unwrap());
    }
    let stream = BatchStream::from_references(batches);
    let budget = 256 * 1024;
    let mut charge_s = MemoryReservation::new(None, "serial_bloom");
    let mut charge_p = MemoryReservation::new(None, "parallel_bloom");
    let ctx_s = RfBuildContext {
        num_drivers: 1,
        memory_pool: None,
        check_cancelled: &ok_cancelled,
    };
    let ctx_p = RfBuildContext {
        num_drivers: 4,
        memory_pool: None,
        check_cancelled: &ok_cancelled,
    };
    let rf_s = integer_filter(
        &stream,
        0,
        "k",
        &DataType::Int64,
        budget,
        &mut charge_s,
        &ctx_s,
    )
    .unwrap()
    .unwrap();
    let rf_p = integer_filter(
        &stream,
        0,
        "k",
        &DataType::Int64,
        budget,
        &mut charge_p,
        &ctx_p,
    )
    .unwrap()
    .unwrap();
    assert!(!rf_s.is_exact());
    assert!(!rf_p.is_exact());
    assert_eq!(charge_s.bytes(), charge_p.bytes());
    assert!(charge_p.bytes() <= budget);

    // Zero false negatives on all 24,000 inserted keys.
    let present_vec = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&present),
        nulls: None,
    });
    assert_eq!(
        rf_s.eval_on_vector(&present_vec, None).active_count(),
        present.len()
    );
    assert_eq!(
        rf_p.eval_on_vector(&present_vec, None).active_count(),
        present.len()
    );

    // Absent keys between present entries should be heavily pruned (<5% false-positive rate).
    let absent: Vec<i64> = (0..20_000i64).map(|i| i * 8_000 + 4_000).collect();
    let absent_vec = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&absent),
        nulls: None,
    });
    let fp_s = rf_s.eval_on_vector(&absent_vec, None).active_count();
    let fp_p = rf_p.eval_on_vector(&absent_vec, None).active_count();
    assert_eq!(fp_s, fp_p);
    assert!(
        fp_p < 1_000,
        "expected <5% false-positive rate on 20,000 absent keys, got {fp_p}"
    );
}
