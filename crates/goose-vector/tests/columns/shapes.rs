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

//! Every encoding of every logical type must agree with a plain list of scalars at
//! word boundaries, unaligned slices and empty inputs.

use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::Field;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_vector::concrete::*;
use goose_vector::*;

const LENGTHS: [usize; 7] = [0, 1, 7, 63, 64, 65, 129];

fn types() -> Vec<DataType> {
    vec![
        DataType::Boolean,
        DataType::Int8,
        DataType::Int16,
        DataType::Int32,
        DataType::Int64,
        DataType::UInt8,
        DataType::UInt16,
        DataType::UInt32,
        DataType::UInt64,
        DataType::Float32,
        DataType::Float64,
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Decimal(10, 2),
        DataType::Decimal(38, 0),
        DataType::Utf8,
        DataType::Binary,
        DataType::Variant,
    ]
}

fn text(i: usize) -> String {
    match i % 6 {
        0 => String::new(),
        1 => "abcdefghijkl".to_string(),
        2 => "abcdefghijklm".to_string(),
        3 => "abcdefghij\u{00e9}z".to_string(),
        4 => format!("row-{i}"),
        _ => format!("{}-{i}", "\u{1f986}".repeat(9)),
    }
}

fn variant(i: usize) -> ScalarValue {
    let mut builder = goose_ir::VariantBuilder::new();
    if i.is_multiple_of(2) {
        builder.add_i64(i as i64 - 3);
    } else {
        builder.add_string(&text(i)).unwrap();
    }
    ScalarValue::Variant(builder.finish().unwrap())
}

fn value(dt: &DataType, i: usize) -> ScalarValue {
    let pick = |lo: i64, hi: i64| match i % 5 {
        0 => lo,
        1 => hi,
        2 => 0,
        _ => (i as i64 * 37 % 101).clamp(lo, hi),
    };
    match dt {
        DataType::Boolean => ScalarValue::Boolean(i.is_multiple_of(3)),
        DataType::Int8 => ScalarValue::Int8(pick(i8::MIN.into(), i8::MAX.into()) as i8),
        DataType::Int16 => ScalarValue::Int16(pick(i16::MIN.into(), i16::MAX.into()) as i16),
        DataType::Int32 => ScalarValue::Int32(pick(i32::MIN.into(), i32::MAX.into()) as i32),
        DataType::Int64 => ScalarValue::Int64(pick(i64::MIN, i64::MAX)),
        DataType::UInt8 => ScalarValue::UInt8(pick(0, u8::MAX.into()) as u8),
        DataType::UInt16 => ScalarValue::UInt16(pick(0, u16::MAX.into()) as u16),
        DataType::UInt32 => ScalarValue::UInt32(pick(0, u32::MAX.into()) as u32),
        DataType::UInt64 => ScalarValue::UInt64(if i % 5 == 1 { u64::MAX } else { i as u64 }),
        DataType::Float32 => ScalarValue::Float32([f32::MIN, f32::MAX, f32::INFINITY, 1.5][i % 4]),
        DataType::Float64 => ScalarValue::Float64([f64::MIN, f64::MAX, f64::INFINITY, 1.5][i % 4]),
        DataType::Date32 => ScalarValue::Date32(pick(i32::MIN.into(), i32::MAX.into()) as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(pick(i64::MIN, i64::MAX)),
        DataType::Decimal(p, s) => {
            let max = 10i128.pow((*p).into()) - 1;
            let v = [max, -max, 0, i as i128][i % 4];
            ScalarValue::Decimal128(v, *p, *s)
        }
        DataType::Utf8 => ScalarValue::Utf8(text(i)),
        DataType::Binary => ScalarValue::Binary(text(i).into_bytes()),
        DataType::Variant => variant(i),
        other => panic!("no sample for {other}"),
    }
}

fn model(dt: &DataType, len: usize, null_every: Option<usize>) -> Vec<ScalarValue> {
    (0..len)
        .map(|i| match null_every {
            Some(k) if i % k == 0 => ScalarValue::Null(dt.clone()),
            _ => value(dt, i),
        })
        .collect()
}

/// Every physical encoding of a `len`-row column, paired with its logical rows.
fn shapes(dt: &DataType, len: usize) -> Vec<(String, Vector, Vec<ScalarValue>)> {
    let mut out = Vec::new();
    for null_every in [None, Some(1), Some(3)] {
        let rows = model(dt, len, null_every);
        let flat = Vector::from_scalars(dt, &rows).unwrap();
        out.push((format!("flat/{null_every:?}"), flat, rows));
    }
    for offset in [1, 63, 64, 65] {
        let rows = model(dt, len + offset + 3, Some(5));
        let flat = Vector::from_scalars(dt, &rows).unwrap();
        out.push((
            format!("slice/{offset}"),
            flat.slice(offset, len),
            rows[offset..offset + len].to_vec(),
        ));
    }
    for scalar in [value(dt, 5), value(dt, 3), ScalarValue::Null(dt.clone())] {
        out.push((
            "constant".to_string(),
            Vector::new_constant(scalar.clone(), len),
            vec![scalar; len],
        ));
    }
    // A four-entry dictionary with a null entry. Null lanes carry an unusable code.
    let mut entries = model(dt, 4, None);
    entries[2] = ScalarValue::Null(dt.clone());
    let values = Vector::from_scalars(dt, &entries).unwrap();
    for outer_nulls in [false, true] {
        let valid: Vec<bool> = (0..len).map(|i| !outer_nulls || i % 4 != 1).collect();
        let codes: Vec<u32> = (0..len)
            .map(|i| if valid[i] { (i % 4) as u32 } else { u32::MAX })
            .collect();
        let rows = (0..len)
            .map(|i| {
                if valid[i] {
                    entries[i % 4].clone()
                } else {
                    ScalarValue::Null(dt.clone())
                }
            })
            .collect();
        let nulls = outer_nulls.then(|| Bitmap::from_bools(&valid));
        let dict = Vector::from_dictionary(codes.into(), values.clone(), nulls).unwrap();
        out.push((format!("dictionary/{outer_nulls}"), dict, rows));
    }
    out
}

fn assert_rows(vector: &Vector, rows: &[ScalarValue], context: &str) {
    assert_eq!(vector.len(), rows.len(), "{context}");
    let nulls = vector.null_bitmap();
    for (i, expected) in rows.iter().enumerate() {
        assert_eq!(&vector.get_scalar(i), expected, "{context} row {i}");
        assert_eq!(vector.is_null(i), expected.is_null(), "{context} row {i}");
        assert_eq!(
            nulls.as_ref().is_none_or(|n| n.is_set(i)),
            !expected.is_null(),
            "{context} null bitmap row {i}"
        );
    }
}

fn gathers(len: usize) -> Vec<Vec<u32>> {
    let mut out = vec![Vec::new()];
    if len != 0 {
        out.push(vec![len as u32 - 1]);
        out.push((0..len as u32).rev().collect());
        out.push((0..2 * len + 3).map(|i| (i * 7 % len) as u32).collect());
    }
    out
}

fn gathered(rows: &[ScalarValue], indices: &[u32]) -> Vec<ScalarValue> {
    indices.iter().map(|&i| rows[i as usize].clone()).collect()
}

#[test]
fn gathers_slices_masks_and_flattening_match_scalar_rows() {
    for dt in types() {
        for len in LENGTHS {
            for (shape, vector, rows) in shapes(&dt, len) {
                let context = format!("{dt} {shape} len {len}");
                assert_eq!(vector.data_type(), dt, "{context}");
                assert_rows(&vector, &rows, &context);
                assert_rows(&vector.try_to_flat().unwrap().to_vector(), &rows, &context);
                assert_rows(
                    &vector.try_to_flat_shared().unwrap().to_vector(),
                    &rows,
                    &context,
                );
                assert_rows(&vector.repack_sparse_slabs(), &rows, &context);
                for indices in gathers(len) {
                    let expected = gathered(&rows, &indices);
                    assert_rows(&vector.take(&indices), &expected, &context);
                    let taken = vector.take_shared(&indices);
                    assert_rows(&taken, &expected, &context);
                    let mut shared = Vec::new();
                    vector.visit_allocations(&mut |id, _| shared.push(id));
                    let mut fresh = 0;
                    taken.visit_allocations(&mut |id, bytes| {
                        if !shared.contains(&id) {
                            fresh += bytes;
                        }
                    });
                    assert_eq!(
                        fresh,
                        vector.gather_buffer_bytes(indices.len()),
                        "{context}"
                    );
                    for limit in fresh.checked_sub(1).into_iter().chain([fresh]) {
                        let budget = Arc::new(Budget {
                            limit,
                            used: Default::default(),
                        });
                        let scope = eval_memory::EvalMemoryScope::enter(budget.clone());
                        let result = vector.gather_with_indices(&indices);
                        if limit < fresh {
                            assert!(result.is_err(), "{context}");
                            assert_eq!(scope.held_bytes(), 0);
                        } else {
                            assert_eq!(scope.held_bytes(), fresh, "{context}");
                            assert_rows(&result.unwrap(), &expected, &context);
                        }
                        drop(scope);
                        assert_eq!(budget.used.load(std::sync::atomic::Ordering::Relaxed), 0);
                    }
                }
                for (offset, count) in [(0, 0), (len, 0), (len / 2, len - len / 2)] {
                    assert_rows(
                        &vector.slice(offset, count),
                        &rows[offset..offset + count],
                        &context,
                    );
                }
                for stride in [1, 2, len + 1] {
                    let keep: Vec<bool> = (0..len).map(|i| i % stride == stride - 1).collect();
                    let masked = vector
                        .clone()
                        .with_active_rows(Some(&Bitmap::from_bools(&keep)))
                        .unwrap();
                    let expected: Vec<_> = rows
                        .iter()
                        .zip(&keep)
                        .map(|(row, &keep)| {
                            if keep {
                                row.clone()
                            } else {
                                ScalarValue::Null(dt.clone())
                            }
                        })
                        .collect();
                    assert_rows(&masked, &expected, &context);
                }
                vector.decoded_bytes();
                assert!(
                    vector.shares_storage(&vector.clone())
                        || len == 0
                        || vector.broadcast_value().is_some()
                );
                assert_eq!(
                    vector.storage_identity(),
                    vector.clone().storage_identity(),
                    "{context}"
                );
            }
        }
    }
}

#[test]
fn concat_matches_scalar_rows_for_every_encoding_pair() {
    for dt in types() {
        for len in [1, 65] {
            let shapes = shapes(&dt, len);
            for (left_name, left, left_rows) in &shapes {
                for (right_name, right, right_rows) in &shapes {
                    let context = format!("{dt} {left_name} + {right_name} len {len}");
                    let empty = left.slice(0, 0);
                    let merged = Vector::concat(&dt, &[&empty, left, right, left]).unwrap();
                    let mut expected = left_rows.clone();
                    expected.extend_from_slice(right_rows);
                    expected.extend_from_slice(left_rows);
                    assert_eq!(merged.data_type(), dt, "{context}");
                    assert_rows(&merged, &expected, &context);
                }
            }
        }
    }
}

fn batch(dt: &DataType, vector: Vector) -> RowVector {
    let rows = vector.len();
    let schema = Schema::new(vec![Field::new("v", dt.clone(), true).with_qualifier("t")]);
    RowVector::new_with_rows(Arc::new(schema), vec![vector], rows).unwrap()
}

#[test]
fn frames_round_trip_every_encoding_and_selection() {
    for dt in types() {
        for len in LENGTHS {
            for (shape, vector, rows) in shapes(&dt, len) {
                let input = batch(&dt, vector);
                let selections = [
                    None,
                    Some(SelectivityVector::empty(len)),
                    Some(SelectivityVector::from_bitmap(Bitmap::from_bools(
                        &(0..len).map(|i| i % 3 == 0).collect::<Vec<_>>(),
                    ))),
                ];
                for selection in selections {
                    let context = format!("{dt} {shape} len {len} {selection:?}");
                    let input = match &selection {
                        Some(selection) => input.clone().with_selection(selection.clone()),
                        None => input.clone(),
                    };
                    let expected: Vec<_> =
                        input.active_indices().map(|i| rows[i].clone()).collect();
                    let bytes = GooseFrame::encode_batch(&input);
                    assert!(
                        bytes.len() <= GooseFrame::encoded_size_bound(&input),
                        "{context}: {} exceeds the bound",
                        bytes.len()
                    );
                    let slab = AlignedSlab::from_slice(&bytes);
                    for mounted in [
                        GooseFrame::mount_slab(slab.clone()).unwrap(),
                        GooseFrame::mount_slab_trusted(slab.clone()).unwrap(),
                    ] {
                        assert_eq!(mounted.num_rows, expected.len(), "{context}");
                        assert_eq!(mounted.schema, input.schema, "{context}");
                        assert_rows(mounted.column(0), &expected, &context);
                        // A mounted column must encode again from its borrowed slab.
                        let again = GooseFrame::encode_batch_aligned(&mounted);
                        let again = GooseFrame::mount_slab(again).unwrap();
                        assert_rows(again.column(0), &expected, &context);
                    }
                    assert_rows(input.compact().column(0), &expected, &context);
                }
            }
        }
    }
}

#[test]
fn builders_append_scatter_and_truncate_like_scalar_rows() {
    for dt in types() {
        for null_every in [None, Some(3)] {
            let rows = model(&dt, 140, null_every);
            let source = Vector::from_scalars(&dt, &rows).unwrap().to_flat();
            let parts = [
                (0..140).filter(|i| i % 3 == 1).collect::<Vec<_>>(),
                Vec::new(),
                (0..140).rev().filter(|i| i % 3 != 1).collect::<Vec<_>>(),
            ];
            let context = format!("{dt} {null_every:?}");
            let mut targets: Vec<_> = parts
                .iter()
                .map(|_| {
                    let mut builder = ColumnBuilder::with_capacity(&dt, 4);
                    builder.append_scalar(&value(&dt, 7)).unwrap();
                    builder
                })
                .collect();
            ColumnBuilder::scatter_rows(&source, &mut targets, &parts, |b| b).unwrap();
            ColumnBuilder::scatter_rows(&source, &mut targets, &parts, |b| b).unwrap();
            for (mut builder, part) in targets.into_iter().zip(&parts) {
                let mut expected = vec![value(&dt, 7)];
                for _ in 0..2 {
                    expected.extend(part.iter().map(|&i| rows[i].clone()));
                }
                builder.truncate(expected.len() + 1);
                let keep = expected.len() / 2;
                builder.truncate(keep);
                expected.truncate(keep);
                builder
                    .append_rows(&source, [1, 0, 139].into_iter())
                    .unwrap();
                expected.extend([1, 0, 139].map(|i| rows[i].clone()));
                builder.append_null();
                expected.push(ScalarValue::Null(dt.clone()));
                assert_rows(&builder.finish(), &expected, &context);
            }
        }
    }
}

#[test]
fn builders_reject_a_source_of_another_type() {
    let source = Vector::from_scalars(&DataType::Int32, &[ScalarValue::Int32(1)])
        .unwrap()
        .to_flat();
    for dt in types().into_iter().filter(|dt| *dt != DataType::Int32) {
        let mut builder = ColumnBuilder::with_capacity(&dt, 1);
        assert!(
            builder.append_rows(&source, [0].into_iter()).is_err(),
            "{dt}"
        );
        let mut targets = [ColumnBuilder::with_capacity(&dt, 1)];
        let parts = [vec![0]];
        assert!(
            ColumnBuilder::scatter_rows(&source, &mut targets, &parts, |b| b).is_err(),
            "{dt}"
        );
        assert!(
            builder.append_scalar(&ScalarValue::Int32(1)).is_err()
                || matches!(dt, DataType::Decimal(..)),
            "{dt}"
        );
    }
}

#[test]
fn sparse_slices_of_large_payloads_repack_without_changing_rows() {
    let long = |i: usize| format!("{}{i}", "p".repeat(1024));
    for dt in [DataType::Utf8, DataType::Binary, DataType::Variant] {
        let rows: Vec<_> = (0..256)
            .map(|i| {
                if i % 7 == 0 {
                    return ScalarValue::Null(dt.clone());
                }
                match dt {
                    DataType::Utf8 => ScalarValue::Utf8(long(i)),
                    DataType::Binary => ScalarValue::Binary(long(i).into_bytes()),
                    _ => {
                        let mut builder = goose_ir::VariantBuilder::new();
                        builder.add_string(&long(i)).unwrap();
                        ScalarValue::Variant(builder.finish().unwrap())
                    }
                }
            })
            .collect();
        let flat = Vector::from_scalars(&dt, &rows).unwrap();
        let codes: Vec<u32> = (0..256).collect();
        let dictionary = Vector::from_dictionary(codes.into(), flat.clone(), None).unwrap();
        for vector in [flat, dictionary] {
            // Only nulls, only repeats, one live value, and a nearly full column.
            for indices in [vec![0, 7], vec![1, 1, 1], vec![255], (0..256).collect()] {
                let expected = gathered(&rows, &indices);
                assert_rows(
                    &vector.take(&indices),
                    &expected,
                    &format!("{dt} {indices:?}"),
                );
            }
            let slice = vector.slice(14, 1);
            assert_rows(&slice.repack_sparse_slabs(), &rows[14..15], "one null lane");
        }
    }
}

/// Read a mounted batch the way operators do. Any panic here is a validation hole.
fn exercise(batch: &RowVector) {
    for column in &batch.columns {
        for row in 0..batch.num_rows {
            column.get_scalar(row);
        }
        column.null_bitmap();
        column.decoded_bytes();
        column.try_to_flat().unwrap();
        let all: Vec<u32> = (0..batch.num_rows as u32).rev().collect();
        column.take(&all);
        let dt = column.data_type();
        Vector::concat(&dt, &[column, column]).unwrap();
    }
    batch.logical_byte_size();
    let bytes = GooseFrame::encode_batch(batch);
    GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes)).unwrap();
}

#[test]
fn every_single_byte_corruption_is_rejected_or_stays_readable() {
    let mut failures = Vec::new();
    for dt in types() {
        for (shape, vector, _) in shapes(&dt, 7) {
            let bytes = GooseFrame::encode_batch(&batch(&dt, vector));
            for end in 0..bytes.len() {
                assert!(
                    GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes[..end])).is_err(),
                    "{dt} {shape} prefix {end}"
                );
            }
            for position in 0..bytes.len() {
                for flip in [0x01, 0x08, 0x40, 0x80, 0xff] {
                    let mut corrupt = bytes.clone();
                    corrupt[position] ^= flip;
                    let outcome = std::panic::catch_unwind(|| {
                        if let Ok(mounted) =
                            GooseFrame::mount_slab(AlignedSlab::from_slice(&corrupt))
                        {
                            exercise(&mounted);
                        }
                    });
                    if outcome.is_err() {
                        failures.push(format!("{dt} {shape} byte {position} ^ {flip:#x}"));
                    }
                }
            }
        }
    }
    assert!(
        failures.is_empty(),
        "{} panics: {:?}",
        failures.len(),
        &failures[..failures.len().min(20)]
    );
}

#[test]
fn concat_of_one_batch_uses_the_requested_schema() {
    let input = batch(
        &DataType::Int32,
        Vector::new_constant(ScalarValue::Int32(1), 2),
    );
    let renamed = Arc::new(Schema::new(vec![Field::new("out", DataType::Int32, true)]));
    let empty = RowVector::empty(renamed.clone());
    let one = RowVector::concat(renamed.clone(), &[empty.clone(), input.clone()]).unwrap();
    assert_eq!(one.schema, renamed);
    let two = RowVector::concat(renamed.clone(), &[input.clone(), input.clone()]).unwrap();
    assert_eq!(two.schema, renamed);
    let wide = Arc::new(Schema::new(vec![Field::new("out", DataType::Int64, true)]));
    assert!(RowVector::concat(wide.clone(), std::slice::from_ref(&input)).is_err());
    assert!(RowVector::concat(wide, &[input.clone(), input]).is_err());
}

#[test]
fn narrow_decimal_columns_keep_values_through_concat_and_frames() {
    // `RowVector` accepts Int64 coefficients for a DECIMAL(1..=18) field.
    let dt = DataType::Decimal(10, 2);
    let narrow = [
        ScalarValue::Int64(-9_999_999_999),
        ScalarValue::Null(DataType::Int64),
        ScalarValue::Int64(125),
    ];
    let wide = [
        ScalarValue::Decimal128(-9_999_999_999, 10, 2),
        ScalarValue::Null(dt.clone()),
        ScalarValue::Decimal128(125, 10, 2),
    ];
    let flat = Vector::from_scalars(&DataType::Int64, &narrow).unwrap();
    let dictionary = Vector::from_dictionary(vec![0, 1, 2].into(), flat.clone(), None).unwrap();
    let constant = Vector::new_constant(narrow[2].clone(), 3);
    for (vector, expected) in [
        (flat, wide.clone()),
        (dictionary, wide.clone()),
        (constant, std::array::from_fn(|_| wide[2].clone())),
    ] {
        let input = batch(&dt, vector);
        let bytes = GooseFrame::encode_batch(&input);
        assert!(bytes.len() <= GooseFrame::encoded_size_bound(&input));
        let mounted = GooseFrame::mount_slab(AlignedSlab::from_slice(&bytes)).unwrap();
        assert_rows(mounted.column(0), &expected, "frame");

        let coefficients = input.column(0).widen_narrow_decimal(&dt).unwrap();
        let narrowed = coefficients.try_narrow_decimal_to_i64().unwrap();
        assert_eq!(narrowed, *input.column(0), "narrow");

        let full = batch(&dt, Vector::from_scalars(&dt, &wide).unwrap());
        for (other, physical) in [(&input, DataType::Int64), (&full, dt.clone())] {
            let parts = [input.clone(), other.clone()];
            let merged = RowVector::concat_preserving_narrow(input.schema.clone(), &parts).unwrap();
            assert_eq!(merged.column(0).data_type(), physical);
        }
        for parts in [[input.clone(), input.clone()], [input.clone(), full]] {
            let merged = RowVector::concat(input.schema.clone(), &parts).unwrap();
            assert_eq!(merged.num_rows, 6);
            assert_rows(&merged.column(0).slice(0, 3), &expected, "concat");
        }
    }
}

#[test]
fn narrowing_a_decimal_rejects_values_outside_int64() {
    let dt = DataType::Decimal(38, 0);
    let value = ScalarValue::Decimal128(i128::from(i64::MAX) + 1, 38, 0);
    let flat = Vector::from_scalars(&dt, std::slice::from_ref(&value)).unwrap();
    for vector in [flat, Vector::new_constant(value, 1)] {
        assert!(vector.try_narrow_decimal_to_i64().is_err());
    }
}

struct Budget {
    limit: usize,
    used: std::sync::atomic::AtomicUsize,
}

impl eval_memory::EvalMemoryTracker for Budget {
    fn try_reserve(&self, bytes: usize) -> exn::Result<(), VectorError> {
        use std::sync::atomic::Ordering;
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                used.checked_add(bytes).filter(|&n| n <= self.limit)
            })
            .map(|_| ())
            .map_err(|_| VectorError::overflow("evaluation budget").into())
    }

    fn release(&self, bytes: usize) {
        let before = self
            .used
            .fetch_sub(bytes, std::sync::atomic::Ordering::Relaxed);
        assert!(before >= bytes, "released more than was reserved");
    }
}

#[test]
fn bounded_kernels_fail_cleanly_at_every_limit_and_release_everything() {
    for dt in types() {
        let rows = model(&dt, 40, Some(3));
        let expected: Vec<_> = rows.iter().chain(&rows).cloned().collect();
        let mut admitted = false;
        for limit in (0..64).chain((64..16_384).step_by(61)).chain([1 << 24]) {
            let budget = Arc::new(Budget {
                limit,
                used: Default::default(),
            });
            {
                let _scope = eval_memory::EvalMemoryScope::enter(budget.clone());
                let run = || -> exn::Result<Vector, VectorError> {
                    let column = Vector::from_scalars(&dt, &rows)?;
                    Vector::concat(&dt, &[&column, &column])
                };
                if let Ok(merged) = run() {
                    admitted = true;
                    assert_rows(&merged, &expected, &format!("{dt} limit {limit}"));
                }
            }
            assert_eq!(
                budget.used.load(std::sync::atomic::Ordering::Relaxed),
                0,
                "{dt} limit {limit} leaked"
            );
        }
        assert!(admitted, "{dt}");
    }
}

fn check_view<T: ConcreteType>(vector: &Vector, rows: &[ScalarValue], context: &str) {
    let view = vector
        .view::<T>()
        .unwrap_or_else(|| panic!("no view for {context}"));
    assert_eq!(view.len(), rows.len(), "{context}");
    assert_eq!(view.is_empty(), rows.is_empty(), "{context}");
    let meta = view.meta();
    assert_eq!(
        T::data_type_with_meta(meta),
        vector.data_type(),
        "{context}"
    );
    let mut builder = T::Builder::with_capacity_and_meta(rows.len(), meta);
    for (i, expected) in rows.iter().enumerate() {
        let value = view.get(i);
        assert_eq!(value.is_none(), expected.is_null(), "{context} row {i}");
        assert_eq!(vector.is_null(i), expected.is_null(), "{context} row {i}");
        assert!(
            vector.may_have_nulls() || value.is_some(),
            "{context} row {i}"
        );
        if let Some(value) = value {
            assert_eq!(value.upcast(meta), *expected, "{context} row {i}");
        }
        builder.try_append_option(value).unwrap();
    }
    let rebuilt = builder.try_finish().unwrap();
    if let Some(flat) = rebuilt.view::<T>() {
        assert_eq!(ConcreteFlatView::len(flat), rows.len(), "{context}");
    }
    assert_rows(&rebuilt.to_vector(), rows, context);
}

#[test]
fn typed_views_and_builders_agree_across_encodings() {
    for dt in types() {
        for len in [0, 1, 65] {
            for (shape, vector, rows) in shapes(&dt, len) {
                let context = format!("{dt} {shape} len {len}");
                match dt {
                    DataType::Boolean => check_view::<BooleanType>(&vector, &rows, &context),
                    DataType::Int8 => check_view::<Int8Type>(&vector, &rows, &context),
                    DataType::Int16 => check_view::<Int16Type>(&vector, &rows, &context),
                    DataType::Int32 => check_view::<Int32Type>(&vector, &rows, &context),
                    DataType::Int64 => check_view::<Int64Type>(&vector, &rows, &context),
                    DataType::UInt8 => check_view::<UInt8Type>(&vector, &rows, &context),
                    DataType::UInt16 => check_view::<UInt16Type>(&vector, &rows, &context),
                    DataType::UInt32 => check_view::<UInt32Type>(&vector, &rows, &context),
                    DataType::UInt64 => check_view::<UInt64Type>(&vector, &rows, &context),
                    DataType::Float32 => check_view::<Float32Type>(&vector, &rows, &context),
                    DataType::Float64 => check_view::<Float64Type>(&vector, &rows, &context),
                    DataType::Date32 => check_view::<Date32Type>(&vector, &rows, &context),
                    DataType::TimestampMicros => {
                        check_view::<TimestampMicrosType>(&vector, &rows, &context)
                    }
                    DataType::Decimal(..) => check_view::<Decimal128Type>(&vector, &rows, &context),
                    DataType::Utf8 => check_view::<Utf8Type>(&vector, &rows, &context),
                    DataType::Binary => check_view::<BinaryType>(&vector, &rows, &context),
                    DataType::Variant => check_view::<VariantType>(&vector, &rows, &context),
                    ref other => panic!("no view for {other}"),
                }
                // A view of another type must not borrow the buffers.
                if dt != DataType::Int32 {
                    assert!(vector.view::<Int32Type>().is_none(), "{context}");
                }
            }
        }
    }
}

#[test]
fn ranges_round_trip_bounds_and_reject_mismatched_scalars() {
    for dt in types() {
        let low = value(&dt, 2);
        let range = DataRange::from_scalar(&low);
        assert_eq!(range.data_type(), dt);
        assert!(!range.contains_null(), "{dt}");
        assert_eq!(
            range.to_min_max(),
            (Some(low.clone()), Some(low.clone()), false)
        );
        let null = DataRange::from_scalar(&ScalarValue::Null(dt.clone()));
        assert_eq!(null, DataRange::all_null(&dt));
        assert_eq!(null.data_type(), dt);
        assert!(null.contains_null());
        assert_eq!(null.to_min_max(), (None, None, true));
        assert_eq!(null.is_always_false_or_null(), dt == DataType::Boolean);
        assert!(DataRange::from_min_max(&dt, None, Some(&low), true).is_none());
        assert!(DataRange::from_min_max(&dt, Some(&low), None, true).is_none());
        let other = if dt == DataType::Int32 {
            ScalarValue::Int64(1)
        } else {
            ScalarValue::Int32(1)
        };
        assert!(DataRange::from_min_max(&dt, Some(&low), Some(&other), false).is_none());
    }
    let null = DataRange::all_null(&DataType::Null);
    assert_eq!(null.data_type(), DataType::Null);
    assert!(null.contains_null() && null.is_always_false_or_null());
    let only_false = DataRange::from_scalar(&ScalarValue::Boolean(false));
    assert!(only_false.is_always_false_or_null());
    assert!(!DataRange::from_scalar(&ScalarValue::Boolean(true)).is_always_false_or_null());
    let dt = DataType::Decimal(10, 2);
    let wrong_scale = ScalarValue::Decimal128(1, 10, 3);
    assert!(DataRange::from_min_max(&dt, Some(&wrong_scale), Some(&wrong_scale), false).is_none());
}

#[test]
fn builders_roll_back_to_every_length_across_payload_chunks() {
    // A 4 KiB chunk floor splits these values over several backing buffers.
    let rows: Vec<Option<String>> = (0..24)
        .map(|i| match i % 4 {
            0 => None,
            1 => Some("short".to_string()),
            _ => Some(format!("{i}-{}", "v".repeat(900 + i * 97))),
        })
        .collect();
    for keep in 0..=rows.len() {
        let mut utf8 = StringViewBuilder::with_capacity_and_bytes(4, 0);
        let mut binary = BinaryViewBuilder::with_capacity_and_bytes(4, 0);
        let mut variant = VariantVectorBuilder::with_capacity(4);
        let mut append = |row: &Option<String>,
                          utf8: &mut StringViewBuilder,
                          binary: &mut BinaryViewBuilder| match row {
            Some(text) => {
                utf8.try_append_str(text).unwrap();
                binary.try_append(text.as_bytes()).unwrap();
                let mut builder = goose_ir::VariantBuilder::new();
                builder.add_string(text).unwrap();
                variant.try_append_builder(&mut builder).unwrap();
            }
            None => {
                utf8.append_null();
                binary.append_null();
                variant.append_null();
            }
        };
        for row in &rows {
            append(row, &mut utf8, &mut binary);
        }
        utf8.truncate(keep + rows.len());
        utf8.truncate(keep);
        binary.truncate(keep);
        variant.truncate(keep);
        let tail = "w".repeat(5_000);
        utf8.try_append_str(&tail).unwrap();
        binary.try_append(tail.as_bytes()).unwrap();
        let mut builder = goose_ir::VariantBuilder::new();
        builder.add_string(&tail).unwrap();
        variant.try_append_builder(&mut builder).unwrap();

        let expected: Vec<Option<&str>> = rows[..keep]
            .iter()
            .map(Option::as_deref)
            .chain([Some(tail.as_str())])
            .collect();
        let utf8 = utf8.finish().to_vector();
        let binary = binary.finish().to_vector();
        let variant = variant.try_finish().unwrap().to_vector();
        for (i, text) in expected.iter().enumerate() {
            let context = format!("keep {keep} row {i}");
            match text {
                Some(text) => {
                    assert_eq!(
                        utf8.get_scalar(i),
                        ScalarValue::Utf8(text.to_string()),
                        "{context}"
                    );
                    assert_eq!(
                        binary.get_scalar(i),
                        ScalarValue::Binary(text.as_bytes().to_vec()),
                        "{context}"
                    );
                    let mut builder = goose_ir::VariantBuilder::new();
                    builder.add_string(text).unwrap();
                    let value = ScalarValue::Variant(builder.finish().unwrap());
                    assert_eq!(variant.get_scalar(i), value, "{context}");
                }
                None => {
                    assert!(utf8.is_null(i), "{context}");
                    assert!(binary.is_null(i), "{context}");
                    assert!(variant.is_null(i), "{context}");
                }
            }
        }
        assert_eq!(utf8.len(), keep + 1);
    }
}
