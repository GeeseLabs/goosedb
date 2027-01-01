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

mod advisory;
mod build;
mod filter;
mod lookup;
mod probe;
mod spill;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use fastant::Instant;
use goose_exec::error::ExecError;
use goose_exec::memory_pool::MemoryPool;
use goose_exec::memory_pool::MemoryReservation;
use goose_exec::metrics::OperatorMetrics;
use goose_exec::test_utils::ext::MemoryPoolTestExt;
use goose_exec::test_utils::operators::hash_join::lookup::Lookup;
use goose_exec::test_utils::operators::hash_join::*;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::Field;
use goose_ir::JoinType;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::col;
use goose_ir::lit;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::RowVector;
use goose_vector::Vector;

use crate::unit::operators::scalar_batch;

fn bounded_inner(
    batches: Vec<RowVector>,
    key: Expr,
    pool: &Arc<MemoryPool>,
) -> exn::Result<HashJoinTable, ExecError> {
    pooled(
        batches,
        &[key],
        JoinType::Inner,
        (None, 1),
        Some(pool),
        &[false],
    )
}

pub(super) fn table(
    batches: Vec<RowVector>,
    schema: Arc<Schema>,
    keys: &[Expr],
    join_type: JoinType,
) -> HashJoinTable {
    let metrics = OperatorMetrics::new_arc();
    HashJoinTable::build(batches, schema, keys, join_type, None, metrics).unwrap()
}

/// Builds without a collector charge; `columns` selects the retained build columns.
fn pooled(
    batches: Vec<RowVector>,
    keys: &[Expr],
    join_type: JoinType,
    (columns, drivers): (Option<&[usize]>, usize),
    pool: Option<&Arc<MemoryPool>>,
    null_safe: &[bool],
) -> exn::Result<HashJoinTable, ExecError> {
    let schema = batches[0].schema.clone();
    let metrics = OperatorMetrics::new_arc();
    let pool = pool.cloned();
    let fast_paths = goose_exec::FastPathSwitches::default();
    HashJoinTable::build_with_spec(
        batches,
        HashJoinBuildSpec {
            build_schema: schema,
            build_key_exprs: keys,
            join_type,
            right_output_indices: columns,
            metrics,
            drivers,
            memory_pool: pool,
            null_equals_null: null_safe,
            fast_paths: &fast_paths,
        },
        None,
    )
}

/// Builds while borrowing the charge of a caller that retains its input.
fn charged(
    batches: Vec<RowVector>,
    keys: &[Expr],
    join_type: JoinType,
    (columns, drivers): (Option<&[usize]>, usize),
    pool: &Arc<MemoryPool>,
    (reservation, retained): (&mut MemoryReservation, bool),
) -> exn::Result<HashJoinTable, ExecError> {
    let schema = batches[0].schema.clone();
    let charge = Some(InputCharge {
        reservation,
        retained,
    });
    let (metrics, pool) = (OperatorMetrics::new_arc(), Some(pool.clone()));
    let fast_paths = goose_exec::FastPathSwitches::default();
    HashJoinTable::build_with_spec(
        batches,
        HashJoinBuildSpec {
            build_schema: schema,
            build_key_exprs: keys,
            join_type,
            right_output_indices: columns,
            metrics,
            drivers,
            memory_pool: pool,
            null_equals_null: &[],
            fast_paths: &fast_paths,
        },
        charge,
    )
}

#[test]
fn build_cardinality_counts_only_sql_matching_keys() {
    use ScalarValue::Int64;
    let null = ScalarValue::Null(DataType::Int64);
    for duplicate in [false, true] {
        for null_safe in [false, true] {
            for sparse in [false, true] {
                let first = if sparse { i64::MIN } else { 1 };
                let keys = [
                    Int64(first),
                    Int64(2),
                    Int64(if duplicate { first } else { 3 }),
                    null.clone(),
                    null.clone(),
                ];
                let schema = Arc::new(Schema::from_fields([Field::nullable("k", DataType::Int64)]));
                for kind in [JoinType::Left, JoinType::LeftSemi] {
                    let ht = pooled(
                        vec![scalar_batch(schema.clone(), &[&keys])],
                        &[col("k")],
                        kind,
                        (None, 1),
                        None,
                        &[null_safe],
                    )
                    .unwrap();
                    assert_eq!(
                        ht.has_duplicate_keys,
                        duplicate || null_safe,
                        "{kind:?} sparse={sparse} null_safe={null_safe}"
                    );
                }
            }
        }
        for ty in [DataType::Int32, DataType::Int64, DataType::Utf8] {
            let payload = |x| match ty {
                DataType::Int32 => ScalarValue::Int32(x as i32),
                DataType::Int64 => Int64(x),
                _ => ScalarValue::Utf8(format!("a common prefix for {x}")),
            };
            let schema = Arc::new(Schema::from_fields([
                Field::new("k", DataType::Int64, false),
                Field::new("v", ty.clone(), false),
            ]));
            let a = [Int64(i64::MIN), Int64(i64::MAX), Int64(i64::MIN)];
            let b = [
                payload(i64::MAX),
                payload(i64::MIN),
                payload(if duplicate { i64::MAX } else { 7 }),
            ];
            let ht = table(
                vec![scalar_batch(schema.clone(), &[&a, &b])],
                schema,
                &[col("k"), col("v")],
                JoinType::Inner,
            );
            assert_eq!(ht.has_duplicate_keys, duplicate, "{ty:?}");
        }
    }
}

fn assert_oom<T>(result: exn::Result<T, ExecError>) {
    let code = result.err().expect("memory limit").code;
    assert_eq!(code, goose_ir::ErrorCode::MemoryLimitExceeded);
}

pub(super) fn ints(values: impl IntoIterator<Item = i64>) -> Vec<ScalarValue> {
    values.into_iter().map(ScalarValue::Int64).collect()
}

fn int_batch(schema: &Arc<Schema>, values: impl IntoIterator<Item = i64>) -> RowVector {
    scalar_batch(schema.clone(), &[&ints(values)])
}

fn const_batch(schema: &Arc<Schema>, value: ScalarValue, rows: usize) -> RowVector {
    let column = Vector::new_constant(value, rows);
    RowVector::new(schema.clone(), vec![column]).unwrap()
}

/// Every build row a lookup probe visits for `row`, in visit order.
fn hits(
    probe: &goose_exec::test_utils::operators::hash_join::lookup::Probe<'_>,
    row: usize,
) -> Vec<u32> {
    let mut hits = Vec::new();
    probe.visit(row, |hit| {
        hits.push(hit);
        true
    });
    hits
}

/// The first column of the rows a keyed probe emits, with the probe batch as output schema.
fn probe_values(table: &HashJoinTable, batch: &RowVector, key: &str) -> Vec<ScalarValue> {
    let spec = ProbeSpec {
        probe_keys: &[col(key)],
        residual_filter: None,
        output_schema: &batch.schema,
        output_projection: None,
        batch_size: 4096,
    };
    let mut values = Vec::new();
    table
        .probe_with_scratch(batch, &spec, &mut JoinProbeScratch::default(), |out| {
            values.extend(out.active_indices().map(|r| out.column(0).get_scalar(r)));
            Ok(())
        })
        .unwrap();
    values
}

pub(super) fn catalog<const N: usize>(
    tables: [(&str, &Schema, Vec<RowVector>); N],
) -> std::collections::HashMap<String, Arc<dyn goose_vector::TableSource>> {
    let source = |name: &str, schema: &Schema, batches| {
        let table = goose_vector::MemoryTableSource::new(name, schema.clone(), batches);
        Arc::new(table) as Arc<dyn goose_vector::TableSource>
    };
    (tables.into_iter())
        .map(|(name, schema, batches)| (name.to_owned(), source(name, schema, batches)))
        .collect()
}

pub(super) fn scan(name: &str, schema: &Schema) -> Box<goose_exec::planner::PhysicalPlan> {
    Box::new(goose_exec::planner::PhysicalPlan::Scan {
        spec: goose_ir::TableScanSpec::new(name, schema.clone()),
    })
}

/// Runs `check` on a host with the given cgroup memory limit and no query pool.
fn with_cgroup_limit(limit: Option<usize>, check: impl FnOnce()) {
    let host = goose_ir::GlobalContext::isolated()
        .cgroup_memory_limit_bytes(limit)
        .build();
    let _guard = host.enter();
    check();
}

#[test]
fn computed_keys_admit_decoded_concat_and_share_input_slabs() {
    use goose_ir::ScalarFunc;
    use goose_ir::scalar_fn;

    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let batches = ["a", "b"].map(|c| {
        let json = format!(r#""{}""#, c.repeat(128 << 10));
        RowVector::new(
            schema.clone(),
            vec![Vector::new_constant(ScalarValue::Utf8(json), 4096)],
        )
        .unwrap()
    });
    let pool = MemoryPool::new(8 << 20);
    let key = scalar_fn(ScalarFunc::ParseJson, vec![col("s")]);
    assert_oom(bounded_inner(Vec::from(batches), key, &pool));
    assert_eq!(pool.reserved_bytes(), 0);

    let pool = MemoryPool::new(1536 << 10);
    let batch = scalar_batch(schema, &[&[ScalarValue::Utf8("a".repeat(1 << 20))]]);
    let key = scalar_fn(ScalarFunc::NullIf, vec![col("s"), lit("")]);
    let table = bounded_inner(vec![batch.clone()], key.clone(), &pool).unwrap();
    assert!(table.retained_bytes() >= 1 << 20);
    drop(table);
    let mut loan = MemoryReservation::new(Some(pool.clone()), "Grace input");
    loan.try_grow(goose_exec::test_utils::memory_pool::estimate_batches_bytes(
        std::slice::from_ref(&batch),
    ))
    .unwrap();
    let existence = (Some(&[][..]), 1);
    let table = charged(
        vec![batch],
        &[key],
        JoinType::LeftSemi,
        existence,
        &pool,
        (&mut loan, true),
    )
    .unwrap();
    assert!(table.retained_bytes() >= 1 << 20);
    drop(table);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn constant_keys_admit_flat_descriptors_before_probe_and_build() {
    let schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let batch = |n| const_batch(&schema, ScalarValue::Utf8("x".into()), n);
    let pool = MemoryPool::new(1 << 20);
    let table = bounded_inner(vec![batch(1)], col("s"), &pool).unwrap();
    let output = Arc::new(schema.merge(&schema));
    for residual in [None, Some(lit(true))] {
        assert_oom(table.probe(
            &batch(262144),
            &[col("s")],
            residual.as_ref(),
            &output,
            None,
        ));
    }
    drop(table);
    assert_oom(bounded_inner(vec![batch(262144)], col("s"), &pool));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn grace_fallback_keeps_dictionary_pinned_after_key_flattening() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let rows = 16384;
    let dict = Vector::Dictionary(goose_vector::DictionaryVector {
        indices: goose_vector::AlignedBuffer::new_filled(0, rows),
        values: Arc::new(FlatVector::Int64 {
            values: goose_vector::AlignedBuffer::new_filled(7, 131072),
            nulls: None,
        }),
        nulls: None,
    });
    let batch = RowVector::new(schema.clone(), vec![dict]).unwrap();
    let input =
        goose_exec::test_utils::memory_pool::estimate_batches_bytes(std::slice::from_ref(&batch));
    // Enough for flattening, but not for the duplicate links as well.
    let pool = MemoryPool::new(input + rows * 8 + 32768);
    let mut loan = MemoryReservation::new(Some(pool.clone()), "Grace input");
    loan.try_grow(input).unwrap();
    let key = [Expr::Try(Box::new(col("k")))];
    let charge = (&mut loan, true);
    assert_oom(charged(
        vec![batch],
        &key,
        JoinType::Inner,
        (Some(&[]), 1),
        &pool,
        charge,
    ));
    assert_eq!(loan.bytes(), input);
    drop(loan);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn bare_column_probe_succeeds_with_zero_pool_headroom() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = int_batch(&schema, [7]);
    let pool = MemoryPool::new(1 << 20);
    let table = bounded_inner(vec![batch.clone()], col("k"), &pool).unwrap();
    let probe = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("s", DataType::Utf8, false),
    ]));
    let out_schema = Arc::new(probe.merge(&schema));
    let fragmented = Vector::Flat(FlatVector::Utf8 {
        views: goose_vector::AlignedBuffer::new_filled(goose_vector::StringView::default(), 1),
        buffers: Arc::new(
            (0..65536)
                .map(|_| goose_vector::StringBuffer::from(vec![0; 16]))
                .collect(),
        ),
        nulls: None,
        is_ascii: true,
    });
    {
        let _scope = pool.enter_eval_memory_scope();
        let err = goose_exec::test_utils::operators::hash_join::build::retained_key_bytes(
            &batch,
            std::slice::from_ref(&fragmented),
        )
        .unwrap_err();
        assert_eq!(err.code, goose_ir::ErrorCode::MemoryLimitExceeded);
    }
    let batch = RowVector::new(probe, vec![batch.columns[0].clone(), fragmented]).unwrap();
    // Exercise the cold fallback and a primed cache with no headroom.
    for prime in [false, true] {
        if prime {
            let first = table
                .probe(&batch, &[col("k")], None, &out_schema, None)
                .unwrap();
            assert_eq!(first.iter().map(|b| b.num_rows).sum::<usize>(), 1);
        }
        let mut peer = MemoryReservation::new(Some(pool.clone()), "Peer");
        peer.try_grow(pool.available_bytes()).unwrap();
        assert_eq!(pool.available_bytes(), 0);
        let output = table
            .probe(&batch, &[col("k")], None, &out_schema, None)
            .unwrap();
        assert_eq!(output.iter().map(|b| b.num_rows).sum::<usize>(), 1);
    }
    drop(table);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn probe_callbacks_run_outside_key_and_residual_scopes() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = |rows| const_batch(&schema, ScalarValue::Int64(7), rows);
    let pool = MemoryPool::new(1 << 20);
    let table = bounded_inner(vec![batch(1000)], col("k"), &pool).unwrap();
    let filter = lit(true);
    for residual_filter in [None, Some(&filter)] {
        let spec = ProbeSpec {
            probe_keys: &[col("k")],
            residual_filter,
            output_schema: &Arc::new(schema.merge(&schema)),
            output_projection: None,
            batch_size: 1,
        };
        let mut rows = 0;
        table
            .probe_with_scratch(&batch(1), &spec, &mut JoinProbeScratch::default(), |out| {
                assert!(!goose_vector::eval_memory::is_active());
                goose_vector::eval_memory::try_reserve_eval_bytes(4096)
                    .map_err(ExecError::from_vector)?;
                rows += out.num_rows;
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, 1000);
    }
}

#[test]
fn computed_probe_uses_query_headroom_and_optional_filter_can_decline() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let one = scalar_batch(schema.clone(), &[&[ScalarValue::Int64(1)]]);
    let pool = MemoryPool::new(1 << 20);
    let child = pool.child(100 << 10);
    let mut table = bounded_inner(vec![one], col("k"), &child).unwrap();
    table.set_probe_pool(Some(&pool));
    let key = goose_ir::binary(col("k"), goose_ir::BinaryOp::Add, lit(1_i64));
    let batch = |n| scalar_batch(schema.clone(), &[&vec![ScalarValue::Int64(0); n]]);
    let out = table
        .probe(
            &batch(16384),
            std::slice::from_ref(&key),
            None,
            &Arc::new(schema.merge(&schema)),
            None,
        )
        .unwrap()
        .unwrap();
    assert_eq!(out.num_rows, 16384);
    drop(table);
    let mut input = MemoryReservation::new(Some(pool.clone()), "input");
    input.try_grow(640 << 10).unwrap();
    let batches: Vec<_> = (0..40).map(|_| batch(2048)).collect();
    let mut charge = MemoryReservation::new(Some(pool.clone()), "filter");
    let rf = HashJoinTable::try_build_reserved_exact_rf(
        &batches,
        &key,
        JoinType::LeftSemi,
        ExactRfTarget {
            probe_col_name: "p",
            probe_col_type: &DataType::Int64,
            estimated_selectivity: 0.1,
        },
        &OperatorMetrics::new_arc(),
        &mut charge,
    )
    .unwrap();
    assert!(rf.is_none());
    assert_eq!(pool.reserved_bytes(), input.bytes());
}

#[test]
fn direct_index_budget_tracks_headroom() {
    let mib = 1024 * 1024;
    let pool = MemoryPool::new(1024 * mib);
    assert_eq!(direct_memory_budget_from_pool(Some(&pool)), 512 * mib);
    let mut other = MemoryReservation::new(Some(pool.clone()), "other join");
    other.try_grow(896 * mib).unwrap();
    assert_eq!(direct_memory_budget_from_pool(Some(&pool)), 64 * mib);
    with_cgroup_limit(None, || {
        for unbounded in [None, Some(MemoryPool::new(usize::MAX))] {
            let budget = direct_memory_budget_from_pool(unbounded.as_ref());
            assert_eq!(
                budget,
                goose_exec::test_utils::operators::hash_join::lookup::DEFAULT_MAX_DIRECT_BYTES
            );
        }
    });
    for (limit, budget) in [(1024 * mib, 64 * mib), (16 * 1024 * mib, 512 * mib)] {
        with_cgroup_limit(Some(limit), || {
            assert_eq!(direct_memory_budget_from_pool(None), budget);
        });
    }
}

fn assert_unmatched_probe_rows(rows: &[ScalarValue]) {
    assert_eq!(rows.len(), 3);
    assert!(rows.contains(&ScalarValue::Float64(2.5)));
    assert!(rows.contains(&ScalarValue::Null(DataType::Float64)));
    assert!(rows.contains(&ScalarValue::Float64(5.0)));
}

#[test]
fn duplicate_build_keys_share_a_distinct_sized_filter_budget() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int64, false),
        Field::new("b", DataType::Utf8, false),
    ]));
    let n = 16_384;
    let ints = (0..n)
        .map(|i| ScalarValue::Int64((i % 3) as i64 * 1_000_000))
        .collect::<Vec<_>>();
    let strings = (0..n)
        .map(|i| ScalarValue::Utf8(format!("s{}", i % 3)))
        .collect::<Vec<_>>();
    let batch = scalar_batch(schema.clone(), &[&ints, &strings]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let keys = [col("a"), col("b")];
    let mut ht = pooled(
        vec![batch],
        &keys,
        JoinType::Inner,
        (None, 4),
        Some(&pool),
        &[],
    )
    .unwrap();
    let base = pool.reserved_bytes();
    let a = ht
        .build_runtime_filter_at(0, "a", &DataType::Int64, 0.1)
        .unwrap();
    let b = ht
        .build_runtime_filter_at(1, "b", &DataType::Utf8, 0.1)
        .unwrap();
    assert_eq!(a.allocated_bytes(), 512);
    assert_eq!(b.allocated_bytes(), 516);
    assert_eq!(
        pool.reserved_bytes() - base,
        a.allocated_bytes() + b.allocated_bytes()
    );
    ht.rf_memory_budget = a.allocated_bytes() + b.allocated_bytes();
    assert!(
        ht.build_runtime_filter_at(0, "a", &DataType::Int64, 1.0)
            .is_none()
    );
    let range = ht
        .build_runtime_filter_at(0, "a", &DataType::Int64, 0.5)
        .unwrap();
    assert_eq!(range.allocated_bytes(), 0);
    drop((ht, a, b));
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn sparse_integer_membership_reserves_exact_storage_and_falls_back_with_less_room() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let min = i64::MIN;
    let mut keys = (0..1200i64)
        .map(|i| ScalarValue::Int64(min + i * 256))
        .collect::<Vec<_>>();
    keys.push(ScalarValue::Null(DataType::Int64));
    keys.push(ScalarValue::Int64(min));
    let batch = scalar_batch(schema.clone(), &[&keys]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let make_table = || {
        let batches = vec![batch.clone()];
        pooled(
            batches,
            &[col("k")],
            JoinType::Inner,
            (None, 2),
            Some(&pool),
            &[],
        )
        .unwrap()
    };
    let mut table = make_table();
    table.rf_memory_budget = 16 * 1024;
    let initial = pool.reserved_bytes();
    let rf = table
        .build_runtime_filter("probe", &DataType::Int64, 0.01)
        .unwrap();
    assert!(rf.is_exact());
    assert_eq!(pool.reserved_bytes() - initial, rf.allocated_bytes());
    let probes = [
        Some(min),
        Some(min + 1),
        Some(min + 63),
        Some(min + 64),
        Some(min + 255),
        Some(min + 256),
        Some(min + 1199 * 256),
        Some(i64::MAX),
        None,
    ]
    .map(|v| v.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
    let probes = Vector::from_scalars(&DataType::Int64, &probes).unwrap();
    assert_eq!(rf.eval_on_vector(&probes, None).to_indices(), [0, 5, 6]);
    drop((rf, table));
    assert_eq!(pool.reserved_bytes(), 0);
    let mut table = make_table();
    table.rf_memory_budget = 4096;
    let fallback = table
        .build_runtime_filter("probe", &DataType::Int64, 0.01)
        .unwrap();
    assert!(!fallback.is_exact());
    assert!(fallback.allocated_bytes() <= table.rf_memory_budget);
    let nonnull = fallback
        .eval_on_vector(&batch.columns[0], None)
        .to_indices();
    assert_eq!(nonnull.len(), keys.len() - 1);
    assert!(!nonnull.contains(&1200));
}

#[test]
fn sparse_row_group_keys_share_the_filter_reservation_and_degrade_to_bloom() {
    let dt = DataType::Int64;
    let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
    let mut values: Vec<_> = (0..150)
        .map(|v| ScalarValue::Int64(v * 1_000_000))
        .collect();
    values.extend([ScalarValue::Int64(0), ScalarValue::Null(dt.clone())]);
    let batch = scalar_batch(schema.clone(), &[&values]);
    let pool = MemoryPool::new(4 * 1024 * 1024);
    let bloom = goose_vector::BloomFilter::estimated_bytes(150);
    let sidecar = values.len() * size_of::<i64>();
    for (budget, admitted) in [(bloom + sidecar, true), (bloom + sidecar - 1, false)] {
        let batches = vec![batch.clone()];
        let mut table = pooled(
            batches,
            &[col("k")],
            JoinType::Inner,
            (None, 1),
            Some(&pool),
            &[],
        )
        .unwrap();
        table.rf_memory_budget = budget;
        let initial = pool.reserved_bytes();
        let filter = table.build_runtime_filter("probe", &dt, 0.01).unwrap();
        assert_eq!(
            filter.sorted_integer_keys(&dt).map(<[_]>::len),
            admitted.then_some(150)
        );
        assert_eq!(
            filter.allocated_bytes(),
            if admitted { bloom + sidecar } else { bloom }
        );
        assert_eq!(pool.reserved_bytes() - initial, filter.allocated_bytes());
        drop((filter, table));
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn selective_integer_filter_keeps_all_build_keys_at_half_capacity() {
    let dt = DataType::Int64;
    let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
    let mut values: Vec<_> = (0..1800)
        .map(|i| ScalarValue::Int64(i * 1_000_003))
        .collect();
    values.extend([ScalarValue::Int64(0), ScalarValue::Null(dt.clone())]);
    let batch = scalar_batch(schema.clone(), &[&values]);
    for (budget, expected_bytes) in [(2048, 2048), (2047, 0)] {
        let pool = MemoryPool::new(4 << 20);
        let batches = vec![batch.clone()];
        let mut table = pooled(
            batches,
            &[col("k")],
            JoinType::Inner,
            (None, 1),
            Some(&pool),
            &[],
        )
        .unwrap();
        table.rf_memory_budget = budget;
        let initial = pool.reserved_bytes();
        let filter = table.build_runtime_filter("probe", &dt, 0.1).unwrap();
        assert_eq!(filter.allocated_bytes(), expected_bytes);
        assert_eq!(pool.reserved_bytes() - initial, expected_bytes);
        let selected = filter.eval_on_vector(&batch.columns[0], None).to_indices();
        assert_eq!(selected, (0..(values.len() - 1) as u32).collect::<Vec<_>>());
        if expected_bytes > 0 {
            let probes: Vec<_> = (0..1800)
                .map(|i| ScalarValue::Int64(i * 1_000_003 + 1))
                .collect();
            let probes = Vector::from_scalars(&dt, &probes).unwrap();
            assert!(filter.eval_on_vector(&probes, None).to_indices().len() < 180);
        }
    }
}

#[test]
fn dense_unfiltered_keys_skip_large_membership_filter_when_bloom_cannot_fit() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys: Vec<i64> = (0..=524_288).collect();
    let column = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from(keys),
        nulls: None,
    });
    let batch = RowVector::new(schema.clone(), vec![column]).unwrap();
    let mut table = table(vec![batch], schema, &[col("k")], JoinType::Inner);
    table.rf_memory_budget = 128 * 1024;
    assert!(
        table
            .build_runtime_filter_at(0, "k", &DataType::Int64, 0.90)
            .is_none()
    );
    assert_eq!(table.rf_reservation.lock().bytes(), 0);
    let filtered = table
        .build_runtime_filter_at(0, "k", &DataType::Int64, 0.5)
        .unwrap();
    assert!(filtered.is_exact());
    assert!(filtered.allocated_bytes() > 64 * 1024);
}

#[test]
fn typed_exact_filters_guard_build_duplicates_scales_and_selected_rows() {
    for ty in [DataType::Decimal(7, 2), DataType::TimestampMicros] {
        let val = |x: i64| match ty {
            DataType::Decimal(p, s) => ScalarValue::Decimal128(x.into(), p, s),
            _ => ScalarValue::TimestampMicros(x),
        };
        let vals = [val(-2), val(-2), ScalarValue::Null(ty.clone()), val(5)];
        let schema = Arc::new(Schema::new(vec![Field::new("key", ty.clone(), true)]));
        let batch = scalar_batch(schema, &[&vals]);
        let build = |b, kind, target| {
            HashJoinTable::try_build_exact_rf_only(
                &[b],
                &col("key"),
                kind,
                "probe",
                target,
                0.2,
                &OperatorMetrics::new_arc(),
            )
            .unwrap()
        };
        assert!(build(batch.clone(), JoinType::Inner, &ty).is_none());
        let selected = batch.take(&[1, 2, 3]);
        for (b, kind) in [
            (batch.clone(), JoinType::LeftSemi),
            (selected, JoinType::Inner),
        ] {
            let rf = build(b, kind, &ty).unwrap();
            let mut probes = vals.to_vec();
            probes.push(val(-1));
            assert_eq!(
                rf.eval_on_vector(&Vector::from_scalars(&ty, &probes).unwrap(), None)
                    .to_indices(),
                [0, 1, 3]
            );
        }
        assert!(build(batch, JoinType::LeftSemi, &DataType::Decimal(7, 3)).is_none());
    }
    let ty = DataType::Decimal(25, 2);
    let vals = [
        ScalarValue::Decimal128(1, 25, 2),
        ScalarValue::Decimal128(10i128.pow(20), 25, 2),
    ];
    let keys = Vector::from_scalars(&ty, &vals).unwrap().to_flat();
    assert!(
        goose_vector::RuntimeFilter::from_key_vectors("d", &ty, std::slice::from_ref(&keys))
            .is_none()
    );
    let rf = goose_vector::RuntimeFilter::from_key_vectors("d", &DataType::Decimal(7, 2), &[keys])
        .unwrap();
    assert_eq!(
        rf.to_zone_map_expr(),
        col("d").eq(lit(ScalarValue::Decimal128(1, 7, 2)))
    );
}

#[test]
fn mixed_numeric_probe_keeps_build_row_ids_and_join_semantics() {
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("build_key", DataType::Int64, true),
        Field::new("payload", DataType::Int64, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![Field::new(
        "probe_key",
        DataType::Float64,
        true,
    )]));
    let probe = [Some(2.0), Some(2.5), None, Some(5.0)]
        .map(|v| v.map_or(ScalarValue::Null(DataType::Float64), ScalarValue::Float64));
    let probe = scalar_batch(Arc::clone(&probe_schema), &[&probe]);
    let build_key = [col("build_key")];
    let probe_key = [col("probe_key")];
    let residual = lit(ScalarValue::Boolean(true));

    for high_key in [3, i64::MAX] {
        let mut keys = ints([0, 2, 2, high_key]);
        keys[0] = ScalarValue::Null(DataType::Int64);
        let build = scalar_batch(Arc::clone(&build_schema), &[&keys, &ints(10..14)]);

        for join_type in [
            JoinType::Inner,
            JoinType::Left,
            JoinType::Right,
            JoinType::Full,
            JoinType::LeftSemi,
            JoinType::LeftAnti,
        ] {
            let table = table(
                vec![build.clone()],
                build_schema.clone(),
                &build_key,
                join_type,
            );
            let output = if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                Arc::clone(&probe_schema)
            } else {
                Arc::new(probe_schema.merge(&build_schema))
            };
            for residual in [None, Some(&residual)] {
                let rows = table
                    .probe(&probe, &probe_key, residual, &output, None)
                    .unwrap()
                    .unwrap();
                if matches!(join_type, JoinType::LeftSemi | JoinType::LeftAnti) {
                    assert!(rows.selection.is_some());
                }
                let rows = rows.compact();
                match join_type {
                    JoinType::Inner | JoinType::Right | JoinType::Left | JoinType::Full => {
                        let mut matched = Vec::new();
                        let mut unmatched = Vec::new();
                        for row in 0..rows.num_rows {
                            if let ScalarValue::Int64(payload) = rows.column(2).get_scalar(row) {
                                assert_eq!(
                                    rows.column(0).get_scalar(row),
                                    ScalarValue::Float64(2.0)
                                );
                                matched.push(payload);
                            } else {
                                unmatched.push(rows.column(0).get_scalar(row));
                            }
                        }
                        matched.sort_unstable();
                        assert_eq!(matched, [11, 12]);
                        if matches!(join_type, JoinType::Left | JoinType::Full) {
                            assert_unmatched_probe_rows(&unmatched);
                        } else {
                            assert!(unmatched.is_empty());
                        }
                    }
                    JoinType::LeftSemi => {
                        assert_eq!(rows.num_rows, 1);
                        assert_eq!(rows.column(0).get_scalar(0), ScalarValue::Float64(2.0));
                    }
                    JoinType::LeftAnti => {
                        let vals: Vec<_> = (0..rows.num_rows)
                            .map(|r| rows.column(0).get_scalar(r))
                            .collect();
                        assert_unmatched_probe_rows(&vals);
                    }
                    _ => unreachable!(),
                }
            }
            if matches!(join_type, JoinType::Right | JoinType::Full) {
                let matched: Vec<_> = table
                    .matched_build
                    .iter()
                    .map(|v| v.load(std::sync::atomic::Ordering::Relaxed))
                    .collect();
                assert_eq!(matched, [false, true, true, false]);
            }
        }
    }
}

#[test]
fn parallel_hash_join_build_direct_hashed_duplicates_and_exact_rf() {
    use goose_ir::Field;
    use goose_ir::col;
    use goose_vector::AlignedBuffer;
    use goose_vector::StringViewBuilder;

    let n: usize = 131_072 + 12_345;
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
    let out_schema = Arc::new(probe_schema.merge(&build_schema));

    // Build 4 multi-batch inputs with inline StringViews (<= 12 bytes) to trigger parallel
    // concat + build
    let make_batches = |key_fn: &dyn Fn(usize) -> i64, mixed_strings: bool| -> Vec<RowVector> {
        let chunk = n.div_ceil(4);
        (0..4)
            .map(|c| {
                let start = c * chunk;
                let end = (start + chunk).min(n);
                let len = end - start;
                let keys: Vec<i64> = (start..end).map(key_fn).collect();
                let mut sb = StringViewBuilder::with_capacity(len);
                for i in start..end {
                    if mixed_strings && i % 2 == 0 {
                        sb.append_str(&format!("out-of-line row {i:08}"));
                    } else {
                        sb.append_str(&format!("T#{}", i % 97));
                    }
                }
                RowVector::new_with_rows(
                    Arc::clone(&build_schema),
                    vec![
                        Vector::Flat(FlatVector::Int64 {
                            values: AlignedBuffer::from(keys),
                            nulls: None,
                        }),
                        Vector::Flat(sb.finish()),
                    ],
                    len,
                )
                .unwrap()
            })
            .collect()
    };

    let exact_rf = |batches: &[RowVector], join_type| {
        let metrics = OperatorMetrics::new_arc();
        let int64 = &DataType::Int64;
        HashJoinTable::try_build_exact_rf_only(
            batches,
            &col("k"),
            join_type,
            "pk",
            int64,
            0.5,
            &metrics,
        )
        .unwrap()
    };
    let build = |batches| table(batches, build_schema.clone(), &[col("k")], JoinType::Inner);
    let probe = |keys: Vec<i64>| {
        let rows = keys.len();
        let keys = Vector::Flat(FlatVector::Int64 {
            values: AlignedBuffer::from(keys),
            nulls: None,
        });
        RowVector::new_with_rows(probe_schema.clone(), vec![keys], rows).unwrap()
    };

    // 1. Dense unique keys (span = 2*n <= 4*n -> parallel DirectInt unique + parallel exact RF)
    let dense_batches = make_batches(&|i| (i as i64) * 2 + 1, false);
    let rf_only = exact_rf(&dense_batches, JoinType::Inner)
        .expect("unique dense keys should produce parallel exact RF");
    assert!(rf_only.is_exact());

    let ht_direct = build(dense_batches);
    assert!(ht_direct.index.as_ref().unwrap().is_unique_direct());
    let rf_direct = ht_direct
        .build_runtime_filter("pk", &DataType::Int64, 0.5)
        .expect("parallel DirectInt exact RF");
    assert!(rf_direct.is_exact());

    let probe_keys = vec![1i64, 2, 3, (n as i64 - 1) * 2 + 1, (n as i64) * 2 + 5];
    let res = ht_direct
        .probe(&probe(probe_keys), &[col("pk")], None, &out_schema, None)
        .unwrap()
        .unwrap();
    assert_eq!(res.num_rows, 3);
    assert_eq!(res.column(0).get_scalar(0), ScalarValue::Int64(1));
    assert_eq!(res.column(2).get_scalar(0), ScalarValue::Utf8("T#0".into()));

    // 2. Dense keys with duplicates -> parallel DirectInt fallback to chained `next` and
    //    `try_build_exact_rf_only` returns None for Inner, Some for LeftSemi!
    let dup_batches = make_batches(&|i| (i / 2) as i64 + 10, false);
    assert!(exact_rf(&dup_batches, JoinType::Inner).is_none());
    assert!(exact_rf(&dup_batches, JoinType::LeftSemi).is_some());

    let ht_dup = build(dup_batches);
    assert!(
        ht_dup.index.as_ref().unwrap().is_direct_int()
            && !ht_dup.index.as_ref().unwrap().is_unique_direct()
    );
    let res_dup = ht_dup
        .probe(
            &probe(vec![10, 15, 999_999_999]),
            &[col("pk")],
            None,
            &out_schema,
            None,
        )
        .unwrap()
        .unwrap();
    assert_eq!(res_dup.num_rows, 4);

    // 3. Wide and duplicated keys use the parallel hashed chains. Mixed string
    // widths require preserving distinct backing buffers across build batches.
    let sparse_key = |i| ((i / 2) as i64) * 1_000 + 7;
    let ht_hashed = build(make_batches(&sparse_key, true));
    assert!(!ht_hashed.index.as_ref().unwrap().is_direct_int());
    let probe_sparse = probe(vec![7, 1007, 1008, sparse_key(n - 1)]);
    let res_sparse = ht_hashed
        .probe(&probe_sparse, &[col("pk")], None, &out_schema, None)
        .unwrap()
        .unwrap();
    let actual: std::collections::BTreeSet<_> = (0..res_sparse.num_rows)
        .map(|row| res_sparse.column(2).get_scalar(row))
        .collect();
    let expected = [
        ScalarValue::Utf8("out-of-line row 00000000".into()),
        ScalarValue::Utf8("T#1".into()),
        ScalarValue::Utf8("out-of-line row 00000002".into()),
        ScalarValue::Utf8("T#3".into()),
        ScalarValue::Utf8(format!("out-of-line row {:08}", n - 1)),
    ]
    .into_iter()
    .collect();
    assert_eq!(res_sparse.num_rows, 5);
    assert_eq!(actual, expected);
}

#[test]
fn parallel_exact_filter_respects_selections_nulls_and_span_boundary() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let min = i64::MIN;
    let max_small = min + 32 * 1024 * 8 - 1;
    let batch_with_key = |key| {
        let n = 65_537;
        let mut keys = vec![ScalarValue::Null(DataType::Int64); n];
        keys[0] = ScalarValue::Int64(key);
        keys[n - 1] = ScalarValue::Int64(i64::MAX);
        let batch = scalar_batch(Arc::clone(&schema), &[&keys]);
        let mut selected = MutableBitmap::new_all_set(n);
        selected.set_val(n - 1, false);
        batch.with_selection(goose_vector::SelectivityVector::from_bitmap(
            selected.freeze(),
        ))
    };
    let make_rf = |hi| {
        HashJoinTable::try_build_exact_rf_only(
            &[batch_with_key(min), batch_with_key(hi)],
            &col("k"),
            JoinType::Inner,
            "pk",
            &DataType::Int64,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
    };
    let filter = make_rf(max_small).unwrap();
    assert!(filter.is_exact());
    let mut probes = ints([min, min + 1, max_small, i64::MAX]);
    probes.push(ScalarValue::Null(DataType::Int64));
    let probes = Vector::from_scalars(&DataType::Int64, &probes).unwrap();
    assert_eq!(filter.eval_on_vector(&probes, None).to_indices(), [0, 2]);
    // Sparse 2-key spans above the cache-sized allowance
    // must decline exact bitset allocation to prevent adversarial 4 MiB blowup.
    assert!(make_rf(max_small + 1).is_none());
    assert!(make_rf(min + goose_vector::EXACT_BITSET_MAX_SPAN as i64).is_none());
}

#[test]
fn exact_elision_can_replace_a_larger_hash_lookup() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let keys: Vec<_> = (0..8193).map(|k| ScalarValue::Int64(k * 128)).collect();
    let batch = scalar_batch(schema, &[&keys]);
    let filter = HashJoinTable::try_build_exact_rf_only(
        &[batch],
        &col("k"),
        JoinType::Inner,
        "pk",
        &DataType::Int64,
        0.1,
        &OperatorMetrics::new_arc(),
    )
    .unwrap()
    .unwrap();
    assert!(filter.is_exact());
    assert_eq!(filter.allocated_bytes(), 131_080);
    let probe = Vector::from_scalars(&DataType::Int64, &ints([128, 129, 8192 * 128])).unwrap();
    assert_eq!(filter.eval_on_vector(&probe, None).to_indices(), [0, 2]);
}

#[test]
fn exact_elision_counts_packed_integer_storage_but_stays_within_lookup_cost() {
    // 8192 rows use 64 KiB of buckets, 32 KiB of links and 64 KiB of packed keys.
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let make = |last: i64| {
        let mut keys: Vec<_> = (0..8191).map(|i| ScalarValue::Int64(i * 160)).collect();
        keys.push(ScalarValue::Int64(last));
        HashJoinTable::try_build_exact_rf_only(
            &[scalar_batch(Arc::clone(&schema), &[&keys])],
            &col("k"),
            JoinType::Inner,
            "pk",
            &DataType::Int64,
            0.1,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
    };
    let bits = 160 * 1024 * 8;
    let filter = make(bits - 1).unwrap();
    assert_eq!(filter.allocated_bytes(), 160 * 1024);
    assert!(make(bits).is_none());
    assert!(make(0).is_none(), "duplicate keys must retain the join");
}

#[test]
fn exact_join_elision_respects_the_query_filter_budget() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, false)]));
    // 600,000 populated 64-bit words span more than the default 4 MiB bitset.
    let keys = (0..600_000)
        .map(|i| i * 64 - 20_000_000)
        .collect::<Vec<i32>>();
    let column = Vector::Flat(FlatVector::Int32 {
        values: goose_vector::AlignedBuffer::from(keys),
        nulls: None,
    });
    let batch = RowVector::new(schema, vec![column]).unwrap();
    for (mib, admitted) in [(64, false), (256, true)] {
        let pool = MemoryPool::new(mib * 1024 * 1024);
        let mut charge = MemoryReservation::new(Some(pool.clone()), "RuntimeFilter");
        let filter = HashJoinTable::try_build_reserved_exact_rf(
            std::slice::from_ref(&batch),
            &col("k"),
            JoinType::LeftSemi,
            ExactRfTarget {
                probe_col_name: "pk",
                probe_col_type: &DataType::Int32,
                estimated_selectivity: 0.5,
            },
            &OperatorMetrics::new_arc(),
            &mut charge,
        )
        .unwrap();
        assert_eq!(filter.is_some(), admitted);
        if let Some(filter) = filter {
            assert_eq!(charge.bytes(), 600_000 * 8);
            assert_eq!(pool.reserved_bytes(), filter.allocated_bytes());
            let probes = [Some(-20_000_000), Some(-19_999_999), Some(18_399_936), None]
                .map(|v| v.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32));
            let probes = Vector::from_scalars(&DataType::Int32, &probes).unwrap();
            assert_eq!(filter.eval_on_vector(&probes, None).to_indices(), [0, 2]);
        } else {
            assert_eq!(charge.bytes(), 0);
        }
        drop(charge);
        assert_eq!(pool.reserved_bytes(), 0);
    }
}

#[test]
fn sparse_adversarial_keys_avoid_direct_int_and_giant_bitset() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = int_batch(&schema, [0, 262_144]);
    let ht = table(vec![batch], schema, &[col("k")], JoinType::Inner);
    assert!(
        !ht.index.as_ref().unwrap().is_direct_int(),
        "2 adversarial keys spanning 262_144 must use hashed lookup, not direct slots"
    );
    // Runtime filter for 2 keys spanning 262_144 must fall back to Bloom (not exact bitset).
    let rf = ht
        .build_runtime_filter("pk", &DataType::Int64, 0.01)
        .unwrap();
    assert!(!rf.is_exact());
}

#[test]
fn negative_keys_with_nulls_use_direct_lookup_and_probe_chunks_skewed_and_cross_joins() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let mut neg_keys = ints([0, -50, -10, 5]);
    neg_keys[0] = ScalarValue::Null(DataType::Int64);
    let neg_build = scalar_batch(Arc::clone(&schema), &[&neg_keys]);
    let neg_ht = table(
        vec![neg_build],
        schema.clone(),
        &[col("k")],
        JoinType::Inner,
    );
    assert!(
        neg_ht.index.as_ref().unwrap().is_direct_int(),
        "negative keys with NULLs and small span must use direct-array lookup"
    );

    // Skewed inner join: 200 build rows with key 7 x 60 probe rows with key 7 = 12,000 rows,
    // emitted in <= 4,096-row chunks.
    let build_skew = const_batch(&schema, ScalarValue::Int64(7), 200);
    let probe_skew = const_batch(&schema, ScalarValue::Int64(7), 60);
    let skew_ht = table(
        vec![build_skew],
        schema.clone(),
        &[col("k")],
        JoinType::Inner,
    );
    let out_schema = Arc::new(schema.merge(&schema));
    let chunks = skew_ht
        .probe_chunks(&probe_skew, &[col("k")], None, &out_schema, None, 4_096)
        .unwrap();
    assert_eq!(chunks.len(), 3);
    assert!(chunks.iter().all(|c| c.num_rows <= 4_096));
    assert_eq!(chunks.iter().map(|c| c.num_rows).sum::<usize>(), 12_000);

    // Cross join: 100 x 100 = 10,000 rows emitted in <= 4,096-row chunks.
    let build_cross = const_batch(&schema, ScalarValue::Int64(1), 100);
    let probe_cross = const_batch(&schema, ScalarValue::Int64(2), 100);
    let cross_ht = table(vec![build_cross], schema, &[], JoinType::Cross);
    let cross_chunks = cross_ht
        .probe_chunks(&probe_cross, &[], None, &out_schema, None, 4_096)
        .unwrap();
    assert_eq!(cross_chunks.len(), 3);
    assert!(cross_chunks.iter().all(|c| c.num_rows <= 4_096));
    assert_eq!(
        cross_chunks.iter().map(|c| c.num_rows).sum::<usize>(),
        10_000
    );
}

#[test]
fn cross_join_probe_excludes_downstream_emit_time_from_wall_ns() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let out_schema = Arc::new(schema.merge(&schema));
    let build = const_batch(&schema, ScalarValue::Int64(1), 2);
    let probe = const_batch(&schema, ScalarValue::Int64(2), 2);
    let metrics = OperatorMetrics::new_arc();
    let ht = HashJoinTable::build(
        vec![build],
        Arc::clone(&schema),
        &[],
        JoinType::Cross,
        None,
        Arc::clone(&metrics),
    )
    .unwrap();
    let before = metrics.snapshot().wall_time_ns;
    let spec = goose_exec::test_utils::operators::hash_join::ProbeSpec {
        probe_keys: &[],
        residual_filter: None,
        output_schema: &out_schema,
        output_projection: None,
        batch_size: 4_096,
    };
    let mut scratch = JoinProbeScratch::default();
    let mut rows = 0usize;
    let mut emit_ns = 0;
    let start = Instant::now();
    ht.probe_with_scratch(&probe, &spec, &mut scratch, |batch| {
        let emit = Instant::now();
        std::thread::sleep(std::time::Duration::from_millis(5));
        rows += batch.num_rows;
        emit_ns += emit.elapsed().as_nanos();
        Ok(())
    })
    .unwrap();
    let total_ns = start.elapsed().as_nanos();
    assert_eq!(rows, 4);
    let probe_wall_ns = metrics.snapshot().wall_time_ns.saturating_sub(before);
    assert!(
        u128::from(probe_wall_ns) + emit_ns <= total_ns,
        "probe ({probe_wall_ns} ns) and emit ({emit_ns} ns) overlap in {total_ns} ns"
    );
}

#[test]
fn exact_rf_visits_constant_and_dictionary_batches_with_sparse_selection_in_small_pool() {
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let phys_rows = 32_768usize;
    let dict_vals = Arc::new(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&[10, 20, 30, 40]),
        nulls: None,
    });
    let raw_indices: Vec<u32> = (0..phys_rows).map(|i| (i % 4) as u32).collect();
    let indices = goose_vector::AlignedBuffer::from_slice(&raw_indices);
    let dict_vec = Vector::Dictionary(goose_vector::DictionaryVector {
        indices,
        values: dict_vals,
        nulls: None,
    });
    let const_vec = Vector::new_constant(ScalarValue::Int64(50), phys_rows);

    let sparse_sel = |picked: &[usize]| {
        let mut mb = goose_vector::MutableBitmap::new_all_unset(phys_rows);
        for &r in picked {
            mb.set(r);
        }
        goose_vector::SelectivityVector::from_bitmap(mb.freeze())
    };
    let dict_batch = RowVector::new(Arc::clone(&schema), vec![dict_vec.clone()])
        .unwrap()
        .with_selection(sparse_sel(&[0, 1, 2]));
    let const_batch = RowVector::new(Arc::clone(&schema), vec![const_vec.clone()])
        .unwrap()
        .with_selection(sparse_sel(&[100]));
    let batches = vec![dict_batch, const_batch];

    // Tiny bounded pool: far smaller than flattening all 65,536 physical i64 rows (~512 KiB).
    let pool = goose_exec::MemoryPool::new(64 * 1024);
    let metrics = OperatorMetrics::new_arc();
    let reserved_rf = |batches: &[RowVector], join_type, charge: &mut MemoryReservation| {
        let int64 = &DataType::Int64;
        let key = col("k");
        HashJoinTable::try_build_reserved_exact_rf(
            batches,
            &key,
            join_type,
            ExactRfTarget {
                probe_col_name: "k",
                probe_col_type: int64,
                estimated_selectivity: 0.1,
            },
            &metrics,
            charge,
        )
        .unwrap()
    };
    let mut charge = MemoryReservation::new(Some(pool.clone()), "rf");
    let inner_rf = reserved_rf(&batches, JoinType::Inner, &mut charge)
        .expect("unique sparse constant+dict keys should build exact bitset");
    assert!(inner_rf.is_exact());
    assert!(charge.bytes() <= 64);

    // Selecting two rows from the constant batch introduces a duplicate: Inner rejects and releases
    // charge, while LeftSemi still succeeds.
    let dup_batches = vec![
        RowVector::new(Arc::clone(&schema), vec![dict_vec])
            .unwrap()
            .with_selection(sparse_sel(&[0, 1])),
        RowVector::new(Arc::clone(&schema), vec![const_vec])
            .unwrap()
            .with_selection(sparse_sel(&[5, 9])),
    ];
    let mut dup_charge = MemoryReservation::new(Some(pool.clone()), "rf");
    let inner_dup = reserved_rf(&dup_batches, JoinType::Inner, &mut dup_charge);
    assert!(inner_dup.is_none());
    assert_eq!(dup_charge.bytes(), 0);

    let mut semi_charge = MemoryReservation::new(Some(pool.clone()), "rf");
    let semi_rf = reserved_rf(&dup_batches, JoinType::LeftSemi, &mut semi_charge)
        .expect("LeftSemi tolerates duplicate constant rows");
    assert!(semi_rf.is_exact());
    assert!(semi_charge.bytes() <= 64);

    // Short outer dictionary pointing into a 1M-row constant inner vector must not materialize
    // the inner vector on either pass, and must honor outer nulls and sparse selection.
    let huge_inner = Vector::new_constant(ScalarValue::Int64(77), 1_000_000);
    let mut outer_nulls = goose_vector::MutableBitmap::new_all_set(2);
    outer_nulls.unset(1);
    let nested_dict = Vector::from_dictionary(
        goose_vector::AlignedBuffer::from_slice(&[999_999, 0]),
        huge_inner,
        Some(outer_nulls.freeze()),
    )
    .unwrap();
    let nested_batch = RowVector::new(Arc::clone(&schema), vec![nested_dict]).unwrap();
    let mut nested_charge = MemoryReservation::new(Some(pool), "rf");
    let nested_rf = reserved_rf(&[nested_batch], JoinType::Inner, &mut nested_charge).expect(
        "short outer dict over huge constant inner must succeed without materializing inner",
    );
    assert!(nested_rf.is_exact());
    assert!(matches!(
        nested_rf.kind,
        goose_vector::RuntimeFilterKind::Int {
            width: goose_vector::IntFilterWidth::Int64,
            min: 77,
            max: 77,
            membership: goose_vector::IntMembership::Exact(ref set),
        } if set.cardinality() == 1
    ));
    assert!(nested_charge.bytes() <= 64);
}

#[test]
fn empty_runtime_filters_preserve_logical_types() {
    for dt in [
        DataType::Date32,
        DataType::TimestampMicros,
        DataType::Decimal(15, 2),
    ] {
        let schema = Arc::new(Schema::new(vec![Field::new("k", dt.clone(), true)]));
        let empty_ht = table(vec![], schema.clone(), &[col("k")], JoinType::Inner);
        let rf = empty_ht.build_runtime_filter_at(0, "k", &dt, 0.1).unwrap();
        assert!(matches!(rf.kind, goose_vector::RuntimeFilterKind::Empty));
        assert_eq!(rf.logical_type(), Some(&dt));

        let null_batch =
            RowVector::new(Arc::clone(&schema), vec![Vector::new_null(dt.clone(), 4)]).unwrap();
        let null_ht = table(vec![null_batch], schema, &[col("k")], JoinType::Inner);
        let null_rf = null_ht.build_runtime_filter_at(0, "k", &dt, 0.1).unwrap();
        assert!(matches!(
            null_rf.kind,
            goose_vector::RuntimeFilterKind::Empty
        ));
        assert_eq!(null_rf.logical_type(), Some(&dt));
    }
}

#[test]
fn typed_exact_rf_respects_pool_memory_budget() {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "k",
        DataType::TimestampMicros,
        false,
    )]));
    let rows = 200_000;
    let bloom_bytes = goose_vector::BloomFilter::estimated_bytes(rows);
    let tight_pool = goose_exec::MemoryPool::new(8 * 1024 * 1024);
    let generous_pool = goose_exec::MemoryPool::new(32 * 1024 * 1024);
    assert!(
        bloom_bytes
            > goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(
                &tight_pool
            ))
            && bloom_bytes
                <= goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(
                    &generous_pool
                )),
        "expected bloom estimate ({bloom_bytes}) between tight and generous pool RF budgets"
    );

    let batch = const_batch(&schema, ScalarValue::TimestampMicros(42), rows);
    let metrics = OperatorMetrics::new_arc();
    let reserved_rf = |batch: &RowVector, charge: &mut MemoryReservation| {
        let (ty, batch) = (&DataType::TimestampMicros, std::slice::from_ref(batch));
        let semi = JoinType::LeftSemi;
        HashJoinTable::try_build_reserved_exact_rf(
            batch,
            &col("k"),
            semi,
            ExactRfTarget {
                probe_col_name: "k",
                probe_col_type: ty,
                estimated_selectivity: 0.1,
            },
            &metrics,
            charge,
        )
        .unwrap()
    };
    let mut tight_charge = MemoryReservation::new(Some(tight_pool), "rf");
    let tight = reserved_rf(&batch, &mut tight_charge);
    assert!(
        tight.is_none(),
        "typed exact RF must respect the bounded pool RF budget"
    );

    let mut generous_charge = MemoryReservation::new(Some(generous_pool), "rf");
    assert!(reserved_rf(&batch, &mut generous_charge).is_some());

    // Bloom estimate passes the 8 MiB pool budget (262,144 B), while the actual
    // exact bitset for 100,000 TimestampMicros keys spaced by 32 requires 400,000 B.
    let spaced_rows = 100_000usize;
    let pool_8m = goose_exec::MemoryPool::new(8 * 1024 * 1024);
    let budget_8m =
        goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(&pool_8m));
    assert_eq!(budget_8m, 262_144);
    assert!(
        goose_vector::BloomFilter::estimated_bytes(spaced_rows) <= budget_8m,
        "Bloom estimate should pass the 8 MiB pool RF budget"
    );
    let spaced_values: Vec<i64> = (0..spaced_rows).map(|i| (i as i64) * 32).collect();
    let spaced_batch = RowVector::new(
        Arc::clone(&schema),
        vec![Vector::Flat(FlatVector::TimestampMicros {
            values: goose_vector::AlignedBuffer::from(spaced_values),
            nulls: None,
        })],
    )
    .unwrap();
    let mut spaced_tight_charge = MemoryReservation::new(Some(pool_8m), "rf");
    let spaced_tight = reserved_rf(&spaced_batch, &mut spaced_tight_charge);
    assert!(
        spaced_tight.is_none(),
        "exact bitset requiring 400,000 B must fall back when pool RF budget is 262,144 B"
    );
    assert_eq!(
        spaced_tight_charge.bytes(),
        0,
        "rejected typed exact RF must release its reservation"
    );

    let pool_16m = goose_exec::MemoryPool::new(16 * 1024 * 1024);
    let budget_16m =
        goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(&pool_16m));
    let mut spaced_ok_charge = MemoryReservation::new(Some(pool_16m), "rf");
    let spaced_ok = reserved_rf(&spaced_batch, &mut spaced_ok_charge)
        .expect("exact bitset requiring 400,000 B fits inside 16 MiB pool RF budget");
    assert!(spaced_ok.is_exact());
    assert!(spaced_ok.allocated_bytes() <= budget_16m);
    assert_eq!(spaced_ok_charge.bytes(), spaced_ok.allocated_bytes());
}

mod multikey_rf_tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use goose_exec::ExecutionConfig;
    use goose_exec::ExecutionContext;
    use goose_exec::OperatorMetrics;
    use goose_exec::PhysicalPlan;
    use goose_exec::execute_physical_plan;
    use goose_exec::test_utils::operators::hash_join::HashJoinTable;
    use goose_ir::DataType;
    use goose_ir::Field;
    use goose_ir::JoinType;
    use goose_ir::ScalarValue;
    use goose_ir::Schema;
    use goose_ir::TableScanSpec;
    use goose_ir::col;
    use goose_vector::MemoryTableSource;
    use goose_vector::RowVector;
    use goose_vector::TableSource;
    use goose_vector::Vector;

    use crate::unit::operators::scalar_batch;

    #[test]
    fn multikey_runtime_filters_preserve_pairs_duplicates_dates_and_nulls() {
        let mut cat: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        let mut make_scan =
            |name: &str, int: &str, date: &str, keys: &[i32], dates: &[Option<i32>]| {
                let schema = Schema::new(vec![
                    Field::new(int, DataType::Int32, false),
                    Field::new(date, DataType::Date32, true),
                ])
                .with_global_ids();
                let dates = dates
                    .iter()
                    .map(|d| d.map_or(ScalarValue::Null(DataType::Date32), ScalarValue::Date32))
                    .collect::<Vec<_>>();
                let keys = keys
                    .iter()
                    .copied()
                    .map(ScalarValue::Int32)
                    .collect::<Vec<_>>();
                let batch = scalar_batch(Arc::new(schema.clone()), &[&keys, &dates]);
                cat.insert(
                    name.into(),
                    Arc::new(MemoryTableSource::new(
                        name,
                        schema.clone(),
                        vec![batch.clone()],
                    )),
                );
                (
                    PhysicalPlan::Scan {
                        spec: TableScanSpec::new(name, schema),
                    },
                    batch,
                )
            };
        let (left, _) = make_scan(
            "probe",
            "k",
            "d",
            &[1, 1, 2, 2, 3],
            &[Some(10), Some(11), Some(10), Some(11), None],
        );
        let (right, build) = make_scan(
            "build",
            "b",
            "z",
            &[1, 1, 2, 3],
            &[Some(11), Some(11), Some(10), None],
        );
        let schema = left.schema();
        let right_schema = right.schema();
        let (lk, ld) = (
            goose_ir::col_ref(schema.field(0)),
            goose_ir::col_ref(schema.field(1)),
        );
        let (rb, rz) = (
            goose_ir::col_ref(right_schema.field(0)),
            goose_ir::col_ref(right_schema.field(1)),
        );
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: schema.clone(),
            left: Box::new(left),
            right: Box::new(right),
            join_type: JoinType::Inner,
            on: vec![(lk, rb.clone()), (ld, rz.clone())],
            filter: None,
            null_equals_null: Vec::new(),
            output_projection: Some((vec![0, 1], vec![])),
        };
        let config = ExecutionConfig::default();
        let (batches, profile) =
            execute_physical_plan(&join, &ExecutionContext::local(&config, &cat)).unwrap();
        let rows = RowVector::concat(Arc::new(schema), &batches).unwrap();
        let mut pairs = (0..rows.num_rows)
            .map(|i| rows.get_row(i))
            .collect::<Vec<_>>();
        pairs.sort();
        assert_eq!(
            pairs,
            vec![
                vec![ScalarValue::Int32(1), ScalarValue::Date32(11)],
                vec![ScalarValue::Int32(1), ScalarValue::Date32(11)],
                vec![ScalarValue::Int32(2), ScalarValue::Date32(10)]
            ]
        );
        let tree = profile.format_tree();
        assert!(
            tree.contains("RuntimeFilterExec ([k, d])") && !tree.contains("elided-exact-rf"),
            "{tree}"
        );
        let keys = [rb, rz.clone()];
        let ht = super::table(
            vec![build.clone()],
            build.schema.clone(),
            &keys,
            JoinType::Inner,
        );
        assert!(
            ht.build_runtime_filter_at(1, "d", &DataType::Date32, 1.)
                .unwrap()
                .is_date32()
        );
        assert!(
            ht.build_runtime_filter_at(1, "integer", &DataType::Int32, 1.)
                .is_none()
        );
        let exact = HashJoinTable::try_build_exact_rf_only(
            &[build],
            &rz,
            JoinType::LeftSemi,
            "d",
            &DataType::Date32,
            0.5,
            &OperatorMetrics::new_arc(),
        )
        .unwrap()
        .unwrap();
        assert!(exact.is_exact() && exact.is_date32());

        // Multi-key integer columns emit exact bitsets per key even with repeated values.
        let rf0 = ht
            .build_runtime_filter_at(0, "k", &DataType::Int32, 0.2)
            .unwrap();
        let rf1 = ht
            .build_runtime_filter_at(1, "d", &DataType::Date32, 0.2)
            .unwrap();
        assert!(rf0.is_exact());
        assert!(rf1.is_exact() && rf1.is_date32());
        let probe_dates = (9..13).map(ScalarValue::Date32).collect::<Vec<_>>();
        let probe_dates = Vector::from_scalars(&DataType::Date32, &probe_dates).unwrap();
        assert_eq!(rf1.eval_on_vector(&probe_dates, None).to_indices(), [1, 2]);
    }

    #[test]
    fn residual_bound_rf_prunes_theta_join_and_handles_edges() {
        use goose_ir::BinaryOp;
        use goose_ir::Expr;
        use goose_vector::RuntimeFilterKind;

        let build_schema = Arc::new(Schema::new(vec![
            Field::new("b_key", DataType::Int64, false),
            Field::new("b_qty", DataType::Int64, true),
            Field::new("b_nulls", DataType::Int32, true),
            Field::new("b_min", DataType::Int32, false),
        ]));
        let mut qty = super::ints([10, 0, 100]);
        qty[1] = ScalarValue::Null(DataType::Int64);
        let build_batch = scalar_batch(
            Arc::clone(&build_schema),
            &[
                &super::ints(1..4),
                &qty,
                &vec![ScalarValue::Null(DataType::Int32); 3],
                &vec![ScalarValue::Int32(i32::MIN); 3],
            ],
        );
        let table = |join_type| {
            let batches = vec![build_batch.clone()];
            super::table(batches, build_schema.clone(), &[col("b_key")], join_type)
        };

        let ht = table(JoinType::Inner);

        // CAST(inv_qty AS BIGINT) < cs_qty (max=100) => inv_qty <= 99
        let rf_lt = ht
            .build_residual_bound_rf(1, BinaryOp::Lt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(
            rf_lt.kind,
            RuntimeFilterKind::Int {
                width: goose_vector::IntFilterWidth::Int32,
                min: i64::from(i32::MIN),
                max: 99,
                membership: goose_vector::IntMembership::RangeOnly,
            }
        );
        let rf_gt = ht
            .build_residual_bound_rf(1, BinaryOp::Gt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(
            rf_gt.kind,
            RuntimeFilterKind::Int {
                width: goose_vector::IntFilterWidth::Int32,
                min: 11,
                max: i64::from(i32::MAX),
                membership: goose_vector::IntMembership::RangeOnly,
            }
        );
        // All-NULL build column => Empty RF (no probe row can satisfy inequality).
        let rf_all_null = ht
            .build_residual_bound_rf(2, BinaryOp::LtEq, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(rf_all_null.kind, RuntimeFilterKind::Empty);
        // Impossible bound: probe_i32 < i32::MIN => Empty RF.
        let rf_impossible = ht
            .build_residual_bound_rf(3, BinaryOp::Lt, "inv_qty", &DataType::Int32)
            .unwrap();
        assert_eq!(rf_impossible.kind, RuntimeFilterKind::Empty);
        // Vacuous bound: probe_i32 >= i32::MIN => None.
        assert!(
            ht.build_residual_bound_rf(3, BinaryOp::GtEq, "inv_qty", &DataType::Int32)
                .is_none()
        );

        // Left join must never push build-to-probe residual bounds.
        let ht_left = table(JoinType::Left);
        assert!(
            ht_left
                .build_residual_bound_rf(1, BinaryOp::Lt, "inv_qty", &DataType::Int32)
                .is_none()
        );

        // End-to-end theta join with CAST(inv_qty AS BIGINT) < cs_qty emits runtime filter
        // on inv_qty and produces exact rows.
        let inv_schema = Schema::new(vec![
            Field::new("inv_item", DataType::Int64, false),
            Field::new("inv_qty", DataType::Int32, true),
        ])
        .with_global_ids();
        let inv_qty = [Some(5), Some(10), Some(500), None]
            .map(|v| v.map_or(ScalarValue::Null(DataType::Int32), ScalarValue::Int32));
        let inv_batch = scalar_batch(
            Arc::new(inv_schema.clone()),
            &[&super::ints([1, 1, 1, 2]), &inv_qty],
        );
        let cs_schema = Schema::new(vec![
            Field::new("cs_item", DataType::Int64, false),
            Field::new("cs_qty", DataType::Int64, false),
        ])
        .with_global_ids();
        let cs_batch = scalar_batch(
            Arc::new(cs_schema.clone()),
            &[&super::ints([1, 2]), &super::ints([10, 10])],
        );
        let cat = super::catalog([
            ("inv", &inv_schema, vec![inv_batch]),
            ("cs", &cs_schema, vec![cs_batch]),
        ]);
        let join_schema = inv_schema.merge(&cs_schema);
        let filter = Expr::BinaryExpr {
            left: Box::new(Expr::Cast {
                expr: Box::new(goose_ir::col_ref(inv_schema.field(1))),
                data_type: DataType::Int64,
            }),
            op: BinaryOp::Lt,
            right: Box::new(goose_ir::col_ref(cs_schema.field(1))),
            data_type: DataType::Boolean,
        };
        let join = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            schema: join_schema.clone(),
            left: super::scan("inv", &inv_schema),
            right: super::scan("cs", &cs_schema),
            join_type: JoinType::Inner,
            on: vec![(
                goose_ir::col_ref(inv_schema.field(0)),
                goose_ir::col_ref(cs_schema.field(0)),
            )],
            filter: Some(filter),
            null_equals_null: Vec::new(),
            output_projection: None,
        };
        let cfg = ExecutionConfig::default();
        let (batches, profile) =
            execute_physical_plan(&join, &ExecutionContext::local(&cfg, &cat)).unwrap();
        let out = RowVector::concat(Arc::new(join_schema), &batches).unwrap();
        assert_eq!(out.num_rows, 1);
        assert_eq!(out.get_row(0)[1], ScalarValue::Int32(5));
        let root = profile.root.as_ref().unwrap();
        let producer = root.rf_meta.join_id;
        assert_ne!(producer, 0);
        let applied = &root.children[0].rf_meta.applied_producer_join_ids;
        assert!(applied.contains(&producer), "{root:?}");
        assert!(applied.iter().all(|id| *id == producer));
        assert!(
            profile.format_tree().contains("inv_qty"),
            "{}",
            profile.format_tree()
        );
    }

    #[test]
    fn right_join_advisory_rf_and_hashed_u64_probe_match_all_join_types() {
        let l_schema = Arc::new(
            Schema::new(vec![
                Field::new("lk0", DataType::Int64, true),
                Field::new("lk1", DataType::Int64, true),
                Field::new("lv", DataType::Int32, false),
            ])
            .with_global_ids(),
        );
        let r_schema = Arc::new(
            Schema::new(vec![
                Field::new("rk0", DataType::Int64, true),
                Field::new("rk1", DataType::Int64, true),
                Field::new("rv", DataType::Int32, false),
            ])
            .with_global_ids(),
        );
        let (lk0, lk1) = (
            goose_ir::col_ref(l_schema.field(0)),
            goose_ir::col_ref(l_schema.field(1)),
        );
        let (rk0, rk1) = (
            goose_ir::col_ref(r_schema.field(0)),
            goose_ir::col_ref(r_schema.field(1)),
        );
        // The last row of each side has a NULL first key.
        let side = |schema: &Arc<Schema>, k0: [i64; 3], k1: [i64; 4], v: [i32; 4]| {
            let mut k0 = super::ints(k0);
            k0.push(ScalarValue::Null(DataType::Int64));
            let v = v.map(ScalarValue::Int32);
            scalar_batch(schema.clone(), &[&k0, &super::ints(k1), &v])
        };
        let l_batch = side(&l_schema, [10, 20, 999], [1, 2, 1, 1], [100, 200, 300, 400]);
        let r_batch = side(&r_schema, [10, 10, 30], [1, 1, 3, 1], [10, 11, 30, 40]);
        let cat = super::catalog([
            ("l", &l_schema, vec![l_batch]),
            ("r", &r_schema, vec![r_batch.clone()]),
        ]);

        let cfg = ExecutionConfig::default().with_batch_size(2);
        for (jt, expected_rows) in [
            (JoinType::Inner, 2usize),
            (JoinType::Left, 5),
            (JoinType::Right, 4),
            (JoinType::Full, 7),
            (JoinType::LeftSemi, 1),
            (JoinType::LeftAnti, 3),
        ] {
            let out_schema = if matches!(jt, JoinType::LeftSemi | JoinType::LeftAnti) {
                (*l_schema).clone()
            } else {
                l_schema.merge(&r_schema)
            };
            let plan = PhysicalPlan::HashJoin {
                build_side: Default::default(),
                schema: out_schema.clone(),
                left: super::scan("l", &l_schema),
                right: super::scan("r", &r_schema),
                join_type: jt,
                on: vec![(lk0.clone(), rk0.clone()), (lk1.clone(), rk1.clone())],
                filter: None,
                null_equals_null: Vec::new(),
                output_projection: None,
            };
            let (batches, profile) =
                execute_physical_plan(&plan, &ExecutionContext::local(&cfg, &cat)).unwrap();
            let total: usize = batches.iter().map(|b| b.active_rows()).sum();
            assert_eq!(total, expected_rows, "join_type={jt:?}");
            if jt == JoinType::Right {
                assert!(
                    profile.format_tree().contains("RuntimeFilterExec"),
                    "{}",
                    profile.format_tree()
                );
            }
        }

        let keys = [rk0, rk1];
        let ht_right = super::table(vec![r_batch], r_schema, &keys, JoinType::Right);
        assert!(
            ht_right
                .build_runtime_filter_at(0, "lk0", &DataType::Int64, 0.2)
                .is_some()
        );
    }
}

#[test]
fn spillable_build_admits_direct_lookup_only_beside_the_salted_footprint() {
    use goose_exec::test_utils::memory_pool::estimate_batches_bytes;

    let schema =
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]).with_global_ids());
    let rows = 4096;
    let batches = vec![int_batch(&schema, 0..rows as i64)];
    let input = estimate_batches_bytes(&batches);
    // Both layouts keep the 8-byte keys. Direct adds a slot and a link per row, salted a
    // directory word and an entry.
    let (direct, salted) = (rows * (8 + 4 + 4), rows * (8 + 8 + 12));
    let build = |free: usize, retained: bool| {
        let pool = MemoryPool::new(input + free);
        let mut collector = MemoryReservation::new(Some(pool.clone()), "TestCollector");
        collector.try_grow(input).unwrap();
        let charge = (&mut collector, retained);
        let keys = [goose_ir::col_ref(schema.field(0))];
        let table = charged(
            batches.clone(),
            &keys,
            JoinType::Inner,
            (None, 1),
            &pool,
            charge,
        );
        table.map(|table| table.retained_bytes())
    };

    let between = direct + (salted - direct) / 2;
    // The caller can spill, so the build must not fill the pool only because its keys are dense.
    assert_oom(build(between, true));
    // Without a spill path the smaller layout is the only way to finish.
    build(between, false).unwrap();
    // The extra room is returned once the direct table exists.
    assert!(build(salted + 1024, true).unwrap() < input + direct);
}

#[test]
fn failed_hash_index_build_returns_the_collector_charge() {
    use goose_exec::test_utils::memory_pool::estimate_batches_bytes;

    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batches = vec![int_batch(&schema, 0..512)];
    let bytes = estimate_batches_bytes(&batches);
    let pool = MemoryPool::new(bytes);
    let mut collector = MemoryReservation::new(Some(pool.clone()), "TestCollector");
    collector.try_grow(bytes).unwrap();

    // The index must exceed the remaining budget.
    let charge = (&mut collector, true);
    let keys = [col("k")];
    assert_oom(charged(
        batches.clone(),
        &keys,
        JoinType::Inner,
        (None, 1),
        &pool,
        charge,
    ));
    assert_eq!(collector.bytes(), bytes);
    assert_eq!(pool.reserved_bytes(), bytes);
    assert_eq!(
        batches[0].column(0).get_scalar(511),
        ScalarValue::Int64(511)
    );
    drop(collector);
    assert_eq!(pool.reserved_bytes(), 0);
}

/// Four batches of 4,096 rows with keys `i * step` and Int32 payloads `i`.
fn key_value_batches(step: i64) -> Vec<RowVector> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("v", DataType::Int32, false),
    ]));
    let batch = |rows: std::ops::Range<i64>| {
        let values: Vec<_> = rows.clone().map(|i| ScalarValue::Int32(i as i32)).collect();
        scalar_batch(schema.clone(), &[&ints(rows.map(|i| i * step)), &values])
    };
    (0..4).map(|b| batch(b * 4096..(b + 1) * 4096)).collect()
}

#[test]
fn retained_multi_batch_concat_reserves_co_resident_buffers_before_allocating() {
    use goose_exec::test_utils::memory_pool::estimate_batches_bytes;

    // Mirror Q09's `orders` build shape: multiple batches, key column pruned from output,
    // payload column kept. When the caller retains `batches` for Grace-spill fallback,
    // concatenating kept + pruned-key columns allocates a full second copy while `batches`
    // stays pinned in memory. Even with `JoinType::Cross` (no lookup table), the pool must
    // reject the build BEFORE concatenation if `input_bytes + concat_bytes > limit`.
    let batches = key_value_batches(1);
    let input_bytes = estimate_batches_bytes(&batches);
    // 1.75x `input_bytes`: holds the raw build batches plus the largest single column
    // in flight (`k` = 2/3 of row width -> ~1.67x) when `batches` is moved (`retained = false`),
    // but cannot hold both pinned `batches` and all concatenated copies (`~2.0x`) simultaneously.
    let limit = input_bytes + input_bytes * 3 / 4;
    let pool = MemoryPool::new(limit);
    let mut collector = MemoryReservation::new(Some(pool.clone()), "TestCollector");
    collector.try_grow(input_bytes).unwrap();

    // Case 1: Cross join (no lookup index at all) still needs `input + concat_kept` when
    // keeping all columns under `retained = true`.
    let charge = (&mut collector, true);
    assert_oom(charged(
        batches.clone(),
        &[],
        JoinType::Cross,
        (None, 2),
        &pool,
        charge,
    ));
    assert_eq!(collector.bytes(), input_bytes);
    assert_eq!(pool.reserved_bytes(), input_bytes);
    assert!(pool.peak_bytes() <= limit);

    // Case 2: Inner join with pruned key (`right_output_indices = Some(&[1])`) must also
    // include the pruned key column's concatenated buffer in `concat_peak`, rejecting before
    // allocating `v` + `k` on top of pinned `batches`.
    let (keys, charge) = ([col("k")], (&mut collector, true));
    let pruned = (Some(&[1][..]), 2);
    assert_oom(charged(
        batches.clone(),
        &keys,
        JoinType::Inner,
        pruned,
        &pool,
        charge,
    ));
    assert_eq!(collector.bytes(), input_bytes);
    assert_eq!(pool.reserved_bytes(), input_bytes);
    assert!(pool.peak_bytes() <= limit);

    // Case 3: When the caller moves `batches` (`retained = false`, e.g. Grace partition load),
    // columns drain one at a time, so the Cross join with `1.5x` budget succeeds cleanly.
    drop(collector);
    assert_eq!(pool.reserved_bytes(), 0);
    let mut load_res = MemoryReservation::new(Some(pool.clone()), "GraceLoad");
    load_res.try_grow(input_bytes).unwrap();
    let charge = (&mut load_res, false);
    let table = charged(batches, &[], JoinType::Cross, (None, 1), &pool, charge)
        .expect("moved multi-batch build frees columns one at a time and fits in 1.5x budget");
    drop(table);
    drop(load_res);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn retained_multi_batch_lookup_accounts_for_pinned_input_bytes() {
    use goose_exec::test_utils::memory_pool::estimate_batches_bytes;

    // Verify that even when `input_bytes + concat_bytes` fits, `Lookup::build_reserved`
    // still accounts for `pinned_input_bytes` still held by the caller until `Ok` returns.
    // Sparse keys so Lookup uses hashed storage rather than a tiny direct array.
    let batches = key_value_batches(100_003);
    let input_bytes = estimate_batches_bytes(&batches);

    // Measure the final in-memory table size (payload + lookup) under an unbounded pool.
    let (keys, pruned) = ([col("k")], (Some(&[1][..]), 1));
    let unbounded = Some(MemoryPool::unbounded());
    let probe_ht = pooled(
        batches.clone(),
        &keys,
        JoinType::Inner,
        pruned,
        unbounded.as_ref(),
        &[],
    )
    .unwrap();
    let table_bytes = probe_ht._reservation.bytes();
    drop(probe_ht);

    // Choose a limit that fits `input_bytes + concat_bytes` AND fits `table_bytes` alone,
    // but CANNOT fit `pinned_input_bytes + table_bytes` simultaneously.
    let limit = (input_bytes * 2 + 64 * 1024).max(table_bytes + 64 * 1024);
    assert!(
        limit < input_bytes + table_bytes,
        "test requires pinned_input + table ({}) > limit ({limit})",
        input_bytes + table_bytes
    );
    let pool = MemoryPool::new(limit);
    let mut collector = MemoryReservation::new(Some(pool.clone()), "TestCollector");
    collector.try_grow(input_bytes).unwrap();

    // The lookup build must include pinned_input_bytes while the caller retains batches.
    let charge = (&mut collector, true);
    assert_oom(charged(
        batches.clone(),
        &keys,
        JoinType::Inner,
        pruned,
        &pool,
        charge,
    ));
    assert_eq!(collector.bytes(), input_bytes);
    assert_eq!(pool.reserved_bytes(), input_bytes);
    assert!(pool.peak_bytes() <= limit);
    drop(collector);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn parallel_direct_lookup_matches_single_worker_for_unique_duplicate_and_nullable_keys() {
    let n = 70_000usize;
    let probe_vals: Vec<ScalarValue> = (0..1024i64)
        .map(|i| ScalarValue::Int64(i * 137))
        .chain([ScalarValue::Int64(-1), ScalarValue::Null(DataType::Int64)])
        .collect();
    let probe_vec = Vector::from_scalars(&DataType::Int64, &probe_vals)
        .unwrap()
        .to_flat();

    let cases: [(&str, Vec<ScalarValue>); 3] = [
        (
            "unique_sparse",
            (0..n).map(|i| ScalarValue::Int64((i as i64) * 2)).collect(),
        ),
        (
            "duplicate_fallback",
            (0..n)
                .map(|i| ScalarValue::Int64(((i % 35_000) as i64) * 2))
                .collect(),
        ),
        (
            "nullable_unique",
            (0..n)
                .map(|i| {
                    if i % 11 == 0 {
                        ScalarValue::Null(DataType::Int64)
                    } else {
                        ScalarValue::Int64((i as i64) * 2)
                    }
                })
                .collect(),
        ),
    ];

    for (name, build_vals) in cases {
        let build_flat = Vector::from_scalars(&DataType::Int64, &build_vals)
            .unwrap()
            .to_flat();
        let seq = Lookup::build_with_budget(vec![build_flat.clone()], n, 1, 16 << 20).unwrap();
        for workers in [3usize, 4] {
            let par =
                Lookup::build_with_budget(vec![build_flat.clone()], n, workers, 16 << 20).unwrap();
            assert_eq!(
                seq.unique_direct_info().is_some(),
                par.unique_direct_info().is_some(),
                "{name} workers={workers}"
            );
            let (mut a64, mut a128) = (Vec::new(), Vec::new());
            let (mut b64, mut b128) = (Vec::new(), Vec::new());
            let p_seq = seq.probe(
                std::slice::from_ref(&probe_vec),
                probe_vals.len(),
                (&mut a64, &mut a128),
            );
            let p_par = par.probe(
                std::slice::from_ref(&probe_vec),
                probe_vals.len(),
                (&mut b64, &mut b128),
            );
            for row in 0..probe_vals.len() {
                let (a, b) = (hits(&p_seq, row), hits(&p_par, row));
                assert_eq!(a, b, "{name} workers={workers} row={row}");
            }
        }
    }
}

#[test]
fn parallel_sharded_and_atomic_lookup_match_single_worker() {
    let n = 135_000usize;
    let k0_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 97 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 19 == 0 {
                ScalarValue::Int64(7)
            } else {
                ScalarValue::Int64((i % 25_000) as i64)
            }
        })
        .collect();
    let k1_vals: Vec<ScalarValue> = (0..n)
        .map(|i| {
            if i % 131 == 0 {
                ScalarValue::Null(DataType::Int64)
            } else if i % 19 == 0 {
                ScalarValue::Int64(42)
            } else {
                ScalarValue::Int64(((i * 3) % 10_000) as i64)
            }
        })
        .collect();
    let k0 = Vector::from_scalars(&DataType::Int64, &k0_vals)
        .unwrap()
        .to_flat();
    let k1 = Vector::from_scalars(&DataType::Int64, &k1_vals)
        .unwrap()
        .to_flat();

    let mut probe_k0 = ints([7, 1, 999_999]);
    probe_k0.push(ScalarValue::Null(DataType::Int64));
    let probe_k0 = Vector::from_scalars(&DataType::Int64, &probe_k0)
        .unwrap()
        .to_flat();
    let probe_k1 = ints([42, 3, 999_999, 42]);
    let probe_k1 = Vector::from_scalars(&DataType::Int64, &probe_k1)
        .unwrap()
        .to_flat();
    let probe_keys = [probe_k0, probe_k1];

    let seq = Lookup::build_reserved(
        vec![k0.clone(), k1.clone()],
        n,
        1,
        0,
        &[],
        |_| Ok(()),
        &goose_exec::FastPathSwitches::default(),
    )
    .unwrap();
    let (mut s64, mut s128) = (Vec::new(), Vec::new());
    let p_seq = seq.probe(&probe_keys, 4, (&mut s64, &mut s128));
    let expected: Vec<Vec<u32>> = (0..4).map(|row| hits(&p_seq, row)).collect();
    assert!(!expected[0].is_empty());
    assert!(!expected[1].is_empty());
    assert!(expected[2].is_empty());
    assert!(expected[3].is_empty());

    // Sharded parallel path with both power-of-two and non-power-of-two driver counts.
    for workers in [3usize, 4] {
        let par = Lookup::build_reserved(
            vec![k0.clone(), k1.clone()],
            n,
            workers,
            0,
            &[],
            |_| Ok(()),
            &goose_exec::FastPathSwitches::default(),
        )
        .unwrap();
        let (mut p64, mut p128) = (Vec::new(), Vec::new());
        let p_par = par.probe(&probe_keys, 4, (&mut p64, &mut p128));
        for (row, exp) in expected.iter().enumerate() {
            assert_eq!(
                &hits(&p_par, row),
                exp,
                "sharded workers={workers} row={row}"
            );
        }
    }

    // Tight reserve callback denies the sharded workspace and exercises the parallel atomic
    // fallback.
    let mut retained_cap = None;
    let atomic = Lookup::build_reserved(
        vec![k0, k1],
        n,
        4,
        0,
        &[],
        |bytes| {
            if let Some(cap) = retained_cap {
                if bytes > cap {
                    return Err(exn::Exn::new(ExecError::memory_limit_exceeded(
                        "decline sharded workspace",
                    )));
                }
            } else {
                retained_cap = Some(bytes);
            }
            Ok(())
        },
        &goose_exec::FastPathSwitches::default(),
    )
    .unwrap();
    let (mut a64, mut a128) = (Vec::new(), Vec::new());
    let p_atomic = atomic.probe(&probe_keys, 4, (&mut a64, &mut a128));
    for (row, exp) in expected.iter().enumerate() {
        let mut got = hits(&p_atomic, row);
        got.sort_unstable();
        let mut exp_sorted = exp.clone();
        exp_sorted.sort_unstable();
        assert_eq!(got, exp_sorted, "atomic fallback row={row}");
    }
}

#[test]
fn release_redundant_keys_drops_encoded_keys_shrinks_pool_and_preserves_probe() {
    let n = 2048usize;
    let pool = MemoryPool::new(64 * 1024 * 1024);

    let build = |batch: RowVector, keys: &[Expr]| {
        let pool = Some(&pool);
        pooled(vec![batch], keys, JoinType::Inner, (None, 1), pool, &[]).unwrap()
    };
    let flat =
        |ty: &DataType, values: &[ScalarValue]| Vector::from_scalars(ty, values).unwrap().to_flat();
    let (mut p64, mut p128) = (Vec::new(), Vec::new());
    let mut probe_hits = |table: &HashJoinTable, keys: &[FlatVector], rows: usize| {
        let probe = (table.index.as_ref().unwrap()).probe(keys, rows, (&mut p64, &mut p128));
        (0..rows).map(|row| hits(&probe, row)).collect::<Vec<_>>()
    };
    // Releases redundant keys for a probe of `probe_types` and checks the charge drops.
    let release = |table: &mut HashJoinTable, probe_types: &[DataType], shrinks: bool| {
        let before = table.pool_charge();
        table.release_redundant_keys(probe_types);
        assert_eq!(table.pool_charge() < before, shrinks);
        assert!(table.pool_charge() <= before);
    };

    // 1. Direct (dense unique single Int64 key)
    let direct_schema = Arc::new(
        Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let n = n as i64;
    let direct_key = goose_ir::col_ref(direct_schema.field(0));
    let direct_batch = scalar_batch(direct_schema, &[&ints(0..n), &ints((0..n).map(|i| i * 10))]);
    let mut direct_ht = build(direct_batch, &[direct_key]);
    let is_direct = |ht: &HashJoinTable| ht.index.as_ref().unwrap().unique_direct_info().is_some();
    assert!(is_direct(&direct_ht));
    release(&mut direct_ht, &[DataType::Int32], true);
    assert!(is_direct(&direct_ht));
    // Cross-type Int32 probe against Int64 Direct lookup still works after releasing keys.
    let probe_i32 = [ScalarValue::Int32(7), ScalarValue::Int32(9999)];
    let probe_i32 = [flat(&DataType::Int32, &probe_i32)];
    assert_eq!(probe_hits(&direct_ht, &probe_i32, 2), [vec![7], vec![]]);
    drop(direct_ht);

    // 2. DomainU128 (wide multi-key Int64 + Int64)
    let wide_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int64, false),
            Field::new("k1", DataType::Int64, false),
        ])
        .with_global_ids(),
    );
    let wide = |offset| ints((0..n).map(|i| i * 1_000_000_000_000 + offset));
    let wide_keys = [
        goose_ir::col_ref(wide_schema.field(0)),
        goose_ir::col_ref(wide_schema.field(1)),
    ];
    let wide_batch = scalar_batch(wide_schema, &[&wide(0), &wide(3)]);
    let mut wide_ht = build(wide_batch, &wide_keys);
    release(&mut wide_ht, &[DataType::Int64, DataType::Int64], true);
    let wide_probe =
        [42_000_000_000_000, 42_000_000_000_003].map(|key| flat(&DataType::Int64, &ints([key])));
    assert_eq!(probe_hits(&wide_ht, &wide_probe, 1), [vec![42]]);
    drop(wide_ht);

    // 3. DomainU64 narrow multi-key (Int32 + Int32) frees redundant keys; Generic Utf8 (short and
    //    long) retains keys and charge.
    let narrow_schema = Arc::new(
        Schema::new(vec![
            Field::new("k0", DataType::Int32, false),
            Field::new("k1", DataType::Int32, false),
        ])
        .with_global_ids(),
    );
    let narrow_i32 = |offset: i32| {
        (0..64i32)
            .map(|i| ScalarValue::Int32(i + offset))
            .collect::<Vec<_>>()
    };
    let narrow_keys = [
        goose_ir::col_ref(narrow_schema.field(0)),
        goose_ir::col_ref(narrow_schema.field(1)),
    ];
    let narrow_batch = scalar_batch(narrow_schema, &[&narrow_i32(0), &narrow_i32(100)]);
    let mut narrow_ht = build(narrow_batch, &narrow_keys);
    release(&mut narrow_ht, &[DataType::Int32, DataType::Int32], true);
    let narrow_probe = [19i32, 119i32].map(|k| flat(&DataType::Int32, &[ScalarValue::Int32(k)]));
    assert_eq!(probe_hits(&narrow_ht, &narrow_probe, 1), [vec![19]]);
    drop(narrow_ht);

    let utf8_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let utf8 = |name: &dyn Fn(i32) -> String, rows: std::ops::Range<i32>| {
        rows.map(|i| ScalarValue::Utf8(name(i))).collect::<Vec<_>>()
    };
    let short = |i| format!("key_{i}");
    let long = |i| format!("long_generic_key_value_{i:016}");
    for name in [&short as &dyn Fn(i32) -> String, &long] {
        let batch = scalar_batch(utf8_schema.clone(), &[&utf8(name, 0..64)]);
        let mut utf8_ht = build(batch, &[col("s")]);
        release(&mut utf8_ht, &[DataType::Utf8], false);
        let probe = [flat(&DataType::Utf8, &utf8(name, 19..20))];
        assert_eq!(probe_hits(&utf8_ht, &probe, 1), [vec![19]]);
    }

    // 4. Incompatible probe type (Int64 probe against Float64 DomainU64 Scalar build)
    // must retain keys so the linear cross-type fallback compares actual values.
    let f64_schema = Arc::new(Schema::new(vec![Field::new("f", DataType::Float64, false)]));
    let f64_batch = scalar_batch(f64_schema, &[&[1.0, 3.0].map(ScalarValue::Float64)]);
    let mut f64_ht = build(f64_batch, &[col("f")]);
    release(&mut f64_ht, &[DataType::Int64], false);
    let probe_i64 = [flat(&DataType::Int64, &ints([1, 2]))];
    assert_eq!(probe_hits(&f64_ht, &probe_i64, 2), [vec![0], vec![]]);
    drop(f64_ht);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn existence_int_bitset_handles_semi_anti_nulls_selection_rf_and_fallbacks() {
    use goose_vector::Bitmap;
    use goose_vector::DictionaryVector;
    use goose_vector::SelectivityVector;

    // 1. Multi-batch parallel LeftSemi & LeftAnti on Int64 & Int32 with duplicates, negative keys,
    //    nulls, build/probe selections, and zero-copy LeftSemi RF.
    for (dt, probe_dt) in [
        (DataType::Int64, DataType::Int64),
        (DataType::Int32, DataType::Int32),
        (DataType::Int64, DataType::Int32),
        (DataType::Date32, DataType::Date32),
        (DataType::TimestampMicros, DataType::TimestampMicros),
    ] {
        let make_scalar = |t: &DataType, v: i64| match t {
            DataType::Int64 => ScalarValue::Int64(v),
            DataType::Int32 => ScalarValue::Int32(v as i32),
            DataType::Date32 => ScalarValue::Date32(v as i32),
            DataType::TimestampMicros => ScalarValue::TimestampMicros(v),
            _ => unreachable!(),
        };
        let build_schema = Arc::new(Schema::new(vec![Field::new("rk", dt.clone(), true)]));
        let probe_schema = Arc::new(Schema::new(vec![Field::new("lk", probe_dt.clone(), true)]));

        // 4 batches × 6,000 rows = 24,000 rows (>= 16,384 parallel threshold), heavy duplicates.
        let mut build_batches = Vec::new();
        let mut present = std::collections::HashSet::new();
        for bi in 0..4usize {
            let vals: Vec<ScalarValue> = (0..6000usize)
                .map(|i| {
                    if i % 17 == 0 {
                        ScalarValue::Null(dt.clone())
                    } else {
                        let k = ((bi * 1000 + (i % 2500)) as i64) * 2 - 2000;
                        make_scalar(&dt, k)
                    }
                })
                .collect();
            let col_vec = Vector::from_scalars(&dt, &vals).unwrap();
            let mut batch = RowVector::new(build_schema.clone(), vec![col_vec]).unwrap();
            if bi == 3 {
                let mask: Vec<bool> = (0..6000).map(|i| i % 2 == 0).collect();
                batch.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
            }
            for r in batch.active_indices() {
                match batch.column(0).get_scalar(r) {
                    ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => {
                        present.insert(v);
                    }
                    ScalarValue::Int32(v) | ScalarValue::Date32(v) => {
                        present.insert(i64::from(v));
                    }
                    _ => {}
                }
            }
            build_batches.push(batch);
        }

        let probe_raw: Vec<Option<i64>> = (-2010..=11_010i64)
            .step_by(7)
            .enumerate()
            .map(|(idx, v)| if idx % 13 == 0 { None } else { Some(v) })
            .collect();
        let probe_scalars: Vec<ScalarValue> = probe_raw
            .iter()
            .map(|opt| match opt {
                Some(v) => make_scalar(&probe_dt, *v),
                None => ScalarValue::Null(probe_dt.clone()),
            })
            .collect();
        let probe_vec = Vector::from_scalars(&probe_dt, &probe_scalars).unwrap();
        let mut probe_batch = RowVector::new(probe_schema.clone(), vec![probe_vec]).unwrap();
        let probe_mask: Vec<bool> = (0..probe_raw.len()).map(|i| i % 3 != 1).collect();
        probe_batch.selection = Some(SelectivityVector::from_bitmap(Bitmap::from_bools(
            &probe_mask,
        )));

        for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
            let pool = MemoryPool::new(64 << 20);
            let (batches, existence) = (build_batches.clone(), (Some(&[][..]), 4));
            let table = pooled(
                batches,
                &[col("rk")],
                join_type,
                existence,
                Some(&pool),
                &[],
            )
            .unwrap();
            assert!(
                table.index.as_ref().unwrap().int_bitset_info().is_some(),
                "expected IntBitset for {join_type:?} {dt:?}"
            );
            assert!(
                pool.reserved_bytes() < 16_384,
                "final bitset reservation should be tiny, got {}",
                pool.reserved_bytes()
            );

            // Check RF publication: LeftSemi publishes exact RF; LeftAnti publishes None.
            let rf = table.build_runtime_filter_at(0, "lk", &probe_dt, 0.2);
            if join_type == JoinType::LeftSemi {
                let rf = rf.expect("LeftSemi IntBitset must emit exact RF");
                assert!(rf.is_exact());
            } else {
                assert!(rf.is_none());
            }

            let expected: Vec<Option<i64>> = probe_raw
                .iter()
                .enumerate()
                .filter(|(i, _)| probe_mask[*i])
                .filter(|(_, opt)| {
                    let hit = opt.is_some_and(|v| present.contains(&v));
                    if join_type == JoinType::LeftAnti {
                        !hit
                    } else {
                        hit
                    }
                })
                .map(|(_, opt)| *opt)
                .collect();

            let got: Vec<_> = (probe_values(&table, &probe_batch, "lk").into_iter())
                .map(|value| match value {
                    ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Some(v),
                    ScalarValue::Int32(v) | ScalarValue::Date32(v) => Some(i64::from(v)),
                    ScalarValue::Null(_) => None,
                    other => panic!("unexpected scalar {other:?}"),
                })
                .collect();
            assert_eq!(
                got, expected,
                "mismatch for {join_type:?} {dt:?}->{probe_dt:?}"
            );
        }
    }

    // 2. Dictionary probe key exercises Lookup::probe + Probe::visit fallback on IntBitset.
    let i64_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    let existence = |batch: &RowVector, join_type, null_safe: &[bool]| {
        let (batches, columns) = (vec![batch.clone()], (Some(&[][..]), 2));
        pooled(batches, &[col("k")], join_type, columns, None, null_safe).unwrap()
    };
    let anti_table = existence(
        &int_batch(&i64_schema, [10, 20, 30]),
        JoinType::LeftAnti,
        &[],
    );
    assert!(
        anti_table
            .index
            .as_ref()
            .unwrap()
            .int_bitset_info()
            .is_some()
    );
    let mut dict_vals = ints([10, 15]);
    dict_vals.push(ScalarValue::Null(DataType::Int64));
    let dict_vec = Vector::Dictionary(DictionaryVector {
        indices: goose_vector::AlignedBuffer::from_slice(&[0u32, 1, 2, 1, 0, 1]),
        values: Arc::new(
            Vector::from_scalars(&DataType::Int64, &dict_vals)
                .unwrap()
                .to_flat(),
        ),
        nulls: None,
    });
    let dict_probe = RowVector::new(i64_schema.clone(), vec![dict_vec]).unwrap();
    let mut expected = ints([15, 0, 15, 15]);
    expected[1] = ScalarValue::Null(DataType::Int64);
    assert_eq!(probe_values(&anti_table, &dict_probe, "k"), expected);

    // 3. All-null build produces Storage::Empty (zero bytes) + empty LeftSemi RF; sparse
    //    i64::MIN..i64::MAX falls back to general lookup; null_equals_null skips bitset.
    let nulls = vec![ScalarValue::Null(DataType::Int64); 8];
    let null_batch = scalar_batch(i64_schema.clone(), &[&nulls]);
    let empty_semi = existence(&null_batch, JoinType::LeftSemi, &[]);
    assert!(empty_semi.index.as_ref().unwrap().is_empty_storage());
    assert!(
        empty_semi
            .build_runtime_filter_at(0, "k", &DataType::Int64, 0.1)
            .is_some()
    );

    let sparse_batch = int_batch(&i64_schema, [i64::MIN, i64::MAX]);
    for null_safe in [false, true] {
        let table = existence(&sparse_batch, JoinType::LeftAnti, &[null_safe]);
        assert!(table.index.as_ref().unwrap().int_bitset_info().is_none());
    }
}

#[test]
fn existence_int_bitset_budget_admits_wide_dense_domain_and_respects_guards() {
    let i64_schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, true)]));
    // Single 16K-row chunk shallow-cloned across batches keeps test input allocation tiny (~128
    // KiB) while driving realistic SF100-scale active row counts (9.5M) over a 600M integer
    // span (~71.5 MiB).
    let chunk_batch = int_batch(&i64_schema, 1..=16_384);
    let span: i64 = 600_000_000;
    let bounds_batch = int_batch(&i64_schema, [1, 1 + span]);
    let expected_bitset_bytes = ((span as usize) / 64 + 1) * std::mem::size_of::<u64>();
    assert!(
        expected_bitset_bytes > 64 * 1024 * 1024,
        "test domain must exceed the legacy 64 MiB cap"
    );

    let mut probe_keys = ints([0, 1, 42, 16_385, span, 1 + span, 2 + span]);
    probe_keys.push(ScalarValue::Null(DataType::Int64));
    let probe_batch = scalar_batch(i64_schema.clone(), &[&probe_keys]);
    let run_probe = |table: &HashJoinTable| probe_values(table, &probe_batch, "k");
    let expected_hits = ints([1, 42, 1 + span]);
    let semi = |batches, pool: &Arc<MemoryPool>| {
        let existence = (Some(&[][..]), 4);
        pooled(
            batches,
            &[col("k")],
            JoinType::LeftSemi,
            existence,
            Some(pool),
            &[],
        )
    };
    let has_bitset =
        |table: &HashJoinTable| table.index.as_ref().unwrap().int_bitset_info().is_some();

    // 1. Dense >64 MiB domain (9.5M active rows => density_cap ~76 MiB > 71.5 MiB) is admitted into
    //    IntBitset, accounts for the full bitset in MemoryPool reservation & peak_bytes, and probes
    //    identically.
    let mut dense_batches = vec![chunk_batch.clone(); 580];
    dense_batches.push(bounds_batch.clone());
    let wide_pool = MemoryPool::new(512 * 1024 * 1024);
    let wide_table = semi(dense_batches.clone(), &wide_pool).unwrap();
    assert!(
        has_bitset(&wide_table),
        "dense 600M-span LeftSemi build should use IntBitset under DEFAULT_MAX_DIRECT_BYTES"
    );
    assert!(
        wide_pool.reserved_bytes() >= expected_bitset_bytes,
        "retained pool reservation ({}) must reflect the 71.5 MiB bitset ({expected_bitset_bytes})",
        wide_pool.reserved_bytes()
    );
    assert!(
        wide_pool.peak_bytes() >= expected_bitset_bytes,
        "pool peak_bytes ({}) must reflect the 71.5 MiB bitset ({expected_bitset_bytes})",
        wide_pool.peak_bytes()
    );
    assert_eq!(run_probe(&wide_table), expected_hits);
    drop(wide_table);
    assert_eq!(wide_pool.reserved_bytes(), 0);

    // 2. Sparse 600M domain (~1M rows => density_cap ~8 MiB << 71.5 MiB) is rejected by density_cap
    //    and falls back cleanly to general lookup.
    let mut sparse_batches = vec![chunk_batch.clone(); 61];
    sparse_batches.push(bounds_batch);
    let sparse_pool = MemoryPool::new(512 * 1024 * 1024);
    let sparse_table = semi(sparse_batches, &sparse_pool).unwrap();
    assert!(
        !has_bitset(&sparse_table),
        "sparse 600M-span build with ~1M rows must be rejected by density_cap"
    );
    assert_eq!(run_probe(&sparse_table), expected_hits);
    drop(sparse_table);
    assert_eq!(sparse_pool.reserved_bytes(), 0);

    // 3. Tight MemoryPool (128 MiB => max_direct_bytes = 64 MiB < 71.5 MiB) refuses IntBitset and
    //    triggers MemoryLimitExceeded cleanly (allowing build_one_join to Grace-spill) with zero
    //    leaked reservation.
    let tight_pool = MemoryPool::new(128 * 1024 * 1024);
    // It rejects the 71.5 MiB bitset via the pool/2 guard and fails the fallback build cleanly.
    assert_oom(semi(dense_batches, &tight_pool));
    assert_eq!(tight_pool.reserved_bytes(), 0);

    // 4. End-to-end execution through `build_one_join`: when a tight memory pool (`pool / 2`)
    //    rejects `IntBitset` and the fallback build hits `MemoryLimitExceeded`, `build_one_join`
    //    catches the error and completes via Grace hash-join spill with exact output parity.
    let e2e_span: i64 = 32_000_000; // ~3.81 MiB bitset
    let e2e_schema = i64_schema.clone();
    let e2e_bounds = int_batch(&e2e_schema, [1, 1 + e2e_span]);
    // 37 × 16,384 ≈ 606K rows => density_cap ≈ 4.6 MiB > 3.81 MiB bitset;
    // 6 MiB pool => max_direct_bytes ≈ 3 MiB < 3.81 MiB (rejects IntBitset, triggers Grace spill).
    let mut e2e_build_batches = vec![chunk_batch; 37];
    e2e_build_batches.push(e2e_bounds);
    let mut e2e_probe_keys = ints([0, 1, 42, 16_385, 1 + e2e_span]);
    e2e_probe_keys.push(ScalarValue::Null(DataType::Int64));
    let e2e_probe_batch = scalar_batch(e2e_schema.clone(), &[&e2e_probe_keys]);
    let catalog = catalog([
        ("probe_t", &e2e_schema, vec![e2e_probe_batch]),
        ("build_t", &e2e_schema, e2e_build_batches),
    ]);
    let plan = goose_exec::planner::PhysicalPlan::HashJoin {
        left: scan("probe_t", &e2e_schema),
        right: scan("build_t", &e2e_schema),
        join_type: JoinType::LeftSemi,
        on: vec![(col("k"), col("k"))],
        null_equals_null: vec![false],
        filter: None,
        schema: e2e_schema.as_ref().clone(),
        output_projection: Some((vec![0], vec![])),
        build_side: Default::default(),
    };
    let spill_dir = std::env::temp_dir().join(format!(
        "goose_existence_bitset_grace_spill_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_cfg = goose_exec::ExecutionConfig {
        num_drivers: 4,
        memory_limit_bytes: Some(6 * 1024 * 1024),
        ..Default::default()
    };
    let mut spill_ctx = goose_exec::ExecutionContext::local(&spill_cfg, &catalog);
    spill_ctx.memory_pool = Some(MemoryPool::new(6 * 1024 * 1024));
    spill_ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
    let (out_batches, profile) = goose_exec::execute_physical_plan(&plan, &spill_ctx).unwrap();
    let mut got_e2e = Vec::new();
    for b in &out_batches {
        for r in b.active_indices() {
            match b.column(0).get_scalar(r) {
                ScalarValue::Int64(v) => got_e2e.push(v),
                other => panic!("unexpected scalar {other:?}"),
            }
        }
    }
    got_e2e.sort_unstable();
    assert_eq!(got_e2e, vec![1, 42, 1 + e2e_span]);
    assert!(
        profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
        "tight memory budget should complete via Grace hash-join spill"
    );
    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn hash_join_build_drains_input_columns_incrementally_and_preserves_all_key_modes() {
    use goose_vector::Bitmap;
    use goose_vector::SelectivityVector;

    let build_schema = Arc::new(Schema::new(vec![
        Field::new("k0", DataType::Int32, false),
        Field::new("k1", DataType::Int32, false),
        Field::new("v0", DataType::Int64, false),
        Field::new("v1", DataType::Decimal(15, 2), false),
        Field::new("dead", DataType::Int64, false),
    ]));

    let make_batches = |with_selection: bool| {
        let mut batches = Vec::new();
        let mut weaks = Vec::new();
        for b in 0..8_i32 {
            let mut k0 = Vec::with_capacity(256);
            let mut k1 = Vec::with_capacity(256);
            let mut v0 = Vec::with_capacity(256);
            let mut v1 = Vec::with_capacity(256);
            let mut dead = Vec::with_capacity(256);
            for r in 0..256_i32 {
                let id = b * 256 + r;
                k0.push(ScalarValue::Int32(id));
                k1.push(ScalarValue::Int32(id * 3));
                v0.push(ScalarValue::Int64(i64::from(id) * 10));
                v1.push(ScalarValue::Decimal128(i128::from(id) * 100, 15, 2));
                dead.push(ScalarValue::Int64(-i64::from(id)));
            }
            let cols: Vec<Vector> = vec![
                Vector::from_scalars(&DataType::Int32, &k0).unwrap(),
                Vector::from_scalars(&DataType::Int32, &k1).unwrap(),
                Vector::from_scalars(&DataType::Int64, &v0).unwrap(),
                Vector::from_scalars(&DataType::Decimal(15, 2), &v1).unwrap(),
                Vector::from_scalars(&DataType::Int64, &dead).unwrap(),
            ];
            for c in &cols {
                c.visit_allocations(&mut |id, _| weaks.push(id));
            }
            let mut rv = RowVector::new(build_schema.clone(), cols).unwrap();
            if with_selection && b % 2 == 1 {
                let mask: Vec<bool> = (0..256).map(|i| i % 2 == 0).collect();
                rv = rv.with_selection(SelectivityVector::from_bitmap(Bitmap::from_bools(&mask)));
            }
            batches.push(rv);
        }
        (batches, weaks)
    };

    // 1. Multi-batch Right join with pruned key columns (k0, k1), unused column (dead), and mixed
    //    SelectionVectors: verifies all input batch column Arcs are dropped and probe matches exact
    //    rows.
    let (batches, weaks) = make_batches(true);
    // Keep the input allocations alive while checking retention so the allocator
    // cannot hand a freed input address to a new build_batch allocation.
    let _held_batches = batches.clone();
    let pool = MemoryPool::new(64 * 1024 * 1024);
    let build = |batches, keys: &[Expr], join_type, columns: &[usize]| {
        let columns = (Some(columns), 4);
        pooled(
            batches,
            keys,
            join_type,
            columns,
            Some(&pool),
            &[false, false],
        )
        .unwrap()
    };
    let table = build(batches, &[col("k0"), col("k1")], JoinType::Right, &[2, 3]);
    let mut retained_ids = std::collections::HashSet::new();
    table.build_batch.visit_allocations(|id, _| {
        retained_ids.insert(id);
    });
    assert!(
        weaks.iter().all(|id| !retained_ids.contains(id)),
        "all multi-batch input column allocations must be released after column-by-column drain"
    );
    assert_eq!(table.build_batch.columns.len(), 2);
    assert_eq!(table.build_batch.num_rows, 4 * 256 + 4 * 128);

    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, false),
        Field::new("pk1", DataType::Int32, false),
    ]));
    // id=0 (in batch 0, kept), id=256 (batch 1 r=0, even -> kept), id=257 (batch 1 r=1, filtered).
    let int32s = |ids: &[i32], scale| {
        ids.iter()
            .map(|id| ScalarValue::Int32(id * scale))
            .collect::<Vec<_>>()
    };
    let probe_batch = scalar_batch(
        probe_schema.clone(),
        &[&int32s(&[0, 256, 257], 1), &int32s(&[0, 256, 257], 3)],
    );
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, true),
        Field::new("v0", DataType::Int64, true),
        Field::new("v1", DataType::Decimal(15, 2), true),
    ]));
    let out_proj = (vec![0], vec![2, 3]);
    let spec = ProbeSpec {
        probe_keys: &[col("pk0"), col("pk1")],
        residual_filter: None,
        output_schema: &out_schema,
        output_projection: Some(&out_proj),
        batch_size: 4096,
    };
    let mut got = Vec::new();
    let mut scratch = JoinProbeScratch::default();
    table
        .probe_with_scratch(&probe_batch, &spec, &mut scratch, |out| {
            for r in out.active_indices() {
                got.push((
                    out.column(0).get_scalar(r),
                    out.column(1).get_scalar(r),
                    out.column(2).get_scalar(r),
                ));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(
        got,
        vec![
            (
                ScalarValue::Int32(0),
                ScalarValue::Int64(0),
                ScalarValue::Decimal128(0, 15, 2),
            ),
            (
                ScalarValue::Int32(256),
                ScalarValue::Int64(2560),
                ScalarValue::Decimal128(25600, 15, 2),
            ),
        ]
    );
    drop(table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 2. Duplicate pruned bare-column key (`k0` used twice) must deduplicate cleanly without
    //    double-taking `col_vecs[0]`.
    let (dup_batches, dup_weaks) = make_batches(false);
    let _held_dup = dup_batches.clone();
    let dup_table = build(dup_batches, &[col("k0"), col("k0")], JoinType::Inner, &[2]);
    let mut dup_retained = std::collections::HashSet::new();
    dup_table.build_batch.visit_allocations(|id, _| {
        dup_retained.insert(id);
    });
    assert!(dup_weaks.iter().all(|id| !dup_retained.contains(id)));
    assert_eq!(dup_table.build_batch.num_rows, 8 * 256);
    drop(dup_table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 3. Mixed computed expression key (`k0 + 1`) + bare pruned column key (`k1`).
    let (expr_batches, expr_weaks) = make_batches(false);
    let _held_expr = expr_batches.clone();
    let expr_key = Expr::BinaryExpr {
        left: Box::new(col("k0")),
        op: goose_ir::BinaryOp::Add,
        right: Box::new(Expr::Literal(ScalarValue::Int32(1))),
        data_type: DataType::Int32,
    };
    let expr_table = build(expr_batches, &[expr_key, col("k1")], JoinType::Inner, &[2]);
    let mut expr_retained = std::collections::HashSet::new();
    expr_table.build_batch.visit_allocations(|id, _| {
        expr_retained.insert(id);
    });
    assert!(expr_weaks.iter().all(|id| !expr_retained.contains(id)));
    let expr_probe = scalar_batch(probe_schema, &[&int32s(&[11], 1), &int32s(&[10], 3)]);
    let expr_out_schema = Arc::new(Schema::new(vec![
        Field::new("pk0", DataType::Int32, true),
        Field::new("v0", DataType::Int64, true),
    ]));
    let expr_proj = (vec![0], vec![2]);
    let expr_spec = ProbeSpec {
        probe_keys: &[col("pk0"), col("pk1")],
        residual_filter: None,
        output_schema: &expr_out_schema,
        output_projection: Some(&expr_proj),
        batch_size: 4096,
    };
    let mut expr_got = Vec::new();
    expr_table
        .probe_with_scratch(&expr_probe, &expr_spec, &mut scratch, |out| {
            for r in out.active_indices() {
                expr_got.push(out.column(1).get_scalar(r));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(expr_got, vec![ScalarValue::Int64(100)]);
    drop(expr_table);
    assert_eq!(pool.reserved_bytes(), 0);

    // 4. Cross join with pruned columns skips key evaluation and drains cleanly.
    let (cross_batches, cross_weaks) = make_batches(false);
    let _held_cross = cross_batches.clone();
    let columns = (Some(&[2][..]), 4);
    let cross_table = pooled(
        cross_batches,
        &[],
        JoinType::Cross,
        columns,
        Some(&pool),
        &[],
    )
    .unwrap();
    let mut cross_retained = std::collections::HashSet::new();
    cross_table.build_batch.visit_allocations(|id, _| {
        cross_retained.insert(id);
    });
    assert!(cross_weaks.iter().all(|id| !cross_retained.contains(id)));
    assert_eq!(cross_table.build_batch.columns.len(), 1);
    assert_eq!(cross_table.build_batch.num_rows, 8 * 256);
    drop(cross_table);
    assert_eq!(pool.reserved_bytes(), 0);
}

#[test]
fn int_bitset_semi_anti_match_cross_type_probes() {
    use ScalarValue::*;
    let nullable = |mut values: Vec<ScalarValue>| {
        values.push(Null(values[0].data_type()));
        values
    };
    let (t, f) = (true, false);
    let numeric = vec![
        (
            nullable(vec![Int16(-3), Int16(1), Int16(40)]),
            vec![t, f, t, f],
        ),
        ([7, u32::MAX, 0].map(UInt32).to_vec(), vec![t, f, t]),
        ([u64::MAX, 40, 6].map(UInt64).to_vec(), vec![f, t, f]),
        (
            nullable(
                [7.0, 7.5, -0.0, f64::NAN, f64::INFINITY, -3.0]
                    .map(Float64)
                    .to_vec(),
            ),
            vec![t, f, t, f, f, t, f],
        ),
        (
            nullable(
                [700, 701, -300, 4_000]
                    .map(|v| Decimal128(v, 10, 2))
                    .to_vec(),
            ),
            vec![t, f, t, t, f],
        ),
    ];
    // 1970-01-01 = 0, 1970-01-11 = 10, 1970-01-21 = 20
    let day = 86_400_000_000;
    let dates = ["1970-01-11", "1970-01-12", "not-a-date", "1970-01-01"];
    let temporal = vec![
        (
            nullable(dates.map(|d| Utf8(d.into())).to_vec()),
            vec![t, f, f, t, f],
        ),
        (
            nullable(
                [10 * day, 10 * day + 1, 20 * day]
                    .map(TimestampMicros)
                    .to_vec(),
            ),
            vec![t, f, t, f],
        ),
    ];
    let builds = [
        (
            DataType::Int32,
            [-3, 0, 7, 40].map(Int32).to_vec(),
            &numeric,
        ),
        (DataType::Int64, ints([-3, 0, 7, 40]), &numeric),
        (
            DataType::Date32,
            [0, 10, 20].map(Date32).to_vec(),
            &temporal,
        ),
    ];
    for (build_dt, build_scalars, probes) in builds {
        let build_schema = Arc::new(Schema::new(vec![Field::new("rk", build_dt.clone(), true)]));
        let build_batch = scalar_batch(build_schema, &[&build_scalars]);
        for (probe_scalars, hits) in probes {
            let probe_dt = probe_scalars[0].data_type();
            let probe_schema =
                Arc::new(Schema::new(vec![Field::new("lk", probe_dt.clone(), true)]));
            let probe_batch = scalar_batch(probe_schema, &[probe_scalars]);
            for join_type in [JoinType::LeftSemi, JoinType::LeftAnti] {
                let (batches, existence) = (vec![build_batch.clone()], (Some(&[][..]), 2));
                let table = pooled(batches, &[col("rk")], join_type, existence, None, &[]).unwrap();
                assert!(
                    table.index.as_ref().unwrap().int_bitset_info().is_some(),
                    "expected an integer bitset for {build_dt:?}"
                );
                let expected: Vec<usize> = (0..probe_scalars.len())
                    .filter(|&row| hits[row] == (join_type == JoinType::LeftSemi))
                    .collect();
                let mut got: Vec<_> = probe_values(&table, &probe_batch, "lk")
                    .into_iter()
                    .map(|value| {
                        let same = |s: &ScalarValue| match (s, &value) {
                            (ScalarValue::Float64(a), ScalarValue::Float64(b)) => {
                                a.to_bits() == b.to_bits()
                            }
                            _ => *s == value,
                        };
                        probe_scalars.iter().position(same).unwrap()
                    })
                    .collect();
                got.sort_unstable();
                assert_eq!(
                    got, expected,
                    "{join_type:?} {build_dt:?} build against {probe_dt:?} probe"
                );
            }
        }
    }
}

/// One hot build key cannot be split by repartitioning, so the spilled join falls
/// back to joining build chunks. Semi and anti joins must still record only the
/// probe rows that matched, including under a residual comparing both sides.
#[test]
fn hot_key_grace_semi_and_anti_joins_record_only_matching_probe_rows() {
    const BUILD_ROWS: i64 = 400_000;
    let probe_schema = Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, false),
    ]);
    let build_schema = Schema::new(vec![
        Field::new("bk", DataType::Int64, false),
        Field::new("bv", DataType::Int64, false),
    ]);
    let probe_rows = [
        (Some(1), -1),
        (Some(1), BUILD_ROWS + 10),
        (Some(2), 0),
        (None, 0),
        (Some(1), BUILD_ROWS - 2),
        (Some(1), BUILD_ROWS - 1),
    ];
    let keys =
        probe_rows.map(|(k, _)| k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64));
    let probe = scalar_batch(
        Arc::new(probe_schema.clone()),
        &[&keys, &ints(probe_rows.map(|(_, v)| v))],
    );
    let build: Vec<RowVector> = (0..BUILD_ROWS)
        .step_by(16_384)
        .map(|start| {
            let end = (start + 16_384).min(BUILD_ROWS);
            RowVector::new(
                Arc::new(build_schema.clone()),
                vec![
                    Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from(vec![
                            1i64;
                            (end - start) as usize
                        ]),
                        nulls: None,
                    }),
                    Vector::Flat(goose_vector::FlatVector::Int64 {
                        values: goose_vector::AlignedBuffer::from((start..end).collect::<Vec<_>>()),
                        nulls: None,
                    }),
                ],
            )
            .unwrap()
        })
        .collect();
    let catalog = catalog([
        ("probe_t", &probe_schema, vec![probe]),
        ("build_t", &build_schema, build),
    ]);
    for (join_type, expected) in [
        (
            JoinType::LeftSemi,
            vec![(Some(1), -1), (Some(1), BUILD_ROWS - 2)],
        ),
        (
            JoinType::LeftAnti,
            vec![
                (None, 0),
                (Some(1), BUILD_ROWS - 1),
                (Some(1), BUILD_ROWS + 10),
                (Some(2), 0),
            ],
        ),
    ] {
        let plan = goose_exec::planner::PhysicalPlan::HashJoin {
            left: scan("probe_t", &probe_schema),
            right: scan("build_t", &build_schema),
            join_type,
            on: vec![(col("k"), col("bk"))],
            null_equals_null: vec![false],
            filter: Some(goose_ir::binary(
                col("bv"),
                goose_ir::BinaryOp::Gt,
                col("v"),
            )),
            schema: probe_schema.clone(),
            output_projection: None,
            build_side: Default::default(),
        };
        let collect = |batches: &[RowVector]| {
            let mut rows = Vec::new();
            for b in batches {
                for r in b.active_indices() {
                    let k = match b.column(0).get_scalar(r) {
                        ScalarValue::Int64(k) => Some(k),
                        _ => None,
                    };
                    let ScalarValue::Int64(v) = b.column(1).get_scalar(r) else {
                        panic!("unexpected payload");
                    };
                    rows.push((k, v));
                }
            }
            rows.sort_unstable();
            rows
        };
        let unbounded = goose_exec::ExecutionConfig::default();
        let (batches, _) = goose_exec::execute_physical_plan(
            &plan,
            &goose_exec::ExecutionContext::local(&unbounded, &catalog),
        )
        .unwrap();
        assert_eq!(collect(&batches), expected, "{join_type:?} in memory");

        let spill_dir = std::env::temp_dir().join(format!(
            "goose_hot_key_grace_{join_type:?}_{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&spill_dir).unwrap();
        let cfg = goose_exec::ExecutionConfig {
            num_drivers: 2,
            memory_limit_bytes: Some(2 << 20),
            ..Default::default()
        };
        let mut ctx = goose_exec::ExecutionContext::local(&cfg, &catalog);
        ctx.memory_pool = Some(MemoryPool::new(2 << 20));
        ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(&spill_dir)));
        let (batches, profile) = goose_exec::execute_physical_plan(&plan, &ctx).unwrap();
        assert_eq!(collect(&batches), expected, "{join_type:?} after spilling");
        assert!(
            profile.root.as_ref().unwrap().metrics.spilled_bytes > 0,
            "{join_type:?} must spill under a 2 MiB pool"
        );
        drop(ctx);
        let _ = std::fs::remove_dir_all(&spill_dir);
    }
}

#[test]
fn rf_memory_budget_scales_with_large_pools_and_bloom_steps_down_gracefully() {
    let _host = goose_ir::GlobalContext::isolated().build().enter();
    let pool_8m = MemoryPool::new(8 * 1024 * 1024);
    let pool_32m = MemoryPool::new(32 * 1024 * 1024);
    let pool_4g = MemoryPool::new(4usize * 1024 * 1024 * 1024);
    let pool_96g = MemoryPool::new(96usize * 1024 * 1024 * 1024);

    let mib = 1024 * 1024;
    for (pool, budget) in [
        (pool_8m, 256 * 1024),
        (pool_32m, mib),
        (pool_4g, 128 * mib),
        (pool_96g, 512 * mib),
    ] {
        assert_eq!(
            goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(Some(&pool)),
            budget
        );
    }
    for (limit, budget) in [
        (None, 128 * mib),
        (Some(4096 * mib), 128 * mib),
        (Some(64 * 1024 * mib), 512 * mib),
    ] {
        with_cgroup_limit(limit, || {
            assert_eq!(
                goose_exec::test_utils::operators::hash_join::rf_memory_budget_from_pool(None),
                budget
            );
        });
    }

    // 150,000 wide-span keys: default Bloom needs 512 KiB, half-Bloom needs 256 KiB;
    // under a 128 KiB budget (16,384 blocks = ~6.99 bits/key >= 6 bits/key), graceful step-down
    // must still build a selective Bloom instead of dropping to a no-op min-max range.
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)]));
    let batch = int_batch(&schema, (0..150_000).map(|i| i * 10_000 + 1));
    let mut table = table(vec![batch], schema, &[col("k")], JoinType::Inner);
    table.rf_memory_budget = 128 * 1024;
    let rf = table
        .build_runtime_filter_at(0, "k", &DataType::Int64, 0.1)
        .expect("runtime filter");
    assert!(
        rf.allocated_bytes() > 0 && rf.allocated_bytes() <= 128 * 1024,
        "expected stepped-down Bloom within 128 KiB budget, got {} bytes",
        rf.allocated_bytes()
    );
    let absent: Vec<i64> = (0..10_000i64).map(|i| i * 10_000 + 5_000).collect();
    let absent_vec = Vector::Flat(FlatVector::Int64 {
        values: goose_vector::AlignedBuffer::from_slice(&absent),
        nulls: None,
    });
    let surviving = rf.eval_on_vector(&absent_vec, None).active_count();
    assert!(
        surviving < 2_000,
        "expected stepped-down Bloom to prune >80% of absent keys, got {surviving}/10000"
    );
}

/// A right semi join with swapped inputs returns exactly the rows of the preserved
/// input that a left semi join returns: once per build row, including duplicate build
/// keys, across residual filters, null-safe keys, parallel drivers, spill and the wire.
#[test]
fn right_semi_join_matches_left_semi_join_with_swapped_inputs() {
    use std::collections::HashMap;

    use goose_exec::planner::PhysicalPlan;

    const PRESERVED: i64 = 40_000;
    let null = |ty: DataType| ScalarValue::Null(ty);
    let a_schema = Schema::new(vec![
        Field::new("a_k", DataType::Int64, true),
        Field::new("a_pay", DataType::Utf8, false),
        Field::new("a_v", DataType::Int64, false),
    ]);
    let b_schema = Schema::new(vec![
        Field::new("b_k", DataType::Int64, true),
        Field::new("b_w", DataType::Int64, false),
    ]);
    // Every preserved key appears twice with a distinct payload. Keys at or above
    // PRESERVED / 3 never reach the probe side.
    let a_key = |i: i64| (i % 17 != 0).then_some(i / 2);
    let a_cols: [Vec<ScalarValue>; 3] = [
        (0..PRESERVED)
            .map(|i| a_key(i).map_or(null(DataType::Int64), ScalarValue::Int64))
            .collect(),
        (0..PRESERVED)
            .map(|i| ScalarValue::Utf8(format!("payload-{i}")))
            .collect(),
        (0..PRESERVED).map(|i| ScalarValue::Int64(i % 7)).collect(),
    ];
    // Probe keys repeat, include NULLs, and include keys absent from the build side.
    let b_key = |j: i64| match j {
        _ if j % 13 == 0 => None,
        _ if j % 11 == 0 => Some(PRESERVED + j),
        _ => Some(j % (PRESERVED / 6)),
    };
    let probe_rows = PRESERVED * 3;
    let b_cols: [Vec<ScalarValue>; 2] = [
        (0..probe_rows)
            .map(|j| b_key(j).map_or(null(DataType::Int64), ScalarValue::Int64))
            .collect(),
        (0..probe_rows).map(|j| ScalarValue::Int64(j % 5)).collect(),
    ];
    let batches = |schema: &Schema, cols: &[Vec<ScalarValue>]| {
        let rows = cols[0].len();
        (0..rows)
            .step_by(8_192)
            .map(|start| {
                let end = (start + 8_192).min(rows);
                let slices: Vec<&[ScalarValue]> = cols.iter().map(|c| &c[start..end]).collect();
                scalar_batch(Arc::new(schema.clone()), &slices)
            })
            .collect::<Vec<_>>()
    };
    let catalog = catalog([
        ("a", &a_schema, batches(&a_schema, &a_cols)),
        ("b", &b_schema, batches(&b_schema, &b_cols)),
    ]);
    let join = |kind: JoinType, filter: Option<Expr>, null_safe: bool| {
        let (left, right, on) = if kind == JoinType::LeftSemi {
            (
                scan("a", &a_schema),
                scan("b", &b_schema),
                (col("a_k"), col("b_k")),
            )
        } else {
            (
                scan("b", &b_schema),
                scan("a", &a_schema),
                (col("b_k"), col("a_k")),
            )
        };
        PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left,
            right,
            join_type: kind,
            on: vec![on],
            null_equals_null: vec![null_safe],
            filter,
            schema: a_schema.clone(),
            output_projection: (kind == JoinType::RightSemi).then(|| (vec![], vec![0, 1, 2])),
        }
    };
    let rows = |batches: &[RowVector]| {
        let mut rows: Vec<_> = batches
            .iter()
            .flat_map(|b| b.active_indices().map(|i| b.get_row(i)).collect::<Vec<_>>())
            .map(|row| format!("{row:?}"))
            .collect();
        rows.sort_unstable();
        rows
    };
    let run = |plan: &PhysicalPlan, drivers: usize, spill: Option<&std::path::Path>| {
        let config = goose_exec::ExecutionConfig {
            num_drivers: drivers,
            ..Default::default()
        };
        let mut ctx = goose_exec::ExecutionContext::local(&config, &catalog);
        if let Some(dir) = spill {
            ctx.memory_pool = Some(MemoryPool::new(1 << 20));
            ctx.spill_runtime = Some(Arc::new(goose_io::DiskSpillRuntime::new(dir)));
        }
        let (batches, profile) = goose_exec::execute_physical_plan(plan, &ctx).unwrap();
        (rows(&batches), profile.root.unwrap().metrics.spilled_bytes)
    };
    let spill_dir = std::env::temp_dir().join(format!("goose_right_semi_{}", std::process::id()));
    std::fs::create_dir_all(&spill_dir).unwrap();

    let mut widest: HashMap<Option<i64>, i64> = HashMap::new();
    for j in 0..probe_rows {
        let w = widest.entry(b_key(j)).or_insert(0);
        *w = (*w).max(j % 5);
    }
    let residual = goose_ir::binary(col("a_v"), goose_ir::BinaryOp::Lt, col("b_w"));
    for filter in [None, Some(residual)] {
        for null_safe in [false, true] {
            let expected = {
                let mut rows: Vec<_> = (0..PRESERVED)
                    .filter(|&i| {
                        let key = a_key(i);
                        let w = (key.is_some() || null_safe)
                            .then(|| widest.get(&key))
                            .flatten();
                        w.is_some_and(|&w| filter.is_none() || i % 7 < w)
                    })
                    .map(|i| {
                        let row: Vec<_> = a_cols.iter().map(|c| c[i as usize].clone()).collect();
                        format!("{row:?}")
                    })
                    .collect();
                rows.sort_unstable();
                rows
            };
            let left = join(JoinType::LeftSemi, filter.clone(), null_safe);
            let right = join(JoinType::RightSemi, filter.clone(), null_safe);
            assert_eq!(run(&left, 4, None).0, expected);
            for drivers in [1, 4] {
                assert_eq!(run(&right, drivers, None).0, expected, "drivers={drivers}");
            }
            let (spilled, bytes) = run(&right, 4, Some(&spill_dir));
            assert_eq!(spilled, expected, "spilled right semi join");
            assert!(
                bytes > 0,
                "a 1 MiB pool must spill the preserved build side"
            );
            // Exercise diverse 4-driver interleavings (including seed=18, which fragments the
            // 13,760-row RightSemi output across partial spilled GooseFrame batches) under the
            // 1 MiB query pool so ResultCollect compaction never regresses.
            if filter.is_none() && null_safe {
                for seed in [1_u64, 4, 13, 18, 28, 32, 42, 47] {
                    let sim =
                        goose_ir::runtime::SimRuntime::new(goose_ir::runtime::SimConfig::new(seed));
                    let sim_ctx = goose_ir::GlobalContext::isolated()
                        .simulation(sim)
                        .parallelism(4)
                        .build();
                    let _guard = sim_ctx.enter();
                    let _driver = goose_exec::pool::enter_driver_host(Arc::clone(&sim_ctx));
                    let (sim_rows, sim_spilled) = run(&right, 4, Some(&spill_dir));
                    assert_eq!(sim_rows, expected, "sim seed={seed} right semi join");
                    assert!(
                        sim_spilled > 0,
                        "sim seed={seed} 1 MiB pool must spill preserved build side"
                    );
                }
            }

            let wire = goose_exec::wire_buf::encode_rkyv_bytes(&right);
            let mut decoded: PhysicalPlan = goose_exec::wire_buf::decode_rkyv_bytes(&wire).unwrap();
            assert!(matches!(
                decoded,
                PhysicalPlan::HashJoin {
                    join_type: JoinType::RightSemi,
                    ..
                }
            ));
            goose_exec::planner::build_side::prepare(&mut decoded, &catalog);
            let default_cfg = goose_exec::ExecutionConfig::default();
            let (batches, _) = goose_exec::execute_physical_plan(
                &decoded,
                &goose_exec::ExecutionContext::local(&default_cfg, &catalog),
            )
            .unwrap();
            assert_eq!(rows(&batches), expected);
        }
    }
    let _ = std::fs::remove_dir_all(&spill_dir);
}

#[test]
fn right_semi_early_stops_probe_when_all_matchable_build_rows_match_and_respects_hazards() {
    use std::any::Any;
    use std::collections::HashMap;
    use std::sync::atomic::AtomicUsize;

    use goose_exec::planner::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_ir::lit;
    use goose_vector::IoError;
    use goose_vector::IoMorsel;
    use goose_vector::MemoryTableSource;
    use goose_vector::ScanPlanStats;
    use goose_vector::TableSource;

    struct CountingTableSource {
        inner: MemoryTableSource,
        reads: Arc<AtomicUsize>,
    }

    impl TableSource for CountingTableSource {
        fn name(&self) -> &str {
            self.inner.name()
        }
        fn schema(&self) -> &Schema {
            self.inner.schema()
        }
        fn estimated_size_bytes(&self) -> Option<u64> {
            self.inner.estimated_size_bytes()
        }
        fn plan_morsels(
            &self,
            req: goose_vector::ScanPlanRequest<'_>,
        ) -> exn::Result<(Vec<IoMorsel>, ScanPlanStats), IoError> {
            self.inner.plan_morsels(req)
        }
        fn read_morsel(
            &self,
            morsel: &IoMorsel,
            batch_size: usize,
        ) -> exn::Result<Vec<RowVector>, IoError> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_morsel(morsel, batch_size)
        }
        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    let probe_schema = Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, false)]));
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("bk", DataType::Int64, true),
        Field::new("bv", DataType::Int64, false),
    ]));
    // 32 morsels: morsel 0 contains keys {1, 2} matching every matchable build row;
    // morsels 1..31 contain key 99; morsel 31 also contains 0 to trigger division-by-zero
    // when a fallible filter is present.
    let probe_batches: Vec<_> = (0..32)
        .map(|m| match m {
            0 => int_batch(&probe_schema, [1, 2]),
            31 => int_batch(&probe_schema, [99, 0]),
            _ => int_batch(&probe_schema, [99, 99]),
        })
        .collect();

    let build_batch = |rows: &[(Option<i64>, i64)]| {
        let keys: Vec<_> = (rows.iter())
            .map(|(k, _)| k.map_or(ScalarValue::Null(DataType::Int64), ScalarValue::Int64))
            .collect();
        scalar_batch(
            build_schema.clone(),
            &[&keys, &ints(rows.iter().map(|r| r.1))],
        )
    };
    // Sorted (key, value) build rows a right semi join returns.
    let rows = |batches: &[RowVector]| {
        let mut rows: Vec<(Option<i64>, i64)> = (batches.iter())
            .flat_map(|b| {
                (0..b.num_rows).map(|r| {
                    match (b.columns[0].get_scalar(r), b.columns[1].get_scalar(r)) {
                        (ScalarValue::Null(_), ScalarValue::Int64(v)) => (None, v),
                        (ScalarValue::Int64(k), ScalarValue::Int64(v)) => (Some(k), v),
                        other => panic!("unexpected row {other:?}"),
                    }
                })
            })
            .collect();
        rows.sort_unstable();
        rows
    };
    let make_catalog = |build_rows: Vec<(Option<i64>, i64)>| {
        let reads = Arc::new(AtomicUsize::new(0));
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "probe".to_string(),
            Arc::new(CountingTableSource {
                inner: MemoryTableSource::new(
                    "probe",
                    probe_schema.as_ref().clone(),
                    probe_batches.clone(),
                ),
                reads: Arc::clone(&reads),
            }),
        );
        let build_batch = if build_rows.is_empty() {
            RowVector::empty(Arc::clone(&build_schema))
        } else {
            build_batch(&build_rows)
        };
        catalog.insert(
            "build".to_string(),
            Arc::new(MemoryTableSource::new(
                "build",
                build_schema.as_ref().clone(),
                vec![build_batch],
            )),
        );
        (catalog, reads)
    };

    let right_semi_plan = |probe_input: PhysicalPlan| PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(probe_input),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("build", build_schema.as_ref().clone()),
        }),
        join_type: JoinType::RightSemi,
        on: vec![(col("pk"), col("bk"))],
        null_equals_null: vec![false],
        filter: None,
        schema: build_schema.as_ref().clone(),
        output_projection: Some((vec![], vec![0, 1])),
    };

    // 1 & 2. Matchable build rows with NULLs stop early on single driver (morsel 0 alone).
    let (catalog, reads) = make_catalog(vec![
        (Some(1), 10),
        (Some(2), 20),
        (None, 30),
        (Some(1), 40),
    ]);
    let plan = right_semi_plan(PhysicalPlan::Scan {
        spec: TableScanSpec::new("probe", probe_schema.as_ref().clone()),
    });
    let run_local = |plan: &PhysicalPlan,
                     cfg: &goose_exec::ExecutionConfig,
                     cat: &HashMap<String, Arc<dyn TableSource>>| {
        let mut prepared = plan.clone();
        goose_exec::planner::build_side::prepare(&mut prepared, cat);
        goose_exec::execute_physical_plan(&prepared, &goose_exec::ExecutionContext::local(cfg, cat))
    };
    let cfg1 = goose_exec::ExecutionConfig::default().with_num_drivers(1);
    let (batches, _) = run_local(&plan, &cfg1, &catalog).unwrap();
    let matched = [(Some(1), 10), (Some(1), 40), (Some(2), 20)];
    assert_eq!(rows(&batches), matched);
    assert_eq!(
        reads.load(Ordering::Relaxed),
        1,
        "RightSemi should stop after the first morsel marks all matchable build rows"
    );

    // Multi-driver execution: give every morsel `{1, 2}` across 64 morsels so whichever
    // driver finishes a morsel first trips early stop independently of scheduling order.
    let multi_batches = vec![int_batch(&probe_schema, [1, 2]); 64];
    let multi_reads = Arc::new(AtomicUsize::new(0));
    let mut multi_catalog = catalog.clone();
    multi_catalog.insert(
        "probe".to_string(),
        Arc::new(CountingTableSource {
            inner: MemoryTableSource::new("probe", probe_schema.as_ref().clone(), multi_batches),
            reads: Arc::clone(&multi_reads),
        }),
    );
    let cfg4 = goose_exec::ExecutionConfig::default().with_num_drivers(4);
    let (batches, _) = run_local(&plan, &cfg4, &multi_catalog).unwrap();
    assert_eq!(rows(&batches), matched);
    assert!(
        multi_reads.load(Ordering::Relaxed) < 64,
        "expected early probe termination across drivers, scanned {}",
        multi_reads.load(Ordering::Relaxed)
    );

    // 3. Empty build side terminates immediately without scanning any probe morsel.
    let (empty_catalog, empty_reads) = make_catalog(vec![]);
    let (batches, _) = run_local(&plan, &cfg1, &empty_catalog).unwrap();
    assert_eq!(batches.iter().map(|b| b.num_rows).sum::<usize>(), 0);
    assert_eq!(empty_reads.load(Ordering::Relaxed), 0);

    // 4. A fallible filter before RightSemi disables early stop so morsel 31's error surfaces.
    let (err_catalog, err_reads) = make_catalog(vec![(Some(1), 10), (Some(2), 20)]);
    let fallible_probe = PhysicalPlan::Filter {
        input: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe", probe_schema.as_ref().clone()),
        }),
        predicate: goose_ir::binary(lit(100i64), BinaryOp::IntDiv, col("pk")).gt(lit(0i64)),
    };
    let err_plan = right_semi_plan(fallible_probe);
    let res = run_local(&err_plan, &cfg1, &err_catalog);
    assert!(
        res.is_err(),
        "fallible probe step must not be skipped by RightSemi early termination"
    );
    assert_eq!(err_reads.load(Ordering::Relaxed), 32);

    // 5. A preceding Full join (emits_build_after_probe) disables RightSemi early stop
    // so the earlier join sees every probe morsel.
    let (full_catalog, full_reads) = make_catalog(vec![(Some(1), 10), (Some(2), 20)]);
    let mid_schema = Schema::new(vec![
        Field::new("mk", DataType::Int64, false),
        Field::new("mv", DataType::Int64, false),
    ]);
    let mut full_catalog = full_catalog;
    full_catalog.insert(
        "mid".to_string(),
        Arc::new(MemoryTableSource::new(
            "mid",
            mid_schema.clone(),
            vec![scalar_batch(
                Arc::new(mid_schema.clone()),
                &[&ints([99, 777]), &ints([1, 2])],
            )],
        )),
    );
    let full_schema = probe_schema.merge(&mid_schema);
    let chained = right_semi_plan(PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe", probe_schema.as_ref().clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("mid", mid_schema),
        }),
        join_type: JoinType::Full,
        on: vec![(col("pk"), col("mk"))],
        null_equals_null: vec![false],
        filter: None,
        schema: full_schema,
        output_projection: None,
    });
    let (batches, _) = run_local(&chained, &cfg1, &full_catalog).unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    assert_eq!(total_rows, 2);
    assert_eq!(
        full_reads.load(Ordering::Relaxed),
        32,
        "preceding Full join must disable RightSemi early probe termination"
    );

    // 6. Null-safe equality (`IS NOT DISTINCT FROM`) counts NULL build rows as matchable,
    // so early stop waits until a NULL probe row arrives (morsel 5) and stops before morsel 31.
    let nullable_probe_schema =
        Arc::new(Schema::new(vec![Field::new("pk", DataType::Int64, true)]));
    let nullable_batches: Vec<_> = (0..32)
        .map(|m| match m {
            0 => int_batch(&nullable_probe_schema, [1, 2]),
            5 => scalar_batch(
                nullable_probe_schema.clone(),
                &[&[ScalarValue::Null(DataType::Int64), 99i64.into()]],
            ),
            _ => int_batch(&nullable_probe_schema, [99, 99]),
        })
        .collect();
    let ns_reads = Arc::new(AtomicUsize::new(0));
    let mut ns_catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
    ns_catalog.insert(
        "probe".to_string(),
        Arc::new(CountingTableSource {
            inner: MemoryTableSource::new(
                "probe",
                nullable_probe_schema.as_ref().clone(),
                nullable_batches,
            ),
            reads: Arc::clone(&ns_reads),
        }),
    );
    ns_catalog.insert(
        "build".to_string(),
        Arc::new(MemoryTableSource::new(
            "build",
            build_schema.as_ref().clone(),
            vec![build_batch(&[(Some(1), 10), (Some(2), 20), (None, 30)])],
        )),
    );
    let ns_plan = PhysicalPlan::HashJoin {
        build_side: Default::default(),
        left: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("probe", nullable_probe_schema.as_ref().clone()),
        }),
        right: Box::new(PhysicalPlan::Scan {
            spec: TableScanSpec::new("build", build_schema.as_ref().clone()),
        }),
        join_type: JoinType::RightSemi,
        on: vec![(col("pk"), col("bk"))],
        null_equals_null: vec![true],
        filter: None,
        schema: build_schema.as_ref().clone(),
        output_projection: Some((vec![], vec![0, 1])),
    };
    let (batches, _) = run_local(&ns_plan, &cfg1, &ns_catalog).unwrap();
    assert_eq!(rows(&batches), [(None, 30), (Some(1), 10), (Some(2), 20)]);
    assert_eq!(
        ns_reads.load(Ordering::Relaxed),
        6,
        "null-safe RightSemi must scan through morsel 5 to match NULL build row then stop early"
    );
}

#[test]
fn cross_join_residual_filter_lazy_materialization_and_edge_cases() {
    use std::collections::HashMap;

    use goose_exec::ExecutionConfig;
    use goose_exec::PhysicalPlan;
    use goose_ir::BinaryOp;
    use goose_ir::TableScanSpec;
    use goose_ir::binary;
    use goose_vector::AlignedBuffer;
    use goose_vector::MemoryTableSource;
    use goose_vector::TableSource;

    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("p_keep", DataType::Int64, false),
        Field::new("p_flt", DataType::Int64, false),
        Field::new("p_drop", DataType::Int64, false),
    ]));
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("b_drop", DataType::Int64, false),
        Field::new("b_flt", DataType::Int64, false),
        Field::new("b_keep", DataType::Int64, false),
    ]));
    let out_schema = Schema::new(vec![
        Field::new("p_keep", DataType::Int64, false),
        Field::new("b_keep", DataType::Int64, false),
    ]);

    let make_batch = |schema: &Arc<Schema>, triples: &[(i64, i64, i64)]| {
        RowVector::new(
            Arc::clone(schema),
            vec![
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(
                        &triples.iter().map(|t| t.0).collect::<Vec<_>>(),
                    ),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(
                        &triples.iter().map(|t| t.1).collect::<Vec<_>>(),
                    ),
                    nulls: None,
                }),
                Vector::Flat(FlatVector::Int64 {
                    values: AlignedBuffer::from_slice(
                        &triples.iter().map(|t| t.2).collect::<Vec<_>>(),
                    ),
                    nulls: None,
                }),
            ],
        )
        .unwrap()
    };

    let run = |join_type: JoinType,
               probe_rows: &[(i64, i64, i64)],
               build_rows: &[(i64, i64, i64)],
               filter: Option<Expr>|
     -> Vec<(i64, i64)> {
        let mut catalog: HashMap<String, Arc<dyn TableSource>> = HashMap::new();
        catalog.insert(
            "probe".to_string(),
            Arc::new(MemoryTableSource::new(
                "probe",
                probe_schema.as_ref().clone(),
                if probe_rows.is_empty() {
                    vec![]
                } else {
                    vec![make_batch(&probe_schema, probe_rows)]
                },
            )),
        );
        catalog.insert(
            "build".to_string(),
            Arc::new(MemoryTableSource::new(
                "build",
                build_schema.as_ref().clone(),
                if build_rows.is_empty() {
                    vec![]
                } else {
                    vec![make_batch(&build_schema, build_rows)]
                },
            )),
        );
        let plan = PhysicalPlan::HashJoin {
            build_side: Default::default(),
            left: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("probe", probe_schema.as_ref().clone()),
            }),
            right: Box::new(PhysicalPlan::Scan {
                spec: TableScanSpec::new("build", build_schema.as_ref().clone()),
            }),
            join_type,
            on: vec![],
            null_equals_null: vec![],
            filter,
            schema: out_schema.clone(),
            output_projection: Some((vec![0], vec![2])),
        };
        let mut cfg = ExecutionConfig::default().with_num_drivers(1);
        cfg.batch_size = 3;
        let mut plan = plan;
        goose_exec::planner::build_side::prepare(&mut plan, &catalog);
        let (batches, _) = goose_exec::execute_physical_plan(
            &plan,
            &goose_exec::ExecutionContext::local(&cfg, &catalog),
        )
        .unwrap();
        let mut out = Vec::new();
        for batch in batches {
            for r in 0..batch.num_rows {
                let (ScalarValue::Int64(l), ScalarValue::Int64(rv)) =
                    (batch.column(0).get_scalar(r), batch.column(1).get_scalar(r))
                else {
                    unreachable!()
                };
                out.push((l, rv));
            }
        }
        out.sort_unstable();
        out
    };

    let probe_data = [(10, 1, 901), (20, 3, 902), (30, 5, 903), (40, 7, 904)];
    let build_data = [(801, 2, 100), (802, 4, 200), (803, 6, 300)];

    for join_type in [JoinType::Cross, JoinType::Inner] {
        // 1. Predicate references only non-projected columns (p_flt < b_flt), crosses
        //    chunk_limit=3.
        let lt = binary(col("p_flt"), BinaryOp::Lt, col("b_flt"));
        assert_eq!(
            run(join_type, &probe_data, &build_data, Some(lt.clone())),
            vec![
                (10, 100),
                (10, 200),
                (10, 300),
                (20, 200),
                (20, 300),
                (30, 300),
            ]
        );

        // 2. Zero matches under selective residual predicate.
        let no_match = binary(col("p_flt"), BinaryOp::Gt, lit(100_i64));
        assert!(run(join_type, &probe_data, &build_data, Some(no_match)).is_empty());

        // 3. Empty probe or empty build with residual filter.
        assert!(run(join_type, &[], &build_data, Some(lt.clone())).is_empty());
        assert!(run(join_type, &probe_data, &[], Some(lt)).is_empty());

        // 4. Constant residual predicates (empty residual_inputs: 0 columns materialized for
        //    filter).
        let always_true = binary(lit(1_i64), BinaryOp::Eq, lit(1_i64));
        let always_false = binary(lit(1_i64), BinaryOp::Eq, lit(2_i64));
        assert_eq!(
            run(
                join_type,
                &probe_data[..2],
                &build_data[..2],
                Some(always_true)
            ),
            vec![(10, 100), (10, 200), (20, 100), (20, 200)]
        );
        assert!(run(join_type, &probe_data, &build_data, Some(always_false)).is_empty());
    }
}

#[test]
fn cross_join_probe_range_matches_full_probe_across_tile_boundaries() {
    use goose_ir::BinaryOp;
    use goose_ir::binary;

    let probe_schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("p_tag", DataType::Int64, false),
    ]));
    let build_schema = Arc::new(Schema::new(vec![
        Field::new("b", DataType::Int64, false),
        Field::new("b_tag", DataType::Int64, false),
    ]));
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("p", DataType::Int64, false),
        Field::new("b", DataType::Int64, false),
    ]));
    let probe = scalar_batch(
        probe_schema.clone(),
        &[&ints(0..7), &ints((0..7).map(|i| i * 10))],
    );
    let build = scalar_batch(
        build_schema.clone(),
        &[&ints(0..11), &ints((0..11).map(|i| i * 100))],
    );
    let total_pairs = probe.num_rows * build.num_rows;
    let projection = (vec![0], vec![0]);
    let filter = binary(col("p"), BinaryOp::Lt, col("b"));

    let collect_pairs = |batches: &[RowVector]| -> Vec<(i64, i64)> {
        let mut out = Vec::new();
        for batch in batches {
            for r in batch.active_indices() {
                let (ScalarValue::Int64(p), ScalarValue::Int64(b)) =
                    (batch.column(0).get_scalar(r), batch.column(1).get_scalar(r))
                else {
                    unreachable!()
                };
                out.push((p, b));
            }
        }
        out
    };

    for join_type in [JoinType::Cross, JoinType::Inner] {
        let ht = Arc::new(table(
            vec![build.clone()],
            build_schema.clone(),
            &[],
            join_type,
        ));
        for residual in [None, Some(&filter)] {
            let expected = collect_pairs(
                &ht.probe_chunks(&probe, &[], residual, &out_schema, Some(&projection), 5)
                    .unwrap(),
            );
            for tile_size in [1usize, 3, 7, 13, total_pairs + 5] {
                let mut tiled_batches = Vec::new();
                let spec = ProbeSpec {
                    probe_keys: &[],
                    residual_filter: residual,
                    output_schema: &out_schema,
                    output_projection: Some(&projection),
                    batch_size: 4,
                };
                for start in (0..total_pairs).step_by(tile_size) {
                    let end = (start + tile_size).min(total_pairs);
                    ht.probe_cross_range(
                        &probe,
                        &spec,
                        start..end,
                        || false,
                        |batch| {
                            assert!((1..=spec.batch_size).contains(&batch.active_rows()));
                            tiled_batches.push(batch);
                            Ok(())
                        },
                    )
                    .unwrap();
                }
                assert_eq!(
                    collect_pairs(&tiled_batches),
                    expected,
                    "join_type={join_type:?} tile_size={tile_size} residual={}",
                    residual.is_some()
                );
            }
            // Empty and out-of-range slices must emit zero batches cleanly.
            let mut empty_batches = Vec::new();
            let spec = ProbeSpec {
                probe_keys: &[],
                residual_filter: residual,
                output_schema: &out_schema,
                output_projection: Some(&projection),
                batch_size: 4,
            };
            ht.probe_cross_range(
                &probe,
                &spec,
                5..5,
                || false,
                |b| {
                    empty_batches.push(b);
                    Ok(())
                },
            )
            .unwrap();
            ht.probe_cross_range(
                &probe,
                &spec,
                total_pairs..total_pairs + 10,
                || false,
                |b| {
                    empty_batches.push(b);
                    Ok(())
                },
            )
            .unwrap();
            assert!(empty_batches.is_empty());
        }
    }
}

#[test]
fn rejected_fanout_checks_for_cancellation_without_any_sink_output() {
    let probe_schema = Arc::new(Schema::new(vec![Field::new("p", DataType::Int64, false)]));
    let build_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Int64, false)]));
    let out_schema = Arc::new(probe_schema.merge(&build_schema));
    let probe = scalar_batch(probe_schema, &[&ints(0..1)]);
    let build = scalar_batch(build_schema.clone(), &[&ints(0..8192)]);
    let ht = Arc::new(table(vec![build], build_schema, &[], JoinType::Cross));
    let reject = col("b").gt(goose_ir::lit(8192_i64));
    let spec = ProbeSpec {
        probe_keys: &[],
        residual_filter: Some(&reject),
        output_schema: &out_schema,
        output_projection: None,
        batch_size: 8192,
    };
    let checks = std::cell::Cell::new(0);
    // No materializer flush can poll this signal. Only the checkpoint
    // inside a single probe row's long candidate list can observe it.
    let result = ht.probe_cross_range(
        &probe,
        &spec,
        0..8192,
        || {
            checks.set(checks.get() + 1);
            checks.get() >= 3
        },
        |_| panic!("no row passes the residual"),
    );
    assert_eq!(result.unwrap_err().code, goose_ir::ErrorCode::Cancelled);
    assert_eq!(checks.get(), 3);
}
