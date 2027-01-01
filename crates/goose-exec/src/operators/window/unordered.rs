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

//! Unordered whole-partition decimal window aggregation (`OVER (PARTITION BY ...)` without
//! `ORDER BY`, frame, or `FILTER`), built on `primitives::key_pack::PackedLayout`,
//! `primitives::open_addr::OpenAddrTable`, and `operators::hash_agg::ColumnarAccs`.

use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use goose_ir::AggFunc;
use goose_ir::DataType;
use goose_ir::ErrorCode;
use goose_ir::Expr;
use goose_ir::properties::column_slot;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::MutableBitmap;
use goose_vector::MutableBuffer;
use parking_lot::Mutex;

use crate::ExecError;
use crate::MemoryReservation;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::HashAggMode;
use crate::operators::hash_agg::numeric::wide_decimal::DECIMAL_LIMBS_BYTES;
use crate::operators::hash_agg::packed;
use crate::operators::hash_agg::slot::TypedAccCol;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::window::Arc;
use crate::operators::window::FlatVector;
use crate::operators::window::RowVector;
use crate::operators::window::ScalarValue;
use crate::operators::window::Schema;
use crate::operators::window::Vector;
use crate::operators::window::WindowExpr;
use crate::operators::window::WindowFunc;
use crate::pool::MorselThreadPool;
use crate::primitives::key_pack::PackedLayout;
use crate::primitives::key_pack::PackedWord;
use crate::primitives::key_pack::U192;
use crate::primitives::open_addr::MIN_TABLE_SLOTS;
use crate::primitives::open_addr::OpenAddrTable;
use crate::primitives::open_addr::ProbeInput;
use crate::primitives::scatter_agg_acc::fixed_accumulators;

const PARALLEL_MIN_ROWS: usize = 32_768;
const TILE: usize = 64;
const FLAG_KEY_VALID: u8 = 1 << 0;
const FLAG_VAL_VALID: u8 = 1 << 1;

#[derive(Clone, Copy)]
struct DecimalWindowSpec<'a> {
    value_slot: usize,
    func: WindowFunc,
    ty: &'a DataType,
    schema: &'a Schema,
    specs: &'a Arc<Vec<AggSpec>>,
    acc_stride: usize,
}

fn build_agg_spec(
    input_type: &DataType,
    func: WindowFunc,
    output_type: &DataType,
) -> (Arc<Vec<AggSpec>>, usize) {
    let agg_func = match func {
        WindowFunc::Min => AggFunc::Min,
        WindowFunc::Max => AggFunc::Max,
        WindowFunc::Sum => AggFunc::Sum,
        WindowFunc::Avg => AggFunc::Avg,
        _ => unreachable!("decimal_window only admits Min/Max/Sum/Avg"),
    };
    let wide_decimal_sum = matches!(
        (func, input_type, output_type),
        (
            WindowFunc::Sum,
            DataType::Decimal(in_p, _),
            DataType::Decimal(38, _)
        ) if *in_p > 18
    );
    let acc_stride = if func == WindowFunc::Avg || wide_decimal_sum {
        DECIMAL_LIMBS_BYTES
    } else {
        size_of::<i128>() + size_of::<u8>()
    };
    let spec = AggSpec {
        func: agg_func,
        arg_expr: Some(Expr::Literal(ScalarValue::Null(input_type.clone()))),
        extra_arg: None,
        extra_type: DataType::Null,
        filter_expr: None,
        order_by: Arc::from([]),
        distinct: false,
        ignore_nulls: false,
        limit: None,
        wide_decimal_sum,
        input_type: input_type.clone(),
        output_type: output_type.clone(),
        name: String::new(),
    };
    (Arc::new(vec![spec]), acc_stride)
}

#[inline(always)]
fn hash_packed_key<K: PackedWord>(key: K, is_null: bool) -> u64 {
    if is_null { 0 } else { key.hash() }
}

#[inline(always)]
fn part_index(hash: u64, part_mask: usize) -> usize {
    // Use high hash bits for partitioning so low bits remain independent for per-partition
    // open-addressing probing.
    ((hash >> 48) as usize) & part_mask
}

/// Packs a batch's partition key columns into `out_keys`.
///
/// For single-column layouts (`keys.len() == 1`), returns the key column's optional validity
/// bitmap so callers track SQL `NULL` via `OpenAddrTable::keys.null_group`. Multi-column
/// layouts encode per-column null bits inline in `K` and always return `None`.
fn pack_batch_keys<K: PackedWord>(
    batch: &RowVector,
    keys: &[usize],
    layout: &PackedLayout,
    out_keys: &mut Vec<K>,
) -> Option<Bitmap> {
    let n = batch.num_rows;
    out_keys.clear();
    out_keys.resize(n, K::default());
    if keys.len() == 1 {
        let flat = batch.column(keys[0]).to_flat();
        let reader = KeyColReader::from_flat(&flat);
        packed::encode(out_keys, layout.fields[0], &reader);
        return flat.nulls().cloned();
    }
    for (&slot, &field) in keys.iter().zip(&layout.fields) {
        let flat = batch.column(slot).to_flat();
        let reader = KeyColReader::from_flat(&flat);
        packed::encode(out_keys, field, &reader);
    }
    None
}

/// Probes one `<= 64`-row tile into `table`, admitting key storage and accumulator growth
/// against `charge`.
#[inline]
fn probe_tile<K: PackedWord>(
    table: &mut OpenAddrTable<K>,
    keys: &[K],
    valid_mask: Option<u64>,
    gids: &mut [u32],
    acc_stride: usize,
    charge: &mut MemoryReservation,
) -> exn::Result<(), ExecError> {
    let len = keys.len();
    let mut hashes = [0u64; TILE];
    for i in 0..len {
        let is_null = valid_mask.is_some_and(|bits| (bits >> i) & 1 == 0);
        hashes[i] = hash_packed_key(keys[i], is_null);
    }
    table.probe_groups(
        ProbeInput {
            keys,
            hashes: &hashes[..len],
            valid_mask,
        },
        &mut gids[..len],
        |key_bytes, acc_cap| {
            charge.try_resize(key_bytes.saturating_add(acc_cap.saturating_mul(acc_stride)))
        },
    )
}

#[inline]
fn bitmap_tile_mask(bitmap: Option<&Bitmap>, start: usize, len: usize) -> Option<u64> {
    let bm = bitmap?;
    let mut mask = 0u64;
    let mut any_null = false;
    for i in 0..len {
        if bm.is_set(start + i) {
            mask |= 1u64 << i;
        } else {
            any_null = true;
        }
    }
    any_null.then_some(mask)
}

#[inline]
fn flags_tile_mask(flags: &[u8]) -> Option<u64> {
    let mut mask = 0u64;
    let mut any_null = false;
    for (i, &f) in flags.iter().enumerate() {
        if (f & FLAG_KEY_VALID) != 0 {
            mask |= 1u64 << i;
        } else {
            any_null = true;
        }
    }
    any_null.then_some(mask)
}

fn finalize_single_col(table: &OpenAddrTable<impl Copy>) -> exn::Result<FlatVector, ExecError> {
    let mut cols = table
        .accs
        .emit_columns(0, table.num_groups(), HashAggMode::Single)?;
    Ok(cols
        .pop()
        .expect("single decimal aggregate emits one column")
        .to_flat())
}

// With no ordering every row is a peer. A whole-partition aggregate needs one
// result per key and one output value per row; the original payload stays in place.
pub fn decimal_window(
    batches: &[RowVector],
    input: &Schema,
    expr: &WindowExpr,
    schema: &Schema,
    workers: usize,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    if batches.iter().any(|b| b.selection.is_some())
        || !expr.order_by.is_empty()
        || expr.frame.is_some()
        || expr.filter.is_some()
        || !matches!(
            expr.func,
            WindowFunc::Min | WindowFunc::Max | WindowFunc::Sum | WindowFunc::Avg
        )
    {
        return Ok(None);
    }
    let [arg] = expr.args.as_slice() else {
        return Ok(None);
    };
    let Some(value_slot) = column_slot(arg, input) else {
        return Ok(None);
    };
    let input_type = &input.field(value_slot).data_type;
    if !matches!(input_type, DataType::Decimal(..)) {
        return Ok(None);
    }
    let Some(keys) = expr
        .partition_by
        .iter()
        .map(|key| column_slot(key, input))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    let ty = expr.get_type();
    if schema.len() != input.len() + 1
        || schema.field(input.len()).data_type != ty
        || !(matches!(ty, DataType::Decimal(..)) && expr.func != WindowFunc::Avg
            || ty == DataType::Float64 && expr.func == WindowFunc::Avg)
    {
        return Ok(None);
    }

    let (specs, acc_stride) = build_agg_spec(input_type, expr.func, &ty);
    let spec = DecimalWindowSpec {
        value_slot,
        func: expr.func,
        ty: &ty,
        schema,
        specs: &specs,
        acc_stride,
    };
    let total_rows: usize = batches.iter().map(|b| b.num_rows).sum();
    let allow_parallel = workers > 1 && batches.len() >= 2 && total_rows >= PARALLEL_MIN_ROWS;

    if keys.is_empty() {
        if allow_parallel
            && let Some(out) =
                parallel_ungrouped(batches, &spec, (workers, total_rows), reservation, check)?
        {
            return Ok(Some(out));
        }
        return sequential_ungrouped(batches, &spec, reservation, check).map(Some);
    }

    let key_types: Vec<DataType> = keys
        .iter()
        .map(|&slot| input.field(slot).data_type.clone())
        .collect();
    let non_null: Vec<bool> = keys
        .iter()
        .map(|&slot| {
            batches
                .iter()
                .all(|b| b.num_rows == 0 || !b.column(slot).may_have_nulls())
        })
        .collect();
    let Some(layout) = PackedLayout::fixed(&key_types, &non_null) else {
        return Ok(None);
    };

    if layout.bits <= 64 {
        run_partitioned::<u64>(
            batches,
            &keys,
            &layout,
            &spec,
            (allow_parallel, workers, total_rows),
            reservation,
            check,
        )
        .map(Some)
    } else if layout.bits <= 128 {
        run_partitioned::<u128>(
            batches,
            &keys,
            &layout,
            &spec,
            (allow_parallel, workers, total_rows),
            reservation,
            check,
        )
        .map(Some)
    } else {
        run_partitioned::<U192>(
            batches,
            &keys,
            &layout,
            &spec,
            (allow_parallel, workers, total_rows),
            reservation,
            check,
        )
        .map(Some)
    }
}

fn run_partitioned<K: PackedWord + Send + Sync + 'static>(
    batches: &[RowVector],
    keys: &[usize],
    layout: &PackedLayout,
    spec: &DecimalWindowSpec<'_>,
    (allow_parallel, workers, total_rows): (bool, usize, usize),
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    if allow_parallel
        && let Some(out) = parallel_partitioned::<K>(
            batches,
            keys,
            layout,
            spec,
            (workers, total_rows),
            reservation,
            check,
        )?
    {
        return Ok(out);
    }
    sequential_partitioned::<K>(batches, keys, layout, spec, reservation, check)
}

fn parallel_ungrouped(
    batches: &[RowVector],
    spec: &DecimalWindowSpec<'_>,
    (workers, total_rows): (usize, usize),
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let DecimalWindowSpec {
        value_slot,
        schema,
        specs,
        ..
    } = *spec;
    let eff = MorselThreadPool::effective_workers(total_rows, 16, workers).min(batches.len());
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    if let Err(err) = temporary.try_grow(eff.saturating_mul(largest).saturating_mul(16)) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    let num_chunks = eff.saturating_mul(4).min(batches.len()).max(1);
    let chunk_size = batches.len().div_ceil(num_chunks);
    let active_chunks = batches.len().div_ceil(chunk_size);
    let partials: Vec<exn::Result<ColumnarAccs, ExecError>> =
        MorselThreadPool::current().map(active_chunks, eff, |ci| {
            let start = ci * chunk_size;
            let end = (start + chunk_size).min(batches.len());
            let mut local = fixed_accumulators(specs, 1);
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                local.cols[0].update_global(
                    &specs[0],
                    batch.num_rows,
                    &[],
                    Some(batch.column(value_slot)),
                );
            }
            Ok(local)
        });

    let mut total = fixed_accumulators(specs, 1);
    for part in partials {
        let part = part?;
        total.merge_group_from(0, &part, 0);
    }
    drop(temporary);

    let scalar = total
        .emit_columns(0, 1, HashAggMode::Single)?
        .pop()
        .expect("single decimal aggregate emits one column")
        .get_scalar(0);
    emit_constant_batches(batches, schema, &scalar, reservation, check).map(Some)
}

fn sequential_ungrouped(
    batches: &[RowVector],
    spec: &DecimalWindowSpec<'_>,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let DecimalWindowSpec {
        value_slot,
        schema,
        specs,
        ..
    } = *spec;
    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    temporary.try_grow(largest.saturating_mul(48))?;
    let mut total = fixed_accumulators(specs, 1);
    for batch in batches {
        check()?;
        if batch.num_rows == 0 {
            continue;
        }
        total.cols[0].update_global(
            &specs[0],
            batch.num_rows,
            &[],
            Some(batch.column(value_slot)),
        );
    }
    drop(temporary);
    let scalar = total
        .emit_columns(0, 1, HashAggMode::Single)?
        .pop()
        .expect("single decimal aggregate emits one column")
        .get_scalar(0);
    emit_constant_batches(batches, schema, &scalar, reservation, check)
}

fn emit_constant_batches(
    batches: &[RowVector],
    schema: &Schema,
    scalar: &ScalarValue,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let descriptors = batches.len().saturating_mul(256 + schema.len() * 16);
    reservation.try_grow(descriptors)?;
    let out_schema = Arc::new(schema.clone());
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        check()?;
        if batch.num_rows != 0 {
            let mut columns = batch.columns.clone();
            columns.push(Vector::new_constant(scalar.clone(), batch.num_rows));
            result.push(RowVector {
                schema: out_schema.clone(),
                columns,
                num_rows: batch.num_rows,
                selection: None,
            });
        }
    }
    Ok(result)
}

struct ScatterShard<K> {
    keys: Vec<K>,
    values: Vec<i128>,
    flags: Vec<u8>,
}

struct FinalizedPartition<K> {
    table: OpenAddrTable<K>,
    values: FlatVector,
}

fn emit_parallel_col<K: PackedWord, T: Copy + Default + Send + Sync + 'static>(
    batch: &RowVector,
    keys: &[usize],
    layout: &PackedLayout,
    part_maps: &[Option<FinalizedPartition<K>>],
    part_mask: usize,
    keys_buf: &mut Vec<K>,
    extract: impl Fn(&FlatVector, usize) -> Option<T>,
) -> (goose_vector::AlignedBuffer<T>, Option<Bitmap>) {
    let key_nulls = pack_batch_keys(batch, keys, layout, keys_buf);
    let n = batch.num_rows;
    let mut vals = MutableBuffer::<T>::with_capacity(n);
    let mut valid = MutableBitmap::with_capacity(n);
    let mut has_null = false;
    for (row, &key) in keys_buf.iter().enumerate() {
        let is_null = key_nulls.as_ref().is_some_and(|b| !b.is_set(row));
        let h = hash_packed_key(key, is_null);
        let part = part_maps[part_index(h, part_mask)]
            .as_ref()
            .expect("every input key was inserted in pass 2");
        let gid = part
            .table
            .lookup_group(&key, h, is_null)
            .expect("every input key was inserted in pass 2") as usize;
        match extract(&part.values, gid) {
            Some(v) => {
                vals.push(v);
                valid.push(true);
            }
            None => {
                vals.push(T::default());
                valid.push(false);
                has_null = true;
            }
        }
    }
    (vals.freeze(), has_null.then(|| valid.freeze()))
}

fn parallel_partitioned<K: PackedWord + Send + Sync + 'static>(
    batches: &[RowVector],
    keys: &[usize],
    layout: &PackedLayout,
    spec: &DecimalWindowSpec<'_>,
    (workers, total_rows): (usize, usize),
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Option<Vec<RowVector>>, ExecError> {
    let DecimalWindowSpec {
        value_slot,
        func,
        ty,
        schema,
        specs,
        acc_stride,
    } = *spec;
    let eff = MorselThreadPool::effective_workers(total_rows, 16, workers).min(batches.len());
    let num_parts = (eff * 2).next_power_of_two().clamp(16, 128);
    let part_mask = num_parts - 1;
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();

    let mut temporary =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec parallel scatter");
    // Exact per-row scatter footprint (`K` + `i128` + 1B flags) plus per-worker flat decode.
    let scatter_row_bytes = size_of::<K>() + size_of::<i128>() + 1;
    let decode_per_row = keys
        .len()
        .saturating_mul(16)
        .saturating_add(size_of::<K>())
        .saturating_add(16);
    let scatter_bytes = total_rows
        .saturating_mul(scatter_row_bytes)
        .saturating_add(eff.saturating_mul(largest).saturating_mul(decode_per_row));
    if let Err(err) = temporary.try_grow(scatter_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    let pool = MorselThreadPool::current();
    // Pass 1: Exact per-worker partition count followed by exact-capacity scatter so skewed hot
    // keys never over-allocate beyond `total_rows * scatter_row_bytes`.
    let batch_chunks = batches.len().div_ceil(eff).max(1);
    let active_workers = batches.len().div_ceil(batch_chunks);
    let scattered: Vec<exn::Result<Vec<ScatterShard<K>>, ExecError>> =
        pool.map(active_workers, active_workers, |wi| {
            let start = wi * batch_chunks;
            let end = (start + batch_chunks).min(batches.len());
            let mut counts = vec![0usize; num_parts];
            let mut key_buf = Vec::new();
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let key_nulls = pack_batch_keys(batch, keys, layout, &mut key_buf);
                for (row, &key) in key_buf.iter().enumerate() {
                    let is_null = key_nulls.as_ref().is_some_and(|b| !b.is_set(row));
                    counts[part_index(hash_packed_key(key, is_null), part_mask)] += 1;
                }
            }
            let mut shards: Vec<ScatterShard<K>> = counts
                .iter()
                .map(|&c| ScatterShard {
                    keys: Vec::with_capacity(c),
                    values: Vec::with_capacity(c),
                    flags: Vec::with_capacity(c),
                })
                .collect();
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let FlatVector::Decimal128 { values, nulls, .. } =
                    batch.column(value_slot).to_flat()
                else {
                    return Err(ExecError::internal("Invalid decimal window input").into());
                };
                let vals = values.as_slice();
                let key_nulls = pack_batch_keys(batch, keys, layout, &mut key_buf);
                for (row, &key) in key_buf.iter().enumerate() {
                    let key_valid = key_nulls.as_ref().is_none_or(|b| b.is_set(row));
                    let val_valid = nulls.as_ref().is_none_or(|b| b.is_set(row));
                    let flags = (u8::from(key_valid) * FLAG_KEY_VALID)
                        | (u8::from(val_valid) * FLAG_VAL_VALID);
                    let p = part_index(hash_packed_key(key, !key_valid), part_mask);
                    let shard = &mut shards[p];
                    shard.keys.push(key);
                    shard.values.push(vals[row]);
                    shard.flags.push(flags);
                }
            }
            Ok(shards)
        });

    let mut per_part_inputs: Vec<Mutex<Vec<ScatterShard<K>>>> = (0..num_parts)
        .map(|_| Mutex::new(Vec::with_capacity(active_workers)))
        .collect();
    for worker_res in scattered {
        for (p, shard) in worker_res?.into_iter().enumerate() {
            if !shard.flags.is_empty() {
                per_part_inputs[p].get_mut().push(shard);
            }
        }
    }

    // Pass 2: Parallel per-partition `OpenAddrTable<K>` aggregation and finalization.
    let mem_pool = reservation.pool().cloned();
    let aborted = AtomicBool::new(false);
    let val_width = if func == WindowFunc::Avg { 8 } else { 16 };
    type PartitionOut<K> = (Option<FinalizedPartition<K>>, MemoryReservation);
    let part_maps_res: Vec<exn::Result<PartitionOut<K>, ExecError>> =
        pool.map(num_parts, eff.min(num_parts), |p| {
            let shards = std::mem::take(&mut *per_part_inputs[p].lock());
            let mut part_charge =
                MemoryReservation::new(mem_pool.clone(), "WindowExec parallel groups");
            if shards.is_empty() || aborted.load(Ordering::Relaxed) {
                return Ok((None, part_charge));
            }
            check()?;
            let mut table = OpenAddrTable::<K>::with_accumulators(MIN_TABLE_SLOTS, specs, 16);
            if let Err(err) = part_charge.try_resize(table.approx_memory_bytes()) {
                aborted.store(true, Ordering::Relaxed);
                return Err(err);
            }
            let mut gids = [0u32; TILE];
            for shard in shards {
                if aborted.load(Ordering::Relaxed) {
                    return Ok((None, part_charge));
                }
                check()?;
                let n = shard.keys.len();
                let mut offset = 0;
                while offset < n {
                    let len = (n - offset).min(TILE);
                    let valid_mask = if keys.len() == 1 {
                        flags_tile_mask(&shard.flags[offset..offset + len])
                    } else {
                        None
                    };
                    if let Err(err) = probe_tile(
                        &mut table,
                        &shard.keys[offset..offset + len],
                        valid_mask,
                        &mut gids,
                        acc_stride,
                        &mut part_charge,
                    ) {
                        aborted.store(true, Ordering::Relaxed);
                        return Err(err);
                    }
                    let TypedAccCol::Numeric(acc) = &mut table.accs.cols[0] else {
                        unreachable!("decimal window uses NumericAcc");
                    };
                    let chunk_flags = &shard.flags[offset..offset + len];
                    acc.update_decimal_slice(
                        &shard.values[offset..offset + len],
                        gids[..len]
                            .iter()
                            .enumerate()
                            .filter(|&(i, _)| (chunk_flags[i] & FLAG_VAL_VALID) != 0)
                            .map(|(i, &g)| (g as usize, i)),
                    );
                    offset += len;
                }
            }
            let finalized = finalize_single_col(&table)?;
            // Release accumulator state now that finalized per-group values are materialized.
            table.accs = ColumnarAccs::unpaired(Arc::new(Vec::new()));
            let finalized_bytes = table
                .num_groups()
                .saturating_mul(val_width)
                .saturating_add(table.num_groups().div_ceil(8));
            if let Err(err) =
                part_charge.try_resize(table.approx_memory_bytes().saturating_add(finalized_bytes))
            {
                aborted.store(true, Ordering::Relaxed);
                return Err(err);
            }
            Ok((
                Some(FinalizedPartition {
                    table,
                    values: finalized,
                }),
                part_charge,
            ))
        });

    drop(per_part_inputs);
    drop(temporary);

    let mut part_maps = Vec::with_capacity(num_parts);
    let mut part_charges = Vec::with_capacity(num_parts);
    for m in part_maps_res {
        match m {
            Ok((part, charge)) => {
                part_maps.push(part);
                part_charges.push(charge);
            }
            Err(err) if err.code == ErrorCode::MemoryLimitExceeded => return Ok(None),
            Err(err) => return Err(err),
        }
    }

    let mut emit_decode = MemoryReservation::new(
        reservation.pool().cloned(),
        "WindowExec parallel emit decode",
    );
    let emit_decode_bytes = eff
        .saturating_mul(largest)
        .saturating_mul(keys.len().saturating_mul(16).saturating_add(size_of::<K>()));
    if let Err(err) = emit_decode.try_grow(emit_decode_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    // Reserve flat output column buffers + batch descriptors before Pass 3; fall back cleanly to
    // the sequential dictionary path when flat output exceeds remaining memory.
    let out_bytes = total_rows
        .saturating_mul(val_width)
        .saturating_add(total_rows.div_ceil(8))
        .saturating_add(batches.len().saturating_mul(256 + schema.len() * 16));
    if let Err(err) = reservation.try_grow(out_bytes) {
        if err.code == ErrorCode::MemoryLimitExceeded {
            return Ok(None);
        }
        return Err(err);
    }

    let out_schema = Arc::new(schema.clone());
    let dec_meta = match ty {
        DataType::Decimal(p, s) => Some((*p, *s)),
        _ => None,
    };

    // Pass 3: Parallel chunked probe to emit flat Float64 / Decimal128 output vectors.
    let emit_chunks = eff.saturating_mul(4).min(batches.len()).max(1);
    let emit_chunk_size = batches.len().div_ceil(emit_chunks);
    let active_emit_chunks = batches.len().div_ceil(emit_chunk_size);
    let out_chunks_res: Vec<exn::Result<Vec<RowVector>, ExecError>> =
        pool.map(active_emit_chunks, eff, |ci| {
            let start = ci * emit_chunk_size;
            let end = (start + emit_chunk_size).min(batches.len());
            let mut chunk_out = Vec::with_capacity(end - start);
            let mut keys_buf = Vec::new();
            for batch in &batches[start..end] {
                check()?;
                if batch.num_rows == 0 {
                    continue;
                }
                let n = batch.num_rows;
                let vector = if func == WindowFunc::Avg {
                    let (values, nulls) = emit_parallel_col(
                        batch,
                        keys,
                        layout,
                        &part_maps,
                        part_mask,
                        &mut keys_buf,
                        |flat, gid| match flat {
                            FlatVector::Float64 { values, nulls } => nulls
                                .as_ref()
                                .is_none_or(|b| b.is_set(gid))
                                .then(|| values[gid]),
                            _ => unreachable!("Avg emits FlatVector::Float64"),
                        },
                    );
                    Vector::Flat(FlatVector::Float64 { values, nulls })
                } else {
                    let (precision, out_scale) = dec_meta.expect("Decimal result type");
                    let (values, nulls) = emit_parallel_col(
                        batch,
                        keys,
                        layout,
                        &part_maps,
                        part_mask,
                        &mut keys_buf,
                        |flat, gid| match flat {
                            FlatVector::Decimal128 { values, nulls, .. } => nulls
                                .as_ref()
                                .is_none_or(|b| b.is_set(gid))
                                .then(|| values[gid]),
                            _ => unreachable!("Min/Max/Sum emits FlatVector::Decimal128"),
                        },
                    );
                    Vector::Flat(FlatVector::Decimal128 {
                        values,
                        precision,
                        scale: out_scale,
                        nulls,
                    })
                };

                let mut columns = batch.columns.clone();
                columns.push(vector);
                chunk_out.push(RowVector {
                    schema: out_schema.clone(),
                    columns,
                    num_rows: n,
                    selection: None,
                });
            }
            Ok(chunk_out)
        });

    drop(emit_decode);
    drop(part_maps);
    drop(part_charges);

    let mut result = Vec::with_capacity(batches.len());
    for chunk in out_chunks_res {
        result.extend(chunk?);
    }
    Ok(Some(result))
}

fn sequential_partitioned<K: PackedWord>(
    batches: &[RowVector],
    keys: &[usize],
    layout: &PackedLayout,
    spec: &DecimalWindowSpec<'_>,
    reservation: &mut MemoryReservation,
    check: &(impl Fn() -> exn::Result<(), ExecError> + Sync),
) -> exn::Result<Vec<RowVector>, ExecError> {
    let DecimalWindowSpec {
        value_slot,
        func,
        schema,
        specs,
        acc_stride,
        ..
    } = *spec;
    let mut decode_res =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group decode");
    let largest = batches.iter().map(|b| b.num_rows).max().unwrap_or_default();
    decode_res.try_grow(largest.saturating_mul(48))?;
    let mut table_res =
        MemoryReservation::new(reservation.pool().cloned(), "WindowExec group state");
    let descriptors = batches.len().saturating_mul(256 + schema.len() * 16);
    reservation.try_grow(descriptors)?;

    let mut table = OpenAddrTable::<K>::with_accumulators(MIN_TABLE_SLOTS, specs, 16);
    table_res.try_resize(table.approx_memory_bytes())?;
    let mut indices = Vec::with_capacity(batches.len());
    let mut key_buf = Vec::new();
    for batch in batches {
        check()?;
        if batch.num_rows == 0 {
            continue;
        }
        reservation.try_grow(batch.num_rows.saturating_mul(size_of::<u32>()))?;
        let key_nulls = pack_batch_keys(batch, keys, layout, &mut key_buf);
        let n = batch.num_rows;
        let mut gids = vec![0u32; n];
        let mut offset = 0;
        while offset < n {
            let len = (n - offset).min(TILE);
            let valid_mask = bitmap_tile_mask(key_nulls.as_ref(), offset, len);
            probe_tile(
                &mut table,
                &key_buf[offset..offset + len],
                valid_mask,
                &mut gids[offset..offset + len],
                acc_stride,
                &mut table_res,
            )?;
            offset += len;
        }
        let val_flat = batch.column(value_slot).to_flat();
        let TypedAccCol::Numeric(acc) = &mut table.accs.cols[0] else {
            unreachable!("decimal window uses NumericAcc");
        };
        acc.update(
            &val_flat,
            gids.iter().enumerate().map(|(r, &g)| (g as usize, r)),
        );
        indices.push(gids);
    }

    let val_width = if func == WindowFunc::Avg { 8 } else { 16 };
    let dict_bytes = table
        .num_groups()
        .saturating_mul(val_width)
        .saturating_add(table.num_groups().div_ceil(8));
    reservation.try_grow(dict_bytes)?;
    let dict_values = Arc::new(finalize_single_col(&table)?);
    drop(table);
    drop(table_res);
    drop(decode_res);

    let out_schema = Arc::new(schema.clone());
    let mut indices = indices.into_iter();
    let mut result = Vec::with_capacity(batches.len());
    for batch in batches {
        check()?;
        if batch.num_rows != 0 {
            let vector = Vector::Dictionary(DictionaryVector {
                indices: indices
                    .next()
                    .expect("one group index vector per non-empty batch")
                    .into(),
                values: dict_values.clone(),
                nulls: None,
            });
            let mut columns = batch.columns.clone();
            columns.push(vector);
            result.push(RowVector {
                schema: out_schema.clone(),
                columns,
                num_rows: batch.num_rows,
                selection: None,
            });
        }
    }
    Ok(result)
}
