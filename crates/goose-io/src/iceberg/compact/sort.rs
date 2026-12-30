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

//! External sort and space-filling curve (Z-order / Hilbert) merge compaction for Iceberg.

use std::cmp::Ordering;
use std::cmp::Reverse;
use std::collections::BinaryHeap;

use goose_ir::ScalarValue;
use goose_vector::FlatVector;
use goose_vector::RowVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;

use crate::IoError;
use crate::iceberg::compact::CompactionExecution;
use crate::iceberg::compact::CompactionStrategy;
use crate::iceberg::compact::execute::RollingPartWriter;
use crate::iceberg::compact::execute::checkpoint;
use crate::iceberg::reader::IcebergTableSource;
use crate::spill::DiskSpillFileReader;
use crate::spill::DiskSpillFileWriter;
use crate::spill::DiskSpillRuntime;
use crate::table_source::TableSource;

const MERGE_FAN_IN: usize = 8;
const BATCH_ROWS: usize = 8192;

pub(crate) fn compact_sorted(
    src: &IcebergTableSource,
    morsels: &[crate::IoMorsel],
    keys: &SortSpec<'_>,
    rolling: &mut RollingPartWriter<'_, '_>,
) -> exn::Result<(), IoError> {
    let budget = goose_ir::GlobalContext::current()
        .memory_capacity_bytes()
        .map_or(64 << 20, |n| n / 32)
        .clamp(1 << 20, 128 << 20);
    let block = budget / MERGE_FAN_IN;
    let mut scratch = None;
    let mut runs = Vec::new();
    let mut buffered = Vec::new();
    let mut bytes = 0usize;

    for morsel in morsels {
        src.read_morsel_streaming(morsel, BATCH_ROWS, budget, &mut |batch| {
            checkpoint()?;
            let batch = batch.into_compact();
            if batch.num_rows == 0 {
                return Ok(true);
            }
            let charge = batch
                .approx_memory_bytes()
                .max(batch.decoded_bytes())
                .saturating_add(batch.num_rows * size_of::<u32>());
            if !buffered.is_empty() && bytes.saturating_add(charge) > budget {
                if scratch.is_none() {
                    let dir = tempfile::tempdir().map_err(|e| IoError::transport(e.to_string()))?;
                    scratch = Some((DiskSpillRuntime::new(dir.path()), dir));
                }
                let (disk, _) = scratch.as_ref().expect("spill runtime initialized");
                runs.push(spill_sorted(disk, &mut buffered, keys, block)?);
                bytes = 0;
            }
            bytes = bytes.saturating_add(charge);
            buffered.push(batch);
            Ok(true)
        })?;
    }
    let Some((disk, _)) = &scratch else {
        if !buffered.is_empty() {
            sort_run(&mut buffered, keys, &mut |batch| rolling.write_batch(batch))?;
        }
        return Ok(());
    };
    runs.push(spill_sorted(disk, &mut buffered, keys, block)?);

    // Keep adjacent runs together in every pass. Their ordinal is the stable
    // tie breaker, including when several merge levels are necessary.
    while runs.len() > MERGE_FAN_IN {
        let mut remaining = runs.into_iter();
        runs = Vec::new();
        while remaining.len() != 0 {
            let mut group: Vec<_> = remaining.by_ref().take(MERGE_FAN_IN).collect();
            if group.len() == 1 {
                runs.push(group.pop().unwrap());
                break;
            }
            let mut output = disk.create_disk_spill_file("compact_merge")?;
            merge_runs(group, keys, &mut |batch| {
                write_blocks(&mut output, batch, block)
            })?;
            runs.push(output.finish_disk()?);
        }
    }
    merge_runs(runs, keys, &mut |batch| rolling.write_batch(batch))
}

fn spill_sorted(
    disk: &DiskSpillRuntime,
    batches: &mut Vec<RowVector>,
    keys: &SortSpec<'_>,
    block: usize,
) -> exn::Result<DiskSpillFileReader, IoError> {
    let mut file = disk.create_disk_spill_file("compact_sort")?;
    sort_run(batches, keys, &mut |batch| {
        write_blocks(&mut file, batch, block)
    })?;
    file.finish_disk()
}

fn write_blocks(
    file: &mut DiskSpillFileWriter,
    batch: &RowVector,
    block: usize,
) -> exn::Result<(), IoError> {
    if batch.num_rows > 1 && batch.decoded_bytes() > block {
        let half = batch.num_rows / 2;
        write_blocks(file, &batch.slice(0, half), block)?;
        return write_blocks(file, &batch.slice(half, batch.num_rows - half), block);
    }
    file.write_streaming_batch(batch)?;
    Ok(())
}

type Emit<'a> = dyn FnMut(&RowVector) -> exn::Result<(), IoError> + 'a;

pub(crate) struct SortSpec<'a> {
    pub(crate) columns: Vec<usize>,
    pub(crate) work: CompactionExecution<'a>,
    pub(crate) bounds: Vec<(u128, u128)>,
}

fn coordinate(value: ScalarValue) -> u128 {
    let signed = |v: i128| (v as u128) ^ (1 << 127);
    let prefix = |bytes: &[u8]| {
        let mut buf = [0; 8];
        let n = bytes.len().min(8);
        buf[..n].copy_from_slice(&bytes[..n]);
        u64::from_be_bytes(buf) as u128
    };
    match value {
        ScalarValue::Date32(v) => signed(v.into()),
        ScalarValue::TimestampMicros(v) => signed(v.into()),
        ScalarValue::Decimal128(v, ..) => signed(v),
        ScalarValue::Boolean(v) => v as u128,
        ScalarValue::Float32(v) => coordinate(ScalarValue::Float64(v.into())),
        ScalarValue::Float64(v) => {
            let bits = goose_ir::types::canonical_f64_bits(v);
            (if bits >> 63 == 0 {
                bits ^ (1 << 63)
            } else {
                !bits
            }) as u128
        }
        ScalarValue::Utf8(s) => prefix(s.as_bytes()),
        ScalarValue::Binary(b) => prefix(&b),
        _ => value.as_integer().map_or(0, signed),
    }
}

pub(crate) fn curve_bounds(
    src: &IcebergTableSource,
    morsels: &[crate::IoMorsel],
    keys: &[usize],
) -> exn::Result<Vec<(u128, u128)>, IoError> {
    let files = src.try_data_files()?;
    let ids = src.field_ids();
    let mut bounds = vec![(u128::MAX, 0); keys.len()];
    for (slot, &k) in bounds.iter_mut().zip(keys) {
        let decode = |b: &std::collections::HashMap<i32, Vec<u8>>| {
            crate::iceberg::compact::plan::bound(
                &src.iceberg_fields()[k],
                b.get(&ids[k])?,
                &src.schema().fields[k].data_type,
            )
            .map(coordinate)
        };
        for file in &files {
            if let (Some(lo), Some(hi)) = (decode(&file.lower_bounds), decode(&file.upper_bounds)) {
                slot.0 = slot.0.min(lo);
                slot.1 = slot.1.max(hi);
            } else {
                // One normalization domain for all runs, including imported files without stats.
                for m in morsels {
                    checkpoint()?;
                    for batch in src.read_morsel(m, BATCH_ROWS)? {
                        for (range, &col) in bounds.iter_mut().zip(keys) {
                            for r in 0..batch.num_rows {
                                let v = batch.column(col).get_scalar(r);
                                if !v.is_null() {
                                    let c = coordinate(v);
                                    range.0 = range.0.min(c);
                                    range.1 = range.1.max(c);
                                }
                            }
                        }
                    }
                }
                return Ok(bounds);
            }
        }
    }
    Ok(bounds)
}

fn curve_key(spec: &SortSpec<'_>, columns: &[FlatVector], row: usize) -> u64 {
    let n = columns.len();
    let bits = 64 / n;
    let max = u64::MAX >> (64 - bits);
    let mut axes = [0u64; 4];
    for (i, &(lo, hi)) in spec.bounds.iter().enumerate() {
        let v = coordinate(columns[i].get_scalar(row)).saturating_sub(lo);
        let width = hi.saturating_sub(lo).max(1);
        let delta = v.min(width);
        axes[i] = if let Some(x) = delta.checked_mul(max as u128) {
            (x / width) as u64
        } else {
            (delta as f64 / width as f64 * max as f64) as u64
        };
    }
    if spec.work.strategy == CompactionStrategy::Hilbert && n > 1 {
        // Skilling's axes-to-transpose transform, then Gray encode.
        let mut q = 1 << (bits - 1);
        let mut mask = 0;
        while q > 1 {
            for i in 0..n {
                if axes[i] & q != 0 {
                    axes[0] ^= q - 1;
                } else {
                    let t = (axes[0] ^ axes[i]) & (q - 1);
                    axes[0] ^= t;
                    axes[i] ^= t;
                }
            }
            q >>= 1;
        }
        for i in 1..n {
            axes[i] ^= axes[i - 1];
        }
        q = 1 << (bits - 1);
        while q > 1 {
            if axes[n - 1] & q != 0 {
                mask ^= q - 1;
            }
            q >>= 1;
        }
        for axis in &mut axes[..n] {
            *axis ^= mask;
        }
    }
    let mut index = 0;
    for bit in (0..bits).rev() {
        for axis in &axes[..n] {
            index = (index << 1) | ((axis >> bit) & 1);
        }
    }
    index
}

struct SortKeys {
    columns: Vec<FlatVector>,
    directions: Vec<(bool, bool)>,
    curve: Vec<u64>,
}

fn sort_keys(batch: &RowVector, spec: &SortSpec<'_>) -> SortKeys {
    let columns: Vec<_> = spec
        .columns
        .iter()
        .map(|&c| batch.column(c).to_flat())
        .collect();
    let curve = if spec.bounds.is_empty() {
        Vec::new()
    } else {
        (0..batch.num_rows)
            .map(|r| curve_key(spec, &columns, r))
            .collect()
    };
    SortKeys {
        columns,
        directions: spec.work.directions.to_vec(),
        curve,
    }
}

fn sort_run(
    batches: &mut Vec<RowVector>,
    columns: &SortSpec<'_>,
    emit: &mut Emit<'_>,
) -> exn::Result<(), IoError> {
    let batch =
        RowVector::concat(batches[0].schema.clone(), batches).map_err(IoError::from_vector)?;
    batches.clear();
    let keys = sort_keys(&batch, columns);
    let cmp =
        |&a: &u32, &b: &u32| compare_keys(&keys, a as usize, &keys, b as usize).then(a.cmp(&b));
    let mut order: Vec<u32> = (0..batch.num_rows as u32).collect();
    if let Some((threads, scope)) = columns.work.parallel
        && batch.num_rows > BATCH_ROWS
    {
        let parts: Vec<_> = order
            .chunks_mut(batch.num_rows.div_ceil(threads))
            .map(parking_lot::Mutex::new)
            .collect();
        scope(parts.len(), &|i| parts[i].lock().sort_unstable_by(cmp));
        // The stable sort detects and merges the already ordered slices.
        order.sort_by(cmp);
    } else {
        order.sort_unstable_by(cmp);
    }
    for indices in order.chunks(BATCH_ROWS) {
        emit(&batch.take(indices))?;
    }
    Ok(())
}

struct Head {
    run: usize,
    row: usize,
    keys: SortKeys,
}

impl Ord for Head {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_keys(&self.keys, self.row, &other.keys, other.row).then(self.run.cmp(&other.run))
    }
}
impl PartialOrd for Head {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl PartialEq for Head {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other).is_eq()
    }
}
impl Eq for Head {}

fn merge_runs(
    files: Vec<DiskSpillFileReader>,
    keys: &SortSpec<'_>,
    emit: &mut Emit<'_>,
) -> exn::Result<(), IoError> {
    let mut heap = BinaryHeap::new();
    let mut blocks = Vec::new();
    for (run, file) in files.iter().enumerate() {
        let batch = file.read_batch(0)?;
        heap.push(Reverse(Head {
            run,
            row: 0,
            keys: sort_keys(&batch, keys),
        }));
        blocks.push(batch);
    }
    let mut next = [1; MERGE_FAN_IN];
    let mut start = [0; MERGE_FAN_IN];
    let mut order = Vec::with_capacity(BATCH_ROWS);
    while !heap.is_empty() {
        checkpoint()?;
        let mut counts = [0; MERGE_FAN_IN];
        let mut depleted = None;
        while order.len() < BATCH_ROWS {
            let mut head = heap.peek_mut().unwrap();
            let run = head.0.run;
            counts[run] += 1;
            order.push(run as u32);
            if head.0.row + 1 == blocks[run].num_rows {
                std::collections::binary_heap::PeekMut::pop(head);
                depleted = Some(run);
                break;
            }
            head.0.row += 1;
        }
        // Each input contributed a contiguous prefix. Gather those prefixes
        // column-wise, then apply the heap permutation without boxing rows.
        let mut pieces = Vec::with_capacity(files.len());
        let mut offsets = [0u32; MERGE_FAN_IN];
        let mut total = 0;
        for (run, batch) in blocks.iter().enumerate() {
            if counts[run] != 0 {
                pieces.push(batch.slice(start[run], counts[run]));
                start[run] += counts[run];
                offsets[run] = total;
                total += counts[run] as u32;
            }
        }
        if pieces.len() == 1 {
            emit(&pieces[0])?;
        } else {
            for slot in &mut order {
                let pos = &mut offsets[*slot as usize];
                *slot = *pos;
                *pos += 1;
            }
            let rows = RowVector::concat(pieces[0].schema.clone(), &pieces)
                .map_err(IoError::from_vector)?;
            emit(&rows.take(&order))?;
        }
        order.clear();
        if let Some(run) = depleted
            && next[run] < files[run].num_batches()
        {
            blocks[run] = files[run].read_batch(next[run])?;
            next[run] += 1;
            start[run] = 0;
            heap.push(Reverse(Head {
                run,
                row: 0,
                keys: sort_keys(&blocks[run], keys),
            }));
        }
    }
    Ok(())
}

fn compare_keys(left: &SortKeys, a: usize, right: &SortKeys, b: usize) -> Ordering {
    if !left.curve.is_empty() {
        let cmp = left.curve[a].cmp(&right.curve[b]);
        if !cmp.is_eq() {
            return cmp;
        }
    }
    left.columns
        .iter()
        .zip(&right.columns)
        .enumerate()
        .map(|(i, (l, r))| {
            let (desc, last) = left.directions.get(i).copied().unwrap_or_default();
            let cmp = compare_flat_at(l, a, r, b);
            let reverse = if l.is_null(a) || r.is_null(b) {
                last
            } else {
                desc
            };
            if reverse { cmp.reverse() } else { cmp }
        })
        .find(|c| !c.is_eq())
        .unwrap_or(Ordering::Equal)
}

#[inline]
fn compare_flat_at(left: &FlatVector, a: usize, right: &FlatVector, b: usize) -> Ordering {
    match (left.is_null(a), right.is_null(b)) {
        (true, true) => return Ordering::Equal,
        (true, false) => return Ordering::Less,
        (false, true) => return Ordering::Greater,
        _ => {}
    }
    match (left, right) {
        (FlatVector::Boolean { values: l, .. }, FlatVector::Boolean { values: r, .. }) => {
            l.is_set(a).cmp(&r.is_set(b))
        }
        (FlatVector::Int8 { values: l, .. }, FlatVector::Int8 { values: r, .. }) => l[a].cmp(&r[b]),
        (FlatVector::Int16 { values: l, .. }, FlatVector::Int16 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::Int32 { values: l, .. }, FlatVector::Int32 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::Int64 { values: l, .. }, FlatVector::Int64 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::UInt8 { values: l, .. }, FlatVector::UInt8 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::UInt16 { values: l, .. }, FlatVector::UInt16 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::UInt32 { values: l, .. }, FlatVector::UInt32 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::UInt64 { values: l, .. }, FlatVector::UInt64 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::Date32 { values: l, .. }, FlatVector::Date32 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (
            FlatVector::TimestampMicros { values: l, .. },
            FlatVector::TimestampMicros { values: r, .. },
        ) => l[a].cmp(&r[b]),
        (FlatVector::Decimal128 { values: l, .. }, FlatVector::Decimal128 { values: r, .. }) => {
            l[a].cmp(&r[b])
        }
        (FlatVector::Float32 { values: l, .. }, FlatVector::Float32 { values: r, .. }) => {
            let canonical = |v| f32::from_bits(goose_ir::types::canonical_f32_bits(v));
            canonical(l[a]).total_cmp(&canonical(r[b]))
        }
        (FlatVector::Float64 { values: l, .. }, FlatVector::Float64 { values: r, .. }) => {
            let canonical = |v| f64::from_bits(goose_ir::types::canonical_f64_bits(v));
            canonical(l[a]).total_cmp(&canonical(r[b]))
        }
        (
            FlatVector::Utf8 {
                views: l,
                buffers: lb,
                ..
            },
            FlatVector::Utf8 {
                views: r,
                buffers: rb,
                ..
            },
        ) => l[a].as_bytes(lb).cmp(r[b].as_bytes(rb)),
        (
            FlatVector::Binary {
                views: l,
                buffers: lb,
                ..
            },
            FlatVector::Binary {
                views: r,
                buffers: rb,
                ..
            },
        ) => l[a].0.cmp_view(&r[b].0, lb, rb),
        (
            FlatVector::Variant {
                slices: l,
                arena: la,
                ..
            },
            FlatVector::Variant {
                slices: r,
                arena: ra,
                ..
            },
        ) => l[a]
            .as_variant(la.as_slice())
            .cmp(&r[b].as_variant(ra.as_slice())),
        _ => unreachable!("all compaction runs share a schema"),
    }
}
