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

//! In-memory and spillable equality-delete key sets for Iceberg table scans.

use std::borrow::Cow;
use std::collections::HashMap;
use std::hash::Hash;
use std::hash::Hasher;
#[cfg(feature = "test-utils")]
use std::path::Path;
use std::sync::Arc;

use goose_ir::DataType;
use goose_ir::hash::TableSet;
use goose_ir::hash::hash_bytes;
use goose_vector::ContainerMemory;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::SpillWriterCharge;
use goose_vector::Vector;

use crate::IoError;
use crate::iceberg::reader::deletes::EqKeyValue;
use crate::iceberg::reader::deletes::MAX_DELETE_CACHE_BYTES;
use crate::local_io::IoMemoryCharge;

// The key schema is fixed by the equality field IDs. Flat byte keys live in one
// allocation; the open-addressed directory stores four-byte arena offsets.
#[derive(Default)]
pub(crate) struct ByteKeys {
    bytes: Vec<u8>,
    slots: Vec<u32>,
    count: usize,
}

fn take_key<'a>(bytes: &mut &'a [u8]) -> &'a [u8] {
    let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let key = &bytes[4..4 + len];
    *bytes = &bytes[4 + len..];
    key
}

impl ByteKeys {
    fn find(&self, key: &[u8]) -> usize {
        let mask = self.slots.len() - 1;
        let mut i = hash_bytes(key) as usize & mask;
        while self.slots[i] != 0 {
            let offset = self.slots[i] as usize - 1;
            if take_key(&mut &self.bytes[offset..]) == key {
                break;
            }
            i = (i + 1) & mask;
        }
        i
    }

    fn insert(&mut self, key: &[u8]) {
        if self.count * 4 >= self.slots.len() * 3 {
            let size = (self.slots.len() * 2).max(8);
            for slot in std::mem::replace(&mut self.slots, vec![0; size]) {
                if slot != 0 {
                    let i = self.find(take_key(&mut &self.bytes[slot as usize - 1..]));
                    self.slots[i] = slot;
                }
            }
        }
        let i = self.find(key);
        if self.slots[i] == 0 {
            // Resident runs are bounded by MAX_DELETE_CACHE_BYTES.
            self.slots[i] = self.bytes.len() as u32 + 1;
            self.bytes
                .extend_from_slice(&(key.len() as u32).to_le_bytes());
            self.bytes.extend_from_slice(key);
            self.count += 1;
        }
    }
}

// Record the canonical typed fields, never a digest. Variable values have
// explicit boundaries, including the nested canonical fields of a Variant.
#[derive(Default)]
struct KeyBuffer(Vec<u8>);

impl Hasher for KeyBuffer {
    fn write(&mut self, bytes: &[u8]) {
        self.0.extend_from_slice(bytes);
    }
    fn finish(&self) -> u64 {
        hash_bytes(&self.0)
    }
}

#[derive(Clone, Copy)]
enum Key<'a> {
    Integer(i128),
    Bytes(&'a [u8]),
}

impl<'a> Key<'a> {
    fn row(columns: &'a [Vector], row: usize, scratch: &'a mut KeyBuffer) -> Option<Self> {
        scratch.0.clear();
        if let [column] = columns {
            match EqKeyValue::from_row(column, row) {
                EqKeyValue::Null => return None,
                EqKeyValue::Int32(v) => return Some(Self::Integer(v.into())),
                EqKeyValue::Int64(v) => return Some(Self::Integer(v.into())),
                EqKeyValue::Integer(v) => return Some(Self::Integer(v)),
                EqKeyValue::Utf8(Cow::Borrowed(s)) => return Some(Self::Bytes(s.as_bytes())),
                EqKeyValue::Utf8(Cow::Owned(s)) => scratch.0.extend_from_slice(s.as_bytes()),
                value => value.hash(scratch),
            }
        } else {
            for v in columns {
                match EqKeyValue::from_row(v, row) {
                    EqKeyValue::Int32(v) => EqKeyValue::Integer(v.into()),
                    EqKeyValue::Int64(v) => EqKeyValue::Integer(v.into()),
                    value => value,
                }
                .hash(scratch);
            }
        }
        Some(Self::Bytes(&scratch.0))
    }

    fn with_bytes<T>(self, f: impl FnOnce(&[u8]) -> T) -> T {
        match self {
            Self::Integer(v) => f(&v.to_le_bytes()),
            Self::Bytes(b) => f(b),
        }
    }
}

pub(crate) enum Keys {
    Int32(TableSet<i32>),
    Int64(TableSet<i64>),
    Integer(TableSet<i128>),
    Bytes(ByteKeys),
}

impl Keys {
    pub(crate) fn new(single: Option<&DataType>) -> Self {
        match single {
            Some(DataType::Int32 | DataType::Date32) => Self::Int32(TableSet::default()),
            Some(DataType::Int64 | DataType::TimestampMicros) => Self::Int64(TableSet::default()),
            Some(
                DataType::Int8
                | DataType::Int16
                | DataType::UInt8
                | DataType::UInt16
                | DataType::UInt32
                | DataType::UInt64,
            ) => Self::Integer(TableSet::default()),
            _ => Self::Bytes(ByteKeys::default()),
        }
    }

    fn insert(&mut self, key: Key<'_>) {
        match (self, key) {
            (Self::Int32(s), Key::Integer(v)) => {
                s.insert(v as i32);
            }
            (Self::Int64(s), Key::Integer(v)) => {
                s.insert(v as i64);
            }
            (Self::Integer(s), Key::Integer(v)) => {
                s.insert(v);
            }
            (Self::Bytes(s), Key::Bytes(b)) => s.insert(b),
            _ => unreachable!("delete keys use the promoted column type"),
        }
    }

    fn contains(&self, key: Key<'_>) -> bool {
        match (self, key) {
            (Self::Int32(s), Key::Integer(v)) => i32::try_from(v).is_ok_and(|i| s.contains(&i)),
            (Self::Int64(s), Key::Integer(v)) => i64::try_from(v).is_ok_and(|i| s.contains(&i)),
            (Self::Integer(s), Key::Integer(v)) => s.contains(&v),
            (Self::Bytes(s), Key::Bytes(b)) => s.count != 0 && s.slots[s.find(b)] != 0,
            _ => false,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Int32(s) => s.len(),
            Self::Int64(s) => s.len(),
            Self::Integer(s) => s.len(),
            Self::Bytes(s) => s.count,
        }
    }

    pub(crate) fn retained_bytes(&self) -> usize {
        match self {
            Self::Int32(s) => s.capacity() * 6,
            Self::Int64(s) => s.capacity() * 11,
            Self::Integer(s) => s.capacity() * 20,
            Self::Bytes(s) => s.bytes.capacity() + s.slots.capacity() * 4,
        }
    }

    fn visit<E>(&self, mut f: impl FnMut(Key<'_>) -> Result<(), E>) -> Result<(), E> {
        match self {
            Self::Int32(s) => s.iter().try_for_each(|&v| f(Key::Integer(v.into()))),
            Self::Int64(s) => s.iter().try_for_each(|&v| f(Key::Integer(v.into()))),
            Self::Integer(s) => s.iter().try_for_each(|&v| f(Key::Integer(v))),
            Self::Bytes(s) => {
                let mut bytes = s.bytes.as_slice();
                while !bytes.is_empty() {
                    f(Key::Bytes(take_key(&mut bytes)))?;
                }
                Ok(())
            }
        }
    }
}

const SPILL_BLOCK: usize = 64 << 10;

pub(crate) struct SpillWriter {
    writer: crate::spill::DiskSpillFileWriter,
    root: tempfile::TempDir,
    chunks: Vec<Vec<usize>>,
    buffers: Vec<Vec<u8>>,
    charge: SpillWriterCharge,
    memory: Option<ContainerMemory>,
}

pub(crate) struct SpillKeys {
    reader: crate::spill::DiskSpillFileReader,
    _root: tempfile::TempDir,
    chunks: Vec<Vec<usize>>,
    memory: Option<ContainerMemory>,
}

fn partition(hash: u64, count: usize) -> usize {
    (hash >> (64 - count.trailing_zeros())) as usize
}

impl SpillWriter {
    fn new(budget: Option<ContainerMemory>) -> exn::Result<Self, IoError> {
        let count = budget.as_ref().map_or(128, |b| {
            let max_parts = (b.spill_limit() / 4 / SPILL_BLOCK).clamp(2, 32);
            1usize << (usize::BITS - 1 - max_parts.leading_zeros())
        });
        let mut charge = SpillWriterCharge::new(budget.as_ref().map(|b| b.spill_workspace()));
        charge
            .grow_to(count * SPILL_BLOCK, "Equality delete spill partitions")
            .map_err(IoError::from_vector)?;
        let root = tempfile::tempdir().map_err(|err| {
            IoError::internal(format!(
                "Cannot create equality delete scratch directory: {err}"
            ))
        })?;
        let writer =
            crate::DiskSpillRuntime::new(root.path()).create_disk_spill_file("equality")?;
        Ok(Self {
            writer,
            root,
            chunks: vec![Vec::new(); count],
            buffers: vec![Vec::new(); count],
            charge,
            memory: budget,
        })
    }

    fn flush(&mut self, part: usize) -> exn::Result<(), IoError> {
        let buf = &mut self.buffers[part];
        if !buf.is_empty() {
            self.chunks[part].push(self.writer.num_batches());
            self.writer.write_wire_chunk(buf)?;
            buf.clear();
        }
        Ok(())
    }

    fn push(&mut self, bytes: &[u8]) -> exn::Result<(), IoError> {
        let part = partition(hash_bytes(bytes), self.chunks.len());
        let len = u32::try_from(bytes.len())
            .map_err(|_| IoError::overflow("Equality delete key too large"))?;
        let size = 4 + bytes.len();
        if self.buffers[part].len() + size > SPILL_BLOCK {
            self.flush(part)?;
        }
        let capacity = self.chunks.len() * SPILL_BLOCK;
        if size > SPILL_BLOCK {
            self.charge
                .grow_to(capacity + size, "Equality delete spill key")
                .map_err(IoError::from_vector)?;
        }
        let buf = &mut self.buffers[part];
        if buf.capacity() < size {
            *buf = Vec::with_capacity(size.max(SPILL_BLOCK));
        }
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(bytes);
        if size > SPILL_BLOCK {
            self.flush(part)?;
            self.buffers[part] = Vec::new();
            self.charge.shrink_to(capacity);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self) -> exn::Result<SpillKeys, IoError> {
        for part in 0..self.buffers.len() {
            self.flush(part)?;
        }
        Ok(SpillKeys {
            reader: self.writer.finish_disk()?,
            _root: self.root,
            chunks: self.chunks,
            memory: self.memory,
        })
    }
}

impl SpillKeys {
    // Route surviving probes in bounded windows. Read only matching partitions,
    // one checksummed block at a time, and verify full bytes even on hash ties.
    fn remove(&self, columns: &[Vector], keep: &mut MutableBitmap) -> exn::Result<bool, IoError> {
        let mut charge = SpillWriterCharge::new(self.memory.as_ref().map(|b| b.spill_workspace()));
        let window = keep.len().min(4096);
        let index_bytes = window * std::mem::size_of::<(u64, usize)>();
        charge
            .grow_to(index_bytes, "Equality delete probe index")
            .map_err(IoError::from_vector)?;
        let mut probes = Vec::with_capacity(window);
        let mut scratch = KeyBuffer::default();
        let mut changed = false;
        for start in (0..keep.len()).step_by(4096) {
            probes.clear();
            for row in start..(start + 4096).min(keep.len()) {
                if keep.is_set(row)
                    && let Some(key) = Key::row(columns, row, &mut scratch)
                {
                    probes.push((key.with_bytes(hash_bytes), row));
                }
            }
            probes.sort_unstable();
            let mut pending = probes.as_slice();
            while let Some(&(first, _)) = pending.first() {
                let part = partition(first, self.chunks.len());
                let end =
                    pending.partition_point(|&(h, _)| partition(h, self.chunks.len()) == part);
                let (batch, rest) = pending.split_at(end);
                pending = rest;
                for &idx in &self.chunks[part] {
                    let bytes = self
                        .reader
                        .read_working_bytes(idx)
                        .expect("spill block exists");
                    charge
                        .grow_to(index_bytes + bytes, "Equality delete probe block")
                        .map_err(IoError::from_vector)?;
                    let block = self.reader.read_wire_chunk(idx)?;
                    let mut remaining = block.as_slice();
                    while !remaining.is_empty() {
                        let key = take_key(&mut remaining);
                        let hash = hash_bytes(key);
                        let at = batch.partition_point(|&(h, _)| h < hash);
                        for &(h, row) in &batch[at..] {
                            if h != hash {
                                break;
                            }
                            if keep.is_set(row)
                                && Key::row(columns, row, &mut scratch)
                                    .is_some_and(|v| v.with_bytes(|bytes| bytes == key))
                            {
                                keep.unset(row);
                                changed = true;
                            }
                        }
                    }
                }
            }
        }
        Ok(changed)
    }
}

pub struct EqualityDeleteSet {
    pub equality_ids: Vec<i32>,
    pub(crate) keys: Keys,
    has_null: bool,
    pub(crate) spill: Option<Box<SpillKeys>>,
    charge: IoMemoryCharge,
}

impl std::fmt::Debug for EqualityDeleteSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EqualityDeleteSet")
            .field("equality_ids", &self.equality_ids)
            .field("resident_keys", &self.keys.len())
            .field("spilled", &self.spill.is_some())
            .finish()
    }
}

pub(crate) fn delete_budget(memory: Option<&ContainerMemory>) -> usize {
    memory.map_or(MAX_DELETE_CACHE_BYTES, |b| {
        (b.effective_limit() / 8).min(MAX_DELETE_CACHE_BYTES)
    })
}

impl EqualityDeleteSet {
    pub(crate) fn new(equality_ids: Vec<i32>, keys: Keys, memory: Option<ContainerMemory>) -> Self {
        Self {
            equality_ids,
            keys,
            has_null: false,
            spill: None,
            charge: IoMemoryCharge::new(memory),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        !self.has_null && self.keys.len() == 0 && self.spill.is_none()
    }

    pub(crate) fn append(
        &mut self,
        columns: &[Vector],
        rows: usize,
        limit: usize,
        spill: &mut Option<SpillWriter>,
    ) -> exn::Result<(), IoError> {
        let mut scratch = KeyBuffer::default();
        let mut retained = self.keys.retained_bytes();
        for row in 0..rows {
            let Some(key) = Key::row(columns, row, &mut scratch) else {
                self.has_null = true;
                continue;
            };
            if let Some(writer) = spill {
                key.with_bytes(|b| writer.push(b))?;
                continue;
            }
            let huge = matches!(key, Key::Bytes(bytes) if bytes.len() > limit);
            if !huge {
                self.keys.insert(key);
                let next = self.keys.retained_bytes();
                if next == retained {
                    continue;
                }
                if next <= limit
                    && self
                        .charge
                        .grow_to(next, "Iceberg equality delete set")
                        .is_ok()
                {
                    retained = next;
                    continue;
                }
            }
            let mut writer = SpillWriter::new(self.charge.memory())?;
            self.keys.visit(|v| v.with_bytes(|b| writer.push(b)))?;
            self.keys = Keys::new(None);
            self.charge.shrink_to(0);
            if huge {
                key.with_bytes(|b| writer.push(b))?;
            }
            *spill = Some(writer);
        }
        Ok(())
    }

    pub(crate) fn finish(mut self, writer: Option<SpillWriter>) -> exn::Result<Self, IoError> {
        if let Some(writer) = writer {
            self.spill = Some(Box::new(writer.finish()?));
        }
        Ok(self)
    }
}

#[cfg(feature = "test-utils")]
impl EqualityDeleteSet {
    pub fn from_columns(
        equality_ids: Vec<i32>,
        columns: &[Vector],
        limit: usize,
    ) -> exn::Result<Self, IoError> {
        let single = (columns.len() == 1).then(|| columns[0].data_type());
        let mut set = Self::new(equality_ids, Keys::new(single.as_ref()), None);
        let mut writer = None;
        set.append(
            columns,
            columns[0].len(),
            limit.min(MAX_DELETE_CACHE_BYTES),
            &mut writer,
        )?;
        set.finish(writer)
    }

    pub fn spill_path(&self) -> Option<&Path> {
        self.spill.as_ref().map(|s| s.reader.file_path())
    }
}

#[derive(Debug)]
pub struct BoundEqualityDelete {
    pub(crate) table_col_indices: Vec<usize>,
    sets: Vec<Arc<EqualityDeleteSet>>,
    pub(crate) nested: Vec<(usize, Vec<String>, DataType)>,
}

impl BoundEqualityDelete {
    pub fn new(table_col_indices: Vec<usize>, sets: Vec<Arc<EqualityDeleteSet>>) -> Self {
        Self {
            table_col_indices,
            sets: collapse_same_id_delete_sets(sets),
            nested: Vec::new(),
        }
    }

    pub fn filter(
        &self,
        columns: &[Vector],
        rows: usize,
        selection: &mut Option<SelectivityVector>,
    ) -> exn::Result<bool, IoError> {
        let mut projected = Cow::Borrowed(columns);
        for (index, path, target) in &self.nested {
            let active = selection.as_ref();
            projected.to_mut()[*index] = goose_function::variant::eval_variant_field_path(
                &columns[*index],
                path,
                false,
                active,
            )
            .and_then(|values| goose_function::eval_cast(&values, active, target))
            .map_err(|e| IoError::new(e.code, e.message.clone()))?;
        }
        let columns = projected.as_ref();
        let mut keep = MutableBitmap::with_capacity(rows);
        let mut scratch = KeyBuffer::default();
        let mut changed = false;
        for row in 0..rows {
            if selection.as_ref().is_some_and(|s| !s.is_selected(row)) {
                keep.push(false);
                continue;
            }
            let key = Key::row(columns, row, &mut scratch);
            let deleted = self.sets.iter().any(|s| match key {
                None => s.has_null,
                Some(key) => s.keys.contains(key),
            });
            keep.push(!deleted);
            changed |= deleted;
        }
        for spill in self.sets.iter().filter_map(|s| s.spill.as_ref()) {
            changed |= spill.remove(columns, &mut keep)?;
        }
        if changed {
            *selection = Some(SelectivityVector::from_bitmap(keep.freeze()));
        }
        Ok(selection.as_ref().is_none_or(|s| s.active_count() != 0))
    }
}

// Preserve a dominant set by reference. Merge only when both the existing
// sets and the union can be retained, never reading spill files back here.
fn collapse_same_id_delete_sets(sets: Vec<Arc<EqualityDeleteSet>>) -> Vec<Arc<EqualityDeleteSet>> {
    if sets.len() <= 1 || sets.iter().any(|s| s.spill.is_some()) {
        return sets;
    }
    let total: usize = sets.iter().map(|s| s.keys.len()).sum();
    let (idx, largest) = sets
        .iter()
        .enumerate()
        .max_by_key(|(_, s)| s.keys.len())
        .unwrap();
    let dominant =
        (largest.keys.len() > (total - largest.keys.len()).saturating_mul(2)).then_some(idx);
    if dominant.is_some() && sets.len() == 2 {
        return sets;
    }
    if sets
        .iter()
        .any(|set| std::mem::discriminant(&set.keys) != std::mem::discriminant(&largest.keys))
    {
        return sets;
    }
    let keys = match &largest.keys {
        Keys::Int32(_) => Keys::Int32(TableSet::default()),
        Keys::Int64(_) => Keys::Int64(TableSet::default()),
        Keys::Integer(_) => Keys::Integer(TableSet::default()),
        Keys::Bytes(_) => Keys::Bytes(ByteKeys::default()),
    };
    let memory = largest.charge.memory();
    let mut union = EqualityDeleteSet::new(largest.equality_ids.clone(), keys, memory.clone());
    let limit = delete_budget(memory.as_ref());
    for (i, set) in sets.iter().enumerate() {
        if Some(i) == dominant {
            continue;
        }
        union.has_null |= set.has_null;
        if set
            .keys
            .visit(|key| {
                union.keys.insert(key);
                let size = union.keys.retained_bytes();
                if size > limit {
                    return Err(());
                }
                union
                    .charge
                    .grow_to(size, "Iceberg equality delete union")
                    .map_err(|_| ())
            })
            .is_err()
        {
            return sets;
        }
    }
    let mut result = Vec::with_capacity(2);
    if let Some(i) = dominant {
        result.push(Arc::clone(&sets[i]));
    }
    if !union.is_empty() {
        result.push(Arc::new(union));
    }
    result
}

pub(crate) fn collapse_file_equality_deletes(
    sets: Vec<Arc<EqualityDeleteSet>>,
) -> Vec<Arc<EqualityDeleteSet>> {
    if sets.len() <= 1 {
        return sets;
    }
    group_by_ids(sets)
        .into_iter()
        .flat_map(collapse_same_id_delete_sets)
        .collect()
}

pub(crate) fn group_by_ids(
    sets: impl IntoIterator<Item = Arc<EqualityDeleteSet>>,
) -> Vec<Vec<Arc<EqualityDeleteSet>>> {
    let mut groups = Vec::new();
    let mut indices = HashMap::new();
    for set in sets {
        let index = *indices.entry(set.equality_ids.clone()).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[index].push(set);
    }
    groups
}
