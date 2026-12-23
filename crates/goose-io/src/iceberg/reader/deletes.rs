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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::VecDeque;
use std::hash::Hash;
use std::hash::Hasher;
use std::path::Path;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::Ordering;

use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::hash::TableSet;
use goose_ir::hash::hash_bytes;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::ContainerMemory;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::SpillFileReader;
use goose_vector::SpillFileWriter;
use goose_vector::Vector;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::reader::FileReader;
use parquet::file::reader::RowGroupReader;
use parquet::file::reader::SerializedFileReader;
use roaring::RoaringTreemap;

use super::IcebergTableSource;
use super::TrackedFile;
use super::eq_delete_applies;
use super::evolution::find_parquet_col;
use super::evolution::match_parquet_column;
use super::evolution::promote_vector;
use super::normalize_data_file_key;
use super::pos_delete_applies;
use crate::error::IoError;
use crate::iceberg::deletion_vector::decode_puffin_dv_blob;
use crate::iceberg::deletion_vector::fetch_puffin_dv_blob_async;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector;
use crate::iceberg::deletion_vector::read_puffin_deletion_vector_from_store;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::metadata::resolve_iceberg_location;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::check_parquet_column;
use crate::iceberg::writer::POS_DELETE_FILE_PATH_FIELD_ID;
use crate::iceberg::writer::POS_DELETE_POS_FIELD_ID;
use crate::memory::IoMemoryCharge;
use crate::memory::SpillWriterCharge;
use crate::object_store::admitted_hot_bytes_async;
use crate::object_store::meta_pipeline::run_interleaved_fetch_decode;
use crate::parquet_reader::decode_rg_column_slice;
use crate::prefetch::ObjectStoreScanMode;

pub(super) type PosDeleteMap = HashMap<String, Arc<RoaringTreemap>>;
pub(super) type EqDeleteMap = HashMap<String, Arc<Vec<Arc<EqualityDeleteSet>>>>;

pub(super) struct ResolvedDeletes {
    pub(super) pos: PosDeleteMap,
    pub(super) eq: EqDeleteMap,
}

/// Canonical equality-delete key value supporting `Eq` + `Hash` across all Goose scalar
/// types, with Iceberg equality-delete semantics (`Null == Null`, canonical float bit equality).
#[derive(Debug, Clone)]
pub enum EqKeyValue<'a> {
    Null,
    Bool(bool),
    Int32(i32),
    Int64(i64),
    Float32(u32),
    Float64(u64),
    Decimal((i128, i8)),
    Utf8(Cow<'a, str>),
    Binary(Cow<'a, [u8]>),
    Integer(i128),
    Variant(goose_ir::VariantValue),
}

impl PartialEq for EqKeyValue<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Decimal(a), Self::Decimal(b)) => a == b,
            (Self::Null, Self::Null) => true,
            (Self::Bool(a), Self::Bool(b)) => a == b,
            (Self::Int32(a), Self::Int32(b)) => a == b,
            (Self::Int64(a), Self::Int64(b)) => a == b,
            (Self::Float32(a), Self::Float32(b)) => a == b,
            (Self::Float64(a), Self::Float64(b)) => a == b,
            (Self::Utf8(a), Self::Utf8(b)) => a == b,
            (Self::Binary(a), Self::Binary(b)) => a == b,
            (Self::Integer(a), Self::Integer(b)) => a == b,
            (Self::Variant(a), Self::Variant(b)) => a == b,
            _ => false,
        }
    }
}

impl Eq for EqKeyValue<'_> {}

impl Hash for EqKeyValue<'_> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            Self::Decimal(v) => v.hash(state),
            Self::Null => {}
            Self::Bool(v) => v.hash(state),
            Self::Int32(v) => v.hash(state),
            Self::Int64(v) => v.hash(state),
            Self::Float32(bits) => bits.hash(state),
            Self::Float64(bits) => bits.hash(state),
            Self::Utf8(s) => s.hash(state),
            Self::Binary(b) => b.hash(state),
            Self::Integer(n) => n.hash(state),
            Self::Variant(v) => v.hash(state),
        }
    }
}

#[cfg(feature = "test-utils")]
thread_local! {
    pub static ROW_KEY_READS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl<'a> EqKeyValue<'a> {
    fn from_row(vector: &'a Vector, row: usize) -> Self {
        #[cfg(feature = "test-utils")]
        ROW_KEY_READS.set(ROW_KEY_READS.get() + 1);
        match vector.decoded_row(row) {
            None => Self::Null,
            Some(DecodedRow::Constant(value)) => match value {
                ScalarValue::Utf8(s) => Self::Utf8(Cow::Borrowed(s)),
                ScalarValue::Binary(b) => Self::Binary(Cow::Borrowed(b)),
                _ => Self::from_scalar(value),
            },
            Some(DecodedRow::Flat(flat, index)) => match flat {
                FlatVector::Int32 { values, .. } | FlatVector::Date32 { values, .. } => {
                    Self::Int32(values[index])
                }
                FlatVector::Int64 { values, .. } | FlatVector::TimestampMicros { values, .. } => {
                    Self::Int64(values[index])
                }
                FlatVector::Utf8 { views, buffers, .. } => {
                    Self::Utf8(Cow::Borrowed(views[index].as_str(buffers)))
                }
                FlatVector::Binary { views, buffers, .. } => {
                    Self::Binary(Cow::Borrowed(views[index].0.as_bytes(buffers)))
                }
                _ => Self::from_scalar(&flat.get_scalar(index)),
            },
        }
    }

    pub(super) fn from_scalar(sv: &ScalarValue) -> Self {
        match sv {
            ScalarValue::Decimal128(v, _, s) => Self::Decimal(goose_ir::decimal::normalize(*v, *s)),
            ScalarValue::Null(_) => Self::Null,
            ScalarValue::Boolean(b) => Self::Bool(*b),
            ScalarValue::Int32(v) | ScalarValue::Date32(v) => Self::Int32(*v),
            ScalarValue::Int64(v) | ScalarValue::TimestampMicros(v) => Self::Int64(*v),
            ScalarValue::Float32(v) => Self::Float32(canonical_f32_bits(*v)),
            ScalarValue::Float64(v) => Self::Float64(canonical_f64_bits(*v)),
            ScalarValue::Utf8(s) => Self::Utf8(Cow::Owned(s.clone())),
            ScalarValue::Binary(b) => Self::Binary(Cow::Owned(b.clone())),
            ScalarValue::Int8(n) => Self::Integer(i128::from(*n)),
            ScalarValue::Int16(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt8(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt16(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt32(n) => Self::Integer(i128::from(*n)),
            ScalarValue::UInt64(n) => Self::Integer(i128::from(*n)),
            ScalarValue::Variant(v) => Self::Variant(v.clone()),
            _ => unreachable!("unsupported ScalarValue: {sv:?}"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum CanonicalPartitionValue {
    None,
    Int64(i64),
    Float64(u64),
    Other(EqKeyValue<'static>),
}

impl CanonicalPartitionValue {
    fn float(value: f64) -> Self {
        Self::Float64(if value.is_nan() {
            f64::NAN.to_bits()
        } else {
            value.to_bits()
        })
    }

    pub(super) fn from_opt_scalar(value: &Option<ScalarValue>) -> Self {
        match value {
            None => Self::None,
            Some(ScalarValue::Int32(n)) => Self::Int64(i64::from(*n)),
            Some(ScalarValue::Int64(n)) => Self::Int64(*n),
            Some(ScalarValue::Float32(f)) => Self::float(f64::from(*f)),
            Some(ScalarValue::Float64(f)) => Self::float(*f),
            Some(other) => Self::Other(EqKeyValue::from_scalar(other)),
        }
    }
}

pub(super) type PartitionBucketKey = (i32, Vec<(String, CanonicalPartitionValue)>);

pub fn partition_bucket_key(
    spec_id: i32,
    partition: &HashMap<String, Option<ScalarValue>>,
) -> PartitionBucketKey {
    let mut fields: Vec<(String, CanonicalPartitionValue)> = partition
        .iter()
        .map(|(k, v)| (k.clone(), CanonicalPartitionValue::from_opt_scalar(v)))
        .collect();
    fields.sort_by(|a, b| a.0.cmp(&b.0));
    (spec_id, fields)
}

/// Partition- and sequence-number-indexed lookup over surviving data files so
/// matching `D` delete files against `F` surviving data files runs in `O(D + F)`
/// instead of `O(D * F)`.
pub(super) struct SurvivingDataIndex<'a> {
    files: &'a [(String, &'a TrackedFile)],
    by_spec_partition: HashMap<PartitionBucketKey, Vec<usize>>,
    by_spec: HashMap<i32, Vec<usize>>,
    all_by_seq: Vec<usize>,
}

impl<'a> SurvivingDataIndex<'a> {
    pub(super) fn new(files: &'a [(String, &'a TrackedFile)]) -> Self {
        let mut by_spec_partition: HashMap<PartitionBucketKey, Vec<usize>> = HashMap::new();
        let mut by_spec: HashMap<i32, Vec<usize>> = HashMap::new();
        let mut all_by_seq: Vec<usize> = (0..files.len()).collect();

        for (idx, (_, tracked)) in files.iter().enumerate() {
            by_spec_partition
                .entry(partition_bucket_key(
                    tracked.spec_id,
                    &tracked.file.partition,
                ))
                .or_default()
                .push(idx);
            by_spec.entry(tracked.spec_id).or_default().push(idx);
        }

        let sort_by_seq = |indices: &mut [usize]| {
            indices.sort_unstable_by_key(|&idx| files[idx].1.sequence_number);
        };
        sort_by_seq(&mut all_by_seq);
        for indices in by_spec_partition.values_mut() {
            sort_by_seq(indices);
        }
        for indices in by_spec.values_mut() {
            sort_by_seq(indices);
        }

        Self {
            files,
            by_spec_partition,
            by_spec,
            all_by_seq,
        }
    }

    pub(super) fn any_pos_delete_applies(
        &self,
        delete: &TrackedFile,
        excluded_keys: Option<&HashSet<String>>,
    ) -> bool {
        let candidates = if delete.legacy_mixed_manifest {
            self.by_spec.get(&delete.spec_id).map(Vec::as_slice)
        } else {
            self.by_spec_partition
                .get(&partition_bucket_key(
                    delete.spec_id,
                    &delete.file.partition,
                ))
                .map(Vec::as_slice)
        };
        let Some(candidates) = candidates else {
            return false;
        };
        let end = candidates
            .partition_point(|&idx| self.files[idx].1.sequence_number <= delete.sequence_number);
        candidates[..end].iter().any(|&idx| {
            let (ref key, data) = self.files[idx];
            excluded_keys.is_none_or(|excluded| !excluded.contains(key))
                && pos_delete_applies(delete, data)
        })
    }

    fn eq_delete_candidates(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> &[usize] {
        let delete_unpartitioned = partition_specs.get(&delete.spec_id).is_none_or(|spec| {
            spec.fields
                .iter()
                .all(|field| field.transform.eq_ignore_ascii_case("void"))
        });
        let bucket = if delete_unpartitioned {
            Some(self.all_by_seq.as_slice())
        } else {
            self.by_spec_partition
                .get(&partition_bucket_key(
                    delete.spec_id,
                    &delete.file.partition,
                ))
                .map(Vec::as_slice)
        };
        let Some(bucket) = bucket else {
            return &[];
        };
        let end = bucket
            .partition_point(|&idx| self.files[idx].1.sequence_number < delete.sequence_number);
        &bucket[..end]
    }

    pub(super) fn any_eq_delete_applies(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> bool {
        self.eq_delete_candidates(delete, partition_specs)
            .iter()
            .any(|&idx| eq_delete_applies(delete, self.files[idx].1, partition_specs))
    }

    pub(super) fn matching_eq_delete_keys(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> Vec<String> {
        self.eq_delete_candidates(delete, partition_specs)
            .iter()
            .filter(|&&idx| eq_delete_applies(delete, self.files[idx].1, partition_specs))
            .map(|&idx| self.files[idx].0.clone())
            .collect()
    }
}

// The key schema is fixed by the equality field IDs. Flat byte keys live in one
// allocation; the open-addressed directory stores four-byte arena offsets.
#[derive(Default)]
struct ByteKeys {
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

enum Keys {
    Int32(TableSet<i32>),
    Int64(TableSet<i64>),
    Integer(TableSet<i128>),
    Bytes(ByteKeys),
}

impl Keys {
    fn new(single: Option<&DataType>) -> Self {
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

    fn retained_bytes(&self) -> usize {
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

struct SpillWriter {
    writer: crate::spill::DiskSpillFileWriter,
    root: tempfile::TempDir,
    chunks: Vec<Vec<usize>>,
    buffers: Vec<Vec<u8>>,
    charge: SpillWriterCharge,
}

struct SpillKeys {
    reader: crate::spill::DiskSpillFileReader,
    _root: tempfile::TempDir,
    chunks: Vec<Vec<usize>>,
}

fn partition(hash: u64, count: usize) -> usize {
    (hash >> (64 - count.trailing_zeros())) as usize
}

impl SpillWriter {
    fn new() -> exn::Result<Self, IoError> {
        let budget = ContainerMemory::current();
        let count = budget.as_ref().map_or(128, |b| {
            let max_parts = (b.spill_limit() / 4 / SPILL_BLOCK).clamp(2, 32);
            1usize << (usize::BITS - 1 - max_parts.leading_zeros())
        });
        let mut charge = SpillWriterCharge::new(budget.map(|b| b.spill_workspace()));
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

    fn finish(mut self) -> exn::Result<SpillKeys, IoError> {
        for part in 0..self.buffers.len() {
            self.flush(part)?;
        }
        Ok(SpillKeys {
            reader: self.writer.finish_disk()?,
            _root: self.root,
            chunks: self.chunks,
        })
    }
}

impl SpillKeys {
    // Route surviving probes in bounded windows. Read only matching partitions,
    // one checksummed block at a time, and verify full bytes even on hash ties.
    fn remove(&self, columns: &[Vector], keep: &mut MutableBitmap) -> exn::Result<bool, IoError> {
        let mut charge =
            SpillWriterCharge::new(ContainerMemory::current().map(|b| b.spill_workspace()));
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
    keys: Keys,
    has_null: bool,
    spill: Option<Box<SpillKeys>>,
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

fn delete_budget() -> usize {
    ContainerMemory::current().map_or(MAX_DELETE_CACHE_BYTES, |b| {
        (b.limit() / 8).min(MAX_DELETE_CACHE_BYTES)
    })
}

impl EqualityDeleteSet {
    fn new(equality_ids: Vec<i32>, keys: Keys) -> Self {
        Self {
            equality_ids,
            keys,
            has_null: false,
            spill: None,
            charge: IoMemoryCharge::new(ContainerMemory::current()),
        }
    }

    fn is_empty(&self) -> bool {
        !self.has_null && self.keys.len() == 0 && self.spill.is_none()
    }

    fn append(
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
            let mut writer = SpillWriter::new()?;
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

    fn finish(mut self, writer: Option<SpillWriter>) -> exn::Result<Self, IoError> {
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
        let mut set = Self::new(equality_ids, Keys::new(single.as_ref()));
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
    pub(super) table_col_indices: Vec<usize>,
    sets: Vec<Arc<EqualityDeleteSet>>,
}

impl BoundEqualityDelete {
    pub fn new(table_col_indices: Vec<usize>, sets: Vec<Arc<EqualityDeleteSet>>) -> Self {
        Self {
            table_col_indices,
            sets: collapse_same_id_delete_sets(sets),
        }
    }

    pub fn filter(
        &self,
        columns: &[Vector],
        rows: usize,
        selection: &mut Option<SelectivityVector>,
    ) -> exn::Result<bool, IoError> {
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
    let mut union = EqualityDeleteSet::new(largest.equality_ids.clone(), keys);
    let limit = delete_budget();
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

fn collapse_file_equality_deletes(
    sets: Vec<Arc<EqualityDeleteSet>>,
) -> Vec<Arc<EqualityDeleteSet>> {
    if sets.len() <= 1 {
        return sets;
    }
    let mut groups: Vec<(Vec<i32>, Vec<Arc<EqualityDeleteSet>>)> = Vec::new();
    let mut group_idx: HashMap<Vec<i32>, usize> = HashMap::new();
    for set in sets {
        let idx = *group_idx
            .entry(set.equality_ids.clone())
            .or_insert_with(|| {
                groups.push((set.equality_ids.clone(), Vec::new()));
                groups.len() - 1
            });
        groups[idx].1.push(set);
    }
    groups
        .into_iter()
        .flat_map(|(_, group)| collapse_same_id_delete_sets(group))
        .collect()
}

/// Maximum retained decoded delete-set bytes per `IcebergTableSource`.
const MAX_DELETE_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Maximum retained decoded delete-set entries per `IcebergTableSource`.
const MAX_DELETE_CACHE_ENTRIES: usize = 1024;
/// Check `ContainerMemory` every N rows during delete-file decoding.
const DELETE_DECODE_CHARGE_STRIDE: usize = 4096;

fn estimate_roaring_bytes(bm: &RoaringTreemap) -> usize {
    bm.serialized_size()
        .max(std::mem::size_of::<RoaringTreemap>())
}

fn estimate_pos_delete_map_bytes(map: &HashMap<String, RoaringTreemap>) -> usize {
    let mut total =
        map.capacity() * (std::mem::size_of::<String>() + std::mem::size_of::<RoaringTreemap>());
    for (k, v) in map {
        total = total.saturating_add(k.capacity());
        total = total.saturating_add(estimate_roaring_bytes(v));
    }
    total.max(std::mem::size_of::<HashMap<String, RoaringTreemap>>())
}

#[expect(
    dead_code,
    reason = "Enum variants retain Arc ownership of cached delete sets until evicted"
)]
enum ResidentDeleteEntry {
    Dv(Arc<RoaringTreemap>),
    Pos(Arc<HashMap<String, RoaringTreemap>>),
    Eq(Arc<EqualityDeleteSet>),
}

/// Bounded per-table-source cache of decoded Iceberg delete files and deletion vectors.
///
/// Live scans deduplicate via `Weak::upgrade()`, while resident retention is capped by both
/// entry count and estimated byte budget (and metered against `ContainerMemory`).
pub(super) struct LazyDeleteCache {
    dv_bitmaps: HashMap<(String, i64, i64), Weak<RoaringTreemap>>,
    pos_delete_files: HashMap<String, Weak<HashMap<String, RoaringTreemap>>>,
    eq_delete_files: HashMap<(String, Vec<i32>), Weak<EqualityDeleteSet>>,
    resident: VecDeque<(ResidentDeleteEntry, usize)>,
    resident_bytes: usize,
    resident_charge: IoMemoryCharge,
    resident_eq_bytes: usize,
    max_bytes: usize,
    max_entries: usize,
}

impl Default for LazyDeleteCache {
    fn default() -> Self {
        Self::with_limits(MAX_DELETE_CACHE_BYTES, MAX_DELETE_CACHE_ENTRIES)
    }
}

impl LazyDeleteCache {
    fn with_limits(max_bytes: usize, max_entries: usize) -> Self {
        Self {
            dv_bitmaps: HashMap::new(),
            pos_delete_files: HashMap::new(),
            eq_delete_files: HashMap::new(),
            resident: VecDeque::new(),
            resident_bytes: 0,
            resident_charge: IoMemoryCharge::new(ContainerMemory::current()),
            resident_eq_bytes: 0,
            max_bytes,
            max_entries,
        }
    }

    fn get_dv(&self, key: &(String, i64, i64)) -> Option<Arc<RoaringTreemap>> {
        self.dv_bitmaps.get(key)?.upgrade()
    }

    fn contains_dv(&self, key: &(String, i64, i64)) -> bool {
        self.dv_bitmaps
            .get(key)
            .is_some_and(|weak| weak.strong_count() > 0)
    }

    fn get_pos(&self, key: &str) -> Option<Arc<HashMap<String, RoaringTreemap>>> {
        self.pos_delete_files.get(key)?.upgrade()
    }

    fn contains_pos(&self, key: &str) -> bool {
        self.pos_delete_files
            .get(key)
            .is_some_and(|weak| weak.strong_count() > 0)
    }

    fn get_eq(&self, key: &(String, Vec<i32>)) -> Option<Arc<EqualityDeleteSet>> {
        self.eq_delete_files.get(key)?.upgrade()
    }

    fn contains_eq(&self, key: &(String, Vec<i32>)) -> bool {
        self.eq_delete_files
            .get(key)
            .is_some_and(|weak| weak.strong_count() > 0)
    }

    fn retain_resident(&mut self, entry: ResidentDeleteEntry, bytes: usize) {
        if bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        while !self.resident.is_empty()
            && (self.resident.len() >= self.max_entries
                || self.resident_bytes.saturating_add(bytes) > self.max_bytes)
        {
            if let Some((evicted, evicted_bytes)) = self.resident.pop_front() {
                if matches!(evicted, ResidentDeleteEntry::Eq(_)) {
                    self.resident_eq_bytes -= evicted_bytes;
                }
                self.resident_bytes = self.resident_bytes.saturating_sub(evicted_bytes);
            }
        }
        // Equality sets own their reservation until the final scan drops its Arc.
        let other = self.resident_bytes - self.resident_eq_bytes;
        self.resident_charge.shrink_to(other);
        let next_bytes = self.resident_bytes.saturating_add(bytes);
        if matches!(entry, ResidentDeleteEntry::Eq(_)) {
            self.resident_eq_bytes += bytes;
        } else if self
            .resident_charge
            .grow_to(other + bytes, "Iceberg delete cache")
            .is_err()
        {
            // Under tight container memory, skip pinning in resident cache; callers still
            // hold their Arc and Weak deduplicates concurrent readers until the scan ends.
            return;
        }
        self.resident.push_back((entry, bytes));
        self.resident_bytes = next_bytes;
    }

    fn insert_dv(
        &mut self,
        key: (String, i64, i64),
        bm: Arc<RoaringTreemap>,
    ) -> (Arc<RoaringTreemap>, bool) {
        if let Some(existing) = self.get_dv(&key) {
            return (existing, false);
        }
        if self.dv_bitmaps.len() >= self.max_entries.saturating_mul(2).max(64) {
            self.dv_bitmaps.retain(|_, weak| weak.strong_count() > 0);
        }
        let bytes = estimate_roaring_bytes(&bm);
        self.dv_bitmaps.insert(key, Arc::downgrade(&bm));
        self.retain_resident(ResidentDeleteEntry::Dv(Arc::clone(&bm)), bytes);
        (bm, true)
    }

    fn insert_pos(
        &mut self,
        key: String,
        map: Arc<HashMap<String, RoaringTreemap>>,
    ) -> (Arc<HashMap<String, RoaringTreemap>>, bool) {
        if let Some(existing) = self.get_pos(&key) {
            return (existing, false);
        }
        if self.pos_delete_files.len() >= self.max_entries.saturating_mul(2).max(64) {
            self.pos_delete_files
                .retain(|_, weak| weak.strong_count() > 0);
        }
        let bytes = estimate_pos_delete_map_bytes(&map);
        self.pos_delete_files.insert(key, Arc::downgrade(&map));
        self.retain_resident(ResidentDeleteEntry::Pos(Arc::clone(&map)), bytes);
        (map, true)
    }

    fn insert_eq(
        &mut self,
        key: (String, Vec<i32>),
        eq: Arc<EqualityDeleteSet>,
    ) -> (Arc<EqualityDeleteSet>, bool) {
        if let Some(existing) = self.get_eq(&key) {
            return (existing, false);
        }
        if self.eq_delete_files.len() >= self.max_entries.saturating_mul(2).max(64) {
            self.eq_delete_files
                .retain(|_, weak| weak.strong_count() > 0);
        }
        self.eq_delete_files.insert(key, Arc::downgrade(&eq));
        if eq.spill.is_none() {
            let bytes = eq.keys.retained_bytes() + std::mem::size_of::<EqualityDeleteSet>();
            self.retain_resident(ResidentDeleteEntry::Eq(Arc::clone(&eq)), bytes);
        }
        (eq, true)
    }
}

pub fn bind_equality_deletes(
    source: &IcebergTableSource,
    raw_eq_deletes: Option<&Arc<Vec<Arc<EqualityDeleteSet>>>>,
) -> exn::Result<(Schema, Vec<IcebergField>, Vec<BoundEqualityDelete>), IoError> {
    let Some(eq_list) = raw_eq_deletes else {
        return Ok((source.schema.clone(), source.ice_fields.clone(), Vec::new()));
    };
    let mut scan_schema = source.schema.clone();
    let mut scan_fields = source.ice_fields.clone();
    let mut scan_indices = source.id_to_col_idx.clone();
    let mut grouped_sets: Vec<(Vec<usize>, Vec<Arc<EqualityDeleteSet>>)> = Vec::new();
    let mut groups = HashMap::new();
    for eq_set in eq_list.iter() {
        let mut col_indices = Vec::with_capacity(eq_set.equality_ids.len());
        for &eq_id in &eq_set.equality_ids {
            let idx = if let Some(&ci) = scan_indices.get(&eq_id) {
                ci
            } else {
                let (historical, dt) = source.resolve_iceberg_field_by_id(eq_id)?;
                let new_idx = scan_schema.len();
                scan_indices.insert(eq_id, new_idx);
                scan_schema.fields.push(goose_ir::Field::new(
                    format!("_iceberg_dropped_{eq_id}"),
                    dt,
                    true,
                ));
                scan_fields.push(historical);
                new_idx
            };
            col_indices.push(idx);
        }
        let index = *groups.entry(col_indices.clone()).or_insert_with(|| {
            grouped_sets.push((col_indices, Vec::new()));
            grouped_sets.len() - 1
        });
        grouped_sets[index].1.push(Arc::clone(eq_set));
    }
    let bound_list = grouped_sets
        .into_iter()
        .map(|(col_indices, sets)| BoundEqualityDelete::new(col_indices, sets))
        .collect();
    Ok((scan_schema, scan_fields, bound_list))
}

impl IcebergTableSource {
    pub(super) fn collect_candidate_deletes(
        &self,
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<(Vec<TrackedFile>, Vec<TrackedFile>), IoError> {
        let mut candidate_pos = legacy_pos_deletes.to_vec();
        let mut candidate_eq = legacy_eq_deletes.to_vec();
        for &m_idx in &self.delete_manifest_indices {
            let manifest = &self.manifest_list[m_idx];
            if self.can_prune_manifest(manifest, zone_filters) {
                continue;
            }
            let parsed = self.load_manifest_cached(m_idx)?;
            candidate_pos.extend(parsed.pos_deletes.iter().cloned());
            candidate_eq.extend(parsed.eq_deletes.iter().cloned());
        }
        Ok((candidate_pos, candidate_eq))
    }

    /// Lazily loads only the positional deletes, Puffin DVs, and equality deletes that apply to
    /// the surviving (unpruned) `surviving_data` files.
    pub(super) fn resolve_deletes_for_surviving_files(
        &self,
        surviving_data: &[(String, &TrackedFile)],
        legacy_pos_deletes: &[TrackedFile],
        legacy_eq_deletes: &[TrackedFile],
        zone_filters: &[Expr],
    ) -> exn::Result<ResolvedDeletes, IoError> {
        if surviving_data.is_empty()
            || (self.delete_manifest_indices.is_empty()
                && legacy_pos_deletes.is_empty()
                && legacy_eq_deletes.is_empty())
        {
            return Ok(ResolvedDeletes {
                pos: HashMap::new(),
                eq: HashMap::new(),
            });
        }

        let (candidate_pos, candidate_eq) =
            self.collect_candidate_deletes(legacy_pos_deletes, legacy_eq_deletes, zone_filters)?;
        let live_by_key: HashMap<&str, &TrackedFile> = surviving_data
            .iter()
            .map(|(k, tf)| (k.as_str(), *tf))
            .collect();
        let data_index = SurvivingDataIndex::new(surviving_data);

        // 1. Resolve Puffin DVs and positional delete Parquet files lazily.
        let mut pos_map: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut vector_files: HashSet<String> = HashSet::new();
        let is_vector = |entry: &TrackedFile| {
            entry.file.file_format.eq_ignore_ascii_case("PUFFIN")
                || entry.file.content_offset.is_some()
        };

        // Pre-validate and batch-prefetch Puffin DVs concurrently when backed by an ObjectStore.
        let mut applicable_dvs: Vec<(&TrackedFile, &TrackedFile, String, String, i64, i64)> =
            Vec::new();
        for delete in candidate_pos.iter().filter(|entry| is_vector(entry)) {
            let df = &delete.file;
            let target = df.referenced_data_file.as_deref().ok_or_else(|| {
                IoError::data_corruption("Deletion vector lacks a referenced data file")
            })?;
            let target_key =
                normalize_data_file_key(&self.table_dir, Some(&self.table_location), target);
            let Some(&data) = live_by_key
                .get(target_key.as_str())
                .filter(|data| pos_delete_applies(delete, data))
            else {
                continue;
            };
            let offset = df
                .content_offset
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks an offset"))?;
            let size = df
                .content_size_in_bytes
                .ok_or_else(|| IoError::data_corruption("Deletion vector lacks a size"))?;
            let dv_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            applicable_dvs.push((delete, data, target_key, dv_key, offset, size));
        }
        self.prefetch_puffin_dvs(&applicable_dvs)?;

        for (delete, data, target_key, dv_key, offset, size) in applicable_dvs {
            let df = &delete.file;
            let positions = self.load_puffin_dv_cached(&dv_key, offset, size)?;
            if positions.len() as i64 != df.record_count
                || positions
                    .max()
                    .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
            {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "Deletion vector cardinality or row positions do not match its manifest or data file",
                )));
            }
            if !vector_files.insert(target_key.clone()) {
                return Err(exn::Exn::new(IoError::data_corruption(
                    "More than one deletion vector applies to a data file",
                )));
            }
            pos_map.insert(target_key, (*positions).clone());
        }

        let mut applicable_pos_files: Vec<(&TrackedFile, Option<String>, String)> = Vec::new();
        for delete in candidate_pos.iter().filter(|entry| !is_vector(entry)) {
            let df = &delete.file;
            let referenced = df
                .referenced_data_file
                .as_deref()
                .map(|fp| normalize_data_file_key(&self.table_dir, Some(&self.table_location), fp));
            if let Some(ref ref_key) = referenced {
                if vector_files.contains(ref_key)
                    || live_by_key
                        .get(ref_key.as_str())
                        .is_none_or(|data| !pos_delete_applies(delete, data))
                {
                    continue;
                }
            } else if !data_index.any_pos_delete_applies(delete, Some(&vector_files)) {
                continue;
            }

            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            applicable_pos_files.push((delete, referenced, del_key));
        }
        self.prefetch_pos_delete_parquets(&applicable_pos_files)?;

        for (delete, referenced, del_key) in applicable_pos_files {
            let per_file = self.load_pos_delete_parquet_cached(&del_key)?;
            for (target_key, bitmap) in per_file.iter() {
                if vector_files.contains(target_key)
                    || referenced.as_ref().is_some_and(|r| r != target_key)
                {
                    continue;
                }
                if let Some(&data) = live_by_key
                    .get(target_key.as_str())
                    .filter(|data| pos_delete_applies(delete, data))
                {
                    if bitmap
                        .max()
                        .is_some_and(|max_pos| max_pos >= data.file.record_count as u64)
                    {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    *pos_map.entry(target_key.clone()).or_default() |= bitmap;
                }
            }
        }

        // 2. Resolve equality delete Parquet files lazily.
        let mut applicable_eq_files: Vec<(&TrackedFile, Vec<String>, String)> = Vec::new();
        for delete in &candidate_eq {
            let df = &delete.file;
            if df.equality_ids.is_empty() {
                return Err(exn::Exn::new(IoError::internal(format!(
                    "Iceberg equality delete file '{}' has no equality_ids",
                    df.file_path
                ))));
            }
            let matching_keys = data_index.matching_eq_delete_keys(delete, &self.partition_specs);
            if matching_keys.is_empty() {
                continue;
            }
            let del_key = resolve_iceberg_location(
                &self.table_dir,
                Some(&self.table_location),
                &df.file_path,
            );
            applicable_eq_files.push((delete, matching_keys, del_key));
        }
        // Spilled files live only in the weak cache. Pin the prefetched sets
        // until the matching data files have taken ownership of them.
        let prefetched = self.prefetch_eq_delete_parquets(&applicable_eq_files)?;

        let mut eq_per_file: HashMap<String, Vec<Arc<EqualityDeleteSet>>> = HashMap::new();
        for (delete, matching_keys, del_key) in applicable_eq_files {
            let eq_set = self.load_eq_delete_parquet_cached(&del_key, &delete.file.equality_ids)?;
            if !eq_set.is_empty() {
                for key in matching_keys {
                    eq_per_file
                        .entry(key)
                        .or_default()
                        .push(Arc::clone(&eq_set));
                }
            }
        }

        drop(prefetched);
        let mut collapsed_cache: HashMap<Vec<usize>, Arc<Vec<Arc<EqualityDeleteSet>>>> =
            HashMap::new();
        let eq = eq_per_file
            .into_iter()
            .map(|(k, sets)| {
                let sig: Vec<usize> = sets.iter().map(|s| Arc::as_ptr(s) as usize).collect();
                let shared = collapsed_cache
                    .entry(sig)
                    .or_insert_with(|| Arc::new(collapse_file_equality_deletes(sets)));
                (k, Arc::clone(shared))
            })
            .collect();

        Ok(ResolvedDeletes {
            pos: pos_map.into_iter().map(|(k, v)| (k, Arc::new(v))).collect(),
            eq,
        })
    }

    fn delete_io_concurrency(&self) -> usize {
        match self.object_store_opts.mode {
            ObjectStoreScanMode::NaiveSerial => 1,
            _ => self.object_store_opts.io_concurrency.max(1),
        }
    }

    fn prefetch_puffin_dvs(
        &self,
        dvs: &[(&TrackedFile, &TrackedFile, String, String, i64, i64)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || dvs.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, i64, i64)> = {
            let guard = self.delete_cache.read();
            dvs.iter()
                .filter_map(|(_, _, _, dv_key, offset, size)| {
                    let key = (dv_key.clone(), *offset, *size);
                    (!guard.contains_dv(&key) && seen.insert(key.clone())).then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, (dv_key, offset, size)| {
                Box::pin(fetch_puffin_dv_blob_async(store, dv_key, *offset, *size))
            },
            |key, blob| {
                let bm = decode_puffin_dv_blob(&blob)?;
                let mut charge = IoMemoryCharge::new(ContainerMemory::current());
                charge.grow_to(estimate_roaring_bytes(&bm), "Iceberg deletion vector")?;
                Ok((key.clone(), Arc::new(bm)))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, bm) in decoded {
            let (_, inserted) = guard.insert_dv(key, bm);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_pos_delete_parquets(
        &self,
        files: &[(&TrackedFile, Option<String>, String)],
    ) -> exn::Result<(), IoError> {
        let Some(ref store) = self.store else {
            return Ok(());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<String> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter(|(_, _, del_key)| {
                    !guard.contains_pos(del_key) && seen.insert(del_key.clone())
                })
                .map(|(_, _, del_key)| del_key.clone())
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, del_key| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |del_key, bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let per_file = self.decode_pos_delete_reader(&reader)?;
                Ok((del_key.clone(), Arc::new(per_file)))
            },
        )?;
        let mut guard = self.delete_cache.write();
        for (key, map) in decoded {
            let (_, inserted) = guard.insert_pos(key, map);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(())
    }

    fn prefetch_eq_delete_parquets(
        &self,
        files: &[(&TrackedFile, Vec<String>, String)],
    ) -> exn::Result<Vec<Arc<EqualityDeleteSet>>, IoError> {
        let Some(ref store) = self.store else {
            return Ok(Vec::new());
        };
        let width = self.delete_io_concurrency();
        if width <= 1 || files.len() <= 1 {
            return Ok(Vec::new());
        }
        let mut seen = HashSet::new();
        let uncached: Vec<(String, Vec<i32>)> = {
            let guard = self.delete_cache.read();
            files
                .iter()
                .filter_map(|(delete, _, del_key)| {
                    let key = (del_key.clone(), delete.file.equality_ids.clone());
                    (!guard.contains_eq(&key) && seen.insert(key.clone())).then_some(key)
                })
                .collect()
        };
        if uncached.len() <= 1 {
            return Ok(Vec::new());
        }
        let decoded = run_interleaved_fetch_decode(
            Arc::clone(store),
            uncached,
            width,
            |store, (del_key, _)| Box::pin(admitted_hot_bytes_async(store.as_ref(), del_key)),
            |(del_key, equality_ids), bytes| {
                let reader = SerializedFileReader::new(bytes)
                    .map_err(crate::object_store::parquet_error_to_io)?;
                let eq_set = self.decode_eq_delete_reader(&reader, del_key, equality_ids)?;
                Ok(((del_key.clone(), equality_ids.clone()), Arc::new(eq_set)))
            },
        )?;
        let mut live = Vec::with_capacity(decoded.len());
        let mut guard = self.delete_cache.write();
        for (key, eq_set) in decoded {
            let (set, inserted) = guard.insert_eq(key, eq_set);
            live.push(set);
            if inserted {
                self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
            }
        }
        Ok(live)
    }

    fn decode_pos_delete_reader<R: FileReader>(
        &self,
        reader: &R,
    ) -> exn::Result<HashMap<String, RoaringTreemap>, IoError> {
        self.decode_pos_delete_row_groups(reader.metadata(), |rg_idx| {
            reader
                .get_row_group(rg_idx)
                .map_err(|e| exn::Exn::new(crate::object_store::parquet_error_to_io(e)))
        })
    }

    fn decode_pos_delete_row_groups<'a>(
        &self,
        meta: &ParquetMetaData,
        get_rg: impl Fn(usize) -> exn::Result<Box<dyn RowGroupReader + 'a>, IoError>,
    ) -> exn::Result<HashMap<String, RoaringTreemap>, IoError> {
        let pq_cols = meta.file_metadata().schema_descr().columns();
        let fp_idx = find_parquet_col(pq_cols, POS_DELETE_FILE_PATH_FIELD_ID, "file_path")
            .ok_or_else(|| {
                IoError::internal("Positional delete file missing 'file_path' column")
            })?;
        let pos_idx = find_parquet_col(pq_cols, POS_DELETE_POS_FIELD_ID, "pos")
            .ok_or_else(|| IoError::internal("Positional delete file missing 'pos' column"))?;

        // Hoist file_path normalization out of the per-row loop by caching the last raw string
        // run (Iceberg v2 positional delete files are sorted by `(file_path, pos)`).
        let mut per_file: HashMap<String, RoaringTreemap> = HashMap::new();
        let mut last_raw_fp: Option<(String, String)> = None;
        let mut charge = IoMemoryCharge::new(ContainerMemory::current());

        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = get_rg(rg_idx)?;
            let fp_vec =
                decode_rg_column_slice(rg_reader.as_ref(), fp_idx, &DataType::Utf8, 0, rg_rows)?;
            let pos_vec =
                decode_rg_column_slice(rg_reader.as_ref(), pos_idx, &DataType::Int64, 0, rg_rows)?;
            for r in 0..rg_rows {
                if let (ScalarValue::Utf8(target_fp), ScalarValue::Int64(pos)) =
                    (fp_vec.get_scalar(r), pos_vec.get_scalar(r))
                {
                    if pos < 0 {
                        return Err(exn::Exn::new(IoError::internal(
                            "Positional delete lies outside its data file",
                        )));
                    }
                    let norm_key = match &last_raw_fp {
                        Some((prev_raw, prev_key)) if *prev_raw == target_fp => prev_key.clone(),
                        _ => {
                            let k = normalize_data_file_key(
                                &self.table_dir,
                                Some(&self.table_location),
                                &target_fp,
                            );
                            last_raw_fp = Some((target_fp, k.clone()));
                            k
                        }
                    };
                    per_file.entry(norm_key).or_default().insert(pos as u64);
                    if (r + 1) % DELETE_DECODE_CHARGE_STRIDE == 0 {
                        charge.grow_to(
                            estimate_pos_delete_map_bytes(&per_file),
                            "Iceberg positional delete set",
                        )?;
                    }
                } else {
                    exn::bail!(IoError::data_corruption(
                        "Position delete requires non-null file_path and pos"
                    ));
                }
            }
            charge.grow_to(
                estimate_pos_delete_map_bytes(&per_file),
                "Iceberg positional delete set",
            )?;
        }
        Ok(per_file)
    }

    fn decode_eq_delete_reader<R: FileReader>(
        &self,
        reader: &R,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<EqualityDeleteSet, IoError> {
        self.decode_eq_delete_row_groups(reader.metadata(), del_key, equality_ids, |rg_idx| {
            reader
                .get_row_group(rg_idx)
                .map_err(|e| exn::Exn::new(crate::object_store::parquet_error_to_io(e)))
        })
    }

    fn decode_eq_delete_row_groups<'a>(
        &self,
        meta: &ParquetMetaData,
        del_key: &str,
        equality_ids: &[i32],
        get_rg: impl Fn(usize) -> exn::Result<Box<dyn RowGroupReader + 'a>, IoError>,
    ) -> exn::Result<EqualityDeleteSet, IoError> {
        let pq_cols = meta.file_metadata().schema_descr().columns();

        let mut col_bindings: Vec<(usize, DataType, DataType)> =
            Vec::with_capacity(equality_ids.len());
        for &eq_id in equality_ids {
            let (ice_field, target_dt) = self.resolve_iceberg_field_by_id(eq_id)?;
            let file_col_idx = match_parquet_column(meta, &ice_field, self.name_mapping.as_deref())
                .ok_or_else(|| {
                    IoError::internal(format!(
                        "Equality delete file '{del_key}' missing column '{}' (field_id={eq_id})",
                        ice_field.name
                    ))
                })?;
            // Keys compare in microseconds and could match rows of another nanosecond.
            if matches!(
                ice_field.stored_type(),
                Some(StoredType::TimestampNanos { .. })
            ) {
                exn::bail!(IoError::invalid_sql(format!(
                    "Equality deletes on nanosecond timestamp column '{}' are not supported",
                    ice_field.name
                )));
            }
            let file_dt = check_parquet_column(&pq_cols[file_col_idx], &ice_field, &target_dt)?;
            col_bindings.push((file_col_idx, file_dt, target_dt));
        }

        let single = (col_bindings.len() == 1).then(|| &col_bindings[0].2);
        let mut set = EqualityDeleteSet::new(equality_ids.to_vec(), Keys::new(single));
        let mut writer = None;
        let limit = delete_budget();

        for rg_idx in 0..meta.num_row_groups() {
            let rg_rows = crate::parquet_reader::row_group_rows(meta.row_group(rg_idx))?;
            if rg_rows == 0 {
                continue;
            }
            let rg_reader = get_rg(rg_idx)?;
            let mut readers = Vec::with_capacity(col_bindings.len());
            for &(idx, _, _) in &col_bindings {
                readers.push(goose_parquet::decoder::fallback::open_rg_column_reader(
                    rg_reader.as_ref(),
                    idx,
                )?);
            }
            let mut scratch = goose_parquet::decoder::fallback::DecodeScratch::default();
            for start in (0..rg_rows).step_by(DELETE_DECODE_CHARGE_STRIDE) {
                let rows = (rg_rows - start).min(DELETE_DECODE_CHARGE_STRIDE);
                let mut vecs = Vec::with_capacity(col_bindings.len());
                for (reader, (idx, file_dt, target_dt)) in readers.iter_mut().zip(&col_bindings) {
                    let raw = goose_parquet::decoder::fallback::decode_column_chunk(
                        reader,
                        &pq_cols[*idx],
                        file_dt,
                        rows,
                        &mut scratch,
                    )?;
                    vecs.push(if file_dt == target_dt {
                        raw
                    } else {
                        promote_vector(&raw, target_dt)?
                    });
                }
                set.append(&vecs, rows, limit, &mut writer)?;
            }
        }
        set.finish(writer)
    }

    fn load_puffin_dv_cached(
        &self,
        dv_key: &str,
        offset: i64,
        size: i64,
    ) -> exn::Result<Arc<RoaringTreemap>, IoError> {
        let cache_key = (dv_key.to_owned(), offset, size);
        {
            let guard = self.delete_cache.read();
            if let Some(bm) = guard.get_dv(&cache_key) {
                return Ok(bm);
            }
        }
        let bm = if let Some(ref store) = self.store {
            read_puffin_deletion_vector_from_store(store, dv_key, offset, size)?
        } else {
            read_puffin_deletion_vector(Path::new(dv_key), offset, size)?
        };
        let mut charge = IoMemoryCharge::new(ContainerMemory::current());
        charge.grow_to(estimate_roaring_bytes(&bm), "Iceberg deletion vector")?;
        let arc = Arc::new(bm);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_dv(cache_key, arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }

    fn load_pos_delete_parquet_cached(
        &self,
        del_key: &str,
    ) -> exn::Result<Arc<HashMap<String, RoaringTreemap>>, IoError> {
        {
            let guard = self.delete_cache.read();
            if let Some(map) = guard.get_pos(del_key) {
                return Ok(map);
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let per_file =
            self.decode_pos_delete_row_groups(&meta, |rg_idx| pq_reader.get_row_group(rg_idx))?;
        let arc = Arc::new(per_file);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_pos(del_key.to_owned(), arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }

    pub(super) fn resolve_iceberg_field_by_id(
        &self,
        field_id: i32,
    ) -> exn::Result<(IcebergField, DataType), IoError> {
        if let Some(&col_idx) = self.id_to_col_idx.get(&field_id) {
            return Ok((
                self.ice_fields[col_idx].clone(),
                self.schema.field(col_idx).data_type.clone(),
            ));
        }
        let mut historical = self
            .all_schemas
            .iter()
            .rev()
            .find_map(|s| s.fields.iter().find(|f| f.id == field_id))
            .cloned()
            .ok_or_else(|| {
                IoError::internal(format!("Unknown Iceberg equality field ID {field_id}"))
            })?;
        historical.required = false;
        let dt = crate::iceberg::metadata::iceberg_type_to_ir(&historical.field_type)?;
        Ok((historical, dt))
    }

    fn load_eq_delete_parquet_cached(
        &self,
        del_key: &str,
        equality_ids: &[i32],
    ) -> exn::Result<Arc<EqualityDeleteSet>, IoError> {
        let cache_key = (del_key.to_owned(), equality_ids.to_vec());
        {
            let guard = self.delete_cache.read();
            if let Some(eq) = guard.get_eq(&cache_key) {
                return Ok(eq);
            }
        }
        let (meta, pq_reader) = self.open_parquet_reader(del_key)?;
        let eq_set = self.decode_eq_delete_row_groups(&meta, del_key, equality_ids, |rg_idx| {
            pq_reader.get_row_group(rg_idx)
        })?;
        let arc = Arc::new(eq_set);
        let mut guard = self.delete_cache.write();
        let (cached, inserted) = guard.insert_eq(cache_key, arc);
        if inserted {
            self.delete_files_loaded.fetch_add(1, Ordering::Relaxed);
        }
        Ok(cached)
    }
}
