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
use std::sync::Arc;
use std::sync::Weak;

use goose_ir::ScalarValue;
use goose_ir::types::canonical_f32_bits;
use goose_ir::types::canonical_f64_bits;
use goose_vector::ContainerMemory;
use goose_vector::DecodedRow;
use goose_vector::FlatVector;
use goose_vector::Vector;
use roaring::RoaringTreemap;

use crate::iceberg::metadata::PartitionSpec;
use crate::iceberg::reader::TrackedFile;
use crate::iceberg::reader::eq_delete_applies;
use crate::iceberg::reader::pos_delete_applies;
use crate::local_io::IoMemoryCharge;

mod decode;
mod equality;

pub use decode::bind_equality_deletes;
pub use equality::BoundEqualityDelete;
pub use equality::EqualityDeleteSet;
use equality::collapse_file_equality_deletes;

pub(crate) type PosDeleteMap = HashMap<String, Arc<RoaringTreemap>>;
pub(crate) type EqDeleteMap = HashMap<String, Arc<Vec<Arc<EqualityDeleteSet>>>>;

pub(crate) struct ResolvedDeletes {
    pub(crate) pos: PosDeleteMap,
    pub(crate) eq: EqDeleteMap,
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

    pub(crate) fn from_scalar(sv: &ScalarValue) -> Self {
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
        Self::Float64(canonical_f64_bits(value))
    }

    pub(crate) fn from_opt_scalar(value: &Option<ScalarValue>) -> Self {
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

pub(crate) type PartitionBucketKey = (i32, Vec<(String, CanonicalPartitionValue)>);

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
pub(crate) struct SurvivingDataIndex<'a> {
    files: &'a [(String, &'a TrackedFile)],
    by_spec_partition: HashMap<PartitionBucketKey, Vec<usize>>,
    by_spec: HashMap<i32, Vec<usize>>,
    all_by_seq: Vec<usize>,
}

impl<'a> SurvivingDataIndex<'a> {
    pub(crate) fn new(files: &'a [(String, &'a TrackedFile)]) -> Self {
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

    pub(crate) fn any_pos_delete_applies(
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

    pub(crate) fn any_eq_delete_applies(
        &self,
        delete: &TrackedFile,
        partition_specs: &HashMap<i32, PartitionSpec>,
    ) -> bool {
        self.eq_delete_candidates(delete, partition_specs)
            .iter()
            .any(|&idx| eq_delete_applies(delete, self.files[idx].1, partition_specs))
    }

    pub(crate) fn matching_eq_delete_keys(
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

/// Maximum retained decoded delete-set bytes per `IcebergTableSource`.
pub(crate) const MAX_DELETE_CACHE_BYTES: usize = 64 * 1024 * 1024;
/// Maximum retained decoded delete-set entries per `IcebergTableSource`.
const MAX_DELETE_CACHE_ENTRIES: usize = 1024;
/// Check `ContainerMemory` every N rows during delete-file decoding.
pub(crate) const DELETE_DECODE_CHARGE_STRIDE: usize = 4096;

pub(crate) fn estimate_roaring_bytes(bm: &RoaringTreemap) -> usize {
    bm.serialized_size()
        .max(std::mem::size_of::<RoaringTreemap>())
}

pub(crate) fn estimate_pos_delete_map_bytes(map: &HashMap<String, RoaringTreemap>) -> usize {
    let mut total =
        map.capacity() * (std::mem::size_of::<String>() + std::mem::size_of::<RoaringTreemap>());
    for (k, v) in map {
        total = total.saturating_add(k.capacity());
        total = total.saturating_add(estimate_roaring_bytes(v));
    }
    total.max(std::mem::size_of::<HashMap<String, RoaringTreemap>>())
}

enum ResidentDelete {
    Dv(Arc<RoaringTreemap>),
    Pos(Arc<HashMap<String, RoaringTreemap>>),
    Eq(Arc<EqualityDeleteSet>),
}

impl ResidentDelete {
    fn is_equality(&self) -> bool {
        match self {
            Self::Dv(bm) => {
                let _ = Arc::as_ptr(bm);
                false
            }
            Self::Pos(map) => {
                let _ = Arc::as_ptr(map);
                false
            }
            Self::Eq(eq) => {
                let _ = Arc::as_ptr(eq);
                true
            }
        }
    }
}

/// Bounded per-table-source cache of decoded Iceberg delete files and deletion vectors.
///
/// Live scans deduplicate via `Weak::upgrade()`, while resident retention is capped by both
/// entry count and estimated byte budget (and metered against `ContainerMemory`).
pub(crate) struct LazyDeleteCache {
    dv_bitmaps: HashMap<(String, i64, i64), Weak<RoaringTreemap>>,
    pos_delete_files: HashMap<String, Weak<HashMap<String, RoaringTreemap>>>,
    eq_delete_files: HashMap<(String, Vec<i32>), Weak<EqualityDeleteSet>>,
    /// `(entry, estimated_bytes)` — equality sets own their reservation.
    resident: VecDeque<(ResidentDelete, usize)>,
    resident_bytes: usize,
    resident_charge: IoMemoryCharge,
    resident_eq_bytes: usize,
    max_bytes: usize,
    max_entries: usize,
}

impl LazyDeleteCache {
    pub(crate) fn new(memory: Option<ContainerMemory>) -> Self {
        Self::with_limits(MAX_DELETE_CACHE_BYTES, MAX_DELETE_CACHE_ENTRIES, memory)
    }

    fn with_limits(max_bytes: usize, max_entries: usize, memory: Option<ContainerMemory>) -> Self {
        Self {
            dv_bitmaps: HashMap::new(),
            pos_delete_files: HashMap::new(),
            eq_delete_files: HashMap::new(),
            resident: VecDeque::new(),
            resident_bytes: 0,
            resident_charge: IoMemoryCharge::new(memory),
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

    fn retain_resident(&mut self, entry: ResidentDelete, bytes: usize) {
        if bytes > self.max_bytes || self.max_entries == 0 {
            return;
        }
        let is_eq = entry.is_equality();
        while !self.resident.is_empty()
            && (self.resident.len() >= self.max_entries
                || self.resident_bytes.saturating_add(bytes) > self.max_bytes)
        {
            if let Some((evicted, evicted_bytes)) = self.resident.pop_front() {
                if evicted.is_equality() {
                    self.resident_eq_bytes -= evicted_bytes;
                }
                self.resident_bytes = self.resident_bytes.saturating_sub(evicted_bytes);
            }
        }
        // Equality sets own their reservation until the final scan drops its Arc.
        let other = self.resident_bytes - self.resident_eq_bytes;
        self.resident_charge.shrink_to(other);
        let next_bytes = self.resident_bytes.saturating_add(bytes);
        if is_eq {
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
        self.retain_resident(ResidentDelete::Dv(Arc::clone(&bm)), bytes);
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
        self.retain_resident(ResidentDelete::Pos(Arc::clone(&map)), bytes);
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
            self.retain_resident(ResidentDelete::Eq(Arc::clone(&eq)), bytes);
        }
        (eq, true)
    }
}
