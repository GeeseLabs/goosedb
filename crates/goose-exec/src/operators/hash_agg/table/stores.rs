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

//! Concrete `GroupKeyStore` implementations (`I64KeyStore`, `Utf8KeyStore`, `RowKeyStore`)
//! and their specialized `AggHashTable` batch ingest/merge methods.

// ---- I64KeyStore -----------------------------------------------------------

use crate::error::ExecError;
#[cfg(feature = "test-utils")]
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::Arc;
use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::RowVector;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Schema;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::packed;
use crate::operators::hash_agg::table::AggHashTable;
use crate::operators::hash_agg::table::AlignedBuffer;
use crate::operators::hash_agg::table::GroupKeyStore;
use crate::operators::hash_agg::table::KeyColReader;
use crate::operators::hash_agg::table::MergeBuffers;
use crate::operators::hash_agg::table::ResolvedKeyVec;
use crate::operators::hash_agg::table::RowTupleStore;
use crate::operators::hash_agg::table::SharedSlabs;
use crate::operators::hash_agg::table::StoredKeyCol;
use crate::operators::hash_agg::table::StringArena;
use crate::operators::hash_agg::table::StringBuffer;
use crate::operators::hash_agg::table::StringView;
use crate::operators::hash_agg::table::Weak;
use crate::operators::hash_agg::table::eq_stored_str_view;
use crate::operators::hash_agg::table::next_group_id;
use crate::operators::hash_agg::table::store_str_view_with_base_paged;
use crate::operators::hash_agg::table::stored_view_bytes;
use crate::primitives::key_pack::integral_group_key;
use crate::primitives::key_pack::null_group_bitmap;
use crate::primitives::key_pack::unpack_word_keys;
use crate::primitives::open_addr::MERGE_CHECK_GROUPS;
use crate::primitives::open_addr::OpenAddrTable64;
#[cfg(feature = "test-utils")]
use crate::primitives::tuple_arena::MAX_UTF8_PAGE_BYTES;
use crate::primitives::tuple_arena::eq_arena_views;
use crate::spill_arbiter::CheckCancelled;

pub struct I64KeyStore {
    key_type: DataType,
    // Direct64 and ordinary probes retain the same full-width key bits.
    keys: Vec<u64>,
    index_origin: i64,
    pub(crate) index: Vec<u32>,
    next_index_check: usize,
    null_group: Option<u32>,
}

impl I64KeyStore {
    fn refresh_index(&mut self) {
        let n = self.keys.len();
        if n < self.next_index_check {
            return;
        }
        self.next_index_check = n.saturating_mul(2);
        let mut bounds = None;
        let max_width =
            crate::operators::hash_agg::adaptive::TARGET_LOCAL_L2_BYTES / size_of::<u32>();
        for (g, &k) in self.keys.iter().enumerate() {
            if Some(g as u32) != self.null_group {
                let k = k as i64;
                let (lo, hi) = bounds.map_or((k, k), |(lo, hi): (i64, i64)| (lo.min(k), hi.max(k)));
                // Keys are append-only. Once their span exceeds the absolute
                // budget, no subsequent row can make this table dense enough.
                if hi.abs_diff(lo) >= max_width as u64 {
                    self.next_index_check = usize::MAX;
                    return;
                }
                bounds = Some((lo, hi));
            }
        }
        let Some((lo, hi)) = bounds else { return };
        let width = hi.abs_diff(lo) + 1;
        // A direct probe is useful when a small observed domain (including a
        // hash partition's share of it) fits the local table's cache budget.
        if width > n as u64 * 8 {
            return;
        }
        self.index.clear();
        self.index.resize(width as usize, u32::MAX);
        self.index_origin = lo;
        for (g, &k) in self.keys.iter().enumerate() {
            if Some(g as u32) != self.null_group {
                self.index[(k as i64).wrapping_sub(lo) as usize] = g as u32;
            }
        }
    }
    #[inline]
    pub(crate) fn index_slot(&self, key: i64) -> usize {
        usize::try_from(key.wrapping_sub(self.index_origin) as u64).unwrap_or(usize::MAX)
    }

    fn push_key(&mut self, key: i64) {
        let slot = self.index_slot(key);
        if let Some(g) = self.index.get_mut(slot) {
            *g = self.keys.len() as u32;
        }
        self.keys.push(key as u64);
    }
}

impl GroupKeyStore for I64KeyStore {
    const SEPARATE_NULL: bool = true;
    fn equals_input(&self, group: usize, columns: &[Vector], row: usize) -> bool {
        let (reader, row) = KeyColReader::cell(&columns[0], row);
        let bits = reader.word(row).expect("non-null integral key");
        let key = match self.key_type {
            DataType::Int8 => i64::from(bits as i8),
            DataType::Int16 => i64::from(bits as i16),
            DataType::Int32 | DataType::Date32 => i64::from(bits as i32),
            _ => bits as i64,
        };
        self.keys[group] == key as u64
    }
    type Config = DataType;
    type EmitBacking = ();
    type MergeCtx = ();

    const CACHE_HASH: bool = false;
    fn hash_at(&self, _: &[u64], group: usize) -> u64 {
        goose_ir::hash::hash_u64(self.keys[group])
    }
    fn new_store(cfg: &DataType) -> Self {
        Self {
            key_type: cfg.clone(),
            keys: Vec::new(),
            index_origin: 0,
            index: Vec::new(),
            next_index_check: 64,
            null_group: None,
        }
    }

    fn allocated_key_bytes(&self, _slabs: &mut SharedSlabs) -> usize {
        self.keys.capacity() * size_of::<u64>() + self.index.capacity() * size_of::<u32>()
    }

    fn config(&self) -> DataType {
        self.key_type.clone()
    }

    fn reserve(&mut self, extra: usize) {
        self.keys.reserve(extra);
    }

    fn reserve_merge_keys(
        &mut self,
        buffers: &mut MergeBuffers,
        _: &mut Self,
        _: &mut Self::MergeCtx,
    ) {
        buffers.reserve(&mut self.keys);
    }

    fn null_group(&self) -> Option<u32> {
        self.null_group
    }

    fn find_or_insert_null(
        &mut self,
        num_groups: &mut usize,
        _: &mut Vec<u64>,
        accs: &mut ColumnarAccs,
    ) -> u32 {
        if let Some(gid) = self.null_group {
            return gid;
        }
        let gid = next_group_id(num_groups);
        self.keys.push(0);
        accs.push_group();
        self.null_group = Some(gid);
        gid
    }

    fn prepare_merge(&self, _other: &Self, _sg: usize, _og: usize) {}

    fn prepare_split_targets(&mut self, targets: &mut [AggHashTable<Self>], _sg: usize) -> Vec<()> {
        vec![(); targets.len()]
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, _ctx: &()) -> bool {
        self.keys[gid] == other.keys[o_gid]
    }

    #[inline]
    fn push_from_stored(&mut self, other: &mut Self, o_gid: usize, _ctx: &mut ()) {
        self.push_key(other.keys[o_gid] as i64);
    }

    fn prepare_emit(&mut self) {}

    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        _backing: &(),
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        let keys = &self.keys[start..start + len];
        let nulls = null_group_bitmap(self.null_group, start, len);
        Ok(vec![unpack_word_keys(&self.key_type, keys, nulls)])
    }
}

pub type I64AggTable = AggHashTable<I64KeyStore>;

/// Inputs with a run of equal grouping keys share a lookup, including NULL.
/// Only IDs are reused. The accumulator still receives an ID for each active
/// row, in its original order. Nonadjacent occurrences use the table.
pub fn integer_group_ids<K: Copy + Eq>(
    rows: impl ExactSizeIterator<Item = usize> + Clone,
    key: impl Fn(usize) -> K,
    mut lookup: impl FnMut(usize, K) -> u32,
    out: &mut Vec<u32>,
) {
    out.clear();
    out.reserve(rows.len());
    // Keep the ordinary probe loop for independent keys. A prefix sample chooses
    // the cheaper lookup path; actual key equality always determines reuse.
    let clustered =
        rows.len() >= 16 && crate::operators::has_clustered_prefix(rows.clone().map(&key));
    if !clustered {
        out.extend(rows.map(|r| lookup(r, key(r))));
        return;
    }
    let mut prev = None;
    let mut id = 0;
    for r in rows {
        let k = key(r);
        if prev != Some(k) {
            id = lookup(r, k);
            prev = Some(k);
        }
        out.push(id);
    }
}

impl I64AggTable {
    /// Direct integral keys already have the ordinary group's ID and NULL
    /// encoding. Only the probe hash changes, so reuse the admitted slots.
    pub(crate) fn from_direct(
        source: OpenAddrTable64,
        key_type: &DataType,
        check: CheckCancelled<'_>,
    ) -> exn::Result<Self, ExecError> {
        debug_assert!(integral_group_key(key_type));
        check()?;
        let mut keys = source.keys;
        keys.values.truncate(source.num_groups);
        drop(source.hashes);
        let mut table = Self {
            slots: source.slots,
            hashes: Vec::new(),
            num_groups: source.num_groups,
            rehash_count: source.rehash_count,
            keys: I64KeyStore {
                keys: keys.values,
                null_group: keys.null_group,
                ..I64KeyStore::new_store(key_type)
            },
            accs: source.accs,
        };
        table.reset_index(table.slots.len());
        for start in (0..table.num_groups).step_by(MERGE_CHECK_GROUPS) {
            table.rehash_groups(start..(start + MERGE_CHECK_GROUPS).min(table.num_groups));
            check()?;
        }
        Ok(table)
    }

    pub(crate) fn probe_integer_batch(
        &mut self,
        flat: &FlatVector,
        hashes: Option<&[u64]>,
        selected: &[usize],
        out: &mut Vec<u32>,
    ) {
        fn probe(
            table: &mut I64AggTable,
            key: impl Fn(usize) -> i64,
            valid: Option<&Bitmap>,
            hashes: Option<&[u64]>,
            rows: impl ExactSizeIterator<Item = usize> + Clone,
            out: &mut Vec<u32>,
        ) {
            // Partition routing already hashes every selected key. In a local
            // table or a compact radix piece, hash only keys that need a lookup.
            let hash = |r: usize, k: i64| {
                hashes.map_or_else(|| goose_ir::hash::hash_u64(k as u64), |h| h[r])
            };
            table.keys.refresh_index();
            if !table.keys.index.is_empty() {
                out.clear();
                out.reserve(rows.len());
                for r in rows {
                    let k = key(r);
                    let idx = table.keys.index_slot(k);
                    out.push(if valid.is_some_and(|b| !b.is_set(r)) {
                        table.find_or_insert_null()
                    } else if let Some(&g) = table.keys.index.get(idx).filter(|&&g| g != u32::MAX) {
                        g
                    } else {
                        table.find_or_insert(k, hash(r, k))
                    });
                }
                return;
            }
            if let Some(valid) = valid {
                integer_group_ids(
                    rows,
                    |r| valid.is_set(r).then(|| key(r)),
                    |r, k| match k {
                        Some(k) => table.find_or_insert(k, hash(r, k)),
                        None => table.find_or_insert_null(),
                    },
                    out,
                );
            } else {
                integer_group_ids(rows, key, |r, k| table.find_or_insert(k, hash(r, k)), out);
            }
        }
        goose_vector::for_each_ord_int_flat!(
            flat,
            |values, nulls| {
                let keys = values.as_slice();
                let valid = nulls.as_ref();
                let key = |r: usize| i128::from(keys[r]) as i64;
                if selected.is_empty() {
                    probe(self, key, valid, hashes, 0..keys.len(), out);
                } else {
                    probe(self, key, valid, hashes, selected.iter().copied(), out);
                }
            },
            unreachable!("integer group table received a noninteger key"),
        );
    }

    #[inline]
    pub fn find_or_insert(&mut self, key: i64, hash: u64) -> u32 {
        self.find_or_insert_by(
            hash,
            |e, tbl| tbl.keys.keys[e] == key as u64,
            |keys| keys.push_key(key),
        )
    }

    #[inline]
    pub fn find_or_insert_null(&mut self) -> u32 {
        self.keys
            .find_or_insert_null(&mut self.num_groups, &mut self.hashes, &mut self.accs)
    }
}

// ---- Utf8KeyStore ----------------------------------------------------------

pub struct Utf8KeyStore {
    pub views: Vec<StringView>,
    pub arena: StringArena,
    null_group: Option<u32>,
}

impl GroupKeyStore for Utf8KeyStore {
    const SEPARATE_NULL: bool = true;
    fn equals_input(&self, group: usize, columns: &[Vector], row: usize) -> bool {
        let (reader, row) = KeyColReader::cell(&columns[0], row);
        match &reader {
            KeyColReader::Utf8 { views, buffers, .. } => {
                eq_stored_str_view(self.views[group], &self.arena, views[row], buffers)
            }
            KeyColReader::Const(ScalarValue::Utf8(s)) => {
                stored_view_bytes(&self.views[group], &self.arena) == s.as_bytes()
            }
            _ => unreachable!("Utf8 table requires a non-null Utf8 key"),
        }
    }
    const TAG_SLOTS: bool = true;

    type Config = ();
    type EmitBacking = Arc<Vec<StringBuffer>>;
    type MergeCtx = Option<u32>;

    fn new_store(_cfg: &()) -> Self {
        Self {
            views: Vec::new(),
            arena: StringArena::default(),
            null_group: None,
        }
    }

    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        self.views.capacity() * size_of::<StringView>() + self.arena.allocated_bytes(slabs)
    }

    fn config(&self) {}

    fn reserve(&mut self, extra: usize) {
        self.views.reserve(extra);
    }

    fn needs_merge_scan(&self) -> bool {
        self.arena.sealed_len() != 0
    }

    fn observe_merge_miss(
        &self,
        source: &Self,
        gid: usize,
        base: &mut Option<u32>,
        _: &mut crate::MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if base.is_none() && !source.views[gid].is_inline() {
            *base = Some(self.arena.merge_base(&source.arena));
        }
        Ok(())
    }

    fn reserve_merge_keys(
        &mut self,
        buffers: &mut MergeBuffers,
        source: &mut Self,
        base: &mut Option<u32>,
    ) {
        buffers.reserve(&mut self.views);
        self.arena.reserve_merge(&mut source.arena, *base, buffers);
    }

    fn null_group(&self) -> Option<u32> {
        self.null_group
    }

    fn find_or_insert_null(
        &mut self,
        num_groups: &mut usize,
        hashes: &mut Vec<u64>,
        accs: &mut ColumnarAccs,
    ) -> u32 {
        if let Some(gid) = self.null_group {
            return gid;
        }
        let gid = next_group_id(num_groups);
        self.views.push(StringView::default());
        hashes.push(0);
        accs.push_group();
        self.null_group = Some(gid);
        gid
    }

    fn prepare_merge(&self, _other: &Self, _sg: usize, _og: usize) -> Option<u32> {
        None
    }

    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        _sg: usize,
    ) -> Vec<Option<u32>> {
        self.arena.seal();
        targets
            .iter_mut()
            .map(|p| Some(p.keys.arena.adopt_for_split(&self.arena)))
            .collect()
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, _ctx: &Option<u32>) -> bool {
        eq_arena_views(
            self.views[gid],
            &self.arena,
            other.views[o_gid],
            &other.arena,
        )
    }

    #[inline]
    fn push_from_stored(&mut self, other: &mut Self, o_gid: usize, base: &mut Option<u32>) {
        self.views.push(
            self.arena
                .adopt_view(&mut other.arena, other.views[o_gid], base),
        );
    }

    fn prepare_emit(&mut self) -> Arc<Vec<StringBuffer>> {
        self.arena.finish()
    }

    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        let nulls = null_group_bitmap(self.null_group, start, len);
        Ok(vec![Vector::Flat(FlatVector::Utf8 {
            views: AlignedBuffer::from_slice(&self.views[start..start + len]),
            buffers: Arc::clone(backing),
            nulls,
            is_ascii: false,
        })])
    }
}

pub type Utf8AggTable = AggHashTable<Utf8KeyStore>;

impl Utf8AggTable {
    #[cfg(feature = "test-utils")]
    pub fn new(specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        Self::with_config(&(), specs, init_cap)
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn find_or_insert_view(
        &mut self,
        input: StringView,
        input_buffers: &[StringBuffer],
        hash: u64,
    ) -> u32 {
        self.find_or_insert_view_with_base_paged(
            input,
            input_buffers,
            None,
            hash,
            MAX_UTF8_PAGE_BYTES,
        )
    }

    #[inline]
    pub(crate) fn find_or_insert_view_with_base_paged(
        &mut self,
        input: StringView,
        input_buffers: &[StringBuffer],
        adopted_base: Option<u32>,
        hash: u64,
        page_bytes: usize,
    ) -> u32 {
        self.find_or_insert_by(
            hash,
            // The slot tag rejects unrelated keys. Compare the descriptor
            // directly on a tag hit to avoid loading the parallel hash array.
            |e, tbl| eq_stored_str_view(tbl.keys.views[e], &tbl.keys.arena, input, input_buffers),
            |keys| {
                let stored = store_str_view_with_base_paged(
                    input,
                    input_buffers,
                    adopted_base,
                    &mut keys.arena,
                    page_bytes,
                );
                keys.views.push(stored);
            },
        )
    }

    #[inline]
    pub fn find_or_insert_null(&mut self) -> u32 {
        self.keys
            .find_or_insert_null(&mut self.num_groups, &mut self.hashes, &mut self.accs)
    }

    pub(crate) fn probe_utf8_batch(
        &mut self,
        flat: &FlatVector,
        ctx: Utf8ProbeCtx<'_>,
        out: &mut Vec<u32>,
    ) {
        struct ProbeSlice<'a> {
            buffers: &'a [StringBuffer],
            nulls: Option<&'a Bitmap>,
            hashes: &'a [u64],
            base: Option<u32>,
            page_bytes: usize,
        }
        #[inline(always)]
        fn probe(
            table: &mut Utf8AggTable,
            slice: &ProbeSlice<'_>,
            rows: impl ExactSizeIterator<Item = (usize, StringView)>,
            out: &mut Vec<u32>,
        ) {
            out.clear();
            out.reserve(rows.len());
            match slice.nulls {
                None => {
                    for (r, v) in rows {
                        out.push(table.find_or_insert_view_with_base_paged(
                            v,
                            slice.buffers,
                            slice.base,
                            slice.hashes[r],
                            slice.page_bytes,
                        ));
                    }
                }
                Some(bm) => {
                    for (r, v) in rows {
                        out.push(if bm.is_set(r) {
                            table.find_or_insert_view_with_base_paged(
                                v,
                                slice.buffers,
                                slice.base,
                                slice.hashes[r],
                                slice.page_bytes,
                            )
                        } else {
                            table.find_or_insert_null()
                        });
                    }
                }
            }
        }
        let FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            ..
        } = flat
        else {
            unreachable!()
        };
        let views = views.as_slice();
        let nulls = nulls.as_ref().filter(|_| ctx.check_nulls);
        let base = self.keys.arena.prepare_shared_input(buffers, ctx.headroom);
        let page_bytes = self
            .keys
            .arena
            .target_page_bytes(ctx.headroom, ctx.active_partitions);
        let slice = ProbeSlice {
            buffers,
            nulls,
            hashes: ctx.hashes,
            base,
            page_bytes,
        };
        match ctx.selected {
            None => probe(self, &slice, views.iter().copied().enumerate(), out),
            Some(rows) => probe(self, &slice, rows.iter().map(|&r| (r, views[r])), out),
        }
    }
}

/// Batch probing parameters for [`Utf8AggTable::probe_utf8_batch`].
pub(crate) struct Utf8ProbeCtx<'a> {
    pub(crate) hashes: &'a [u64],
    pub(crate) selected: Option<&'a [usize]>,
    pub(crate) check_nulls: bool,
    pub(crate) headroom: usize,
    pub(crate) active_partitions: usize,
}

// ---- RowKeyStore (multi-column + packed fixed-width fast path) -------------

pub struct RowKeyStore {
    pub(crate) dictionaries: [Weak<FlatVector>; 2],
    pub(crate) pair_groups: Vec<u32>,
    pub key_cols: Vec<StoredKeyCol>,
    pub row_store: Box<RowTupleStore>,
    pub(crate) key_types: Vec<DataType>,
    pub compare_order: Vec<usize>,
    pub packed: Option<packed::Packed>,
    pub(crate) batch_scratch: Option<packed::Packed>,
}

impl RowKeyStore {
    #[inline]
    fn push_row(&mut self, readers: &[KeyColReader<'_>], row: usize) {
        self.row_store
            .push_from_readers(readers, row, &mut self.key_cols);
    }

    fn external_arena(&self, col: usize, gid: usize) -> Option<&StringArena> {
        if self.row_store.is_empty() {
            self.key_cols[col].external_arena(gid)
        } else {
            self.row_store
                .view(gid, col)
                .filter(|v| !v.is_inline())
                .map(|_| &self.row_store.var_arena)
        }
    }

    fn ensure_rows(&mut self, groups: usize) {
        if self.row_store.len() < groups {
            self.row_store
                .backfill_from_key_cols(&mut self.key_cols, groups);
            self.packed = None;
        }
    }

    fn adopt_keys_for_split(&mut self, other: &mut Self) -> Vec<Option<u32>> {
        self.key_cols
            .iter_mut()
            .zip(&mut other.key_cols)
            .map(|(dst, src)| match (dst, src) {
                (StoredKeyCol::Bytes { arena: a, .. }, StoredKeyCol::Bytes { arena: b, .. }) => {
                    b.seal();
                    Some(a.adopt_for_split(b))
                }
                _ => None,
            })
            .collect()
    }

    pub fn prepare_batch_readers(&mut self, readers: &[KeyColReader<'_>], headroom: usize) {
        if self.packed.is_some() && self.row_store.is_empty() {
            self.row_store.clear_adopted_bases();
            for (col, reader) in self.key_cols.iter_mut().zip(readers) {
                if let (StoredKeyCol::Bytes { arena, .. }, KeyColReader::Utf8 { buffers, .. }) =
                    (col, reader)
                {
                    arena.prepare_shared_input(buffers, headroom);
                }
            }
        } else {
            self.row_store
                .prepare_batch_readers(readers, headroom, &mut self.key_cols);
        }
    }
}

pub enum RowMergeCtx {
    /// Each column has its own arena, while rows share one across all fields.
    Mixed {
        bases: Vec<Option<u32>>,
    },
    Rows {
        base: Option<u32>,
    },
    Columns {
        packed: bool,
        bases: Vec<Option<u32>>,
    },
}

impl GroupKeyStore for RowKeyStore {
    const TAG_SLOTS: bool = true;

    fn equals_input(&self, group: usize, columns: &[Vector], row: usize) -> bool {
        if self.row_store.len() > group {
            return self.row_store.equals_input(group, columns, row);
        }
        self.compare_order.iter().all(|&i| {
            let (reader, pos) = KeyColReader::cell(&columns[i], row);
            self.key_cols[i].eq_reader(group, &reader, pos)
        })
    }
    fn static_packed_layout(&self) -> Option<crate::operators::hash_agg::packed::Layout> {
        crate::operators::hash_agg::packed::Layout::static_fixed(&self.key_types)
    }
    type Config = Vec<DataType>;
    type EmitBacking = Vec<Arc<Vec<StringBuffer>>>;
    type MergeCtx = RowMergeCtx;

    fn new_store(key_types: &Vec<DataType>) -> Self {
        let mut compare_order: Vec<_> = (0..key_types.len()).collect();
        compare_order.sort_by_key(|&i| matches!(key_types[i], DataType::Utf8 | DataType::Variant));
        let key_cols = key_types.iter().map(StoredKeyCol::new).collect();
        let row_store = Box::new(RowTupleStore::new(key_types));
        Self {
            dictionaries: Default::default(),
            pair_groups: Vec::new(),
            key_cols,
            row_store,
            key_types: key_types.clone(),
            compare_order,
            packed: None,
            batch_scratch: None,
        }
    }

    fn allocated_key_bytes(&self, slabs: &mut SharedSlabs) -> usize {
        let column_bytes = self
            .key_cols
            .iter()
            .map(|col| match col {
                StoredKeyCol::Fixed { values, .. } => values.allocated_bytes(),
                StoredKeyCol::Bytes {
                    views,
                    arena,
                    nulls,
                    ..
                } => {
                    views.capacity() * size_of::<StringView>()
                        + arena.allocated_bytes(slabs)
                        + nulls.capacity()
                }
            })
            .sum::<usize>();
        column_bytes
            + self.row_store.allocated_bytes(slabs)
            + self.pair_groups.capacity() * size_of::<u32>()
            + self
                .packed
                .iter()
                .chain(&self.batch_scratch)
                .map(packed::Packed::allocated_bytes)
                .sum::<usize>()
    }

    fn config(&self) -> Vec<DataType> {
        self.key_types.clone()
    }

    fn reserve(&mut self, extra: usize) {
        if self.packed.is_some()
            || (self.row_store.is_empty() && self.static_packed_layout().is_some())
        {
            for col in &mut self.key_cols {
                col.reserve(extra);
            }
            if let Some(p) = &mut self.packed {
                p.reserve(extra);
            }
        } else {
            self.row_store.reserve(extra);
        }
    }

    fn needs_merge_scan(&self) -> bool {
        if !self.row_store.is_empty() {
            return self.row_store.var_arena.sealed_len() != 0;
        }
        self.row_store.layout.var_cols.iter().any(|&i| {
            matches!(&self.key_cols[i], StoredKeyCol::Bytes { arena, .. } if arena.sealed_len() != 0)
        })
    }

    fn observe_merge_miss(
        &self,
        source: &Self,
        gid: usize,
        ctx: &mut RowMergeCtx,
        scratch: &mut crate::MemoryReservation,
    ) -> exn::Result<(), ExecError> {
        if let RowMergeCtx::Rows { base } = ctx
            && base.is_none()
            && source.row_store.layout.var_cols.iter().any(|&col| {
                source
                    .row_store
                    .view(gid, col)
                    .is_some_and(|v| !v.is_inline())
            })
        {
            *base = Some(
                self.row_store
                    .var_arena
                    .merge_base(&source.row_store.var_arena),
            );
        } else if let RowMergeCtx::Columns { bases, .. } | RowMergeCtx::Mixed { bases } = ctx {
            for &i in &self.row_store.layout.var_cols {
                if bases.get(i).is_some_and(Option::is_some) {
                    continue;
                }
                let Some(src) = source.external_arena(i, gid) else {
                    continue;
                };
                let dest = if self.row_store.is_empty() {
                    let StoredKeyCol::Bytes { arena, .. } = &self.key_cols[i] else {
                        unreachable!()
                    };
                    arena
                } else {
                    &self.row_store.var_arena
                };
                if bases.is_empty() {
                    let count = self.key_cols.len();
                    scratch.try_grow(count * size_of::<Option<u32>>())?;
                    *bases = vec![None; count];
                }
                bases[i] = Some(dest.merge_base(src));
            }
        }
        Ok(())
    }

    fn reserve_merge_keys(
        &mut self,
        buffers: &mut MergeBuffers,
        source: &mut Self,
        ctx: &mut RowMergeCtx,
    ) {
        match ctx {
            RowMergeCtx::Mixed { bases } if self.row_store.is_empty() => {
                let rows = &mut source.row_store;
                if !bases.is_empty() {
                    rows.var_arena.reserve_seal(buffers);
                }
                for (i, dst) in self.key_cols.iter_mut().enumerate() {
                    dst.reserve_merge(buffers, rows.col_has_null[i]);
                    if let Some(&Some(base)) = bases.get(i)
                        && let StoredKeyCol::Bytes { arena, .. } = dst
                    {
                        arena.reserve_append(&rows.var_arena, base, buffers);
                    }
                }
            }
            RowMergeCtx::Mixed { .. } | RowMergeCtx::Rows { .. } => {
                self.row_store
                    .rows
                    .reserve_to(buffers.groups, |old, new| buffers.replace_bytes(old, new));
                let arena = &mut self.row_store.var_arena;
                match ctx {
                    RowMergeCtx::Rows { base } => {
                        arena.reserve_merge(&mut source.row_store.var_arena, *base, buffers)
                    }
                    RowMergeCtx::Mixed { bases } => {
                        arena.reserve_columns(&mut source.key_cols, bases, buffers)
                    }
                    RowMergeCtx::Columns { .. } => unreachable!(),
                }
            }
            RowMergeCtx::Columns { packed, bases } => {
                for (i, (dst, src)) in self
                    .key_cols
                    .iter_mut()
                    .zip(&mut source.key_cols)
                    .enumerate()
                {
                    dst.reserve_merge(buffers, src.has_null());
                    if let Some(&base) = bases.get(i)
                        && let (
                            StoredKeyCol::Bytes { arena: a, .. },
                            StoredKeyCol::Bytes { arena: b, .. },
                        ) = (dst, src)
                    {
                        a.reserve_merge(b, base, buffers);
                    }
                }
                if *packed {
                    self.packed.as_mut().unwrap().reserve_merge(buffers);
                }
            }
        }
    }

    fn prepare_merge(&self, other: &Self, self_groups: usize, other_groups: usize) -> RowMergeCtx {
        if self_groups != 0
            && other_groups != 0
            && self.row_store.is_empty() != other.row_store.is_empty()
        {
            return RowMergeCtx::Mixed { bases: Vec::new() };
        }
        if !self.row_store.is_empty() || !other.row_store.is_empty() {
            return RowMergeCtx::Rows { base: None };
        }
        let packed = self
            .packed
            .as_ref()
            .zip(other.packed.as_ref())
            .is_some_and(|(a, b)| {
                a.compatible(b) && a.len() == self_groups && b.len() == other_groups
            });
        RowMergeCtx::Columns {
            packed,
            bases: Vec::new(),
        }
    }

    fn prepare_split_targets(
        &mut self,
        targets: &mut [AggHashTable<Self>],
        self_groups: usize,
    ) -> Vec<RowMergeCtx> {
        if self_groups > 0 && self.row_store.len() == self_groups {
            self.row_store.var_arena.seal();
            return targets
                .iter_mut()
                .map(|p| RowMergeCtx::Rows {
                    base: Some(
                        p.keys
                            .row_store
                            .var_arena
                            .adopt_for_split(&self.row_store.var_arena),
                    ),
                })
                .collect();
        }
        let packed_ref = self.packed.as_ref().filter(|p| p.len() == self_groups);
        for part in targets.iter_mut() {
            part.keys.packed = packed_ref.map(packed::Packed::empty_like);
        }
        let packed = packed_ref.is_some();
        targets
            .iter_mut()
            .map(|p| RowMergeCtx::Columns {
                bases: p.keys.adopt_keys_for_split(self),
                packed,
            })
            .collect()
    }

    #[inline]
    fn eq_stored(&self, gid: usize, other: &Self, o_gid: usize, ctx: &RowMergeCtx) -> bool {
        match ctx {
            RowMergeCtx::Mixed { .. } if self.row_store.is_empty() => {
                other.row_store.eq_columns(o_gid, &self.key_cols, gid)
            }
            RowMergeCtx::Mixed { .. } => self.row_store.eq_columns(gid, &other.key_cols, o_gid),
            RowMergeCtx::Rows { .. } => self.row_store.eq_stored(gid, &other.row_store, o_gid),
            RowMergeCtx::Columns { packed: true, .. } => {
                self.packed
                    .as_ref()
                    .unwrap()
                    .equal(gid, other.packed.as_ref().unwrap(), o_gid)
            }
            RowMergeCtx::Columns { .. } => self
                .compare_order
                .iter()
                .all(|&i| self.key_cols[i].eq_stored(gid, &other.key_cols[i], o_gid)),
        }
    }

    #[inline]
    fn push_from_stored(&mut self, other: &mut Self, o_gid: usize, ctx: &mut RowMergeCtx) {
        if let RowMergeCtx::Mixed { bases } | RowMergeCtx::Columns { bases, .. } = ctx
            && bases.is_empty()
            && self
                .row_store
                .layout
                .var_cols
                .iter()
                .any(|&i| other.external_arena(i, o_gid).is_some())
        {
            bases.resize(self.key_cols.len(), None);
        }
        match ctx {
            RowMergeCtx::Mixed { bases } if self.row_store.is_empty() => {
                // Leave the cache at its existing prefix. Dynamic packing
                // requires a complete cache to prove that byte keys fit.
                let rows = &mut other.row_store;
                for (i, key) in self.key_cols.iter_mut().enumerate() {
                    match key {
                        StoredKeyCol::Fixed { .. } => {
                            key.push_word(rows.layout.fixed_word(rows.row_bytes(o_gid), i));
                        }
                        StoredKeyCol::Bytes { .. } => {
                            key.push_stored_view(
                                rows.view(o_gid, i),
                                &mut rows.var_arena,
                                bases.get_mut(i).unwrap_or(&mut None),
                            );
                        }
                    }
                }
            }
            RowMergeCtx::Mixed { bases } => {
                self.row_store
                    .push_column_row(&mut other.key_cols, o_gid, bases);
            }
            RowMergeCtx::Rows { base } => {
                self.row_store.push_from_stored(
                    &mut other.row_store,
                    o_gid,
                    base,
                    &mut self.key_cols,
                );
            }
            RowMergeCtx::Columns { packed, bases } => {
                for (i, (dst, src)) in self
                    .key_cols
                    .iter_mut()
                    .zip(&mut other.key_cols)
                    .enumerate()
                {
                    dst.push_from_stored(src, o_gid, bases.get_mut(i).unwrap_or(&mut None));
                }
                if *packed {
                    self.packed
                        .as_mut()
                        .unwrap()
                        .push_from(other.packed.as_ref().unwrap(), o_gid);
                }
            }
        }
    }

    fn prepare_emit(&mut self) -> Vec<Arc<Vec<StringBuffer>>> {
        debug_assert!(
            self.row_store.is_empty(),
            "row-mode groups emit through `emit_keys_direct`"
        );
        let empty = Arc::new(Vec::new());
        self.key_cols
            .iter_mut()
            .map(|col| match col {
                StoredKeyCol::Bytes { arena, .. } => arena.finish(),
                _ => Arc::clone(&empty),
            })
            .collect()
    }

    fn emit_slice_direct(&mut self, total: usize) -> Option<Arc<Vec<StringBuffer>>> {
        if self.row_store.len() == total && total > 0 {
            Some(self.row_store.var_arena.finish())
        } else {
            None
        }
    }

    fn emit_keys_direct(
        &self,
        start: usize,
        len: usize,
        backing: &Arc<Vec<StringBuffer>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        self.row_store.emit_slice(start, len, backing)
    }

    fn emit_keys(
        &self,
        start: usize,
        len: usize,
        backing: &Vec<Arc<Vec<StringBuffer>>>,
    ) -> exn::Result<Vec<Vector>, crate::error::ExecError> {
        self.key_cols
            .iter()
            .zip(backing)
            .map(|(col, bufs)| col.emit_slice(start, len, bufs))
            .collect()
    }
}

pub type GenericAggTable = AggHashTable<RowKeyStore>;

impl GenericAggTable {
    #[cfg(feature = "test-utils")]
    pub fn new(key_types: Vec<DataType>, specs: Arc<Vec<AggSpec>>, init_cap: usize) -> Self {
        Self::with_config(&key_types, specs, init_cap)
    }

    #[cfg(feature = "test-utils")]
    pub fn probe_key_columns(&mut self, readers: &[KeyColReader<'_>], hashes: &[u64]) {
        for (row, &hash) in hashes.iter().enumerate() {
            self.find_or_insert_key_cols_row(readers, row, hash);
        }
    }

    #[inline]
    pub(crate) fn ensure_row_store(&mut self) {
        self.keys.ensure_rows(self.num_groups);
    }

    pub(crate) fn for_set(schema: &Schema) -> Self {
        Self::with_config(
            &schema
                .fields
                .iter()
                .map(|f| f.data_type.clone())
                .collect::<Vec<_>>(),
            Arc::new(vec![]),
            16,
        )
    }

    pub(crate) fn visit_set_keys<const INSERT: bool>(
        &mut self,
        batch: &RowVector,
        rows: &[u32],
        hashes: &[u64],
        charge: &mut crate::memory_pool::MemoryReservation,
        mut visit: impl FnMut(u32, Option<usize>),
    ) -> exn::Result<(), crate::error::ExecError> {
        let keys: Vec<_> = batch
            .columns
            .iter()
            .map(ResolvedKeyVec::from_vector)
            .collect();
        let readers: Vec<_> = keys.iter().map(ResolvedKeyVec::as_reader).collect();
        if INSERT {
            self.ensure_row_store();
        }
        let in_rows = self.keys.row_store.len() == self.num_groups;
        for &row in rows {
            let r = row as usize;
            let hash = hashes[r];
            let group = match self.probe_key(hash, |gid| {
                if in_rows {
                    self.keys.row_store.eq_readers(gid, &readers, r)
                } else {
                    self.hashes[gid] == hash && self.row_eq_readers(gid, &readers, r)
                }
            }) {
                Ok(gid) => Some(gid as usize),
                Err(_) if !INSERT => None,
                Err(mut slot) => {
                    if self.needs_slots(1) {
                        self.admit_groups(1, charge)?;
                        slot = self.vacant_slot(hash);
                    }
                    Some(
                        self.insert_group_at(slot, hash, |keys| keys.push_row(&readers, r))
                            as usize,
                    )
                }
            };
            visit(row, group);
        }
        Ok(())
    }

    /// On repeated generic composite-key probes, let the index grow one
    /// capacity class ahead of the ordinary 70% insertion threshold.
    /// Charge the entire replacement while the old array is still live.
    /// Leave the net growth in the retained driver charge until state reconciliation.
    /// A denied reservation leaves the ordinary insertion policy in effect.
    pub fn reserve_probe_slots(
        &mut self,
        retained: Option<&mut crate::memory_pool::MemoryReservation>,
    ) {
        if self.num_groups < self.slots.len().saturating_mul(7).div_ceil(20) {
            return;
        }
        let Some(retained) = retained else {
            return;
        };
        let _ = self.grow_slots(self.slots.len() * 2, retained);
    }

    #[inline(always)]
    fn row_eq_readers(&self, gid: usize, readers: &[KeyColReader<'_>], row: usize) -> bool {
        self.keys
            .compare_order
            .iter()
            .all(|&i| self.keys.key_cols[i].eq_reader(gid, &readers[i], row))
    }

    #[inline(always)]
    pub fn find_or_insert_row(
        &mut self,
        readers: &[KeyColReader<'_>],
        row: usize,
        hash: u64,
    ) -> u32 {
        self.ensure_row_store();
        self.find_or_insert_by(
            hash,
            |gid, table| table.keys.row_store.eq_readers(gid, readers, row),
            |keys| keys.push_row(readers, row),
        )
    }

    #[inline]
    pub(crate) fn find_or_insert_key_cols_row(
        &mut self,
        readers: &[KeyColReader<'_>],
        row: usize,
        hash: u64,
    ) -> u32 {
        debug_assert!(self.keys.row_store.is_empty());
        self.find_or_insert_by(
            hash,
            |gid, table| table.hashes[gid] == hash && table.row_eq_readers(gid, readers, row),
            |keys| {
                for (col, reader) in keys.key_cols.iter_mut().zip(readers) {
                    col.push_from_reader(reader, row);
                }
            },
        )
    }

    #[inline(always)]
    pub(crate) fn find_or_insert_row_prepared(
        &mut self,
        prepared: &crate::operators::hash_agg::table::row_store::PreparedRowProbe<'_>,
        row: usize,
        hash: u64,
    ) -> u32 {
        self.find_or_insert_by(
            hash,
            |gid, table| table.keys.row_store.eq_prepared(gid, prepared, row),
            |keys| keys.push_row(prepared.readers, row),
        )
    }
}
