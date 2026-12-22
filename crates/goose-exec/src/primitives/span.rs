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

//! Plain-old-data `#[repr(C)]` memory descriptors shared across CPU tile kernels,
//! C-ABI compiled kernels, and device targets.
//!
//! Every descriptor exported across the kernel boundary contains only raw pointers
//! and fixed-width integers (zero `Arc`, zero `OnceLock`, zero `Drop`).

use std::cell::RefCell;
use std::ptr;

use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::AlignedBuffer;
use goose_vector::Bitmap;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::RowVector;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::Vector;

/// 128-bit signed two's-complement integer laid out as `(lo: u64, hi: i64)` so
/// carry-chain addition maps 1:1 to CPU `add`/`adc` and GPU PTX `add.cc`/`addc`.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq, Hash)]
pub struct Wide128 {
    pub lo: u64,
    pub hi: i64,
}

impl Wide128 {
    pub const ZERO: Self = Self { lo: 0, hi: 0 };

    #[inline(always)]
    pub const fn from_i64(v: i64) -> Self {
        Self {
            lo: v as u64,
            hi: v >> 63,
        }
    }

    #[inline(always)]
    pub const fn from_u64(v: u64) -> Self {
        Self { lo: v, hi: 0 }
    }

    #[inline(always)]
    pub const fn from_i128(v: i128) -> Self {
        Self {
            lo: v as u64,
            hi: (v >> 64) as i64,
        }
    }

    #[inline(always)]
    pub const fn to_i128(self) -> i128 {
        ((self.hi as i128) << 64) | (self.lo as i128)
    }

    #[inline(always)]
    pub const fn is_zero(self) -> bool {
        self.lo == 0 && self.hi == 0
    }

    #[inline(always)]
    pub const fn is_negative(self) -> bool {
        self.hi < 0
    }

    /// Wrapping two-word signed addition (`add` + `adc`).
    #[inline(always)]
    pub const fn wrapping_add(self, rhs: Self) -> Self {
        let (lo, carry) = self.lo.overflowing_add(rhs.lo);
        let hi = self.hi.wrapping_add(rhs.hi).wrapping_add(carry as i64);
        Self { lo, hi }
    }

    /// Checked two-word signed addition.
    #[inline(always)]
    pub const fn checked_add(self, rhs: Self) -> Option<Self> {
        let (lo, carry) = self.lo.overflowing_add(rhs.lo);
        let (hi1, ov1) = self.hi.overflowing_add(rhs.hi);
        let (hi, ov2) = hi1.overflowing_add(carry as i64);
        if ov1 ^ ov2 {
            None
        } else {
            Some(Self { lo, hi })
        }
    }

    /// Wrapping two-word signed subtraction (`sub` + `sbb`).
    #[inline(always)]
    pub const fn wrapping_sub(self, rhs: Self) -> Self {
        let (lo, borrow) = self.lo.overflowing_sub(rhs.lo);
        let hi = self.hi.wrapping_sub(rhs.hi).wrapping_sub(borrow as i64);
        Self { lo, hi }
    }

    /// Checked two-word signed subtraction.
    #[inline(always)]
    pub const fn checked_sub(self, rhs: Self) -> Option<Self> {
        let (lo, borrow) = self.lo.overflowing_sub(rhs.lo);
        let (hi1, ov1) = self.hi.overflowing_sub(rhs.hi);
        let (hi, ov2) = hi1.overflowing_sub(borrow as i64);
        if ov1 ^ ov2 {
            None
        } else {
            Some(Self { lo, hi })
        }
    }

    /// Checked two-word negation.
    #[inline(always)]
    pub const fn checked_neg(self) -> Option<Self> {
        if self.lo == 0 && self.hi == i64::MIN {
            return None;
        }
        let lo = self.lo.wrapping_neg();
        let hi = (!self.hi).wrapping_add((lo == 0) as i64);
        Some(Self { lo, hi })
    }

    /// Checked signed multiplication.
    #[inline(always)]
    pub const fn checked_mul(self, rhs: Self) -> Option<Self> {
        match self.to_i128().checked_mul(rhs.to_i128()) {
            Some(v) => Some(Self::from_i128(v)),
            None => None,
        }
    }

    /// Signed ordering comparison.
    #[inline(always)]
    pub const fn cmp_signed(self, rhs: Self) -> std::cmp::Ordering {
        if self.hi < rhs.hi {
            std::cmp::Ordering::Less
        } else if self.hi > rhs.hi {
            std::cmp::Ordering::Greater
        } else if self.lo < rhs.lo {
            std::cmp::Ordering::Less
        } else if self.lo > rhs.lo {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }

    /// Unsigned absolute magnitude.
    #[inline(always)]
    pub const fn unsigned_abs(self) -> u128 {
        self.to_i128().unsigned_abs()
    }
}

/// 192-bit signed accumulator laid out as `(lo: u64, mid: u64, hi: i64)` so
/// summing up to `u64::MAX` 128-bit decimal coefficients never overflows.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct Wide192 {
    pub lo: u64,
    pub mid: u64,
    pub hi: i64,
}

impl Wide192 {
    pub const ZERO: Self = Self {
        lo: 0,
        mid: 0,
        hi: 0,
    };

    #[inline(always)]
    pub fn add_wide128(&mut self, value: Wide128) {
        let sign_ext = value.hi >> 63;
        let (lo, c0) = self.lo.overflowing_add(value.lo);
        let (m1, c1) = self.mid.overflowing_add(value.hi as u64);
        let (mid, c2) = m1.overflowing_add(c0 as u64);
        let carry_mid = (c1 as i64) + (c2 as i64);
        self.lo = lo;
        self.mid = mid;
        self.hi = self.hi.wrapping_add(sign_ext).wrapping_add(carry_mid);
    }

    #[inline(always)]
    pub fn add_i64(&mut self, value: i64) {
        self.add_wide128(Wide128::from_i64(value));
    }

    #[inline(always)]
    pub fn merge(&mut self, other: Self) {
        let (lo, c0) = self.lo.overflowing_add(other.lo);
        let (m1, c1) = self.mid.overflowing_add(other.mid);
        let (mid, c2) = m1.overflowing_add(c0 as u64);
        let carry_mid = (c1 as i64) + (c2 as i64);
        self.lo = lo;
        self.mid = mid;
        self.hi = self.hi.wrapping_add(other.hi).wrapping_add(carry_mid);
    }

    #[inline(always)]
    pub fn to_wide_decimal(self) -> crate::operators::hash_agg::numeric::WideDecimal {
        let mut wd = crate::operators::hash_agg::numeric::WideDecimal::default();
        let low128 = ((self.mid as u128) << 64) | (self.lo as u128);
        let low_signed = low128 as i128;
        if self.hi == (low_signed >> 127) as i64 {
            wd.add(low_signed);
            return wd;
        }
        // General 192-bit path via decimal radix `10^19` division into `(low, high)`.
        const RADIX: u128 = 10_000_000_000_000_000_000;
        let negative = self.hi < 0;
        let mag = if negative { self.negated() } else { self };
        let limbs = [mag.hi as u64, mag.mid, mag.lo];
        let mut rem = 0u128;
        let mut q = [0u64; 3];
        for (i, &limb) in limbs.iter().enumerate() {
            let word = (rem << 64) | u128::from(limb);
            q[i] = (word / RADIX) as u64;
            rem = word % RADIX;
        }
        let high_u128 = (u128::from(q[1]) << 64) | u128::from(q[2]);
        let sign = if negative { -1i128 } else { 1i128 };
        crate::operators::hash_agg::numeric::WideDecimal::from_parts(
            (rem as i128) * sign,
            (high_u128 as i128) * sign,
        )
    }

    #[inline(always)]
    fn negated(self) -> Self {
        let (lo, b0) = 0u64.overflowing_sub(self.lo);
        let (m1, b1) = 0u64.overflowing_sub(self.mid);
        let (mid, b2) = m1.overflowing_sub(b0 as u64);
        let hi = 0i64
            .wrapping_sub(self.hi)
            .wrapping_sub((b1 as i64) + (b2 as i64));
        Self { lo, mid, hi }
    }

    #[inline(always)]
    pub fn narrow_i128(self) -> Option<i128> {
        let low128 = (((self.mid as u128) << 64) | (self.lo as u128)) as i128;
        (self.hi == (low128 >> 127) as i64).then_some(low128)
    }

    #[inline]
    pub fn coefficient_f64(self) -> f64 {
        if let Some(v) = self.narrow_i128() {
            return v as f64;
        }
        let negative = self.hi < 0;
        let mag = if negative { self.negated() } else { self };
        let low128 = ((mag.mid as u128) << 64) | (mag.lo as u128);
        let value = (mag.hi as u64 as f64) * 2f64.powi(128) + (low128 as f64);
        if negative { -value } else { value }
    }
}

/// Physical element layout encoded inside [`ColumnSpan::kind`] and [`MutColumnSpan::kind`].
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ColumnKind {
    Bool = 0,
    Int8 = 1,
    Int16 = 2,
    Int32 = 3,
    Int64 = 4,
    UInt8 = 5,
    UInt16 = 6,
    UInt32 = 7,
    UInt64 = 8,
    Float32 = 9,
    Float64 = 10,
    Date32 = 11,
    TimestampMicros = 12,
    Decimal64 = 13,
    Decimal128 = 14,
    StringView = 15,
    ConstNull = 16,
}

impl ColumnKind {
    #[inline(always)]
    pub const fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::Bool),
            1 => Some(Self::Int8),
            2 => Some(Self::Int16),
            3 => Some(Self::Int32),
            4 => Some(Self::Int64),
            5 => Some(Self::UInt8),
            6 => Some(Self::UInt16),
            7 => Some(Self::UInt32),
            8 => Some(Self::UInt64),
            9 => Some(Self::Float32),
            10 => Some(Self::Float64),
            11 => Some(Self::Date32),
            12 => Some(Self::TimestampMicros),
            13 => Some(Self::Decimal64),
            14 => Some(Self::Decimal128),
            15 => Some(Self::StringView),
            16 => Some(Self::ConstNull),
            _ => None,
        }
    }

    #[inline(always)]
    pub const fn elem_stride(self) -> u16 {
        match self {
            Self::Bool => 0,
            Self::Int8 | Self::UInt8 => 1,
            Self::Int16 | Self::UInt16 => 2,
            Self::Int32 | Self::UInt32 | Self::Float32 | Self::Date32 => 4,
            Self::Int64
            | Self::UInt64
            | Self::Float64
            | Self::TimestampMicros
            | Self::Decimal64 => 8,
            Self::Decimal128 | Self::StringView => 16,
            Self::ConstNull => 0,
        }
    }
}

pub const SPAN_FLAG_CONSTANT: u8 = 1 << 0;
pub const SPAN_FLAG_ALL_NULL: u8 = 1 << 1;
pub const SPAN_FLAG_DICTIONARY: u8 = 1 << 2;

/// Four-pointer single-slab view of a `StringView` column (`buf_idx == 0` for all
/// out-of-line entries), zero-conversion isomorphic between CPU C-ABI and device copies.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct StringSpanView {
    pub views_ptr: *const StringView,
    pub payload_ptr: *const u8,
    pub valid_bits: *const u64,
    pub len: u32,
    pub payload_len: u32,
}

impl StringSpanView {
    /// Returns the raw UTF-8 slice for `row` assuming the row is valid and in bounds.
    ///
    /// # Safety
    /// Caller must ensure `row < self.len as usize` and pointers are valid for the lifetime.
    #[inline(always)]
    pub unsafe fn bytes_unchecked(&self, row: usize) -> &[u8] {
        // SAFETY: Caller guarantees `row < self.len` and backing pointers remain live.
        let view = unsafe { &*self.views_ptr.add(row) };
        let len = view.len as usize;
        if len <= StringView::INLINE_MAX {
            let raw_ptr = (view as *const StringView as *const u8).wrapping_add(4);
            // SAFETY: Inline payload sits at bytes `[4..4+len]` inside `#[repr(C)] StringView`.
            unsafe { std::slice::from_raw_parts(raw_ptr, len) }
        } else {
            let (buf_idx, offset) = view.out_of_line_loc();
            debug_assert_eq!(buf_idx, 0, "StringSpanView requires buf_idx == 0");
            // SAFETY: Single-slab invariant guarantees `offset + len <= payload_len`.
            unsafe { std::slice::from_raw_parts(self.payload_ptr.add(offset as usize), len) }
        }
    }
}

/// Immutable `#[repr(C)]` POD column descriptor with zero `Arc`, `OnceLock`, or `Drop`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ColumnSpan {
    /// Element buffer pointer (or bit-packed `u64` words for `Bool`, or single scalar slot when
    /// `SPAN_FLAG_CONSTANT` is set).
    pub data: *const u8,
    /// Auxiliary contiguous payload slab pointer for `StringView` (`buf_idx == 0`), else null.
    pub aux: *const u8,
    /// Word-aligned validity bitmap (`bit_offset == 0`); null means all rows are valid.
    pub valid_bits: *const u64,
    /// Logical row count.
    pub len: u32,
    /// Byte length of `aux` slab for `StringView`.
    pub aux_len: u32,
    /// Element byte stride (`0` for bit-packed `Bool` or constant null).
    pub elem_stride: u16,
    /// [`ColumnKind`] discriminant.
    pub kind: u8,
    /// Bitflags (`SPAN_FLAG_CONSTANT`, `SPAN_FLAG_ALL_NULL`).
    pub flags: u8,
    /// Decimal precision (0 for non-decimal).
    pub precision: u8,
    /// Decimal scale (0 for non-decimal).
    pub scale: i8,
    pub _pad: [u8; 2],
}

impl ColumnSpan {
    pub const fn null_span(len: u32) -> Self {
        Self {
            data: ptr::null(),
            aux: ptr::null(),
            valid_bits: ptr::null(),
            len,
            aux_len: 0,
            elem_stride: 0,
            kind: ColumnKind::ConstNull as u8,
            flags: SPAN_FLAG_CONSTANT | SPAN_FLAG_ALL_NULL,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        }
    }

    #[inline(always)]
    pub const fn is_constant(&self) -> bool {
        (self.flags & SPAN_FLAG_CONSTANT) != 0
    }

    #[inline(always)]
    pub const fn is_all_null(&self) -> bool {
        (self.flags & SPAN_FLAG_ALL_NULL) != 0
    }

    #[inline(always)]
    pub const fn is_dictionary(&self) -> bool {
        (self.flags & SPAN_FLAG_DICTIONARY) != 0
    }

    #[inline(always)]
    pub const fn kind_enum(&self) -> Option<ColumnKind> {
        ColumnKind::from_u8(self.kind)
    }

    #[inline(always)]
    pub const fn as_string_view(&self) -> StringSpanView {
        StringSpanView {
            views_ptr: self.data as *const StringView,
            payload_ptr: self.aux,
            valid_bits: self.valid_bits,
            len: self.len,
            payload_len: self.aux_len,
        }
    }
}

/// Mutable `#[repr(C)]` POD output column descriptor with zero `Arc`, `OnceLock`, or `Drop`.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct MutColumnSpan {
    pub data: *mut u8,
    pub valid_bits: *mut u64,
    pub len: u32,
    pub elem_stride: u16,
    pub kind: u8,
    pub flags: u8,
    pub precision: u8,
    pub scale: i8,
    pub _pad: [u8; 2],
}

impl MutColumnSpan {
    #[inline(always)]
    pub const fn empty() -> Self {
        Self {
            data: ptr::null_mut(),
            valid_bits: ptr::null_mut(),
            len: 0,
            elem_stride: 0,
            kind: ColumnKind::Int64 as u8,
            flags: 0,
            precision: 0,
            scale: 0,
            _pad: [0; 2],
        }
    }
}

/// `#[repr(C)]` POD batch descriptor passed across the kernel boundary.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct BatchSpan {
    pub cols: *const ColumnSpan,
    pub num_cols: u32,
    pub num_rows: u32,
    /// Optional active row index list (`null` means dense `0..num_rows`).
    pub sel: *const u32,
    pub sel_len: u32,
    pub _pad: u32,
}

/// `#[repr(C)]` POD error-bitmap descriptor pointing to 64-byte-aligned words.
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct ErrorBitmap {
    pub words: *mut u64,
    pub num_words: u32,
    pub len: u32,
}

// Compile-time POD layout invariants: zero Drop, fixed repr(C) widths.
const _: () = {
    assert!(!std::mem::needs_drop::<Wide128>());
    assert!(!std::mem::needs_drop::<Wide192>());
    assert!(!std::mem::needs_drop::<ColumnSpan>());
    assert!(!std::mem::needs_drop::<MutColumnSpan>());
    assert!(!std::mem::needs_drop::<BatchSpan>());
    assert!(!std::mem::needs_drop::<ErrorBitmap>());
    assert!(!std::mem::needs_drop::<StringSpanView>());
    assert!(std::mem::size_of::<Wide128>() == 16);
    assert!(std::mem::size_of::<Wide192>() == 24);
};

/// Host-owned 64-byte-aligned error bitmap buffer that exports a POD [`ErrorBitmap`]
/// into kernels and checks active error lanes after kernel completion.
pub struct ErrorBitmapBuf {
    words: MutableBuffer<u64>,
    len: usize,
}

impl ErrorBitmapBuf {
    pub fn with_capacity(num_lanes: usize) -> Self {
        let num_words = num_lanes.div_ceil(64).max(1);
        Self {
            words: MutableBuffer::zeroed(num_words),
            len: num_lanes,
        }
    }

    #[inline]
    pub fn reset(&mut self, num_lanes: usize) {
        let needed = num_lanes.div_ceil(64).max(1);
        if self.words.len() < needed {
            self.words.resize(needed, 0);
        }
        self.words.as_mut_slice()[..needed].fill(0);
        self.len = num_lanes;
    }

    #[inline]
    pub fn as_pod(&mut self) -> ErrorBitmap {
        let num_words = self.len.div_ceil(64);
        ErrorBitmap {
            words: self.words.as_mut_slice().as_mut_ptr(),
            num_words: num_words as u32,
            len: self.len as u32,
        }
    }

    #[inline]
    pub fn as_mut_ptr(&mut self) -> *mut u64 {
        self.words.as_mut_slice().as_mut_ptr()
    }

    #[inline]
    pub fn words(&self) -> &[u64] {
        &self.words.as_slice()[..self.len.div_ceil(64)]
    }

    #[inline]
    pub fn any_error(&self) -> bool {
        self.words().iter().any(|&w| w != 0)
    }

    #[inline]
    pub fn first_error_lane(&self) -> Option<usize> {
        for (wi, &w) in self.words().iter().enumerate() {
            if w != 0 {
                let lane = (wi << 6) + w.trailing_zeros() as usize;
                if lane < self.len {
                    return Some(lane);
                }
            }
        }
        None
    }
}

/// Host-owned single-slab contiguous UTF-8 buffer materialized on demand when an
/// input `FlatVector::Utf8` references more than one `StringBuffer`.
pub struct AlignedStringSlab {
    pub views: AlignedBuffer<StringView>,
    pub payload: AlignedBuffer<u8>,
}

impl AlignedStringSlab {
    /// Packs `views` referencing multiple `buffers` into a single 64-byte-aligned
    /// contiguous byte slab where every out-of-line view has `buf_idx == 0`.
    pub fn consolidate(
        views: &[StringView],
        buffers: &[goose_vector::StringBuffer],
        nulls: Option<&Bitmap>,
    ) -> Self {
        let mut total_bytes = 0usize;
        for (i, v) in views.iter().enumerate() {
            if nulls.is_some_and(|m| !m.is_set(i)) || v.is_inline() {
                continue;
            }
            total_bytes += v.len as usize;
        }
        let mut payload = MutableBuffer::<u8>::with_capacity(total_bytes);
        let mut new_views = MutableBuffer::<StringView>::with_capacity(views.len());
        for (i, v) in views.iter().enumerate() {
            if nulls.is_some_and(|m| !m.is_set(i)) {
                new_views.push(StringView::default());
            } else if v.is_inline() {
                new_views.push(*v);
            } else {
                let bytes = v.as_bytes(buffers);
                let offset = payload.len() as u32;
                payload.extend_from_slice(bytes);
                new_views.push(StringView::new_out_of_line(bytes, 0, offset));
            }
        }
        Self {
            views: new_views.freeze(),
            payload: payload.freeze(),
        }
    }
}

/// Backing storage retained on the host for the lifetime of a [`HostBatchView`].
#[expect(
    dead_code,
    reason = "Owns backing buffers referenced by ColumnSpan raw pointers"
)]
enum ColumnBacking {
    /// Zero-copy borrow from the input `RowVector`.
    Borrowed,
    /// Owned aligned validity words (when source `Bitmap` had non-zero `bit_offset`).
    ValidityWords(AlignedBuffer<u64>),
    /// Owned aligned boolean value words + optional validity words.
    BoolWords(AlignedBuffer<u64>, Option<AlignedBuffer<u64>>),
    /// Consolidated single-slab UTF-8 views + optional aligned validity words.
    StringSlab(AlignedStringSlab, Option<AlignedBuffer<u64>>),
    /// Flattened dictionary column (plus optional string slab / validity).
    Flattened(
        FlatVector,
        Option<AlignedStringSlab>,
        Option<AlignedBuffer<u64>>,
    ),
    /// Single-element constant buffer behind a stable heap address.
    ConstSlot(Box<[u64; 2]>),
    /// Constant UTF-8 inline or out-of-line string view + payload.
    ConstString(Box<StringView>, Option<AlignedBuffer<u8>>),
}

/// Upper cap on recycled per-thread `ColumnSpan` / `ColumnBacking` vector capacities.
const MAX_HOST_BATCH_SCRATCH_COLS_CAP: usize = 256;
/// Upper cap on recycled per-thread `sel: Vec<u32>` capacity (256 KiB).
const MAX_HOST_BATCH_SCRATCH_SEL_CAP: usize = 65_536;

struct HostBatchScratch {
    spans: Vec<ColumnSpan>,
    backings: Vec<ColumnBacking>,
    sel: Vec<u32>,
}

impl HostBatchScratch {
    const fn new() -> Self {
        Self {
            spans: Vec::new(),
            backings: Vec::new(),
            sel: Vec::new(),
        }
    }
}

thread_local! {
    static HOST_BATCH_SCRATCH: RefCell<HostBatchScratch> = const {
        RefCell::new(HostBatchScratch::new())
    };
}

/// Host-side RAII bridge converting a `RowVector` into `#[repr(C)]` [`ColumnSpan`]s
/// and [`BatchSpan`] without allocating on flat, word-aligned columns.
pub struct HostBatchView {
    spans: Vec<ColumnSpan>,
    _backings: Vec<ColumnBacking>,
    sel: Vec<u32>,
    has_sel: bool,
    num_rows: u32,
}

impl Drop for HostBatchView {
    fn drop(&mut self) {
        self.spans.clear();
        // Always release every backing (AlignedBuffer, FlatVector, Box) before returning the
        // Vec shell to TLS so no batch payload is ever retained across batches.
        self._backings.clear();
        self.sel.clear();
        let spans = std::mem::take(&mut self.spans);
        let backings = std::mem::take(&mut self._backings);
        let sel = std::mem::take(&mut self.sel);
        let _ = HOST_BATCH_SCRATCH.try_with(|cell| {
            if let Ok(mut scratch) = cell.try_borrow_mut() {
                if spans.capacity() <= MAX_HOST_BATCH_SCRATCH_COLS_CAP
                    && spans.capacity() > scratch.spans.capacity()
                {
                    scratch.spans = spans;
                }
                if backings.capacity() <= MAX_HOST_BATCH_SCRATCH_COLS_CAP
                    && backings.capacity() > scratch.backings.capacity()
                {
                    scratch.backings = backings;
                }
                if sel.capacity() <= MAX_HOST_BATCH_SCRATCH_SEL_CAP
                    && sel.capacity() > scratch.sel.capacity()
                {
                    scratch.sel = sel;
                }
            }
        });
    }
}

impl HostBatchView {
    /// Builds a [`HostBatchView`] exposing `needed_cols` (or all columns when `None`).
    /// Columns outside `needed_cols` receive a dummy `ConstNull` span so column indices
    /// stay identical to `batch.schema`.
    pub fn from_row_vector(batch: &RowVector, needed_cols: Option<&[bool]>) -> Option<Self> {
        Self::with_selection(batch, needed_cols, batch.selection.as_ref())
    }

    pub(super) fn with_selection(
        batch: &RowVector,
        needed_cols: Option<&[bool]>,
        selection: Option<&SelectivityVector>,
    ) -> Option<Self> {
        let num_cols = batch.columns.len();
        if needed_cols.is_some_and(|need| {
            need.iter()
                .enumerate()
                .any(|(ci, &used)| used && ci >= num_cols)
        }) {
            return None;
        }
        let num_rows = u32::try_from(batch.num_rows).ok()?;
        let (mut spans, mut backings, mut sel) = HOST_BATCH_SCRATCH
            .try_with(|cell| {
                cell.try_borrow_mut().ok().map(|mut scratch| {
                    (
                        std::mem::take(&mut scratch.spans),
                        std::mem::take(&mut scratch.backings),
                        std::mem::take(&mut scratch.sel),
                    )
                })
            })
            .ok()
            .flatten()
            .unwrap_or_default();
        spans.clear();
        backings.clear();
        sel.clear();
        spans.reserve(num_cols);
        backings.reserve(num_cols);

        // Wrap in `HostBatchView` immediately so any early `None` return drops `_backings` and
        // recycles the cleared `Vec` shells back to `HOST_BATCH_SCRATCH`.
        let mut view = Self {
            spans,
            _backings: backings,
            sel,
            has_sel: false,
            num_rows,
        };

        for (ci, col) in batch.columns.iter().enumerate() {
            if needed_cols.is_some_and(|need| !need.get(ci).copied().unwrap_or(false)) {
                view.spans.push(ColumnSpan::null_span(num_rows));
                view._backings.push(ColumnBacking::Borrowed);
                continue;
            }
            let schema_dt = &batch.schema.field(ci).data_type;
            let (span, backing) = build_column_span(col, schema_dt, num_rows)?;
            view.spans.push(span);
            view._backings.push(backing);
        }

        if let Some(sv) = selection {
            sv.write_indices_into(&mut view.sel);
            view.has_sel = true;
        }
        Some(view)
    }

    #[inline]
    pub fn cols_slice(&self) -> &[ColumnSpan] {
        &self.spans
    }

    #[inline]
    pub fn sel_slice(&self) -> Option<&[u32]> {
        self.has_sel.then_some(self.sel.as_slice())
    }

    #[inline]
    pub fn num_rows(&self) -> u32 {
        self.num_rows
    }

    #[inline]
    pub fn active_len(&self) -> u32 {
        if self.has_sel {
            self.sel.len() as u32
        } else {
            self.num_rows
        }
    }

    #[inline]
    pub fn as_batch_span(&self) -> BatchSpan {
        if self.has_sel {
            BatchSpan {
                cols: self.spans.as_ptr(),
                num_cols: self.spans.len() as u32,
                num_rows: self.num_rows,
                sel: self.sel.as_ptr(),
                sel_len: self.sel.len() as u32,
                _pad: 0,
            }
        } else {
            BatchSpan {
                cols: self.spans.as_ptr(),
                num_cols: self.spans.len() as u32,
                num_rows: self.num_rows,
                sel: ptr::null(),
                sel_len: self.num_rows,
                _pad: 0,
            }
        }
    }
}

fn align_bitmap(bm: Option<&Bitmap>) -> (*const u64, Option<AlignedBuffer<u64>>) {
    let Some(bm) = bm else {
        return (ptr::null(), None);
    };
    let words = bm.to_aligned_words();
    let ptr = words.as_slice().as_ptr();
    (ptr, Some(words))
}

type FlatSpanParts = (
    ColumnSpan,
    Option<AlignedStringSlab>,
    Option<AlignedBuffer<u64>>,
    Option<AlignedBuffer<u64>>,
);

fn build_flat_span(flat: &FlatVector, schema_dt: &DataType, len: u32) -> Option<FlatSpanParts> {
    match flat {
        FlatVector::Boolean { values, nulls, .. } => {
            let val_words = values.to_aligned_words();
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            let span = ColumnSpan {
                data: val_words.as_slice().as_ptr() as *const u8,
                aux: ptr::null(),
                valid_bits,
                len,
                aux_len: 0,
                elem_stride: 0,
                kind: ColumnKind::Bool as u8,
                flags: 0,
                precision: 0,
                scale: 0,
                _pad: [0; 2],
            };
            Some((span, None, valid_buf, Some(val_words)))
        }
        FlatVector::Int8 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Int8,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Int16 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Int16,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Int32 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Int32,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Int64 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            let (kind, precision, scale) = match schema_dt {
                DataType::Decimal(p, s) if *p <= 18 => (ColumnKind::Decimal64, *p, *s),
                _ => (ColumnKind::Int64, 0, 0),
            };
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    kind,
                    precision,
                    scale,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::UInt8 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr(),
                    valid_bits,
                    len,
                    ColumnKind::UInt8,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::UInt16 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::UInt16,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::UInt32 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::UInt32,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::UInt64 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::UInt64,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Float32 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Float32,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Float64 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Float64,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Date32 { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Date32,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::TimestampMicros { values, nulls } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::TimestampMicros,
                    0,
                    0,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Decimal128 {
            values,
            precision,
            scale,
            nulls,
        } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            Some((
                make_fixed_span(
                    values.as_slice().as_ptr() as *const u8,
                    valid_bits,
                    len,
                    ColumnKind::Decimal128,
                    *precision,
                    *scale,
                ),
                None,
                valid_buf,
                None,
            ))
        }
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
        } => {
            let (valid_bits, valid_buf) = align_bitmap(nulls.as_ref());
            if buffers.len() <= 1 {
                let (aux, aux_len) = match buffers.first() {
                    Some(b) => (b.as_slice().as_ptr(), u32::try_from(b.len()).ok()?),
                    None => (ptr::null(), 0),
                };
                let span = ColumnSpan {
                    data: views.as_slice().as_ptr() as *const u8,
                    aux,
                    valid_bits,
                    len,
                    aux_len,
                    elem_stride: ColumnKind::StringView.elem_stride(),
                    kind: ColumnKind::StringView as u8,
                    flags: 0,
                    precision: 0,
                    scale: 0,
                    _pad: [0; 2],
                };
                Some((span, None, valid_buf, None))
            } else {
                let slab =
                    AlignedStringSlab::consolidate(views.as_slice(), buffers, nulls.as_ref());
                let aux_len = u32::try_from(slab.payload.len()).ok()?;
                let span = ColumnSpan {
                    data: slab.views.as_slice().as_ptr() as *const u8,
                    aux: slab.payload.as_slice().as_ptr(),
                    valid_bits,
                    len,
                    aux_len,
                    elem_stride: ColumnKind::StringView.elem_stride(),
                    kind: ColumnKind::StringView as u8,
                    flags: 0,
                    precision: 0,
                    scale: 0,
                    _pad: [0; 2],
                };
                Some((span, Some(slab), valid_buf, None))
            }
        }
        FlatVector::Binary { .. } | FlatVector::Variant { .. } => None,
    }
}

#[inline(always)]
fn make_fixed_span(
    data: *const u8,
    valid_bits: *const u64,
    len: u32,
    kind: ColumnKind,
    precision: u8,
    scale: i8,
) -> ColumnSpan {
    ColumnSpan {
        data,
        aux: ptr::null(),
        valid_bits,
        len,
        aux_len: 0,
        elem_stride: kind.elem_stride(),
        kind: kind as u8,
        flags: 0,
        precision,
        scale,
        _pad: [0; 2],
    }
}

fn build_column_span(
    col: &Vector,
    schema_dt: &DataType,
    len: u32,
) -> Option<(ColumnSpan, ColumnBacking)> {
    match col {
        Vector::Flat(flat) => {
            let (span, slab, valid_buf, bool_buf) = build_flat_span(flat, schema_dt, len)?;
            let backing = if let Some(b) = bool_buf {
                ColumnBacking::BoolWords(b, valid_buf)
            } else if let Some(s) = slab {
                ColumnBacking::StringSlab(s, valid_buf)
            } else if let Some(v) = valid_buf {
                ColumnBacking::ValidityWords(v)
            } else {
                ColumnBacking::Borrowed
            };
            Some((span, backing))
        }
        Vector::Constant(cv) => build_const_span(cv.value(), schema_dt, len),
        Vector::Dictionary(dict) => {
            // Zero-copy dictionary span when dictionary values carry no nulls and all codes
            // are in bounds (eliminates per-batch `to_flat()` copies on Parquet dictionary pages).
            if dict.values.nulls().is_none() {
                let dict_len = dict.values.len();
                let indices = dict.indices.as_slice();
                let codes_in_bounds = indices.iter().all(|&code| (code as usize) < dict_len);
                if codes_in_bounds && let Ok(aux_len) = u32::try_from(dict_len) {
                    let (valid_bits, valid_buf) = align_bitmap(dict.nulls.as_ref());
                    let dict_parts: Option<(*const u8, ColumnKind, u8, i8)> =
                        match dict.values.as_ref() {
                            FlatVector::Int8 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Int8,
                                0,
                                0,
                            )),
                            FlatVector::Int16 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Int16,
                                0,
                                0,
                            )),
                            FlatVector::Int32 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Int32,
                                0,
                                0,
                            )),
                            FlatVector::Int64 { values, .. } => {
                                let (kind, p, s) = match schema_dt {
                                    DataType::Decimal(p, s) if *p <= 18 => {
                                        (ColumnKind::Decimal64, *p, *s)
                                    }
                                    _ => (ColumnKind::Int64, 0, 0),
                                };
                                Some((values.as_slice().as_ptr() as *const u8, kind, p, s))
                            }
                            FlatVector::UInt8 { values, .. } => {
                                Some((values.as_slice().as_ptr(), ColumnKind::UInt8, 0, 0))
                            }
                            FlatVector::UInt16 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::UInt16,
                                0,
                                0,
                            )),
                            FlatVector::UInt32 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::UInt32,
                                0,
                                0,
                            )),
                            FlatVector::UInt64 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::UInt64,
                                0,
                                0,
                            )),
                            FlatVector::Float32 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Float32,
                                0,
                                0,
                            )),
                            FlatVector::Float64 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Float64,
                                0,
                                0,
                            )),
                            FlatVector::Date32 { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Date32,
                                0,
                                0,
                            )),
                            FlatVector::TimestampMicros { values, .. } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::TimestampMicros,
                                0,
                                0,
                            )),
                            FlatVector::Decimal128 {
                                values,
                                precision,
                                scale,
                                ..
                            } => Some((
                                values.as_slice().as_ptr() as *const u8,
                                ColumnKind::Decimal128,
                                *precision,
                                *scale,
                            )),
                            FlatVector::Utf8 { views, .. } => Some((
                                views.as_slice().as_ptr() as *const u8,
                                ColumnKind::StringView,
                                0,
                                0,
                            )),
                            _ => None,
                        };
                    if let Some((aux, kind, precision, scale)) = dict_parts {
                        let span = ColumnSpan {
                            data: indices.as_ptr() as *const u8,
                            aux,
                            valid_bits,
                            len,
                            aux_len,
                            elem_stride: kind.elem_stride(),
                            kind: kind as u8,
                            flags: SPAN_FLAG_DICTIONARY,
                            precision,
                            scale,
                            _pad: [0; 2],
                        };
                        let backing = match valid_buf {
                            Some(v) => ColumnBacking::ValidityWords(v),
                            None => ColumnBacking::Borrowed,
                        };
                        return Some((span, backing));
                    }
                }
            }
            // Fallback: materialize dictionary column into a flat backing owned by this
            // HostBatchView.
            let flat = col.to_flat();
            let (mut span, slab, valid_buf, bool_buf) = build_flat_span(&flat, schema_dt, len)?;
            if let Some(b) = bool_buf {
                span.data = b.as_slice().as_ptr() as *const u8;
                return Some((span, ColumnBacking::BoolWords(b, valid_buf)));
            }
            // Note: `span.data` points into `flat` (whose `AlignedBuffer` is heap-allocated
            // behind an Arc, so moving `flat` into `ColumnBacking::Flattened` preserves pointers).
            Some((span, ColumnBacking::Flattened(flat, slab, valid_buf)))
        }
    }
}

fn build_const_span(
    sv: &ScalarValue,
    schema_dt: &DataType,
    len: u32,
) -> Option<(ColumnSpan, ColumnBacking)> {
    if sv.is_null() {
        return Some((ColumnSpan::null_span(len), ColumnBacking::Borrowed));
    }
    let mut slot = [0u64; 2];
    let (kind, precision, scale) = match sv {
        ScalarValue::Boolean(b) => {
            slot[0] = u64::from(*b);
            (ColumnKind::Bool, 0, 0)
        }
        ScalarValue::Int8(v) => {
            slot[0] = (*v as i64) as u64;
            (ColumnKind::Int8, 0, 0)
        }
        ScalarValue::Int16(v) => {
            slot[0] = (*v as i64) as u64;
            (ColumnKind::Int16, 0, 0)
        }
        ScalarValue::Int32(v) => {
            slot[0] = (*v as i64) as u64;
            (ColumnKind::Int32, 0, 0)
        }
        ScalarValue::Int64(v) => {
            slot[0] = *v as u64;
            match schema_dt {
                DataType::Decimal(p, s) if *p <= 18 => (ColumnKind::Decimal64, *p, *s),
                _ => (ColumnKind::Int64, 0, 0),
            }
        }
        ScalarValue::UInt8(v) => {
            slot[0] = u64::from(*v);
            (ColumnKind::UInt8, 0, 0)
        }
        ScalarValue::UInt16(v) => {
            slot[0] = u64::from(*v);
            (ColumnKind::UInt16, 0, 0)
        }
        ScalarValue::UInt32(v) => {
            slot[0] = u64::from(*v);
            (ColumnKind::UInt32, 0, 0)
        }
        ScalarValue::UInt64(v) => {
            slot[0] = *v;
            (ColumnKind::UInt64, 0, 0)
        }
        ScalarValue::Float32(v) => {
            slot[0] = u64::from(v.to_bits());
            (ColumnKind::Float32, 0, 0)
        }
        ScalarValue::Float64(v) => {
            slot[0] = v.to_bits();
            (ColumnKind::Float64, 0, 0)
        }
        ScalarValue::Date32(v) => {
            slot[0] = (*v as i64) as u64;
            (ColumnKind::Date32, 0, 0)
        }
        ScalarValue::TimestampMicros(v) => {
            slot[0] = *v as u64;
            (ColumnKind::TimestampMicros, 0, 0)
        }
        ScalarValue::Decimal128(v, p, s) => {
            let w = Wide128::from_i128(*v);
            slot[0] = w.lo;
            slot[1] = w.hi as u64;
            (ColumnKind::Decimal128, *p, *s)
        }
        ScalarValue::Utf8(s) => {
            let bytes = s.as_bytes();
            let (view, payload) = if bytes.len() <= StringView::INLINE_MAX {
                (Box::new(StringView::new_inline(bytes)), None)
            } else {
                let buf = AlignedBuffer::from_slice(bytes);
                let v = StringView::new_out_of_line(bytes, 0, 0);
                (Box::new(v), Some(buf))
            };
            let aux = payload
                .as_ref()
                .map_or(ptr::null(), |b| b.as_slice().as_ptr());
            let aux_len = payload.as_ref().map_or(0, |b| b.len() as u32);
            let data = view.as_ref() as *const StringView as *const u8;
            let span = ColumnSpan {
                data,
                aux,
                valid_bits: ptr::null(),
                len,
                aux_len,
                elem_stride: 0,
                kind: ColumnKind::StringView as u8,
                flags: SPAN_FLAG_CONSTANT,
                precision: 0,
                scale: 0,
                _pad: [0; 2],
            };
            return Some((span, ColumnBacking::ConstString(view, payload)));
        }
        _ => return None,
    };
    let boxed = Box::new(slot);
    let data = boxed.as_ptr() as *const u8;
    let span = ColumnSpan {
        data,
        aux: ptr::null(),
        valid_bits: ptr::null(),
        len,
        aux_len: 0,
        elem_stride: 0,
        kind: kind as u8,
        flags: SPAN_FLAG_CONSTANT,
        precision,
        scale,
        _pad: [0; 2],
    };
    Some((span, ColumnBacking::ConstSlot(boxed)))
}
