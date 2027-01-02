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

use std::cmp::Ordering;
use std::sync::Arc;

use crate::VectorError;
use crate::bitmap::Bitmap;
use crate::bitmap::MutableBitmap;
use crate::buffer::AlignedBuffer;
use crate::buffer::MutableBuffer;
use crate::vector::FlatVector;

/// Out-of-line string backing buffer for [`FlatVector::Utf8`].
///
/// Wraps either a builder-produced `Arc<Vec<u8>>` or a zero-copy 64-byte-aligned
/// [`AlignedBuffer<u8>`] mounted directly from a shared `GooseFrame` slab.
#[derive(Clone, Debug)]
pub enum StringBuffer {
    Owned(Arc<Vec<u8>>),
    Aligned(AlignedBuffer<u8>),
}

impl StringBuffer {
    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(v) => v.as_slice(),
            Self::Aligned(b) => b.as_slice(),
        }
    }

    #[inline]
    pub fn visit_allocation(&self, visit: &mut impl FnMut(usize, usize)) {
        self.visit_backing_classified(false, &mut |id, bytes, _| visit(id, bytes));
    }

    pub(crate) fn visit_backing_classified(
        &self,
        parent_exclusive: bool,
        visit: &mut impl FnMut(usize, usize, bool),
    ) {
        match self {
            Self::Owned(v) => {
                if v.capacity() > 0 {
                    visit(
                        v.as_ptr() as usize,
                        v.capacity(),
                        parent_exclusive && Arc::strong_count(v) == 1,
                    );
                }
            }
            Self::Aligned(b) => b.visit_backing_classified(parent_exclusive, visit),
        }
    }

    #[inline]
    pub fn identity_key(&self) -> (usize, usize) {
        let s = self.as_slice();
        (s.as_ptr() as usize, s.len())
    }
}

impl std::ops::Deref for StringBuffer {
    type Target = [u8];

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.as_slice()
    }
}

impl From<Vec<u8>> for StringBuffer {
    fn from(v: Vec<u8>) -> Self {
        Self::Owned(Arc::new(v))
    }
}

impl From<Arc<Vec<u8>>> for StringBuffer {
    fn from(v: Arc<Vec<u8>>) -> Self {
        Self::Owned(v)
    }
}

impl From<AlignedBuffer<u8>> for StringBuffer {
    fn from(b: AlignedBuffer<u8>) -> Self {
        Self::Aligned(b)
    }
}

/// 16-byte string view.
/// - Strings <= 12 bytes are stored completely inline (`inline[0..12]`).
/// - Strings > 12 bytes store a 4-byte prefix (`inline[0..4]`) + `(buf_idx: u32, offset: u32)`
///   (`inline[4..12]`) into `buffers`.
#[repr(C)]
#[derive(Clone, Copy, Default, Debug)]
pub struct StringView {
    pub len: u32,
    inline: [u8; 12],
}

impl StringView {
    pub const INLINE_MAX: usize = 12;

    #[inline]
    pub fn is_inline(&self) -> bool {
        (self.len as usize) <= Self::INLINE_MAX
    }

    #[inline]
    pub fn new_inline(bytes: &[u8]) -> Self {
        debug_assert!(bytes.len() <= Self::INLINE_MAX);
        let mut inline = [0u8; 12];
        inline[..bytes.len()].copy_from_slice(bytes);
        Self {
            len: bytes.len() as u32,
            inline,
        }
    }

    #[inline]
    pub fn try_new_out_of_line(
        bytes: &[u8],
        buf_idx: u32,
        offset: u32,
    ) -> exn::Result<Self, VectorError> {
        let len = checked_vector_u32(bytes.len(), "UTF-8 value")?;
        if bytes.len() <= Self::INLINE_MAX || offset.checked_add(len).is_none() {
            exn::bail!(VectorError::overflow("Invalid out-of-line UTF-8 view"));
        }
        let mut inline = [0u8; 12];
        inline[..4].copy_from_slice(&bytes[..4]);
        inline[4..8].copy_from_slice(&buf_idx.to_le_bytes());
        inline[8..12].copy_from_slice(&offset.to_le_bytes());
        Ok(Self { len, inline })
    }

    #[inline]
    pub fn new_out_of_line(bytes: &[u8], buf_idx: u32, offset: u32) -> Self {
        Self::try_new_out_of_line(bytes, buf_idx, offset).expect("validated UTF-8 view")
    }

    #[inline]
    pub fn out_of_line_loc(&self) -> (u32, u32) {
        let buf_idx = u32::from_le_bytes(self.inline[4..8].try_into().unwrap());
        let offset = u32::from_le_bytes(self.inline[8..12].try_into().unwrap());
        (buf_idx, offset)
    }

    #[inline]
    pub fn set_buf_idx(&mut self, buf_idx: u32) {
        debug_assert!(!self.is_inline());
        self.inline[4..8].copy_from_slice(&buf_idx.to_le_bytes());
    }

    #[inline]
    pub fn prefix_bytes(&self) -> [u8; 4] {
        self.inline[..4].try_into().unwrap()
    }

    #[inline]
    pub fn prefix_u32_le(&self) -> u32 {
        u32::from_le_bytes(self.inline[..4].try_into().unwrap())
    }

    #[inline]
    pub fn prefix_u32_be(&self) -> u32 {
        u32::from_be_bytes(self.inline[..4].try_into().unwrap())
    }

    #[inline]
    pub fn payload_u64_le(&self) -> u64 {
        u64::from_le_bytes(self.inline[4..12].try_into().unwrap())
    }

    #[inline]
    pub fn eq_inline(&self, other: &Self) -> bool {
        debug_assert!(self.is_inline() && other.is_inline());
        self.len == other.len && self.inline == other.inline
    }

    #[inline]
    pub fn as_bytes<'a>(&'a self, buffers: &'a [StringBuffer]) -> &'a [u8] {
        let len = self.len as usize;
        if len <= Self::INLINE_MAX {
            &self.inline[..len]
        } else {
            let (buf_idx, offset) = self.out_of_line_loc();
            let buf = &buffers[buf_idx as usize];
            &buf[offset as usize..offset as usize + len]
        }
    }

    #[inline]
    pub fn try_as_str<'a>(
        &'a self,
        buffers: &'a [StringBuffer],
    ) -> exn::Result<&'a str, VectorError> {
        let bytes = if self.is_inline() {
            &self.inline[..self.len as usize]
        } else {
            let (index, offset) = self.out_of_line_loc();
            let end = offset
                .checked_add(self.len)
                .ok_or_else(|| VectorError::overflow("UTF-8 view offset"))?;
            buffers
                .get(index as usize)
                .and_then(|buf| buf.get(offset as usize..end as usize))
                .ok_or_else(|| {
                    VectorError::data_corruption("UTF-8 view outside its backing buffer")
                })?
        };
        std::str::from_utf8(bytes)
            .map_err(|_| VectorError::data_corruption("Invalid UTF-8 in string view").into())
    }

    pub fn as_str<'a>(&'a self, buffers: &'a [StringBuffer]) -> &'a str {
        let bytes = self.as_bytes(buffers);
        std::str::from_utf8(bytes).expect("StringView bytes must be valid UTF-8")
    }

    #[inline]
    pub fn eq_view(
        &self,
        other: &Self,
        self_bufs: &[StringBuffer],
        other_bufs: &[StringBuffer],
    ) -> bool {
        if self.len != other.len || self.inline[..4] != other.inline[..4] {
            return false;
        }
        if (self.len as usize) <= Self::INLINE_MAX {
            self.inline[4..12] == other.inline[4..12]
        } else {
            self.as_bytes(self_bufs) == other.as_bytes(other_bufs)
        }
    }

    #[inline]
    pub fn cmp_view(
        &self,
        other: &Self,
        self_bufs: &[StringBuffer],
        other_bufs: &[StringBuffer],
    ) -> Ordering {
        match self.prefix_u32_be().cmp(&other.prefix_u32_be()) {
            Ordering::Equal => self.as_bytes(self_bufs).cmp(other.as_bytes(other_bufs)),
            ord => ord,
        }
    }
}

pub(crate) fn checked_vector_u32(value: usize, what: &str) -> exn::Result<u32, VectorError> {
    u32::try_from(value)
        .map_err(|_| VectorError::overflow(format!("{what} exceeds 32-bit size limit")).into())
}

struct ByteViewBuilder<V: Copy + Default + Send + Sync + 'static> {
    views: MutableBuffer<V>,
    buffers: Vec<StringBuffer>,
    current_buf: Vec<u8>,
    nulls: MutableBitmap,
    has_nulls: bool,
    chunk_size: usize,
}

impl<V: From<StringView> + Copy + Default + Send + Sync + 'static> ByteViewBuilder<V> {
    pub fn allocated_bytes(&self) -> usize {
        self.views.capacity() * std::mem::size_of::<V>()
            + self.nulls.allocated_bytes()
            + self.current_buf.capacity()
            + self
                .buffers
                .iter()
                .map(|b| match b {
                    StringBuffer::Owned(v) => v.capacity(),
                    other => other.len(),
                })
                .sum::<usize>()
    }

    pub fn with_capacity(num_items: usize) -> Self {
        Self {
            views: MutableBuffer::with_capacity(num_items),
            buffers: Vec::new(),
            current_buf: Vec::new(),
            nulls: MutableBitmap::with_capacity(num_items),
            has_nulls: false,
            chunk_size: 1024 * 1024,
        }
    }

    pub fn try_with_capacity(num_items: usize) -> exn::Result<Self, VectorError> {
        if crate::eval_memory::is_active() {
            let desc = num_items
                .saturating_mul(std::mem::size_of::<V>())
                .saturating_add(num_items.div_ceil(8));
            crate::eval_memory::try_reserve_eval_bytes(desc)?;
        }
        Ok(Self::with_capacity(num_items))
    }

    pub fn with_capacity_and_bytes(num_items: usize, byte_capacity: usize) -> Self {
        Self {
            views: MutableBuffer::with_capacity(num_items),
            buffers: Vec::new(),
            current_buf: Vec::with_capacity(byte_capacity),
            nulls: MutableBitmap::with_capacity(num_items),
            has_nulls: false,
            chunk_size: byte_capacity.clamp(4 * 1024, 1024 * 1024),
        }
    }

    /// Ensures `current_buf` can append `bytes_len` bytes (`> StringView::INLINE_MAX`), rolling
    /// over into `buffers` and reserving eval memory as needed, and returns `(buf_idx, offset)`.
    fn reserve_chunk_for(&mut self, bytes_len: usize) -> exn::Result<(u32, u32), VectorError> {
        let len = checked_vector_u32(bytes_len, "Byte view value")?;
        let offset = checked_vector_u32(self.current_buf.len(), "Byte view chunk")?;
        if !self.current_buf.is_empty()
            && (offset.checked_add(len).is_none()
                || self.current_buf.len().saturating_add(bytes_len)
                    > self.chunk_size.max(self.current_buf.capacity()))
        {
            let finished = std::mem::take(&mut self.current_buf);
            self.buffers.push(StringBuffer::from(finished));
        }
        let buf_idx = checked_vector_u32(self.buffers.len(), "Byte view buffer index")?;
        let offset = checked_vector_u32(self.current_buf.len(), "Byte view chunk")?;
        if offset.checked_add(len).is_none() {
            exn::bail!(VectorError::overflow("Invalid out-of-line UTF-8 view"));
        }
        if crate::eval_memory::is_active() {
            let prev_cap = self.current_buf.capacity();
            let min_cap = self.current_buf.len().saturating_add(bytes_len);
            if min_cap > prev_cap {
                let target_cap = if prev_cap == 0 {
                    bytes_len.max(4096.min(self.chunk_size))
                } else {
                    prev_cap.saturating_mul(2).min(self.chunk_size).max(min_cap)
                };
                let preferred_delta = target_cap.saturating_sub(prev_cap);
                let chosen_cap =
                    if crate::eval_memory::try_reserve_eval_bytes(preferred_delta).is_ok() {
                        target_cap
                    } else {
                        let min_delta = min_cap.saturating_sub(prev_cap);
                        crate::eval_memory::try_reserve_eval_bytes(min_delta)?;
                        min_cap
                    };
                self.current_buf
                    .try_reserve_exact(chosen_cap.saturating_sub(self.current_buf.len()))
                    .map_err(|_| VectorError::overflow("Could not reserve byte view chunk"))?;
            }
        } else {
            let allocation = if self.current_buf.capacity() < bytes_len {
                self.chunk_size.max(bytes_len)
            } else {
                bytes_len
            };
            self.current_buf
                .try_reserve(allocation)
                .map_err(|_| VectorError::overflow("Could not reserve byte view chunk"))?;
        }
        Ok((buf_idx, offset))
    }

    fn try_append_bytes(&mut self, bytes: &[u8]) -> exn::Result<(), VectorError> {
        if bytes.len() <= StringView::INLINE_MAX {
            self.views.push(StringView::new_inline(bytes).into());
        } else {
            let (buf_idx, offset) = self.reserve_chunk_for(bytes.len())?;
            let view = StringView::try_new_out_of_line(bytes, buf_idx, offset)?;
            self.current_buf.extend_from_slice(bytes);
            self.views.push(view.into());
        }
        self.nulls.push(true);
        Ok(())
    }

    pub fn append_null(&mut self) {
        self.has_nulls = true;
        self.views.push(V::default());
        self.nulls.push(false);
    }

    fn truncate(&mut self, len: usize, as_view: impl Fn(V) -> StringView) {
        if len >= self.views.len() {
            return;
        }
        if let Some(view) = self.views.as_slice()[len..]
            .iter()
            .copied()
            .map(as_view)
            .find(|v| !v.is_inline())
        {
            let (buffer, offset) = view.out_of_line_loc();
            if (buffer as usize) < self.buffers.len() {
                self.buffers.truncate(buffer as usize + 1);
                let Some(StringBuffer::Owned(bytes)) = self.buffers.pop() else {
                    unreachable!("builder owns its sealed chunks")
                };
                self.current_buf = Arc::unwrap_or_clone(bytes);
            }
            self.current_buf.truncate(offset as usize);
        }
        self.views.resize(len, V::default());
        self.nulls.truncate(len);
    }

    fn finish_parts(mut self) -> (AlignedBuffer<V>, Arc<Vec<StringBuffer>>, Option<Bitmap>) {
        if !self.current_buf.is_empty() {
            if self.current_buf.capacity() > self.current_buf.len().saturating_mul(2)
                && self
                    .current_buf
                    .capacity()
                    .saturating_sub(self.current_buf.len())
                    > 4 * 1024
            {
                self.current_buf.shrink_to_fit();
            }
            self.buffers.push(StringBuffer::from(self.current_buf));
        }
        let nulls = if self.has_nulls {
            Some(self.nulls.freeze())
        } else {
            None
        };
        (self.views.freeze(), Arc::new(self.buffers), nulls)
    }
}

/// Arena builder for `StringView` and out-of-line string buffers.
pub struct StringViewBuilder {
    inner: ByteViewBuilder<StringView>,
    all_ascii: bool,
}

impl StringViewBuilder {
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.inner.allocated_bytes()
    }

    pub fn with_capacity(rows: usize) -> Self {
        Self {
            inner: ByteViewBuilder::with_capacity(rows),
            all_ascii: true,
        }
    }

    pub fn try_with_capacity(rows: usize) -> exn::Result<Self, VectorError> {
        Ok(Self {
            inner: ByteViewBuilder::try_with_capacity(rows)?,
            all_ascii: true,
        })
    }

    pub fn with_capacity_and_bytes(rows: usize, bytes: usize) -> Self {
        Self {
            inner: ByteViewBuilder::with_capacity_and_bytes(rows, bytes),
            all_ascii: true,
        }
    }

    pub fn append_str(&mut self, s: &str) {
        self.try_append_str(s).expect("validated UTF-8 value");
    }

    pub fn try_append_str(&mut self, s: &str) -> exn::Result<(), VectorError> {
        if self.all_ascii && !s.is_ascii() {
            self.all_ascii = false;
        }
        self.inner.try_append_bytes(s.as_bytes())
    }

    /// Concatenates `slices` (whose combined length equals `total_len`) directly into an inline
    /// `StringView` or directly into the active arena chunk without an intermediate scratch copy.
    pub fn try_append_concat_slices(
        &mut self,
        slices: &[&str],
        total_len: usize,
    ) -> exn::Result<(), VectorError> {
        debug_assert_eq!(slices.iter().map(|s| s.len()).sum::<usize>(), total_len);
        if self.all_ascii && slices.iter().any(|s| !s.is_ascii()) {
            self.all_ascii = false;
        }
        if total_len <= StringView::INLINE_MAX {
            let mut inline = [0u8; StringView::INLINE_MAX];
            let mut pos = 0;
            for &s in slices {
                let bytes = s.as_bytes();
                inline[pos..pos + bytes.len()].copy_from_slice(bytes);
                pos += bytes.len();
            }
            self.inner
                .views
                .push(StringView::new_inline(&inline[..total_len]));
        } else {
            let (buf_idx, offset) = self.inner.reserve_chunk_for(total_len)?;
            let start = offset as usize;
            for &s in slices {
                self.inner.current_buf.extend_from_slice(s.as_bytes());
            }
            let written = &self.inner.current_buf[start..start + total_len];
            let view = StringView::try_new_out_of_line(written, buf_idx, offset)?;
            self.inner.views.push(view);
        }
        self.inner.nulls.push(true);
        Ok(())
    }

    /// Appends ASCII `bytes` converted to upper/lower case directly into an inline view or the
    /// active arena chunk in place, avoiding any scratch string or Unicode decoding.
    ///
    /// Caller must guarantee `bytes.is_ascii()`.
    pub fn try_append_ascii_case(
        &mut self,
        bytes: &[u8],
        upper: bool,
    ) -> exn::Result<(), VectorError> {
        debug_assert!(bytes.is_ascii());
        if bytes.len() <= StringView::INLINE_MAX {
            let mut view = StringView::new_inline(bytes);
            if upper {
                view.inline.make_ascii_uppercase();
            } else {
                view.inline.make_ascii_lowercase();
            }
            self.inner.views.push(view);
        } else {
            let (buf_idx, offset) = self.inner.reserve_chunk_for(bytes.len())?;
            let start = offset as usize;
            self.inner.current_buf.extend_from_slice(bytes);
            let written = &mut self.inner.current_buf[start..start + bytes.len()];
            if upper {
                written.make_ascii_uppercase();
            } else {
                written.make_ascii_lowercase();
            }
            let view = StringView::try_new_out_of_line(written, buf_idx, offset)?;
            self.inner.views.push(view);
        }
        self.inner.nulls.push(true);
        Ok(())
    }

    /// Map the entire zero-padded payload in place on a copy of the view.
    /// Non-ASCII or out-of-line inputs still need the checked text path.
    #[inline]
    pub fn append_inline_ascii_case(&mut self, mut view: StringView, upper: bool) -> bool {
        if !view.is_inline() || !view.inline.is_ascii() {
            return false;
        }
        if upper {
            view.inline.make_ascii_uppercase();
        } else {
            view.inline.make_ascii_lowercase();
        }
        self.inner.views.push(view);
        self.inner.nulls.push(true);
        true
    }

    pub fn append_null(&mut self) {
        self.inner.append_null();
    }

    pub fn truncate(&mut self, len: usize) {
        self.inner.truncate(len, |v| v);
    }

    pub fn finish(self) -> FlatVector {
        let (views, buffers, nulls) = self.inner.finish_parts();
        FlatVector::Utf8 {
            views,
            buffers,
            nulls,
            is_ascii: self.all_ascii,
        }
    }
}

/// Raw bytes with the same inline and shared-buffer layout as a StringView.
#[repr(transparent)]
#[derive(Clone, Copy, Default, Debug)]
pub struct BinaryView(pub StringView);

impl BinaryView {
    pub fn byte_views(views: &[Self]) -> &[StringView] {
        // SAFETY: BinaryView is transparent over StringView. Callers can read the raw bytes
        // through the shared view but must only interpret them as UTF-8 after validation.
        unsafe { std::slice::from_raw_parts(views.as_ptr().cast(), views.len()) }
    }
}

impl From<StringView> for BinaryView {
    fn from(view: StringView) -> Self {
        Self(view)
    }
}

pub struct BinaryViewBuilder(ByteViewBuilder<BinaryView>);

impl BinaryViewBuilder {
    pub(crate) fn allocated_bytes(&self) -> usize {
        self.0.allocated_bytes()
    }

    pub fn with_capacity(rows: usize) -> Self {
        Self(ByteViewBuilder::with_capacity(rows))
    }

    pub fn try_with_capacity(rows: usize) -> exn::Result<Self, VectorError> {
        ByteViewBuilder::try_with_capacity(rows).map(Self)
    }

    pub fn with_capacity_and_bytes(rows: usize, bytes: usize) -> Self {
        Self(ByteViewBuilder::with_capacity_and_bytes(rows, bytes))
    }

    pub fn try_append(&mut self, bytes: &[u8]) -> exn::Result<(), VectorError> {
        self.0.try_append_bytes(bytes)
    }

    pub fn append_null(&mut self) {
        self.0.append_null();
    }

    pub fn truncate(&mut self, len: usize) {
        self.0.truncate(len, |v| v.0);
    }

    pub fn finish(self) -> FlatVector {
        let (views, buffers, nulls) = self.0.finish_parts();
        FlatVector::Binary {
            views,
            buffers,
            nulls,
        }
    }
}
