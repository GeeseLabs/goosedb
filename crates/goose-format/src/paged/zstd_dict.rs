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

use std::io::Write;

use exn::Result;

use crate::FormatError;
use crate::io_error;
use crate::paged::PageCodec;
use crate::paged::encode::PagePayload;
use crate::paged::encode::PageSink;
use crate::paged::encode::page_len;
use crate::paged::index::PageEntry;
use crate::paged::index::PageLayout;

/// Smallest capacity of a trained column dictionary. It is stored once per column chunk as the
/// `zstd_dict` sidecar, so it stays small next to the pages it primes.
const MIN_TRAINED_ZSTD_DICT_BYTES: usize = 8 << 10;
/// Largest capacity of a trained column dictionary, reached by pages of 512 KiB.
const MAX_TRAINED_ZSTD_DICT_BYTES: usize = 64 << 10;
/// Fewer sampled payload bytes than this do not train a dictionary that generalizes past them.
const MIN_ZSTD_DICT_TRAINING_BYTES: usize = 16 << 10;
/// Sampled bytes a dictionary is trained from: at least this many, and eight per byte of
/// capacity, which bounds the training cost per column chunk at 512 KiB.
const BASE_ZSTD_DICT_TRAINING_BYTES: usize = 128 << 10;

/// Capacity and training sample size of a column dictionary for pages of `avg_page_bytes`.
///
/// Within a page, Zstd pays for the first occurrence of every repeated token, such as a URL path
/// or a log template, so a page holding more distinct tokens needs a larger dictionary to prime
/// it. The capacity is an eighth of a page, from `MIN_TRAINED_ZSTD_DICT_BYTES` to
/// `MAX_TRAINED_ZSTD_DICT_BYTES`.
#[derive(Clone, Copy, Debug)]
pub struct ZstdDictBudget {
    pub capacity: usize,
    pub training_bytes: usize,
}

impl ZstdDictBudget {
    pub fn for_page_bytes(avg_page_bytes: usize) -> Self {
        let capacity =
            (avg_page_bytes / 8).clamp(MIN_TRAINED_ZSTD_DICT_BYTES, MAX_TRAINED_ZSTD_DICT_BYTES);
        Self {
            capacity,
            training_bytes: (capacity * 8).max(BASE_ZSTD_DICT_TRAINING_BYTES),
        }
    }
}

/// Trains a Zstd dictionary of at most `budget.capacity` bytes from row samples, each row being
/// one training sample, stopping at `budget.training_bytes`. Returns `None` when the rows hold
/// fewer than `MIN_ZSTD_DICT_TRAINING_BYTES` or training finds no useful content.
pub fn train_zstd_dict<'a>(
    rows: impl IntoIterator<Item = &'a [u8]>,
    budget: ZstdDictBudget,
) -> Option<Vec<u8>> {
    let mut data = Vec::with_capacity(budget.training_bytes);
    let mut sizes = Vec::new();
    for row in rows {
        if row.is_empty() {
            continue;
        }
        if data.len() + row.len() > budget.training_bytes {
            break;
        }
        data.extend_from_slice(row);
        sizes.push(row.len());
    }
    if data.len() < MIN_ZSTD_DICT_TRAINING_BYTES {
        return None;
    }
    zstd::dict::from_continuous(&data, &sizes, budget.capacity)
        .ok()
        .filter(|dict| !dict.is_empty())
}

/// Compresses the pages of one column chunk against a trained dictionary, reusing one context.
pub struct ZstdDictPageCompressor {
    inner: zstd::bulk::Compressor<'static>,
}

impl ZstdDictPageCompressor {
    pub fn new(level: i32, dictionary: &[u8]) -> Result<Self, FormatError> {
        let inner = zstd::bulk::Compressor::with_dictionary(level, dictionary).map_err(|e| {
            FormatError::internal(format!("Failed to init Zstd dict compressor: {e}"))
        })?;
        Ok(Self { inner })
    }

    pub fn compress(&mut self, raw: &[u8]) -> Result<Vec<u8>, FormatError> {
        self.inner.compress(raw).map_err(|e| {
            FormatError::internal(format!("Failed to compress ZstdDict page: {e}")).into()
        })
    }

    /// Appends `payload.raw` as one `ZstdDict` page, or uncompressed when compression does not
    /// shrink it.
    pub fn push_page(
        &mut self,
        sink: &mut PageSink,
        out: &mut impl Write,
        payload: PagePayload<'_>,
    ) -> Result<(), FormatError> {
        let compressed = self.compress(payload.raw)?;
        let (bytes, codec) =
            if sink.accept_compressed(payload.raw.len(), compressed.len(), payload.encoding) {
                (compressed.as_slice(), PageCodec::ZstdDict)
            } else {
                (payload.raw, PageCodec::None)
            };
        out.write_all(bytes).map_err(io_error)?;
        sink.record(PageEntry {
            rel_offset: sink.rel_offset,
            compressed_len: page_len(bytes.len())?,
            uncompressed_len: page_len(payload.raw.len())?,
            crc32: crc32fast::hash(bytes),
            num_rows: payload.num_rows as u32,
            null_count: payload.null_count,
            layout: PageLayout::Single {
                encoding: payload.encoding,
                codec,
            },
            min_max: payload.min_max,
            length_range: payload.length_range,
        })
    }
}
