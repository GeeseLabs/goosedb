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

//! Dictionary sidecar (`Plain`, `Zstd`, `Fsst`), `DictBitPack`, and `DictRle` vector decoding
//! bridge over `goose-format`.

use std::sync::Arc;
use std::sync::OnceLock;

use exn::Result;
use goose_format::FormatError;
use goose_format::fsst::FsstTable;
use goose_format::paged::DictRlePage;
use goose_format::paged::DictSidecarEncoding;
use goose_format::paged::IntKind;
use goose_format::paged::PageEncoding;
use goose_format::paged::PageEntry;
use goose_format::paged::decode_dict_codes_into;
use goose_format::paged::decode_dict_codes_selected_into;
use goose_format::paged::decode_dict_header_kind;
use goose_format::paged::decode_dict_i64s;
use goose_format::paged::select_dict_codes_words;
use goose_format::paged::visit_dict_bytes;
use goose_format::paged::visit_dict_fsst_bytes;
use goose_ir::DataType;
use goose_vector::AlignedBuffer;
use goose_vector::BinaryViewBuilder;
use goose_vector::Bitmap;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringView;
use goose_vector::StringViewBuilder;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::decode_null_header;
use crate::goose_db::codec::decode::decode_null_header_selected;
use crate::goose_db::codec::decode::int_kind_from_data_type;
use crate::goose_db::codec::decode::selection_from_words;
use crate::goose_db::codec::decode::vector_from_int_kind_i64;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::schema::FormatResultExt as _;

#[derive(Clone, Debug)]
pub struct SharedDict {
    vector: Vector,
    utf8_values: Option<Arc<FlatVector>>,
    alloc_bytes: usize,
    byte_len_values: OnceLock<Option<Arc<FlatVector>>>,
    char_len_values: OnceLock<Option<Arc<FlatVector>>>,
}

impl SharedDict {
    pub fn from_vector(vector: Vector) -> Self {
        let (utf8_values, alloc_bytes) = match &vector {
            Vector::Flat(flat @ FlatVector::Utf8 { .. }) => {
                let mut bytes = 0usize;
                vector.visit_allocations(&mut |_, size| bytes = bytes.saturating_add(size));
                (Some(Arc::new(flat.clone())), bytes)
            }
            _ => (None, 0),
        };
        Self {
            vector,
            utf8_values,
            alloc_bytes,
            byte_len_values: OnceLock::new(),
            char_len_values: OnceLock::new(),
        }
    }

    #[inline]
    pub fn vector(&self) -> &Vector {
        &self.vector
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.vector.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.vector.is_empty()
    }

    #[inline]
    pub(crate) fn data_type(&self) -> DataType {
        self.vector.data_type()
    }

    #[cfg(feature = "test-utils")]
    #[inline]
    pub fn utf8_values(&self) -> Option<&Arc<FlatVector>> {
        self.utf8_values.as_ref()
    }

    pub fn length_values(&self, char_length: bool) -> Result<Option<Arc<FlatVector>>, IoError> {
        let slot = if char_length {
            &self.char_len_values
        } else {
            &self.byte_len_values
        };
        if let Some(cached) = slot.get() {
            return Ok(cached.clone());
        }
        let to_i32 = |n: usize| -> Result<i32, IoError> {
            i32::try_from(n).map_err(|_| IoError::overflow("String length exceeds INT").into())
        };
        let computed = match &self.vector {
            Vector::Flat(FlatVector::Utf8 {
                views,
                buffers,
                is_ascii,
                ..
            }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                if !char_length || *is_ascii {
                    for v in views.as_slice() {
                        out.push(to_i32(v.len as usize)?);
                    }
                } else {
                    for v in views.as_slice() {
                        let s = v.as_str(buffers);
                        let c = if s.is_ascii() {
                            s.len()
                        } else {
                            s.chars().count()
                        };
                        out.push(to_i32(c)?);
                    }
                }
                Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                }))
            }
            Vector::Flat(FlatVector::Binary { views, .. }) => {
                let mut out = MutableBuffer::<i32>::with_capacity(views.len());
                for v in views.as_slice() {
                    out.push(to_i32(v.0.len as usize)?);
                }
                Some(Arc::new(FlatVector::Int32 {
                    values: out.freeze(),
                    nulls: None,
                }))
            }
            _ => None,
        };
        let _ = slot.set(computed.clone());
        Ok(computed)
    }
}

pub fn decode_dict_vector(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
) -> Result<Vector, IoError> {
    decode_dict_vector_with_fsst(bytes, data_type, narrow_decimal_i64, None)
}

pub fn decode_dict_vector_with_fsst(
    bytes: &[u8],
    data_type: &DataType,
    narrow_decimal_i64: bool,
    fsst: Option<&FsstTable>,
) -> Result<Vector, IoError> {
    let (count, encoding, body) = decode_dict_header_kind(bytes).into_io()?;
    match encoding {
        DictSidecarEncoding::Plain | DictSidecarEncoding::Zstd => match data_type {
            DataType::Utf8 => {
                let mut b = StringViewBuilder::with_capacity(count);
                visit_dict_bytes(&body, count, "Utf8", |entry| {
                    let s = std::str::from_utf8(entry)
                        .map_err(|_| FormatError::data_corruption("Invalid UTF-8 in Goose dict"))?;
                    b.try_append_str(s)
                        .map_err(|e| FormatError::internal(e.to_string()))?;
                    Ok(())
                })
                .into_io()?;
                Ok(Vector::Flat(b.finish()))
            }
            DataType::Binary => {
                let mut b = BinaryViewBuilder::with_capacity(count);
                visit_dict_bytes(&body, count, "Binary", |entry| {
                    b.try_append(entry)
                        .map_err(|e| FormatError::internal(e.to_string()))?;
                    Ok(())
                })
                .into_io()?;
                Ok(Vector::Flat(b.finish()))
            }
            dt => {
                let (kind, err_msg) = match dt {
                    DataType::Decimal(precision, scale) if narrow_decimal_i64 => (
                        IntKind::NarrowDecimal {
                            precision: *precision,
                            scale: *scale,
                        },
                        "Invalid Decimal dict length",
                    ),
                    _ => (
                        int_kind_from_data_type(dt).ok_or_else(|| {
                            IoError::data_corruption("Unsupported data type for Goose dict")
                        })?,
                        "Invalid integer dict length",
                    ),
                };
                let vals = decode_dict_i64s(&body, count, err_msg).into_io()?;
                Ok(vector_from_int_kind_i64(kind, &vals, None))
            }
        },
        DictSidecarEncoding::Fsst => {
            let tbl = fsst.ok_or_else(|| {
                IoError::data_corruption("Missing FSST table for FSST-compressed Goose dict")
            })?;
            match data_type {
                DataType::Utf8 => {
                    let mut b = StringViewBuilder::with_capacity(count);
                    visit_dict_fsst_bytes(&body, count, tbl, |entry| {
                        let s = std::str::from_utf8(entry).map_err(|_| {
                            FormatError::data_corruption("Invalid UTF-8 in FSST Goose dict")
                        })?;
                        b.try_append_str(s)
                            .map_err(|e| FormatError::internal(e.to_string()))?;
                        Ok(())
                    })
                    .into_io()?;
                    Ok(Vector::Flat(b.finish()))
                }
                DataType::Binary => {
                    let mut b = BinaryViewBuilder::with_capacity(count);
                    visit_dict_fsst_bytes(&body, count, tbl, |entry| {
                        b.try_append(entry)
                            .map_err(|e| FormatError::internal(e.to_string()))?;
                        Ok(())
                    })
                    .into_io()?;
                    Ok(Vector::Flat(b.finish()))
                }
                _ => exn::bail!(IoError::data_corruption(
                    "FSST-compressed Goose dict is only valid for Utf8 or Binary columns"
                )),
            }
        }
    }
}

pub fn decode_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::zeroed(num_rows);
    decode_dict_codes_into(body, num_rows, dict_len, buf.as_mut_slice()).into_io()?;
    Ok(buf.freeze())
}

pub fn decode_dict_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
) -> Result<AlignedBuffer<u32>, IoError> {
    let mut buf = MutableBuffer::<u32>::zeroed(active_rows.len());
    decode_dict_codes_selected_into(body, num_rows, dict_len, active_rows, buf.as_mut_slice())
        .into_io()?;
    Ok(buf.freeze())
}

pub(crate) fn decode_dict_rle_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
) -> Result<AlignedBuffer<u32>, IoError> {
    let page = DictRlePage::parse_body(body, num_rows, dict_len).into_io()?;
    let mut buf = MutableBuffer::<u32>::zeroed(num_rows);
    page.decode_all_into(buf.as_mut_slice());
    Ok(buf.freeze())
}

pub(crate) fn decode_dict_rle_codes_selected(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    active_rows: &[u32],
) -> Result<AlignedBuffer<u32>, IoError> {
    let page = DictRlePage::parse_body(body, num_rows, dict_len).into_io()?;
    let mut buf = MutableBuffer::<u32>::zeroed(active_rows.len());
    page.decode_selected_into(active_rows, buf.as_mut_slice());
    Ok(buf.freeze())
}

pub(crate) fn select_dict_rle_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    mask: &[bool],
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
) -> Result<SelectivityVector, IoError> {
    let page = DictRlePage::parse_body(body, num_rows, dict_len).into_io()?;
    let sparse_rows = initial_active
        .filter(|s| s.active_count().saturating_mul(4) < num_rows)
        .map(SelectivityVector::to_indices);
    let active_bm = initial_active.and_then(SelectivityVector::bitmap);
    let words = page.select_matching_words(
        mask,
        nulls.map(bit_slice),
        active_bm.map(bit_slice),
        sparse_rows.as_deref(),
    );
    Ok(selection_from_words(words))
}

pub(crate) fn select_dict_codes(
    body: &[u8],
    num_rows: usize,
    dict_len: usize,
    mask: &[bool],
    nulls: Option<&Bitmap>,
    initial_active: Option<&SelectivityVector>,
    tmp: &mut Vec<u64>,
) -> Result<SelectivityVector, IoError> {
    let sparse_rows = initial_active
        .filter(|s| s.active_count().saturating_mul(4) < num_rows)
        .map(SelectivityVector::to_indices);
    let active_bm = initial_active.and_then(SelectivityVector::bitmap);
    let words = select_dict_codes_words(
        body,
        num_rows,
        dict_len,
        mask,
        nulls.map(bit_slice),
        active_bm.map(bit_slice),
        sparse_rows.as_deref(),
        tmp,
    )
    .into_io()?;
    Ok(selection_from_words(words))
}

pub(crate) fn materialize_dict_vector(
    dict: &SharedDict,
    indices: AlignedBuffer<u32>,
    nulls: Option<Bitmap>,
    narrow: bool,
) -> Vector {
    let nulls = nulls.filter(|bits| !bits.all_set());
    if let Some(shared_utf8) = &dict.utf8_values
        && dict.len() < indices.len()
        && indices
            .len()
            .saturating_mul(std::mem::size_of::<u32>())
            .saturating_add(dict.alloc_bytes)
            <= indices
                .len()
                .saturating_mul(std::mem::size_of::<StringView>())
    {
        return Vector::Dictionary(DictionaryVector {
            indices,
            values: Arc::clone(shared_utf8),
            nulls,
        });
    }
    let dict_vec = dict.vector();
    fn gather_flat<T: Copy + Default + Send + Sync + 'static>(
        d: &[T],
        codes: &[u32],
    ) -> AlignedBuffer<T> {
        AlignedBuffer::from_fn(codes.len(), |i| d[codes[i] as usize])
    }
    let codes = indices.as_slice();
    match dict_vec {
        Vector::Flat(FlatVector::Int32 { values, .. }) => Vector::Flat(FlatVector::Int32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Int64 { values, .. }) => Vector::Flat(FlatVector::Int64 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Date32 { values, .. }) => Vector::Flat(FlatVector::Date32 {
            values: gather_flat(values.as_slice(), codes),
            nulls,
        }),
        Vector::Flat(FlatVector::Decimal128 { values, .. }) if narrow => {
            Vector::Flat(FlatVector::Int64 {
                values: AlignedBuffer::from_fn(codes.len(), |i| values[codes[i] as usize] as i64),
                nulls,
            })
        }
        Vector::Flat(FlatVector::Decimal128 {
            values,
            precision,
            scale,
            ..
        }) => Vector::Flat(FlatVector::Decimal128 {
            values: gather_flat(values.as_slice(), codes),
            precision: *precision,
            scale: *scale,
            nulls,
        }),
        _ => Vector::Flat(
            Vector::from_dictionary(indices, dict_vec.clone(), nulls)
                .expect("valid paged dictionary")
                .to_flat(),
        ),
    }
}

pub(crate) fn decode_dict_sub_column_page(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    let num_rows = entry.num_rows as usize;
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let len_flat = dict
        .length_values(char_length)?
        .ok_or_else(|| IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict"))?;
    let (nulls, body_start, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(Vector::new_null(DataType::Int32, out_rows));
    }
    let body = &raw[body_start..];
    let codes = match (entry.encoding(), active_rows) {
        (PageEncoding::DictRle, None) => decode_dict_rle_codes(body, num_rows, dict.len())?,
        (PageEncoding::DictRle, Some(rows)) => {
            decode_dict_rle_codes_selected(body, num_rows, dict.len(), rows)?
        }
        (_, None) => decode_dict_codes(body, num_rows, dict.len())?,
        (_, Some(rows)) => decode_dict_codes_selected(body, num_rows, dict.len(), rows)?,
    };
    Ok(Vector::Dictionary(DictionaryVector {
        indices: codes,
        values: len_flat,
        nulls: nulls.filter(|bits| !bits.all_set()),
    }))
}
