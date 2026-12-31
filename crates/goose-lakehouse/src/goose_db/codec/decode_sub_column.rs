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

//! Native `.goose` sub-column decoders (`ByteLen`, `CharLen`, `IsValid`) for `DictBitPack` and
//! page null-header paths.

use exn::Result;
use goose_format::paged::PageEntry;
use goose_format::paged::select_unpacked_dict_codes_words;
use goose_function::predicate::eval_early_predicates;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_vector::ConstantVector;
use goose_vector::DictionaryVector;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::decode::PageDecodeScratch;
use crate::goose_db::codec::decode::decode_null_header;
use crate::goose_db::codec::decode::decode_null_header_selected;
use crate::goose_db::codec::decode::selection_from_words;
use crate::goose_db::codec::decode_bytes::SharedDict;
use crate::goose_db::codec::decode_bytes::decode_dict_codes;
use crate::goose_db::codec::decode_bytes::decode_dict_codes_selected;
use crate::goose_db::codec::decode_bytes::select_dict_codes;
use crate::goose_db::codec::encode::bit_slice;
use crate::goose_db::codec::pruning::PagePredicates;

/// Decodes `ByteLen` (`char_length = false`) or `CharLen` (`char_length = true`) directly from a
/// `DictBitPack` page as a zero-gather [`Vector::Dictionary`] over the stripe dictionary's cached
/// `O(|D|)` `Int32` length table without materializing string values or gathering per row.
pub fn decode_dict_sub_column_page(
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
    let codes = match active_rows {
        None => decode_dict_codes(body, num_rows, dict.len())?,
        Some(rows) => decode_dict_codes_selected(body, num_rows, dict.len(), rows)?,
    };
    Ok(Vector::Dictionary(DictionaryVector {
        indices: codes,
        values: len_flat,
        nulls: nulls.filter(|bits| !bits.all_set()),
    }))
}

/// Evaluates `Int32` [`goose_function::predicate::EarlyPredicate`]s targeting `ByteLen` or
/// `CharLen` directly on a `DictBitPack` page using the precomputed `O(|D|)` dictionary mask.
pub fn eval_dict_sub_column_predicates(
    raw: &[u8],
    entry: &PageEntry,
    dict: &SharedDict,
    char_length: bool,
    eval: PagePredicates<'_>,
    scratch: &mut PageDecodeScratch,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let num_rows = entry.num_rows as usize;
    let (nulls, body_start, all_null) = decode_null_header(raw, num_rows)?;
    if all_null {
        let vec = Vector::new_null(DataType::Int32, num_rows);
        let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
        let keep = eval.need_output_vector && sel.active_count() > 0;
        return Ok((sel, keep.then_some(vec)));
    }
    if let Some(mask) = eval.dict_match_mask {
        let body = &raw[body_start..];
        if !eval.need_output_vector {
            let sel = select_dict_codes(
                body,
                num_rows,
                dict.len(),
                mask,
                nulls.as_ref(),
                eval.initial_active,
                &mut scratch.tmp_u64,
            )?;
            return Ok((sel, None));
        }
        let codes = decode_dict_codes(body, num_rows, dict.len())?;
        let active_bits = eval.initial_active.and_then(SelectivityVector::bitmap);
        let sel = selection_from_words(select_unpacked_dict_codes_words(
            codes.as_slice(),
            num_rows,
            mask,
            nulls.as_ref().map(bit_slice),
            active_bits.map(bit_slice),
        ));
        let vec = if sel.active_count() > 0 {
            let len_flat = dict.length_values(char_length)?.ok_or_else(|| {
                IoError::type_mismatch("Sub-column length requires Utf8 or Binary dict")
            })?;
            Some(Vector::Dictionary(DictionaryVector {
                indices: codes,
                values: len_flat,
                nulls: nulls.filter(|bits| !bits.all_set()),
            }))
        } else {
            None
        };
        return Ok((sel, vec));
    }
    let vec = decode_dict_sub_column_page(raw, entry, dict, char_length, None)?;
    let sel = eval_early_predicates(eval.preds, &vec, eval.initial_active)?;
    let keep = eval.need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}

/// Decodes a non-null `Boolean` `IsValid` vector directly from a standard page null-header.
pub fn decode_null_header_is_valid(
    raw: &[u8],
    num_rows: usize,
    active_rows: Option<&[u32]>,
) -> Result<Vector, IoError> {
    let out_rows = active_rows.map_or(num_rows, <[u32]>::len);
    let (nulls, _, all_null) = match active_rows {
        None => decode_null_header(raw, num_rows)?,
        Some(rows) => decode_null_header_selected(raw, num_rows, rows)?,
    };
    if all_null {
        return Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Boolean(false),
            out_rows,
        )));
    }
    match nulls {
        None => Ok(Vector::Constant(ConstantVector::new(
            ScalarValue::Boolean(true),
            out_rows,
        ))),
        Some(bm) => Ok(Vector::Flat(FlatVector::Boolean {
            values: bm,
            nulls: None,
        })),
    }
}
