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

//! Hex encoding/decoding (`HEX`, `UNHEX`) and bounded mixed-type string concatenation.

use std::fmt::Write as _;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_vector::BinaryViewBuilder;
use goose_vector::FlatVector;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;
use goose_vector::eval_memory::EvalScratchGuard;

use crate::MAX_STRING_BYTES;
use crate::error::FunctionError;
use crate::kernels::ByteCounter;
use crate::kernels::push_hex_bytes;
use crate::kernels::variant_json_bytes;
use crate::string::push_bounded_guarded;
use crate::string::reserve_guarded;
use crate::string::string_overflow;

fn hex_bytes(
    bytes: &[u8],
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    let capacity = bytes
        .len()
        .checked_mul(2)
        .filter(|n| u32::try_from(*n).is_ok())
        .ok_or_else(|| FunctionError::overflow("Hex result exceeds string size limit"))?;
    reserve_guarded(out, out.len().saturating_add(capacity), guard)?;
    push_hex_bytes(bytes, true, out);
    Ok(())
}

pub(crate) fn eval_hex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let constant = matches!(arg, Vector::Constant(_));
    let input = if constant { &arg.slice(0, 1) } else { arg };
    let source = input.try_to_flat().map_err(FunctionError::from_vector)?;
    let active = if constant {
        None
    } else {
        active.and_then(SelectivityVector::bitmap)
    };
    let valid = source.nulls();
    let mut result =
        StringViewBuilder::try_with_capacity(input.len()).map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut scratch_guard = EvalScratchGuard::default();
    macro_rules! rows {
        (|$i:ident| $write:expr) => {
            for $i in 0..input.len() {
                if active.is_none_or(|m| m.is_set($i)) && valid.is_none_or(|m| m.is_set($i)) {
                    scratch.clear();
                    $write;
                    result
                        .try_append_str(&scratch)
                        .map_err(FunctionError::from_vector)?;
                } else {
                    result.append_null();
                }
            }
        };
    }
    macro_rules! integer {
        ($($variant:ident),+) => {
            match &source {
                $(FlatVector::$variant { values, .. } => {
                    rows!(|i| {
                        let value = i128::from(values[i]);
                        if value < 0 {
                            write!(&mut scratch, "{:X}", value as i64 as u64).expect("write to String");
                        } else {
                            write!(&mut scratch, "{value:X}").expect("write to String");
                        }
                    });
                })+
                FlatVector::Utf8 { views, buffers, .. } => rows!(|i| hex_bytes(views[i].as_bytes(buffers), &mut scratch, &mut scratch_guard)?),
                FlatVector::Binary { views, buffers, .. } => rows!(|i| hex_bytes(views[i].0.as_bytes(buffers), &mut scratch, &mut scratch_guard)?),
                _ => exn::bail!(FunctionError::type_mismatch("Expected text, binary, or integer")),
            }
        };
    }
    integer!(Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64);
    let result = Vector::Flat(result.finish());
    Ok(if constant {
        Vector::new_constant(result.get_scalar(0), len)
    } else {
        result
    })
}

pub(crate) fn eval_unhex(
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    let len = arg.len();
    if len == 0
        || arg.data_type() == DataType::Null
        || active.is_some_and(SelectivityVector::is_empty_selection)
    {
        return Ok(Vector::new_null(DataType::Binary, len));
    }
    let text = arg
        .view::<Utf8Type>()
        .ok_or_else(|| FunctionError::type_mismatch("UNHEX expects text"))?;
    let mut bytes = Vec::new();
    if let VectorView::Const { value, .. } = text {
        return if let Some(value) = value {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            Ok(Vector::new_constant(ScalarValue::Binary(bytes), len))
        } else {
            Ok(Vector::new_null(DataType::Binary, len))
        };
    }
    let active = active.and_then(SelectivityVector::bitmap);
    let mut output =
        BinaryViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for row in 0..len {
        if let Some(value) = active
            .is_none_or(|m| m.is_set(row))
            .then(|| text.get(row))
            .flatten()
        {
            goose_ir::types::decode_hex_into(value, &mut bytes).map_err(FunctionError::from_ir)?;
            output
                .try_append(&bytes)
                .map_err(FunctionError::from_vector)?;
        } else {
            output.append_null();
        }
    }
    Ok(Vector::Flat(output.finish()))
}

struct BoundedWriter<'a> {
    out: &'a mut String,
    guard: &'a mut EvalScratchGuard,
    error: Option<exn::Exn<FunctionError>>,
}

impl std::fmt::Write for BoundedWriter<'_> {
    fn write_str(&mut self, s: &str) -> std::fmt::Result {
        if self.error.is_some() {
            return Err(std::fmt::Error);
        }
        if let Err(err) = push_bounded_guarded(self.out, s, self.guard) {
            self.error = Some(err);
            return Err(std::fmt::Error);
        }
        Ok(())
    }
}

fn push_binary_hex_bounded(
    bytes: &[u8],
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    // Matches `ScalarValue::Binary` Display (`\x` prefix + 2 lowercase hex chars per byte).
    let hex_len = bytes
        .len()
        .checked_mul(2)
        .and_then(|n| n.checked_add(2))
        .ok_or_else(string_overflow)?;
    let needed = out.len().saturating_add(hex_len);
    if needed > MAX_STRING_BYTES {
        exn::bail!(string_overflow());
    }
    reserve_guarded(out, needed, guard)?;
    out.push_str("\\x");
    push_hex_bytes(bytes, false, out);
    Ok(())
}

fn write_scalar_bounded(
    val: &ScalarValue,
    out: &mut String,
    guard: &mut EvalScratchGuard,
) -> exn::Result<(), FunctionError> {
    if let ScalarValue::Binary(bytes) = val {
        return push_binary_hex_bounded(bytes, out, guard);
    }
    let mut writer = BoundedWriter {
        out,
        guard,
        error: None,
    };
    if write!(&mut writer, "{val}").is_err() {
        return Err(writer.error.unwrap_or_else(|| string_overflow().into()));
    }
    Ok(())
}

fn concat_arg_len(row: goose_vector::DecodedRow<'_>) -> usize {
    let binary = |n: usize| n.saturating_mul(2).saturating_add(2);
    let owned;
    let value = match row {
        goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, .. }, i) => {
            return views[i].len as usize;
        }
        goose_vector::DecodedRow::Flat(FlatVector::Binary { views, .. }, i) => {
            return binary(views[i].0.len as usize);
        }
        goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i) => {
            return variant_json_bytes(slices[i].as_variant(arena.as_slice()));
        }
        goose_vector::DecodedRow::Constant(v) => v,
        goose_vector::DecodedRow::Flat(flat, i) => {
            owned = flat.get_scalar(i);
            &owned
        }
    };
    match value {
        ScalarValue::Utf8(s) => s.len(),
        ScalarValue::Binary(b) => binary(b.len()),
        _ => {
            let mut count = ByteCounter(0);
            write!(&mut count, "{value}").expect("infallible length counter");
            count.0
        }
    }
}

pub(crate) fn eval_mixed_concat(
    func: ScalarFunc,
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if len == 0 || active.is_some_and(SelectivityVector::is_empty_selection) {
        return Ok(Vector::new_null(DataType::Utf8, len));
    }
    let constant = args.iter().all(|arg| matches!(arg, Vector::Constant(_)));
    let mut output = StringViewBuilder::try_with_capacity(if constant { 0 } else { len })
        .map_err(FunctionError::from_vector)?;
    let mut scratch = String::new();
    let mut scratch_guard = EvalScratchGuard::default();
    let write_arg = |item: goose_vector::DecodedRow<'_>,
                     scratch: &mut String,
                     guard: &mut EvalScratchGuard|
     -> exn::Result<(), FunctionError> {
        match item {
            goose_vector::DecodedRow::Constant(sv) => match sv {
                ScalarValue::Utf8(s) => push_bounded_guarded(scratch, s, guard)?,
                ScalarValue::Binary(b) => push_binary_hex_bounded(b, scratch, guard)?,
                other => write_scalar_bounded(other, scratch, guard)?,
            },
            goose_vector::DecodedRow::Flat(FlatVector::Utf8 { views, buffers, .. }, i) => {
                push_bounded_guarded(scratch, views[i].as_str(buffers), guard)?
            }
            goose_vector::DecodedRow::Flat(FlatVector::Binary { views, buffers, .. }, i) => {
                push_binary_hex_bounded(views[i].0.as_bytes(buffers), scratch, guard)?
            }
            goose_vector::DecodedRow::Flat(FlatVector::Variant { slices, arena, .. }, i) => {
                let mut writer = BoundedWriter {
                    out: scratch,
                    guard,
                    error: None,
                };
                if goose_ir::variant::json::write_variant_json_to(
                    slices[i].as_variant(arena.as_slice()),
                    &mut writer,
                )
                .is_err()
                {
                    return Err(writer.error.unwrap_or_else(|| string_overflow().into()));
                }
            }
            goose_vector::DecodedRow::Flat(flat, i) => {
                write_scalar_bounded(&flat.get_scalar(i), scratch, guard)?
            }
        }
        Ok(())
    };
    let ws = func == ScalarFunc::ConcatWs;
    let values = &args[usize::from(ws)..];
    let rows = if constant { 1 } else { len };
    for row in 0..rows {
        if !constant && active.is_some_and(|m| !m.is_selected(row)) {
            output.append_null();
            continue;
        }
        let separator = if ws { args[0].decoded_row(row) } else { None };
        if ws && separator.is_none() {
            if constant {
                return Ok(Vector::new_null(DataType::Utf8, len));
            }
            output.append_null();
            continue;
        }
        // Check the complete row before admitting scratch. TRY must see a
        // recoverable overflow even if the first item alone exceeds the pool.
        // For left-flattened ConcatStrict, walk left-to-right so an earlier prefix overflow
        // still fires before encountering a later NULL operand.
        let sep_len = separator.map_or(0, concat_arg_len);
        let mut needed = 0usize;
        let mut strict_null = false;
        if func == ScalarFunc::ConcatStrict {
            for value in values {
                match value.decoded_row(row) {
                    Some(item) => {
                        needed = needed.saturating_add(concat_arg_len(item));
                        if needed > MAX_STRING_BYTES {
                            exn::bail!(string_overflow());
                        }
                    }
                    None => {
                        strict_null = true;
                        break;
                    }
                }
            }
        } else {
            for (index, item) in values.iter().filter_map(|v| v.decoded_row(row)).enumerate() {
                if index != 0 {
                    needed = needed.saturating_add(sep_len);
                }
                needed = needed.saturating_add(concat_arg_len(item));
                if needed > MAX_STRING_BYTES {
                    exn::bail!(string_overflow());
                }
            }
        }
        if strict_null {
            if constant {
                return Ok(Vector::new_null(DataType::Utf8, len));
            }
            output.append_null();
            continue;
        }
        let items = || values.iter().filter_map(|v| v.decoded_row(row));
        scratch.clear();
        reserve_guarded(&mut scratch, needed, &mut scratch_guard)?;
        for (index, item) in items().enumerate() {
            if index != 0
                && let Some(sep) = separator
            {
                write_arg(sep, &mut scratch, &mut scratch_guard)?;
            }
            write_arg(item, &mut scratch, &mut scratch_guard)?;
        }
        if constant {
            scratch_guard.transfer_to_scope();
            return Vector::new_constant(ScalarValue::Utf8(scratch), len)
                .with_active_rows(active.and_then(SelectivityVector::bitmap))
                .map_err(FunctionError::from_vector);
        }
        output
            .try_append_str(&scratch)
            .map_err(FunctionError::from_vector)?;
    }
    Ok(Vector::Flat(output.finish()))
}
