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

use goose_function::predicate::ValueSet;
use goose_function::string::LiteralLikeMatcher;
use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::ScalarValue;
use goose_ir::hash::hash_bytes;
use goose_vector::IoError;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::runtime_filter::BloomFilter;
use goose_vector::runtime_filter::RuntimeFilterKind;

use crate::decoder::EarlyPredicate;

enum BytePredicate<'a> {
    Compare(BinaryOp, &'a [u8]),
    Range(&'a [u8], &'a [u8]),
    In(ValueSet<&'a [u8]>),
    Utf8Bloom(&'a [u8], &'a [u8], &'a BloomFilter),
    Never,
    Any,
}

fn literal<'a>(value: &'a ScalarValue, dt: &DataType) -> Option<&'a [u8]> {
    match (value, dt) {
        (ScalarValue::Utf8(text), DataType::Utf8) => Some(text.as_bytes()),
        (ScalarValue::Binary(bytes), DataType::Binary) => Some(bytes),
        _ => None,
    }
}

impl<'a> BytePredicate<'a> {
    fn new(predicate: &'a EarlyPredicate, dt: &DataType) -> Option<Self> {
        Some(match predicate {
            EarlyPredicate::Cmp { op, lit } if op.is_comparison() => {
                Self::Compare(*op, literal(lit, dt)?)
            }
            EarlyPredicate::Between { low, high } => {
                Self::Range(literal(low, dt)?, literal(high, dt)?)
            }
            EarlyPredicate::InSet(values) => Self::In(ValueSet::new(
                values
                    .iter()
                    .map(|value| literal(value, dt))
                    .collect::<Option<_>>()?,
            )),
            EarlyPredicate::IsNull => Self::Never,
            EarlyPredicate::IsNotNull => Self::Any,
            EarlyPredicate::Runtime(rf) => match &rf.kind {
                RuntimeFilterKind::Empty => Self::Never,
                RuntimeFilterKind::Range { min, max } => {
                    Self::Range(literal(min, dt)?, literal(max, dt)?)
                }
                RuntimeFilterKind::Utf8 { min, max, bloom } if *dt == DataType::Utf8 => {
                    Self::Utf8Bloom(min.as_bytes(), max.as_bytes(), bloom)
                }
                _ => return None,
            },
            _ => return None,
        })
    }

    fn matches(&self, value: &[u8]) -> bool {
        match self {
            Self::Compare(op, lit) => match op {
                BinaryOp::Eq => value == *lit,
                BinaryOp::NotEq => value != *lit,
                BinaryOp::Lt => value < *lit,
                BinaryOp::LtEq => value <= *lit,
                BinaryOp::Gt => value > *lit,
                BinaryOp::GtEq => value >= *lit,
                _ => false,
            },
            Self::Range(min, max) => value >= *min && value <= *max,
            Self::In(set) => set.contains(value),
            Self::Utf8Bloom(min, max, bloom) => {
                value >= *min && value <= *max && bloom.might_contain_hash(hash_bytes(value))
            }
            Self::Never => false,
            Self::Any => true,
        }
    }
}

fn check_dictionary_size(bytes: &[u8], values: usize) -> exn::Result<(), IoError> {
    if bytes.len() > u32::MAX as usize || values > bytes.len() / 4 {
        exn::bail!(IoError::data_corruption(
            "Truncated Parquet byte dictionary"
        ));
    }
    Ok(())
}

/// Visit every PLAIN BYTE_ARRAY value, even when only a sparse subset will be emitted.
fn visit_bytes(
    bytes: &[u8],
    values: usize,
    mut visit: impl FnMut(usize, usize) -> exn::Result<(), IoError>,
) -> exn::Result<(), IoError> {
    let mut pos = 0;
    for _ in 0..values {
        let (start, end) = crate::decoder::plain::next_plain_byte_array_range(
            bytes,
            &mut pos,
            "Truncated Parquet dictionary length",
            "Truncated Parquet dictionary value",
        )?;
        visit(start, end)?;
    }
    Ok(())
}

fn checked_text<'a>(
    page: Option<&'a str>,
    bytes: &'a [u8],
    start: usize,
    end: usize,
) -> exn::Result<&'a str, IoError> {
    crate::decoder::plain::checked_plain_utf8(
        page,
        bytes,
        start,
        end,
        "Invalid Parquet dictionary UTF-8",
    )
}

/// Each end offset needs one word under the native page-size limit. The next value
/// starts four bytes later, after its length header.
pub fn payload_offsets(
    bytes: &[u8],
    values: usize,
    utf8: bool,
    output_rows: usize,
) -> exn::Result<Option<Vec<u32>>, IoError> {
    check_dictionary_size(bytes, values)?;
    let mut largest = 0;
    let mut ends = Vec::with_capacity(values.min(bytes.len() / 4));
    // Ordinary short ASCII strings have valid UTF-8 length prefixes as well. When the
    // entire page validates together, only individual character boundaries need checking.
    let text = utf8.then(|| std::str::from_utf8(bytes).ok()).flatten();
    visit_bytes(bytes, values, |start, end| {
        if utf8 {
            checked_text(text, bytes, start, end)?;
        }
        largest = largest.max(end - start);
        ends.push(end as u32);
        Ok(())
    })?;
    // Repeated selection of one very large string (including a NULL placeholder) should
    // keep a shared dictionary buffer instead of copying that string once per output.
    Ok((largest.saturating_mul(output_rows) <= bytes.len()).then_some(ends))
}

/// Match length-prefixed BYTE_ARRAY values in a dictionary or data page without materializing
/// vectors.
pub fn eval_plain_bytes(
    dt: &DataType,
    predicates: &[EarlyPredicate],
    bytes: &[u8],
    values: usize,
    offsets: Option<&mut Vec<u32>>,
) -> exn::Result<Option<SelectivityVector>, IoError> {
    if !matches!(dt, DataType::Utf8 | DataType::Binary) {
        return Ok(None);
    }
    let mut like: Vec<_> = predicates
        .iter()
        .filter_map(|p| match p {
            EarlyPredicate::Like(pattern) | EarlyPredicate::NotLike(pattern) => Some((
                LiteralLikeMatcher::new(pattern, values),
                matches!(p, EarlyPredicate::NotLike(_)),
            )),
            _ => None,
        })
        .collect();
    if !like.is_empty() && *dt != DataType::Utf8 {
        return Ok(None);
    }
    let Some(compiled) = predicates
        .iter()
        .filter(|p| !matches!(p, EarlyPredicate::Like(_) | EarlyPredicate::NotLike(_)))
        .map(|p| BytePredicate::new(p, dt))
        .collect::<Option<Vec<_>>>()
    else {
        return Ok(None);
    };
    check_dictionary_size(bytes, values)?;
    let page = (*dt == DataType::Utf8)
        .then(|| std::str::from_utf8(bytes).ok())
        .flatten();
    let mut matchers = like
        .iter_mut()
        .map(|(matcher, negated)| (matcher.slab_matcher(bytes), *negated))
        .collect::<Vec<_>>();
    let mut offsets = offsets;
    let mut valid = MutableBitmap::with_capacity(values);
    let mut passed = 0;
    visit_bytes(bytes, values, |header_end, end| {
        let value = &bytes[header_end..end];
        let mut keep = compiled.iter().all(|p| p.matches(value));
        if *dt == DataType::Utf8 {
            let text = checked_text(page, bytes, header_end, end)?;
            for (matcher, negated) in &mut matchers {
                if !keep {
                    break;
                }
                keep = matcher(header_end, text).map_err(from_function_error)? != *negated;
            }
        }
        passed += usize::from(keep);
        valid.push(keep);
        if let Some(offsets) = offsets.as_deref_mut() {
            offsets.push(end as u32);
        }
        Ok(())
    })?;
    Ok(Some(match passed.cmp(&values) {
        Ordering::Equal => SelectivityVector::all(values),
        _ if passed == 0 => SelectivityVector::empty(values),
        _ => SelectivityVector::from_bitmap(valid.freeze()),
    }))
}

fn from_function_error(error: exn::Exn<goose_function::FunctionError>) -> exn::Exn<IoError> {
    let cause = IoError::new(error.code, error.message.clone());
    error.raise(cause)
}
