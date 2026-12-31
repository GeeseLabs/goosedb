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

//! Vectorized PFOR-FastLanes-1024 page decode and compressed-domain predicate evaluation.

use exn::Result;
use goose_format::paged::FlCmp;
use goose_format::paged::FlPredicate;
use goose_format::paged::PforPage;
use goose_format::paged::decode_fastlanes_1024;
use goose_format::paged::unpack_fastlanes_1024_selected;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_ir::BinaryOp;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::goose_db::codec::bitpack::eval_fastlanes_1024_cmp_bitmap;
use crate::goose_db::codec::error::FormatResultExt as _;
use crate::goose_db::codec::int_like::IntLikeFill;
use crate::goose_db::codec::int_like::IntLikeKind;

fn fl_cmp_from_binary_op(op: BinaryOp) -> Option<FlCmp> {
    Some(match op {
        BinaryOp::Eq => FlCmp::Eq,
        BinaryOp::NotEq => FlCmp::NotEq,
        BinaryOp::Lt => FlCmp::Lt,
        BinaryOp::LtEq => FlCmp::LtEq,
        BinaryOp::Gt => FlCmp::Gt,
        BinaryOp::GtEq => FlCmp::GtEq,
        _ => return None,
    })
}

/// Every row of a page: lanes decode straight into the output, then exceptions scatter.
struct PforRows<'a>(PforPage<'a>);

impl IntLikeFill for PforRows<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let page = &self.0;
        decode_fastlanes_1024(page.lanes(), page.base(), out, conv).into_io()?;
        for (row, delta) in page.exceptions() {
            out[row] = conv(page.value(delta));
        }
        Ok(())
    }
}

/// Only the given sorted rows of a page.
struct PforSelected<'a> {
    page: PforPage<'a>,
    rows: &'a [u32],
}

impl IntLikeFill for PforSelected<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let page = &self.page;
        unpack_fastlanes_1024_selected(page.lanes(), page.base(), self.rows, out, conv)
            .into_io()?;
        if page.exc_count() > 0 {
            for (slot, &row) in out.iter_mut().zip(self.rows) {
                if let Some(k) = page.find_exception(row as usize) {
                    *slot = conv(page.value(page.exception(k).1));
                }
            }
        }
        Ok(())
    }
}

/// Decodes a whole PFOR page body into a flat vector of `kind`.
pub fn decode_pfor_to_vector(
    body: &[u8],
    num_rows: usize,
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let page = PforPage::parse(body, num_rows).into_io()?;
    kind.vector_from_fill(num_rows, nulls, &PforRows(page))
}

/// Decodes only `active_rows` of a PFOR page body into a dense vector of `kind`.
pub fn decode_pfor_selected(
    body: &[u8],
    num_rows: usize,
    active_rows: &[u32],
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
) -> Result<Vector, IoError> {
    let page = PforPage::parse(body, num_rows).into_io()?;
    kind.vector_from_fill(
        active_rows.len(),
        nulls,
        &PforSelected {
            page,
            rows: active_rows,
        },
    )
}

/// Evaluates `pred` on every row of `page` (NULL slots unmasked): the lanes answer in the delta
/// domain, then each exception bit is overwritten with the exact result on its patched value.
pub(crate) fn eval_pfor_predicate(page: &PforPage<'_>, pred: &FlPredicate<'_>) -> Bitmap {
    let mut bits: MutableBitmap = eval_fastlanes_1024_cmp_bitmap(page.lanes(), page.base(), pred);
    for (row, delta) in page.exceptions() {
        bits.set_val(row, pred.matches(page.value(delta)));
    }
    bits.freeze()
}

/// The stored `i64` of a literal compared against a column of `kind`, when comparing stored
/// integers gives the same answer as comparing decoded values.
fn stored_literal(kind: IntLikeKind, lit: &ScalarValue) -> Option<i64> {
    match (kind, lit) {
        (IntLikeKind::Int8, ScalarValue::Int8(v)) => Some(i64::from(*v)),
        (IntLikeKind::Int16, ScalarValue::Int16(v)) => Some(i64::from(*v)),
        (IntLikeKind::Int32, ScalarValue::Int32(v))
        | (IntLikeKind::Date32, ScalarValue::Date32(v)) => Some(i64::from(*v)),
        (IntLikeKind::Int64, ScalarValue::Int64(v)) => Some(*v),
        (IntLikeKind::UInt8, ScalarValue::UInt8(v)) => Some(i64::from(*v)),
        (IntLikeKind::UInt16, ScalarValue::UInt16(v)) => Some(i64::from(*v)),
        (IntLikeKind::UInt32, ScalarValue::UInt32(v)) => Some(i64::from(*v)),
        (IntLikeKind::NarrowDecimal(_, scale), ScalarValue::Decimal128(v, _, lit_scale))
            if scale == *lit_scale =>
        {
            i64::try_from(*v).ok()
        }
        _ => None,
    }
}

/// How one `EarlyPredicate` evaluates on a PFOR page.
enum PforTest {
    /// Conjunction of compressed-domain predicates on non-NULL rows.
    Values(Vec<(FlCmp, i64)>),
    InSet(Vec<i64>),
    IsNull,
    IsNotNull,
}

impl PforTest {
    fn of(kind: IntLikeKind, pred: &EarlyPredicate) -> Option<Self> {
        Some(match pred {
            EarlyPredicate::IsNull => Self::IsNull,
            EarlyPredicate::IsNotNull => Self::IsNotNull,
            EarlyPredicate::Cmp { op, lit } => Self::Values(vec![(
                fl_cmp_from_binary_op(*op)?,
                stored_literal(kind, lit)?,
            )]),
            EarlyPredicate::Between { low, high } => Self::Values(vec![
                (FlCmp::GtEq, stored_literal(kind, low)?),
                (FlCmp::LtEq, stored_literal(kind, high)?),
            ]),
            EarlyPredicate::InSet(vals) => Self::InSet(
                vals.iter()
                    .map(|v| stored_literal(kind, v))
                    .collect::<Option<_>>()?,
            ),
            _ => return None,
        })
    }

    fn eval(&self, page: &PforPage<'_>, nulls: Option<&Bitmap>) -> Bitmap {
        let n = page.len();
        let valid = |bits: Bitmap| match nulls {
            Some(v) => bits.bitwise_and(v),
            None => bits,
        };
        match self {
            Self::IsNull => nulls.map_or_else(|| Bitmap::new_all_unset(n), Bitmap::bitwise_not),
            Self::IsNotNull => nulls.cloned().unwrap_or_else(|| Bitmap::new_all_set(n)),
            Self::InSet(set) => valid(eval_pfor_predicate(page, &FlPredicate::InSet(set))),
            Self::Values(cmps) => {
                let mut bits: Option<Bitmap> = None;
                for &(op, threshold) in cmps {
                    let next = eval_pfor_predicate(page, &FlPredicate::Cmp(op, threshold));
                    bits = Some(match bits {
                        Some(b) => b.bitwise_and(&next),
                        None => next,
                    });
                }
                valid(bits.unwrap_or_else(|| Bitmap::new_all_set(n)))
            }
        }
    }
}

/// Whether [`eval_pfor_predicates`] answers `pred` on the packed lanes of a `kind` column.
pub fn pfor_supports_predicate(kind: IntLikeKind, pred: &EarlyPredicate) -> bool {
    matches!(
        PforTest::of(kind, pred),
        Some(PforTest::Values(_) | PforTest::InSet(_))
    )
}

/// Evaluates `preds` on a PFOR page body. Comparisons, `BETWEEN`, `IN` lists and NULL tests
/// on literals of the column type run on the packed lanes; any other predicate runs on the
/// decoded vector. Returns the selection and, when requested and any row passes, the decoded
/// page.
pub fn eval_pfor_predicates(
    body: &[u8],
    num_rows: usize,
    kind: IntLikeKind,
    nulls: Option<Bitmap>,
    preds: &[EarlyPredicate],
    initial_active: Option<&SelectivityVector>,
    need_output_vector: bool,
) -> Result<(SelectivityVector, Option<Vector>), IoError> {
    let page = PforPage::parse(body, num_rows).into_io()?;
    let mut selected: Option<Bitmap> = initial_active.and_then(|s| s.bitmap().cloned());
    let mut residual = Vec::new();
    for pred in preds {
        let Some(test) = PforTest::of(kind, pred) else {
            residual.push(pred);
            continue;
        };
        let bits = test.eval(&page, nulls.as_ref());
        let bits = match selected {
            Some(s) => s.bitwise_and(&bits),
            None => bits,
        };
        if !bits.any_set() {
            return Ok((SelectivityVector::empty(num_rows), None));
        }
        selected = Some(bits);
    }
    let sel = selected.map_or_else(
        || SelectivityVector::all(num_rows),
        SelectivityVector::from_bitmap,
    );
    if residual.is_empty() && !need_output_vector {
        return Ok((sel, None));
    }
    let vec = kind.vector_from_fill(num_rows, nulls, &PforRows(page))?;
    let sel = if residual.is_empty() {
        sel
    } else {
        let residual = compile_early_predicates(residual, &vec.data_type());
        eval_compiled_early_predicates(&residual, &vec, Some(&sel))?
    };
    let keep = need_output_vector && sel.active_count() > 0;
    Ok((sel, keep.then_some(vec)))
}
