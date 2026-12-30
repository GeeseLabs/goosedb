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

//! Patched frame-of-reference pages (`PageEncoding::PforFastLanes1024`).
//!
//! A page stores every value as `delta = value - base` (`base` is the minimum valid value; NULL
//! slots store delta `0`). The low `bw` bits of every delta go into 1,024-lane transposed
//! bit-packing (see `fastlanes`); the few deltas wider than `bw` are exceptions whose upper bits
//! are patched in after the lanes decode, so one outlier no longer widens every row of the page.
//!
//! Body layout after the page null header (all integers little-endian):
//!
//! | Field        | Bytes                                   | Meaning                          |
//! |--------------|-----------------------------------------|----------------------------------|
//! | `base`       | 8                                       | `i64` frame of reference         |
//! | `bw`         | 1                                       | lane bit width, `0..=64`         |
//! | `exc_count`  | 2                                       | `u16` number of exceptions       |
//! | lanes        | `fastlanes_packed_len(num_rows, bw)`    | `delta & (2^bw - 1)` per row     |
//! | `exc_bw`     | 1 (only when `exc_count > 0`)           | width of `delta >> bw`           |
//! | `exc_rows`   | `2 * exc_count`                         | strictly increasing `u16` rows   |
//! | `exc_high`   | `ceil(exc_count * exc_bw / 8)`          | `delta >> bw`, LSB-first packed  |
//!
//! Without exceptions the body costs 2 bytes more than a plain frame-of-reference body of the
//! same width.

use exn::Result;
use goose_function::predicate::EarlyPredicate;
use goose_function::predicate::compile_early_predicates;
use goose_function::predicate::eval_compiled_early_predicates;
use goose_ir::ScalarValue;
use goose_vector::Bitmap;
use goose_vector::MutableBitmap;
use goose_vector::SelectivityVector;
use goose_vector::Vector;

use crate::IoError;
use crate::paged::bitpack::bit_width_u64;
use crate::paged::bitpack::low_bits_mask;
use crate::paged::bitpack::pack_u64_lanes;
use crate::paged::bitpack::read_packed_bits;
use crate::paged::fastlanes::FlCmp;
use crate::paged::fastlanes::FlPredicate;
use crate::paged::fastlanes::PackedLanes;
use crate::paged::fastlanes::decode_fastlanes_1024;
use crate::paged::fastlanes::eval_fastlanes_1024_cmp_bitmap;
use crate::paged::fastlanes::fastlanes_packed_len;
use crate::paged::fastlanes::pack_fastlanes_1024;
use crate::paged::fastlanes::unpack_fastlanes_1024_selected;
use crate::paged::int_like::IntLikeFill;
use crate::paged::int_like::IntLikeKind;

/// `base` + `bw` + `exc_count`.
const PFOR_HEADER_BYTES: usize = 8 + 1 + 2;
/// Exception rows are stored as `u16`, so pages above this many rows never patch.
pub const MAX_PFOR_PATCHED_ROWS: usize = 1 << 16;
/// At most one exception per this many rows, which bounds the scatter work of a decode.
const ROWS_PER_EXCEPTION: usize = 16;

/// Bytes spent on `exc` exceptions whose high parts are `exc_bw` bits wide.
fn exception_bytes(exc: usize, exc_bw: usize) -> usize {
    if exc == 0 {
        0
    } else {
        1usize
            .saturating_add(exc.saturating_mul(2))
            .saturating_add(exc.saturating_mul(exc_bw).div_ceil(8))
    }
}

/// Picks the lane width minimizing the body size from `hist[w]`, the number of deltas whose bit
/// width is exactly `w`. Ties keep the wider lanes (fewer patches). Returns
/// `(bw, exceptions, total_body_bytes)`.
fn choose_bit_width_with_cost(hist: &[usize; 65], n: usize) -> (u8, usize, usize) {
    let bw_max = hist.iter().rposition(|&c| c > 0).unwrap_or(0);
    let max_exc = if n <= MAX_PFOR_PATCHED_ROWS {
        n / ROWS_PER_EXCEPTION
    } else {
        0
    };
    let size = |bw: usize, exc: usize| {
        PFOR_HEADER_BYTES
            .saturating_add(fastlanes_packed_len(n, bw as u8).unwrap_or(usize::MAX))
            .saturating_add(exception_bytes(exc, bw_max - bw))
    };
    let mut best = (bw_max, 0, size(bw_max, 0));
    let mut exc = 0usize;
    for bw in (0..bw_max).rev() {
        exc = exc.saturating_add(hist[bw + 1]);
        if exc > max_exc {
            break;
        }
        let cost = size(bw, exc);
        if cost < best.2 {
            best = (bw, exc, cost);
        }
    }
    (best.0 as u8, best.1, best.2)
}

fn choose_bit_width(hist: &[usize; 65], n: usize) -> (u8, usize) {
    let (bw, exc, _) = choose_bit_width_with_cost(hist, n);
    (bw, exc)
}

/// Estimates the exact encoded PFOR body size from a `min`-referenced unsigned delta bit-width
/// histogram (`hist[w]` = count of rows with `bit_width_u64(delta) == w`).
pub fn estimate_pfor_body_bytes(hist: &[u32; 65], n: usize) -> usize {
    let counts = hist.map(|c| c as usize);
    choose_bit_width_with_cost(&counts, n).2
}

/// Appends the PFOR body of `vals` (rows `start..start + vals.len()` of `nulls`).
pub fn encode_pfor_body(vals: &[i64], nulls: Option<&Bitmap>, start: usize, out: &mut Vec<u8>) {
    let valid = |i: usize| nulls.is_none_or(|b| b.is_set(start + i));
    let base = vals
        .iter()
        .enumerate()
        .filter(|&(i, _)| valid(i))
        .map(|(_, &v)| v)
        .min()
        .unwrap_or(0);
    let mut hist = [0usize; 65];
    let deltas: Vec<u64> = vals
        .iter()
        .enumerate()
        .map(|(i, &v)| {
            let d = if valid(i) {
                (v as u64).wrapping_sub(base as u64)
            } else {
                0
            };
            hist[usize::from(bit_width_u64(d))] += 1;
            d
        })
        .collect();
    let (bw, exc) = choose_bit_width(&hist, vals.len());
    out.extend_from_slice(&base.to_le_bytes());
    out.push(bw);
    out.extend_from_slice(&(exc as u16).to_le_bytes());
    pack_fastlanes_1024(&deltas, bw, out);
    if exc > 0 {
        let exc_bw = bit_width_u64(deltas.iter().fold(0, |m, &d| m.max(d >> bw)));
        out.push(exc_bw);
        let mut high = Vec::with_capacity(exc);
        for (row, &d) in deltas.iter().enumerate() {
            if d >> bw != 0 {
                out.extend_from_slice(&(row as u16).to_le_bytes());
                high.push(d >> bw);
            }
        }
        debug_assert_eq!(high.len(), exc);
        pack_u64_lanes(&high, exc_bw, out);
    }
}

/// A validated PFOR page body of `num_rows` rows.
#[derive(Clone, Copy, Debug)]
pub struct PforPage<'a> {
    base: i64,
    lanes: PackedLanes<'a>,
    exc_count: usize,
    exc_rows: &'a [u8],
    exc_high: &'a [u8],
    exc_bw: u8,
}

impl<'a> PforPage<'a> {
    pub fn parse(body: &'a [u8], num_rows: usize) -> Result<Self, IoError> {
        let truncated = || IoError::data_corruption("Truncated PFOR page");
        let header = body
            .first_chunk::<PFOR_HEADER_BYTES>()
            .ok_or_else(truncated)?;
        let base = i64::from_le_bytes(header[..8].try_into().unwrap());
        let bw = header[8];
        let exc_count = usize::from(u16::from_le_bytes([header[9], header[10]]));
        let lanes = PackedLanes::new(&body[PFOR_HEADER_BYTES..], num_rows, bw)?;
        let mut page = Self {
            base,
            lanes,
            exc_count,
            exc_rows: &[],
            exc_high: &[],
            exc_bw: 0,
        };
        if exc_count == 0 {
            return Ok(page);
        }
        let rest = &body[PFOR_HEADER_BYTES + lanes.byte_len()..];
        let (&exc_bw, rest) = rest.split_first().ok_or_else(truncated)?;
        if exc_count > num_rows || bw >= 64 || u32::from(bw) + u32::from(exc_bw) > 64 {
            exn::bail!(IoError::data_corruption("Invalid PFOR exception header"));
        }
        let rows_len = 2 * exc_count;
        let high_len = (exc_count * usize::from(exc_bw)).div_ceil(8);
        if rest.len() < rows_len + high_len {
            exn::bail!(truncated());
        }
        page.exc_rows = &rest[..rows_len];
        page.exc_high = &rest[rows_len..rows_len + high_len];
        page.exc_bw = exc_bw;
        let mut prev = None;
        for k in 0..exc_count {
            let row = page.exc_row(k);
            if row >= num_rows || prev.is_some_and(|p| p >= row) {
                exn::bail!(IoError::data_corruption("Invalid PFOR exception row"));
            }
            prev = Some(row);
        }
        Ok(page)
    }

    pub(crate) fn len(&self) -> usize {
        self.lanes.len()
    }

    pub(crate) fn encoded_byte_len(&self) -> usize {
        PFOR_HEADER_BYTES
            + self.lanes.byte_len()
            + exception_bytes(self.exc_count, usize::from(self.exc_bw))
    }

    fn exc_row(&self, k: usize) -> usize {
        usize::from(u16::from_le_bytes([
            self.exc_rows[2 * k],
            self.exc_rows[2 * k + 1],
        ]))
    }

    /// Row and full delta of exception `k`.
    fn exception(&self, k: usize) -> (usize, u64) {
        let row = self.exc_row(k);
        let bw = self.lanes.bit_width();
        let high = read_packed_bits(
            self.exc_high,
            k * usize::from(self.exc_bw),
            low_bits_mask(self.exc_bw),
        );
        // `parse` guarantees `bw < 64` and `bw + exc_bw <= 64`, so no high bit is lost.
        (row, self.lanes.get(row) | (high << bw))
    }

    fn exceptions(&self) -> impl Iterator<Item = (usize, u64)> + '_ {
        (0..self.exc_count).map(|k| self.exception(k))
    }

    /// Index of the exception at `row`, by binary search over the sorted exception rows.
    fn find_exception(&self, row: usize) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.exc_count);
        while lo < hi {
            let mid = (lo + hi) / 2;
            match self.exc_row(mid).cmp(&row) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    fn value(&self, delta: u64) -> i64 {
        (self.base as u64).wrapping_add(delta) as i64
    }
}

/// Every row of a page: lanes decode straight into the output, then exceptions scatter.
pub(crate) struct PforRows<'a>(pub(crate) PforPage<'a>);

impl IntLikeFill for PforRows<'_> {
    fn fill<T: Copy>(&self, out: &mut [T], conv: impl Fn(i64) -> T + Copy) -> Result<(), IoError> {
        let page = &self.0;
        decode_fastlanes_1024(page.lanes, page.base, out, conv)?;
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
        unpack_fastlanes_1024_selected(page.lanes, page.base, self.rows, out, conv)?;
        if page.exc_count > 0 {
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
    let page = PforPage::parse(body, num_rows)?;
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
    let page = PforPage::parse(body, num_rows)?;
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
pub fn eval_pfor_predicate(page: &PforPage<'_>, pred: &FlPredicate<'_>) -> Bitmap {
    let mut bits: MutableBitmap = eval_fastlanes_1024_cmp_bitmap(page.lanes, page.base, pred);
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
                FlCmp::from_binary_op(*op)?,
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
    let page = PforPage::parse(body, num_rows)?;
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
