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

//! Value sets for logical proofs and statistical estimates.

use std::cmp::Ordering;

use stacksafe::stacksafe;

use crate::BinaryOp;
use crate::ColumnStatistics;
use crate::DataType;
use crate::Expr;
use crate::IrError;
use crate::ScalarValue;
use crate::Schema;
use crate::UnaryOp;
use crate::decimal;
use crate::properties::SchemaSlotIndex;

/// Proven value bound for a numeric expression and every intermediate inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NumericBound {
    /// Closed integer interval `[lo, hi]` with `lo <= hi`.
    Integer(i128, i128),
    /// Maximum absolute decimal coefficient `|coeff| <= max_abs` at `scale`.
    Decimal(i128, i8),
}

impl NumericBound {
    /// Narrow two compatible bounds to values allowed by both.
    /// Returns `None` when the intersection is empty or incompatible.
    pub fn intersect(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Integer(a, b), Self::Integer(c, d)) => {
                let (lo, hi) = (a.max(c), b.min(d));
                (lo <= hi).then_some(Self::Integer(lo, hi))
            }
            (Self::Decimal(a, sa), Self::Decimal(b, sb)) if sa == sb => {
                Some(Self::Decimal(a.min(b), sa))
            }
            _ => None,
        }
    }

    /// Widen two compatible bounds to enclose values allowed by either.
    pub fn union(self, other: Self) -> Option<Self> {
        match (self, other) {
            (Self::Integer(a, b), Self::Integer(c, d)) => Some(Self::Integer(a.min(c), b.max(d))),
            (Self::Decimal(a, sa), Self::Decimal(b, sb)) if sa == sb => {
                Some(Self::Decimal(a.max(b), sa))
            }
            _ => None,
        }
    }

    /// Return the closed integer interval `[lo, hi]` when this bound is integer-typed.
    pub const fn as_integer(self) -> Option<(i128, i128)> {
        match self {
            Self::Integer(lo, hi) => Some((lo, hi)),
            Self::Decimal(..) => None,
        }
    }
}

/// A boundary immediately before or after a value, or at either limit of the type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DomainCut {
    Start,
    Before(ScalarValue),
    After(ScalarValue),
    End,
}

impl DomainCut {
    pub(crate) fn value(&self) -> Option<&ScalarValue> {
        match self {
            Self::Before(v) | Self::After(v) => Some(v),
            Self::Start | Self::End => None,
        }
    }

    pub fn cmp_cut(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Start, Self::Start) | (Self::End, Self::End) => Ordering::Equal,
            (Self::Start, _) | (_, Self::End) => Ordering::Less,
            (Self::End, _) | (_, Self::Start) => Ordering::Greater,
            (Self::Before(a) | Self::After(a), Self::Before(b) | Self::After(b)) => a
                .sql_partial_cmp(b)
                .unwrap_or_else(|| a.cmp(b))
                .then_with(|| matches!(self, Self::After(_)).cmp(&matches!(other, Self::After(_)))),
        }
    }
}

fn predicate_literal(value: &ScalarValue, dt: &DataType) -> Option<ScalarValue> {
    if *dt == DataType::Variant {
        return None;
    }
    let from = value.data_type();
    if from == *dt {
        return Some(value.clone());
    }
    let exact = |t: &DataType| t.is_integer() || matches!(t, DataType::Decimal(..));
    if !exact(dt) || !exact(&from) {
        return None;
    }
    let cast = value.cast_to(dt).ok()?;
    cast.sql_partial_cmp(value)?.is_eq().then_some(cast)
}

fn is_nan(value: &ScalarValue) -> bool {
    matches!(value, ScalarValue::Float32(x) if x.is_nan())
        || matches!(value, ScalarValue::Float64(x) if x.is_nan())
}

fn invalid_endpoint(value: &ScalarValue) -> bool {
    value.is_null()
        || is_nan(value)
        || matches!(
            value,
            ScalarValue::Decimal128(coeff, p, s)
                if decimal::checked_coefficient(*coeff, *p, *s).is_err()
        )
}

/// The ordinary values between two ordered cuts of the same type.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValueRange {
    start: DomainCut,
    end: DomainCut,
}

impl ValueRange {
    pub fn new(start: DomainCut, end: DomainCut) -> Option<Self> {
        let (lo, hi) = (start.value(), end.value());
        if lo.is_some_and(invalid_endpoint)
            || hi.is_some_and(invalid_endpoint)
            || lo
                .zip(hi)
                .is_some_and(|(a, b)| a.data_type() != b.data_type())
        {
            return None;
        }
        start.cmp_cut(&end).is_lt().then_some(Self { start, end })
    }

    pub fn start(&self) -> &DomainCut {
        &self.start
    }

    pub fn end(&self) -> &DomainCut {
        &self.end
    }

    pub fn all() -> Self {
        Self {
            start: DomainCut::Start,
            end: DomainCut::End,
        }
    }

    pub fn point(value: ScalarValue) -> Option<Self> {
        Self::closed(value.clone(), value)
    }

    pub fn closed(lo: ScalarValue, hi: ScalarValue) -> Option<Self> {
        Self::new(DomainCut::Before(lo), DomainCut::After(hi))
    }

    pub fn exact_point(&self) -> Option<&ScalarValue> {
        match (&self.start, &self.end) {
            (DomainCut::Before(a), DomainCut::After(b)) if a == b => Some(a),
            _ => None,
        }
    }

    /// For discrete types, returns `true` iff this range contains at most `max_points`
    /// values and every value satisfies `pred`.
    pub fn all_discrete_points(
        &self,
        dt: &DataType,
        max_points: usize,
        mut pred: impl FnMut(&ScalarValue) -> bool,
    ) -> bool {
        if self.start.value().is_some_and(|v| v.data_type() != *dt)
            || self.end.value().is_some_and(|v| v.data_type() != *dt)
        {
            return false;
        }
        if let Some(pt) = self.exact_point() {
            return max_points > 0 && pred(pt);
        }
        if max_points == 0 {
            return false;
        }
        let Some((min, max)) = discrete_limits(dt) else {
            return false;
        };
        let Some((lo, hi)) = self.closed_ordinals(min, max) else {
            return true;
        };
        let Some(span) = hi.checked_sub(lo).and_then(|d| u128::try_from(d).ok()) else {
            return false;
        };
        if span >= max_points as u128 {
            return false;
        }
        (lo..=hi).all(|ord| pred(&from_ordinal(dt, ord)))
    }

    fn closed_ordinals(&self, min: i128, max: i128) -> Option<(i128, i128)> {
        let lo = match &self.start {
            DomainCut::Start => min,
            DomainCut::Before(v) => ordinal(v),
            DomainCut::After(v) => ordinal(v).checked_add(1)?,
            DomainCut::End => return None,
        };
        let hi = match &self.end {
            DomainCut::End => max,
            DomainCut::After(v) => ordinal(v),
            DomainCut::Before(v) => ordinal(v).checked_sub(1)?,
            DomainCut::Start => return None,
        };
        let (lo, hi) = (lo.max(min), hi.min(max));
        (lo <= hi).then_some((lo, hi))
    }
}

fn float32_ordinal(v: f32) -> i128 {
    debug_assert!(!v.is_nan());
    if v == 0.0 {
        0
    } else if v > 0.0 {
        i128::from(v.to_bits())
    } else {
        -i128::from(v.to_bits() & 0x7FFF_FFFF)
    }
}

fn float64_ordinal(v: f64) -> i128 {
    debug_assert!(!v.is_nan());
    if v == 0.0 {
        0
    } else if v > 0.0 {
        i128::from(v.to_bits())
    } else {
        -i128::from(v.to_bits() & 0x7FFF_FFFF_FFFF_FFFF)
    }
}

fn discrete_limits(dt: &DataType) -> Option<(i128, i128)> {
    Some(match dt {
        DataType::Boolean => (0, 1),
        DataType::Date32 => (i32::MIN.into(), i32::MAX.into()),
        DataType::TimestampMicros => (i64::MIN.into(), i64::MAX.into()),
        DataType::Float32 => {
            let max = i128::from(f32::INFINITY.to_bits());
            (-max, max)
        }
        DataType::Float64 => {
            let max = i128::from(f64::INFINITY.to_bits());
            (-max, max)
        }
        DataType::Decimal(p, s) => {
            decimal::decimal_type((*p).into(), (*s).into()).ok()?;
            let max = 10_i128.pow(u32::from(*p)) - 1;
            (-max, max)
        }
        _ => {
            let bits = dt.integer_bits()?;
            if dt.is_signed_integer() {
                let half = 1_i128 << (bits - 1);
                (-half, half - 1)
            } else {
                (0, (1_i128 << bits) - 1)
            }
        }
    })
}

fn ordinal(value: &ScalarValue) -> i128 {
    match value {
        ScalarValue::Boolean(v) => i128::from(*v),
        ScalarValue::Date32(v) => i128::from(*v),
        ScalarValue::TimestampMicros(v) => i128::from(*v),
        ScalarValue::Float32(v) => float32_ordinal(*v),
        ScalarValue::Float64(v) => float64_ordinal(*v),
        ScalarValue::Decimal128(v, ..) => *v,
        _ => value.as_integer().expect("validated discrete endpoint"),
    }
}

fn from_ordinal(dt: &DataType, value: i128) -> ScalarValue {
    match dt {
        DataType::Boolean => ScalarValue::Boolean(value != 0),
        DataType::Date32 => ScalarValue::Date32(value as i32),
        DataType::TimestampMicros => ScalarValue::TimestampMicros(value as i64),
        DataType::Float32 => ScalarValue::Float32(if value >= 0 {
            f32::from_bits(value as u32)
        } else {
            f32::from_bits(((-value) as u32) | (1_u32 << 31))
        }),
        DataType::Float64 => ScalarValue::Float64(if value >= 0 {
            f64::from_bits(value as u64)
        } else {
            f64::from_bits(((-value) as u64) | (1_u64 << 63))
        }),
        DataType::Decimal(p, s) => ScalarValue::Decimal128(value, *p, *s),
        _ => ScalarValue::from_integer(value, dt).expect("ordinal within type limits"),
    }
}

fn lex_empty(dt: &DataType) -> ScalarValue {
    match dt {
        DataType::Utf8 => ScalarValue::Utf8(String::new()),
        DataType::Binary => ScalarValue::Binary(Vec::new()),
        _ => unreachable!("non-lexicographic data type"),
    }
}

fn lex_append_nul(value: &ScalarValue) -> ScalarValue {
    match value {
        ScalarValue::Utf8(s) => {
            let mut next = String::with_capacity(s.len() + 1);
            next.push_str(s);
            next.push('\0');
            ScalarValue::Utf8(next)
        }
        ScalarValue::Binary(b) => {
            let mut next = Vec::with_capacity(b.len() + 1);
            next.extend_from_slice(b);
            next.push(0);
            ScalarValue::Binary(next)
        }
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn lex_strip_trailing_nul(value: &ScalarValue) -> Option<ScalarValue> {
    match value {
        ScalarValue::Utf8(s) => s
            .strip_suffix('\0')
            .map(|p| ScalarValue::Utf8(p.to_owned())),
        ScalarValue::Binary(b) => b
            .strip_suffix(&[0])
            .map(|p| ScalarValue::Binary(p.to_vec())),
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn lex_is_empty(value: &ScalarValue) -> bool {
    match value {
        ScalarValue::Utf8(s) => s.is_empty(),
        ScalarValue::Binary(b) => b.is_empty(),
        _ => unreachable!("non-lexicographic scalar"),
    }
}

fn normalize_lex_range(dt: &DataType, range: ValueRange) -> Option<ValueRange> {
    let start = match range.start {
        DomainCut::Start => DomainCut::Before(lex_empty(dt)),
        DomainCut::Before(v) => DomainCut::Before(v),
        DomainCut::After(v) => DomainCut::Before(lex_append_nul(&v)),
        DomainCut::End => return None,
    };
    let end = match range.end {
        DomainCut::Start => return None,
        DomainCut::Before(v) => {
            if lex_is_empty(&v) {
                return None;
            }
            match lex_strip_trailing_nul(&v) {
                Some(prev) => DomainCut::After(prev),
                None => DomainCut::Before(v),
            }
        }
        DomainCut::After(v) => DomainCut::After(v),
        DomainCut::End => DomainCut::End,
    };
    start
        .cmp_cut(&end)
        .is_lt()
        .then_some(ValueRange { start, end })
}

fn lex_end_as_next_start(end: &DomainCut) -> DomainCut {
    match end {
        DomainCut::After(v) => DomainCut::Before(lex_append_nul(v)),
        other => other.clone(),
    }
}

/// Normalize validated ranges. Discrete, IEEE-754 float, and lexicographic UTF-8/Binary gaps
/// depend on the successor in the declared type.
fn normalize(dt: &DataType, mut ranges: Vec<ValueRange>) -> Vec<ValueRange> {
    if *dt == DataType::Null {
        return Vec::new();
    }
    if let Some((min, max)) = discrete_limits(dt) {
        let mut intervals: Vec<_> = ranges
            .iter()
            .filter_map(|r| r.closed_ordinals(min, max))
            .collect();
        intervals.sort_unstable();
        intervals.dedup_by(|next, cur| {
            if cur.1.checked_add(1).is_some_and(|limit| next.0 > limit) {
                return false;
            }
            cur.1 = cur.1.max(next.1);
            true
        });
        return intervals
            .into_iter()
            .map(|(lo, hi)| ValueRange {
                start: DomainCut::Before(from_ordinal(dt, lo)),
                end: DomainCut::After(from_ordinal(dt, hi)),
            })
            .collect();
    }
    if matches!(dt, DataType::Utf8 | DataType::Binary) {
        let mut ranges: Vec<_> = ranges
            .into_iter()
            .filter_map(|r| normalize_lex_range(dt, r))
            .collect();
        ranges.sort_unstable_by(|a, b| a.start.cmp_cut(&b.start));
        ranges.dedup_by(|next, cur| {
            let cur_next = lex_end_as_next_start(&cur.end);
            if next.start.cmp_cut(&cur_next).is_gt() {
                return false;
            }
            if next.end.cmp_cut(&cur.end).is_gt() {
                std::mem::swap(&mut cur.end, &mut next.end);
            }
            true
        });
        return ranges;
    }
    ranges.sort_unstable_by(|a, b| a.start.cmp_cut(&b.start));
    ranges.dedup_by(|next, cur| {
        if next.start.cmp_cut(&cur.end).is_gt() {
            return false;
        }
        if next.end.cmp_cut(&cur.end).is_gt() {
            std::mem::swap(&mut cur.end, &mut next.end);
        }
        true
    });
    ranges
}

/// Sorted, disjoint ranges with separate membership for NULL and NaN.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ValueDomain {
    data_type: DataType,
    ranges: Vec<ValueRange>,
    may_be_null: bool,
    may_be_nan: bool,
}

impl ValueDomain {
    pub fn all(data_type: DataType) -> Self {
        Self {
            ranges: normalize(&data_type, vec![ValueRange::all()]),
            may_be_nan: data_type.is_float(),
            data_type,
            may_be_null: true,
        }
    }

    pub fn empty(data_type: DataType) -> Self {
        Self {
            data_type,
            ranges: Vec::new(),
            may_be_null: false,
            may_be_nan: false,
        }
    }

    pub fn null_only(data_type: DataType) -> Self {
        Self {
            may_be_null: true,
            ..Self::empty(data_type)
        }
    }

    pub fn try_from_parts(
        data_type: DataType,
        ranges: Vec<ValueRange>,
        may_be_null: bool,
        may_be_nan: bool,
    ) -> Result<Self, IrError> {
        if let DataType::Decimal(p, s) = data_type {
            decimal::decimal_type(p.into(), s.into())?;
        }
        for range in &ranges {
            for v in [range.start.value(), range.end.value()]
                .into_iter()
                .flatten()
            {
                if invalid_endpoint(v) {
                    return Err(IrError::invalid_plan("NULL or NaN range endpoint"));
                }
                if v.data_type() != data_type {
                    return Err(IrError::type_mismatch(format!(
                        "Expected {data_type} endpoint, got {}",
                        v.data_type()
                    )));
                }
                if let ScalarValue::Decimal128(coeff, p, s) = v {
                    decimal::checked_coefficient(*coeff, *p, *s)?;
                }
            }
            if !range.start.cmp_cut(&range.end).is_lt() {
                return Err(IrError::invalid_plan("Unordered range cuts"));
            }
        }
        Ok(Self {
            ranges: normalize(&data_type, ranges),
            may_be_nan: data_type.is_float() && may_be_nan,
            data_type,
            may_be_null,
        })
    }

    pub fn data_type(&self) -> &DataType {
        &self.data_type
    }

    pub fn ranges(&self) -> &[ValueRange] {
        &self.ranges
    }

    pub fn may_be_null(&self) -> bool {
        self.may_be_null
    }

    pub fn may_be_nan(&self) -> bool {
        self.may_be_nan
    }

    pub fn is_non_null(&self) -> bool {
        !self.may_be_null
    }

    pub fn is_empty(&self) -> bool {
        self.ranges.is_empty() && !self.may_be_null && !self.may_be_nan
    }

    pub fn intersect(&self, other: &Self) -> Self {
        if self.data_type != other.data_type {
            return self.clone();
        }
        let mut ranges = Vec::new();
        let (mut left, mut right) = (self.ranges(), other.ranges());
        while let ([a, rest_a @ ..], [b, rest_b @ ..]) = (left, right) {
            let start = std::cmp::max_by(&a.start, &b.start, |x, y| x.cmp_cut(y));
            let order = a.end.cmp_cut(&b.end);
            let end = if order.is_le() { &a.end } else { &b.end };
            if start.cmp_cut(end).is_lt() {
                ranges.push(ValueRange {
                    start: start.clone(),
                    end: end.clone(),
                });
            }
            if order.is_le() {
                left = rest_a;
            }
            if order.is_ge() {
                right = rest_b;
            }
        }
        Self {
            data_type: self.data_type.clone(),
            ranges,
            may_be_null: self.may_be_null && other.may_be_null,
            may_be_nan: self.may_be_nan && other.may_be_nan,
        }
    }

    pub fn union(&self, other: &Self) -> Self {
        if self.data_type != other.data_type {
            return Self::all(self.data_type.clone());
        }
        let ranges = [self.ranges(), other.ranges()].concat();
        Self {
            data_type: self.data_type.clone(),
            ranges: normalize(&self.data_type, ranges),
            may_be_null: self.may_be_null || other.may_be_null,
            may_be_nan: self.may_be_nan || other.may_be_nan,
        }
    }

    /// Set complement flips NULL membership. SQL predicate negation keeps NULL unknown.
    pub fn complement(&self) -> Self {
        let mut ranges = Vec::new();
        let mut start = DomainCut::Start;
        for range in &self.ranges {
            if let Some(gap) = ValueRange::new(start, range.start.clone()) {
                ranges.push(gap);
            }
            start = range.end.clone();
        }
        if let Some(gap) = ValueRange::new(start, DomainCut::End) {
            ranges.push(gap);
        }
        Self {
            data_type: self.data_type.clone(),
            ranges: normalize(&self.data_type, ranges),
            may_be_null: !self.may_be_null,
            may_be_nan: self.data_type.is_float() && !self.may_be_nan,
        }
    }

    pub fn is_subset_of(&self, other: &Self) -> bool {
        if self.data_type != other.data_type
            || (self.may_be_null && !other.may_be_null)
            || (self.may_be_nan && !other.may_be_nan)
        {
            return false;
        }
        let mut covers = other.ranges.iter().peekable();
        self.ranges.iter().all(|r| {
            while covers
                .peek()
                .is_some_and(|c| c.end.cmp_cut(&r.start).is_le())
            {
                covers.next();
            }
            covers
                .peek()
                .is_some_and(|c| c.start.cmp_cut(&r.start).is_le() && c.end.cmp_cut(&r.end).is_ge())
        })
    }

    /// Outermost inclusive ordinary-value endpoints strictly tighter than the full type domain.
    ///
    /// Returns `None` when the domain contains no ordinary values. The upper bound is `None`
    /// while `NaN` remains possible because `NaN` sorts above finite floats.
    pub fn hull_bounds(&self) -> Option<(Option<&ScalarValue>, Option<&ScalarValue>)> {
        let (first, last) = (self.ranges.first()?, self.ranges.last()?);
        let all = Self::all(self.data_type.clone());
        let (all_start, all_end) = all
            .ranges
            .first()
            .map(|r| (r.start(), r.end()))
            .unwrap_or((&DomainCut::Start, &DomainCut::End));
        let lo = first.start().value().filter(|_| first.start() != all_start);
        let hi = (!self.may_be_nan)
            .then(|| last.end().value().filter(|_| last.end() != all_end))
            .flatten();
        Some((lo, hi))
    }

    /// Returns up to `max_points` isolated excluded values lying strictly inside gaps between
    /// adjacent ranges (e.g. `k != 2` or small discrete `NOT IN` holes), in ascending order.
    pub fn excluded_points(&self, max_points: usize) -> Vec<ScalarValue> {
        const MAX_DISCRETE_GAP: i128 = 8;
        if max_points == 0 || self.ranges.len() < 2 {
            return Vec::new();
        }
        let mut out = Vec::new();
        if let Some((min, max)) = discrete_limits(&self.data_type) {
            for pair in self.ranges.windows(2) {
                let Some(gap) = ValueRange::new(pair[0].end.clone(), pair[1].start.clone()) else {
                    continue;
                };
                let Some((lo, hi)) = gap.closed_ordinals(min, max) else {
                    continue;
                };
                if hi.checked_sub(lo).is_some_and(|d| d <= MAX_DISCRETE_GAP) {
                    for ord in lo..=hi {
                        out.push(from_ordinal(&self.data_type, ord));
                        if out.len() == max_points {
                            return out;
                        }
                    }
                }
            }
        } else if matches!(self.data_type, DataType::Utf8 | DataType::Binary) {
            for pair in self.ranges.windows(2) {
                let Some(gap) = ValueRange::new(pair[0].end.clone(), pair[1].start.clone()) else {
                    continue;
                };
                if let Some(norm) = normalize_lex_range(&self.data_type, gap)
                    && let Some(pt) = norm.exact_point()
                {
                    out.push(pt.clone());
                    if out.len() == max_points {
                        return out;
                    }
                }
            }
        }
        out
    }
}

// Only operations that preserve the source of the information belong here.
macro_rules! domain_operations {
    () => {
        pub fn new(domain: ValueDomain) -> Self {
            Self(domain)
        }

        pub fn all(data_type: DataType) -> Self {
            Self(ValueDomain::all(data_type))
        }

        pub fn empty(data_type: DataType) -> Self {
            Self(ValueDomain::empty(data_type))
        }

        pub fn null_only(data_type: DataType) -> Self {
            Self(ValueDomain::null_only(data_type))
        }

        pub fn data_type(&self) -> &DataType {
            self.0.data_type()
        }

        pub fn ranges(&self) -> &[ValueRange] {
            self.0.ranges()
        }

        pub fn may_be_null(&self) -> bool {
            self.0.may_be_null()
        }

        pub fn may_be_nan(&self) -> bool {
            self.0.may_be_nan()
        }

        pub fn is_non_null(&self) -> bool {
            self.0.is_non_null()
        }

        pub fn is_empty(&self) -> bool {
            self.0.is_empty()
        }

        pub fn intersect(&self, other: &Self) -> Self {
            Self(self.0.intersect(&other.0))
        }

        pub fn union(&self, other: &Self) -> Self {
            Self(self.0.union(&other.0))
        }

        pub fn is_subset_of(&self, other: &Self) -> bool {
            self.0.is_subset_of(&other.0)
        }

        pub fn hull_bounds(&self) -> Option<(Option<&ScalarValue>, Option<&ScalarValue>)> {
            self.0.hull_bounds()
        }

        pub fn excluded_points(&self, max_points: usize) -> Vec<ScalarValue> {
            self.0.excluded_points(max_points)
        }
    };
}

/// A logical guarantee that can justify semantic rewrites and overflow proofs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProvenDomain(ValueDomain);

impl ProvenDomain {
    domain_operations!();

    /// Resolve one column and the inputs for which the predicate evaluates to TRUE.
    /// Under NOT we request the FALSE set instead. UNKNOWN belongs to neither set.
    pub fn from_predicate(expr: &Expr, schema: &Schema) -> Option<(usize, Self)> {
        Self::predicate(expr, schema, false, false, &|e| {
            crate::properties::column_slot(e, schema)
        })
    }

    /// Like [`Self::from_predicate`], keeping strict `<` / `>` comparisons at their original
    /// inclusive literal for conservative scan bounding hints without cloning `expr`.
    pub(crate) fn from_predicate_inclusive(expr: &Expr, schema: &Schema) -> Option<(usize, Self)> {
        Self::predicate(expr, schema, false, true, &|e| {
            crate::properties::column_slot(e, schema)
        })
    }

    /// Reuse the input binding index when deriving several restrictions.
    pub fn from_predicate_with_index(
        expr: &Expr,
        index: &SchemaSlotIndex<'_>,
    ) -> Option<(usize, Self)> {
        Self::predicate(expr, index.schema(), false, false, &|e| {
            index.unique_slot(e)
        })
    }

    #[stacksafe]
    fn predicate(
        term: &Expr,
        schema: &Schema,
        negate: bool,
        inclusive_strict: bool,
        resolve: &impl Fn(&Expr) -> Option<usize>,
    ) -> Option<(usize, Self)> {
        let column = |mut e: &Expr| {
            let mut casts = Vec::new();
            while let Expr::Cast { expr, data_type } = e {
                if !data_type.is_integer() {
                    return None;
                }
                casts.push(data_type);
                e = expr;
            }
            let i = resolve(e)?;
            let dt = &schema.field(i).data_type;
            if !casts.is_empty() {
                if !dt.is_integer() {
                    return None;
                }
                let mut prev = dt;
                for &target in casts.iter().rev() {
                    if !prev.widens_to(target) {
                        return None;
                    }
                    prev = target;
                }
            }
            Some((i, dt))
        };
        match term {
            Expr::UnaryExpr {
                op: UnaryOp::Not,
                expr,
                ..
            } => Self::predicate(expr, schema, !negate, inclusive_strict, resolve),
            Expr::IsNull(e) | Expr::IsNotNull(e) => {
                let (i, dt) = column(e)?;
                let null = Self::null_only(dt.clone());
                Some((
                    i,
                    if matches!(term, Expr::IsNull(_)) ^ negate {
                        null
                    } else {
                        null.complement()
                    },
                ))
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } if op.is_logical() => {
                let (i, a) = Self::predicate(left, schema, negate, inclusive_strict, resolve)?;
                let (j, b) = Self::predicate(right, schema, negate, inclusive_strict, resolve)?;
                // Callers may replace a filter with its exact truth set. Decline
                // fragmented logical chains instead of widening that truth set.
                let limit = crate::properties::MAX_DOMAIN_RANGES;
                if i != j || a.ranges().len() > limit || b.ranges().len() > limit {
                    return None;
                }
                let combined = if (*op == BinaryOp::And) ^ negate {
                    a.intersect(&b)
                } else {
                    a.union(&b)
                };
                (combined.ranges().len() <= limit).then_some((i, combined))
            }
            Expr::BinaryExpr {
                left, op, right, ..
            } if op.is_comparison() => {
                let (col, op, lit) = match (left.as_ref(), right.as_ref()) {
                    (_, Expr::Literal(_)) => (left.as_ref(), *op, right.as_ref()),
                    (Expr::Literal(_), _) => (right.as_ref(), op.flip_comparison()?, left.as_ref()),
                    _ => return None,
                };
                let (i, dt) = column(col)?;
                Some((
                    i,
                    Self::from_comparison(dt, op, lit, negate, inclusive_strict)?,
                ))
            }
            Expr::InList {
                expr,
                list,
                negated,
            } if !list.is_empty() => {
                let (i, dt) = column(expr)?;
                Some((i, Self::from_in_list(dt, list, negate ^ negated)?))
            }
            Expr::Between {
                expr,
                low,
                high,
                negated,
            } => {
                let (i, dt) = column(expr)?;
                Some((
                    i,
                    Self::from_between(dt, low, high, negate ^ negated, inclusive_strict)?,
                ))
            }
            _ => None,
        }
    }

    fn from_between(
        dt: &DataType,
        low: &Expr,
        high: &Expr,
        negate: bool,
        inclusive_strict: bool,
    ) -> Option<Self> {
        let a = Self::from_comparison(dt, BinaryOp::GtEq, low, negate, inclusive_strict)?;
        let b = Self::from_comparison(dt, BinaryOp::LtEq, high, negate, inclusive_strict)?;
        Some(if negate { a.union(&b) } else { a.intersect(&b) })
    }

    fn from_in_list(dt: &DataType, list: &[Expr], negate: bool) -> Option<Self> {
        let mut ranges = Vec::with_capacity(list.len());
        let (mut null, mut nan) = (false, false);
        for item in list {
            let Expr::Literal(v) = item else { return None };
            if v.is_null() {
                null = true;
                continue;
            }
            let value = predicate_literal(v, dt)?;
            if is_nan(&value) {
                nan = true;
            } else {
                ranges.push(ValueRange::point(value)?);
            }
        }
        if negate && null {
            return Some(Self::empty(dt.clone()));
        }
        Self::comparison_set(dt, ranges, nan, negate)
    }

    fn from_comparison(
        dt: &DataType,
        op: BinaryOp,
        lit: &Expr,
        negate: bool,
        inclusive_strict: bool,
    ) -> Option<Self> {
        let Expr::Literal(v) = lit else { return None };
        if v.is_null() {
            return Some(Self::empty(dt.clone()));
        }
        let value = predicate_literal(v, dt)?;
        let op = if inclusive_strict {
            match (op, negate) {
                (BinaryOp::Lt, false) => BinaryOp::LtEq,
                (BinaryOp::Gt, false) => BinaryOp::GtEq,
                (BinaryOp::LtEq, true) => BinaryOp::Lt,
                (BinaryOp::GtEq, true) => BinaryOp::Gt,
                _ => op,
            }
        } else {
            op
        };
        // Build =, < and <=. The other comparisons invert membership on non-NULL values.
        let invert = negate ^ matches!(op, BinaryOp::NotEq | BinaryOp::GtEq | BinaryOp::Gt);
        if is_nan(&value) {
            let ordinary = matches!(
                op,
                BinaryOp::Lt | BinaryOp::GtEq | BinaryOp::LtEq | BinaryOp::Gt
            );
            let nan = matches!(
                op,
                BinaryOp::Eq | BinaryOp::NotEq | BinaryOp::LtEq | BinaryOp::Gt
            );
            return Self::comparison_set(
                dt,
                ordinary.then(ValueRange::all).into_iter().collect(),
                nan,
                invert,
            );
        }
        let range = match op {
            BinaryOp::Eq | BinaryOp::NotEq => ValueRange::point(value),
            BinaryOp::Lt | BinaryOp::GtEq => {
                ValueRange::new(DomainCut::Start, DomainCut::Before(value))
            }
            BinaryOp::LtEq | BinaryOp::Gt => {
                ValueRange::new(DomainCut::Start, DomainCut::After(value))
            }
            _ => None,
        }?;
        Self::comparison_set(dt, vec![range], false, invert)
    }

    fn comparison_set(
        dt: &DataType,
        ranges: Vec<ValueRange>,
        nan: bool,
        invert: bool,
    ) -> Option<Self> {
        // Include NULL before complementing so the result always excludes NULL.
        let domain = ValueDomain::try_from_parts(dt.clone(), ranges, invert, nan).ok()?;
        Some(Self(if invert { domain.complement() } else { domain }))
    }

    pub fn complement(&self) -> Self {
        Self(self.0.complement())
    }

    pub fn singleton_literal(&self) -> Option<ScalarValue> {
        if self.may_be_null()
            || self.may_be_nan()
            || !crate::properties::is_substitutable_eq_type(self.data_type())
        {
            return None;
        }
        let [range] = self.ranges() else {
            return None;
        };
        range.exact_point().cloned()
    }

    /// Enclose all non-null values using the outermost canonical closed endpoints.
    pub fn to_numeric_bound(&self) -> Option<NumericBound> {
        let ranges = self.ranges();
        let (DomainCut::Before(lo), DomainCut::After(hi)) =
            (ranges.first()?.start(), ranges.last()?.end())
        else {
            return None;
        };
        match self.data_type() {
            DataType::Decimal(_, scale) => {
                let max_abs = ordinal(lo).abs().max(ordinal(hi).abs());
                Some(NumericBound::Decimal(max_abs, *scale))
            }
            dt if dt.is_integer() => Some(NumericBound::Integer(ordinal(lo), ordinal(hi))),
            _ => None,
        }
    }

    pub fn to_observed(&self) -> ObservedDomain {
        ObservedDomain(self.0.clone())
    }
}

/// Statistics for estimation and pruning. Only logical proofs can authorize rewrites.
///
/// ```compile_fail
/// use goose_ir::DataType;
/// use goose_ir::domain::ObservedDomain;
/// use goose_ir::domain::ProvenDomain;
/// let obs = ObservedDomain::all(DataType::Int64);
/// let p = ProvenDomain::new(obs.0);
/// ```
///
/// ```compile_fail
/// use goose_ir::DataType;
/// use goose_ir::domain::ObservedDomain;
/// ObservedDomain::all(DataType::Int64).to_numeric_bound();
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedDomain(ValueDomain);

impl ObservedDomain {
    domain_operations!();

    /// Numeric bounds describe ordinary values only. Missing counts cannot exclude NaN.
    pub fn from_stats(dt: &DataType, stats: &ColumnStatistics, rows: u64) -> Self {
        let nulls = stats.null_count.unwrap_or(0);
        let nans = if dt.is_float() {
            stats.nan_count.unwrap_or(0)
        } else {
            0
        };
        let ordinary = if stats.min_value.is_none()
            && stats.max_value.is_none()
            && nulls.checked_add(nans) == Some(rows)
        {
            vec![]
        } else {
            let start = stats
                .min_value
                .clone()
                .map_or(DomainCut::Start, DomainCut::Before);
            let end = stats
                .max_value
                .clone()
                .map_or(DomainCut::End, DomainCut::After);
            vec![ValueRange::new(start, end).unwrap_or_else(ValueRange::all)]
        };
        let nullable = stats.null_count != Some(0) && nans < rows;
        let nan = stats.nan_count != Some(0) && nulls < rows;
        Self(
            ValueDomain::try_from_parts(dt.clone(), ordinary, nullable, nan)
                .unwrap_or_else(|_| ValueDomain::all(dt.clone())),
        )
    }
}

#[cfg(feature = "test-utils")]
pub mod test_utils {
    use crate::domain::DomainCut;
    use crate::domain::ValueRange;

    pub fn unchecked_range(start: DomainCut, end: DomainCut) -> ValueRange {
        ValueRange { start, end }
    }
}
