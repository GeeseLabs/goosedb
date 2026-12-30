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

use goose_ir::BinaryOp;
use goose_ir::DataType;
use goose_ir::Expr;
use goose_ir::PartitionTransform as Transform;
use goose_ir::ScalarValue;
use goose_ir::Schema;
use goose_ir::types::days_from_civil_wide;
use goose_vector::DataRange;

use crate::iceberg::manifest::PartitionFieldSummary;
use crate::iceberg::manifest::decode_iceberg_bound;
use crate::iceberg::metadata::IcebergBounds;
use crate::iceberg::metadata::IcebergField;
use crate::iceberg::partition::MICROS_PER_DAY;
use crate::iceberg::partition::MICROS_PER_HOUR;
use crate::iceberg::stored_type::StoredFieldExt;
use crate::iceberg::stored_type::StoredType;
use crate::iceberg::stored_type::transform_stored_value;

pub fn source_bounds(
    transform: Transform,
    min: &ScalarValue,
    max: &ScalarValue,
    source: &DataType,
) -> Option<(ScalarValue, ScalarValue)> {
    match transform {
        Transform::Identity => Some((min.cast_to(source).ok()?, max.cast_to(source).ok()?)),
        Transform::Year | Transform::Month | Transform::Day | Transform::Hour => {
            let partition_index = |value: &ScalarValue| match value {
                ScalarValue::Int32(index) | ScalarValue::Date32(index) => Some(*index),
                _ => None,
            };
            let min = partition_index(min)?;
            let max = partition_index(max)?;
            if matches!(transform, Transform::Hour) {
                if *source != DataType::TimestampMicros {
                    return None;
                }
                let start = i64::from(min) * MICROS_PER_HOUR;
                let end = (i64::from(max) + 1) * MICROS_PER_HOUR - 1;
                return Some((
                    ScalarValue::TimestampMicros(start),
                    ScalarValue::TimestampMicros(end),
                ));
            }
            let lo = partition_day(transform, min, false)?;
            let hi = partition_day(transform, max, true)? - 1;
            match source {
                DataType::Date32 => Some((
                    ScalarValue::Date32(i32::try_from(lo).ok()?),
                    ScalarValue::Date32(i32::try_from(hi).ok()?),
                )),
                DataType::TimestampMicros => Some((
                    ScalarValue::TimestampMicros(lo.checked_mul(MICROS_PER_DAY)?),
                    ScalarValue::TimestampMicros(
                        (hi + 1).checked_mul(MICROS_PER_DAY)?.checked_sub(1)?,
                    ),
                )),
                _ => None,
            }
        }
        Transform::Truncate(width) => {
            // Rewriting a manifest can widen wrapped int keys to long. Even a summary
            // ending above i32::MAX can include one of those ambiguous keys.
            let int_max = i64::from(i32::MAX);
            if let (ScalarValue::Int64(lo), ScalarValue::Int64(hi)) = (min, max)
                && width > 1
                && *lo <= int_max
                && *hi > int_max - i64::from(width - 1)
            {
                return None;
            }
            Some((min.clone(), truncate_upper(max, width)?))
        }
        Transform::Bucket(_) => None,
    }
}

fn partition_day(transform: Transform, index: i32, next: bool) -> Option<i64> {
    let after = i32::from(next);
    match transform {
        Transform::Year if index < 1000 => {
            // Early writers recorded calendar years in place of offsets. Ambiguous
            // calendar-year bounds cannot safely constrain the source date.
            let year = 1970i32.checked_add(index)?.checked_add(after)?;
            Some(days_from_civil_wide(year, 1, 1))
        }
        Transform::Month => {
            let index = index.checked_add(after)?;
            let year = 1970 + index.div_euclid(12);
            let month = index.rem_euclid(12) as u32 + 1;
            Some(days_from_civil_wide(year, month, 1))
        }
        Transform::Day => Some(i64::from(index) + i64::from(after)),
        _ => None,
    }
}

pub fn truncate_upper(value: &ScalarValue, width: u32) -> Option<ScalarValue> {
    let after = width - 1;
    Some(match value {
        // Adding the width to an int remainder can overflow before the final subtraction.
        // A rewritten manifest can store the resulting key as a long.
        ScalarValue::Int32(_) | ScalarValue::Int64(_) if width > i32::MAX as u32 / 2 => {
            return None;
        }
        // A producer using fixed-width subtraction can wrap a bucket at the
        // signed minimum. Values close to the maximum are then ambiguous.
        ScalarValue::Int32(n) => ScalarValue::Int32(n.checked_add(after as i32)?),
        ScalarValue::Int64(n) => ScalarValue::Int64(n.checked_add(i64::from(after))?),
        ScalarValue::Decimal128(n, precision, scale) => {
            let high = n.checked_add(i128::from(after))?;
            goose_ir::decimal::checked(high, *precision, *scale).ok()?
        }
        ScalarValue::Utf8(s) if s.chars().count() < width as usize => value.clone(),
        ScalarValue::Binary(b) if b.len() < width as usize => value.clone(),
        // A full prefix includes descendants with additional suffix bytes. The successor
        // provides a conservative range bound, with exclusive checks in project_filter.
        ScalarValue::Utf8(s) => {
            let (index, next) = s.char_indices().rev().find_map(|(index, ch)| {
                let code = u32::from(ch) + 1;
                let code = if code == 0xd800 { 0xe000 } else { code };
                char::from_u32(code).map(|next| (index, next))
            })?;
            let mut upper = s[..index].to_owned();
            upper.push(next);
            ScalarValue::Utf8(upper)
        }
        ScalarValue::Binary(b) => {
            let (index, next) = b
                .iter()
                .enumerate()
                .rev()
                .find_map(|(i, b)| b.checked_add(1).map(|next| (i, next)))?;
            let mut upper = b[..index].to_vec();
            upper.push(next);
            ScalarValue::Binary(upper)
        }
        _ => return None,
    })
}

struct ProjectedBounds {
    column: usize,
    stored: Option<StoredType>,
    transform: Transform,
    min: ScalarValue,
    max: ScalarValue,
    contains_null: bool,
}

pub struct PartitionPruner<'a> {
    schema: &'a Schema,
    /// Iceberg fields of the schema's columns. Empty when they equal the execution types.
    fields: &'a [IcebergField],
    ranges: Vec<Option<DataRange>>,
    projected: Vec<ProjectedBounds>,
}

impl<'a> PartitionPruner<'a> {
    pub fn new(schema: &'a Schema) -> Self {
        Self {
            schema,
            fields: &[],
            ranges: vec![None; schema.len()],
            projected: Vec::new(),
        }
    }

    /// Decodes and transforms values with the stored types of the Iceberg `fields` behind the
    /// columns of the schema.
    pub(crate) fn with_fields(mut self, fields: &'a [IcebergField]) -> Self {
        self.fields = fields;
        self
    }

    fn is_defined(&self, column: usize, transform: Transform) -> bool {
        self.fields
            .get(column)
            .is_none_or(|field| field.supports_transform(transform))
    }

    pub fn add_summary(
        &mut self,
        column: usize,
        transform: Transform,
        summary: &PartitionFieldSummary,
    ) {
        let source = &self.schema.field(column).data_type;
        let Ok(dt) = transform.result_type(source) else {
            return;
        };
        if !self.is_defined(column, transform) {
            return;
        }
        if matches!(source, DataType::Float32 | DataType::Float64)
            && summary.contains_nan != Some(false)
        {
            return;
        }
        if let (Some(min), Some(max)) = (&summary.lower_bound, &summary.upper_bound)
            && let (Some(min), Some(max)) = {
                // Only identity values keep the stored type of the source.
                let field = self
                    .fields
                    .get(column)
                    .filter(|_| transform == Transform::Identity);
                let decode = |bytes: &[u8]| match field {
                    Some(field) => field.decode_bound(bytes, &dt),
                    None => decode_iceberg_bound(bytes, &dt),
                };
                (decode(min), decode(max))
            }
        {
            self.add_bounds(column, transform, min, max, summary.contains_null);
        }
    }

    pub fn add_file(&mut self, column: usize, transform: Transform, value: Option<&ScalarValue>) {
        if !self.is_defined(column, transform) {
            return;
        }
        match value {
            Some(value) if !value.is_null() => {
                self.add_bounds(column, transform, value.clone(), value.clone(), false)
            }
            _ => {
                self.ranges[column] =
                    Some(DataRange::all_null(&self.schema.field(column).data_type))
            }
        }
    }

    fn add_bounds(
        &mut self,
        column: usize,
        transform: Transform,
        min: ScalarValue,
        max: ScalarValue,
        contains_null: bool,
    ) {
        if !matches!(
            min.sql_partial_cmp(&max),
            Some(Ordering::Less | Ordering::Equal)
        ) {
            return;
        }
        let dt = &self.schema.field(column).data_type;
        if let Some((mut lo, mut hi)) = source_bounds(transform, &min, &max, dt) {
            let mut contains_null = contains_null;
            if let Some(range) = &self.ranges[column] {
                let (existing_lo, existing_hi, existing_null) = range.to_min_max();
                let (Some(existing_lo), Some(existing_hi)) = (existing_lo, existing_hi) else {
                    return;
                };
                if existing_lo.sql_partial_cmp(&lo) == Some(Ordering::Greater) {
                    lo = existing_lo;
                }
                if existing_hi.sql_partial_cmp(&hi) == Some(Ordering::Less) {
                    hi = existing_hi;
                }
                contains_null &= existing_null;
            }
            if lo.sql_partial_cmp(&hi) != Some(Ordering::Greater) {
                self.ranges[column] =
                    DataRange::from_min_max(dt, Some(&lo), Some(&hi), contains_null);
            }
        }
        let needs_projection = match transform {
            Transform::Bucket(width) => matches!(
                (&min, &max),
                (ScalarValue::Int32(lo), ScalarValue::Int32(hi))
                    if *lo >= 0 && *hi < width as i32
            ),
            Transform::Truncate(_) => matches!(dt, DataType::Utf8 | DataType::Binary),
            _ => false,
        };
        if needs_projection {
            self.projected.push(ProjectedBounds {
                column,
                stored: self.fields.get(column).and_then(IcebergField::stored_type),
                transform,
                min,
                max,
                contains_null,
            });
        }
    }

    pub fn can_prune(&self, filters: &[Expr]) -> bool {
        filters.iter().any(|filter| self.prunes_filter(filter, 64))
    }

    // A compound predicate can be decided by different transforms of the same field.
    fn prunes_filter(&self, filter: &Expr, remaining: usize) -> bool {
        if remaining == 0 {
            return false;
        }
        if goose_function::eval_expr_range(filter, self.schema, &self.ranges)
            .is_some_and(|range| range.is_always_false_or_null())
        {
            return true;
        }
        match filter {
            Expr::BinaryExpr {
                left,
                op: BinaryOp::And,
                right,
                ..
            } => {
                self.prunes_filter(left, remaining - 1) || self.prunes_filter(right, remaining - 1)
            }
            Expr::BinaryExpr {
                left,
                op: BinaryOp::Or,
                right,
                ..
            } => {
                self.prunes_filter(left, remaining - 1) && self.prunes_filter(right, remaining - 1)
            }
            _ => self
                .projected
                .iter()
                .any(|bounds| bounds.prunes(filter, self.schema)),
        }
    }
}

impl ProjectedBounds {
    fn prunes(&self, filter: &Expr, schema: &Schema) -> bool {
        let column = |expr: &Expr| match expr {
            Expr::Column {
                id,
                qualifier,
                name,
                ..
            } => schema.resolve_column(*id, qualifier.as_deref(), name) == Some(self.column),
            _ => false,
        };
        let dt = &schema.field(self.column).data_type;
        match filter {
            Expr::IsNull(inner) if column(inner) => !self.contains_null,
            Expr::BinaryExpr {
                left, op, right, ..
            } if column(left) => self.project_filter(*op, right, dt),
            Expr::BinaryExpr {
                left, op, right, ..
            } if column(right) => op
                .flip_comparison()
                .is_some_and(|op| self.project_filter(op, left, dt)),
            Expr::Between {
                expr,
                negated: false,
                low,
                high,
            } if column(expr) => {
                self.project_filter(BinaryOp::GtEq, low, dt)
                    || self.project_filter(BinaryOp::LtEq, high, dt)
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } if column(expr) => list
                .iter()
                .all(|item| self.project_filter(BinaryOp::Eq, item, dt)),
            _ => false,
        }
    }

    fn project_filter(&self, op: BinaryOp, literal: &Expr, source: &DataType) -> bool {
        let Expr::Literal(literal) = literal else {
            return false;
        };
        if literal.is_null() {
            return op.is_comparison();
        }
        // A canonical rendering or a rounded float comparison can match several source values.
        // Their bucket and truncate transforms need not agree with that of the cast literal.
        match (source, literal) {
            (DataType::Utf8, value) if !matches!(value, ScalarValue::Utf8(_)) => return false,
            (DataType::Binary, value) if !matches!(value, ScalarValue::Binary(_)) => return false,
            (DataType::Decimal(..), ScalarValue::Float32(_) | ScalarValue::Float64(_)) => {
                return false;
            }
            _ => {}
        }
        let Ok(value) = literal.cast_to(source) else {
            return false;
        };
        if value.sql_partial_cmp(literal) != Some(Ordering::Equal) {
            return false;
        }
        if matches!(self.transform, Transform::Bucket(_)) && op != BinaryOp::Eq {
            return false;
        }
        let Ok(projected) = transform_stored_value(self.stored, self.transform, value.clone())
        else {
            return false;
        };
        let below = projected.sql_partial_cmp(&self.min);
        let above = projected.sql_partial_cmp(&self.max);
        match op {
            BinaryOp::Eq => below == Some(Ordering::Less) || above == Some(Ordering::Greater),
            BinaryOp::Lt => {
                below == Some(Ordering::Less)
                    || (below == Some(Ordering::Equal) && projected == value)
            }
            BinaryOp::LtEq => below == Some(Ordering::Less),
            BinaryOp::Gt | BinaryOp::GtEq => above == Some(Ordering::Greater),
            _ => false,
        }
    }
}
