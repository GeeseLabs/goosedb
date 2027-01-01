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

//! Aggregate argument specializations shared by `operators::hash_agg::filtered`:
//! paired narrow-decimal `SUM`/`AVG` updates, boolean word reductions, and
//! shifted signed-integer global `SUM(x ± c)` shortcuts.

use goose_ir::BinaryOp;
use goose_ir::ColumnId;
use goose_ir::hash::TableMap;
use goose_vector::SelectivityVector;
use goose_vector::concrete::Int8Type;
use goose_vector::concrete::Int16Type;
use goose_vector::concrete::Int32Type;

use crate::operators::hash_agg::AggFunc;
use crate::operators::hash_agg::AggSpec;
use crate::operators::hash_agg::Bitmap;
use crate::operators::hash_agg::ColumnarAccs;
use crate::operators::hash_agg::DataType;
use crate::operators::hash_agg::Expr;
use crate::operators::hash_agg::FlatVector;
use crate::operators::hash_agg::RowVector;
use crate::operators::hash_agg::ScalarValue;
use crate::operators::hash_agg::Vector;
use crate::operators::hash_agg::extended;
use crate::operators::hash_agg::filtered::Argument;
use crate::operators::hash_agg::filtered::Value;
use crate::operators::hash_agg::numeric::wide_decimal::DecimalGroupCounts;
use crate::operators::hash_agg::slot::TypedAccCol;

/// Candidates only. The vectors must still be identical when both arguments have
/// been evaluated on this batch, including after spill rebinding.
pub fn decimal_pairs(specs: &[AggSpec]) -> Vec<(usize, usize)> {
    if !specs.iter().any(|s| s.func == AggFunc::Avg)
        || !specs.iter().any(|s| s.func == AggFunc::Sum)
    {
        return Vec::new();
    }
    let mut pending = TableMap::<&Expr, usize>::default();
    let mut pairs = Vec::new();
    for (i, spec) in specs.iter().enumerate() {
        if !matches!(spec.func, AggFunc::Sum | AggFunc::Avg)
            || !spec.input_type.is_narrow_decimal()
            || spec.distinct
            || spec.filter_expr.is_some()
            || !spec.order_by.is_empty()
        {
            continue;
        }
        let Some(column @ Expr::Column { .. }) = &spec.arg_expr else {
            continue;
        };
        if let Some(j) = pending
            .get(column)
            .copied()
            .filter(|&j| specs[j].func != spec.func && specs[j].input_type == spec.input_type)
        {
            pending.remove(column);
            pairs.push(if spec.func == AggFunc::Sum {
                (i, j)
            } else {
                (j, i)
            });
        } else {
            pending.insert(column, i);
        }
    }
    pairs
}

pub fn update_decimal_pairs(
    accs: &mut ColumnarAccs,
    gids: &[u32],
    rows: &[usize],
    args: &[Argument],
) -> (Vec<bool>, Option<DecimalGroupCounts>) {
    let mut handled = Vec::new();
    let mut group_counts = None;
    for &(sum, avg) in &accs.decimal_pairs {
        let (Argument::Ordinary(Some(a)), Argument::Ordinary(Some(b))) = (&args[sum], &args[avg])
        else {
            continue;
        };
        let a_id = a.storage_identity();
        if a_id.is_none() || a_id != b.storage_identity() {
            continue;
        }
        let Vector::Flat(flat) = a else {
            continue;
        };
        let Ok([TypedAccCol::Numeric(sum_col), TypedAccCol::Numeric(avg_col)]) =
            accs.cols.get_disjoint_mut([sum, avg])
        else {
            continue;
        };
        if let Some(counts) = sum_col.update_decimal_pair(avg_col, flat, gids, rows) {
            // With no NULLs, this argument counted every selected group ID.
            if group_counts.is_none() && flat.nulls().is_none() {
                group_counts = Some(counts);
            }
            if handled.is_empty() {
                handled.resize(args.len(), false);
            }
            handled[sum] = true;
            handled[avg] = true;
        }
    }
    (handled, group_counts)
}

// Argument evaluation has completed, including any errors in later rows.
// With no grouping keys a decisive value applies to all remaining input.
pub(crate) fn update_global_value(
    state: &mut extended::ExtendedAgg,
    func: AggFunc,
    value: &Value,
    selected: Option<&SelectivityVector>,
    n: usize,
    rows: &[usize],
) {
    if state.is_decided() {
        return;
    }
    if rows.is_empty()
        && selected.is_none()
        && func != AggFunc::AnyValue
        && let Value::Column(column) = value
        && let Vector::Flat(FlatVector::Boolean { values, nulls }) = column
        && values.len() == n
    {
        if let Some(result) = reduce_bools(values, nulls.as_ref(), func == AggFunc::BoolAnd) {
            state.add(&ScalarValue::Boolean(result), None);
        }
        return;
    }
    for i in 0..n {
        let row = if rows.is_empty() { i } else { rows[i] };
        if selected.is_none_or(|mask| mask.is_selected(row)) {
            state.add(&value.scalar_at(row), None);
            if state.is_decided() {
                break;
            }
        }
    }
}

/// Reduce a whole boolean column without materializing a scalar per row.
/// A word with no valid lanes contributes nothing, including at the tail.
pub fn reduce_bools(values: &Bitmap, nulls: Option<&Bitmap>, and: bool) -> Option<bool> {
    let Some(valid) = nulls else {
        return (!values.is_empty()).then(|| {
            if and {
                values.all_set()
            } else {
                values.any_set()
            }
        });
    };
    let mut seen = false;
    for word in 0..valid.num_words() {
        let mask = valid.get_word(word);
        seen |= mask != 0;
        let bits = values.get_word(word);
        let decisive = if and { !bits } else { bits };
        if decisive & mask != 0 {
            return Some(!and);
        }
    }
    seen.then_some(and)
}

/// Reduces `SUM(x ± constant)` from a single batch sum and non-NULL count when the declared
/// source integer range proves every shifted row value fits in `i64`.
#[derive(Clone)]
pub struct ShiftedSum {
    id: ColumnId,
    qualifier: Option<String>,
    name: String,
    source_type: DataType,
    offset: i64,
}

impl ShiftedSum {
    pub fn compile(spec: &AggSpec) -> Option<Self> {
        if !spec.has_signed_sum_state() || !spec.order_by.is_empty() || spec.filter_expr.is_some() {
            return None;
        }
        let Expr::BinaryExpr {
            left,
            op,
            right,
            data_type: DataType::Int64,
        } = spec.arg_expr.as_ref()?
        else {
            return None;
        };
        let (column, offset) = match (left.as_ref(), op, right.as_ref()) {
            (x, BinaryOp::Add, Expr::Literal(ScalarValue::Int64(c)))
            | (Expr::Literal(ScalarValue::Int64(c)), BinaryOp::Add, x) => (x, *c),
            (x, BinaryOp::Sub, Expr::Literal(ScalarValue::Int64(c))) => (x, c.checked_neg()?),
            _ => return None,
        };
        let Expr::Cast {
            expr,
            data_type: DataType::Int64,
        } = column
        else {
            return None;
        };
        let Expr::Column {
            id,
            qualifier,
            name,
            data_type,
        } = expr.as_ref()
        else {
            return None;
        };
        let (lo, hi) = match data_type {
            DataType::Int8 => (i64::from(i8::MIN), i64::from(i8::MAX)),
            DataType::Int16 => (i64::from(i16::MIN), i64::from(i16::MAX)),
            DataType::Int32 => (i64::from(i32::MIN), i64::from(i32::MAX)),
            _ => return None,
        };
        lo.checked_add(offset)?;
        hi.checked_add(offset)?;
        Some(Self {
            id: *id,
            qualifier: qualifier.clone(),
            name: name.clone(),
            source_type: data_type.clone(),
            offset,
        })
    }

    // None requests ordinary expression evaluation if the physical binding changed.
    // Some(None) is a SQL NULL subtotal.
    pub fn evaluate(
        &self,
        batch: &RowVector,
        cache: &mut TableMap<usize, (i128, usize)>,
    ) -> Option<Option<i128>> {
        let index = batch
            .schema
            .resolve_column(self.id, self.qualifier.as_deref(), &self.name)?;
        let column = &batch.columns[index];
        if column.data_type() != self.source_type {
            return None;
        }
        let (sum, count) = *cache.entry(index).or_insert_with(|| {
            macro_rules! reduce {
                ($ty:ty) => {{
                    let input = column.view::<$ty>().expect("checked signed source type");
                    let mut sum = 0i128;
                    let mut count = 0usize;
                    let mut add = |row| {
                        if let Some(v) = input.get(row) {
                            sum += i128::from(v.0);
                            count += 1;
                        }
                    };
                    match &batch.selection {
                        Some(mask) if !mask.is_all_selected() => mask.iter_selected().for_each(add),
                        _ => (0..batch.num_rows).for_each(&mut add),
                    }
                    (sum, count)
                }};
            }
            match self.source_type {
                DataType::Int8 => reduce!(Int8Type),
                DataType::Int16 => reduce!(Int16Type),
                DataType::Int32 => reduce!(Int32Type),
                _ => unreachable!("proven signed source type"),
            }
        });
        Some((count != 0).then(|| sum + i128::from(self.offset) * count as i128))
    }
}
