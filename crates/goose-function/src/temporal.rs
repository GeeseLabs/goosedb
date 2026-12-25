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

//! Active-lane-aware calendar and timestamp scalar functions.

mod format;
pub(crate) mod interval;

use goose_ir::DataType;
use goose_ir::ScalarFunc;
use goose_ir::ScalarValue;
use goose_ir::civil_from_days;
pub use goose_ir::types::TemporalUnit;
use goose_ir::types::days_from_civil_wide;
use goose_vector::ConcreteFlatVectorBuilder;
use goose_vector::ConcreteType;
use goose_vector::Date32;
use goose_vector::Date32Type;
use goose_vector::FlatVector;
use goose_vector::Float64;
use goose_vector::Float64Type;
use goose_vector::InfallibleFlatVectorBuilder;
use goose_vector::Int32;
use goose_vector::Int32Type;
use goose_vector::Int64;
use goose_vector::Int64Type;
use goose_vector::MutableBuffer;
use goose_vector::SelectivityVector;
use goose_vector::StringViewBuilder;
use goose_vector::TimestampMicros;
use goose_vector::TimestampMicrosType;
use goose_vector::Utf8Type;
use goose_vector::Vector;
use goose_vector::VectorView;

use self::format::FormatStyle;
use crate::error::FunctionError;
use crate::kernels::eval_cast;
use crate::vectorize::vectorize_1;
use crate::vectorize::vectorize_1_fallible;
use crate::vectorize::vectorize_2_fallible;
use crate::vectorize::vectorize_2_nullable;
use crate::vectorize::vectorize_3_fallible;

pub const MICROS_PER_DAY: i64 = goose_ir::types::MICROS_PER_DAY_I64;
pub(super) const DAY: i128 = MICROS_PER_DAY as i128;
const WEEK: i128 = 7 * DAY;
const MONDAY_OFFSET: i128 = 3 * DAY;

/// Returns the exact microsecond width of a fixed-duration temporal unit,
/// or `None` for variable-length calendar units (`Month`, `Quarter`, `Year`).
pub const fn fixed_unit_micros(unit: TemporalUnit) -> Option<i64> {
    match unit {
        TemporalUnit::Microsecond => Some(1),
        TemporalUnit::Millisecond => Some(1_000),
        TemporalUnit::Second => Some(1_000_000),
        TemporalUnit::Minute => Some(60_000_000),
        TemporalUnit::Hour => Some(3_600_000_000),
        TemporalUnit::Day => Some(MICROS_PER_DAY),
        TemporalUnit::Week => Some(7 * MICROS_PER_DAY),
        TemporalUnit::Month | TemporalUnit::Quarter | TemporalUnit::Year => None,
    }
}

pub(crate) fn eval_extract_year_dense(vec: &Vector) -> exn::Result<Vector, FunctionError> {
    if let Vector::Constant(c) = vec {
        if c.value().is_null() {
            return Ok(Vector::new_null(DataType::Int32, c.len));
        }
        let year = match c.value() {
            ScalarValue::Date32(days) => civil_from_days(*days).0,
            ScalarValue::TimestampMicros(us) => {
                let days = us.div_euclid(MICROS_PER_DAY) as i32;
                civil_from_days(days).0
            }
            other => exn::bail!(FunctionError::type_mismatch(format!(
                "EXTRACT(YEAR) not supported on {other}"
            ))),
        };
        return Ok(Vector::new_constant(ScalarValue::Int32(year), c.len));
    }
    let out = match vec.to_flat() {
        FlatVector::Date32 { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &d in values.as_slice() {
                out.push(civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        FlatVector::TimestampMicros { values, nulls } => {
            let mut out = MutableBuffer::with_capacity(values.len());
            for &us in values.as_slice() {
                let d = us.div_euclid(MICROS_PER_DAY) as i32;
                out.push(civil_from_days(d).0);
            }
            FlatVector::Int32 {
                values: out.freeze(),
                nulls,
            }
        }
        other => exn::bail!(FunctionError::type_mismatch(format!(
            "EXTRACT(YEAR) not supported on {:?}",
            other.data_type()
        ))),
    };
    Ok(Vector::Flat(out))
}

pub(crate) fn eval_extract_part(
    func: ScalarFunc,
    arg: &Vector,
    active: Option<&SelectivityVector>,
) -> exn::Result<Vector, FunctionError> {
    if arg.is_empty() || active.is_some_and(|s| s.active_count() == 0) {
        return Ok(Vector::new_null(DataType::Int32, arg.len()));
    }
    if arg.data_type() == DataType::Null {
        return Ok(Vector::new_null(DataType::Int32, arg.len()));
    }
    if func == ScalarFunc::ExtractYear && active.is_none() && arg.data_type() == DataType::Date32 {
        return eval_extract_year_dense(arg);
    }
    let date_vec;
    let date_ref = if arg.data_type() == DataType::Date32 {
        arg
    } else {
        date_vec = eval_cast(arg, active, &DataType::Date32)?;
        &date_vec
    };
    let c = date_ref
        .view::<Date32Type>()
        .ok_or_else(|| FunctionError::type_mismatch("Expected Date32"))?;
    Ok(vectorize_1::<Date32Type, Int32Type, _>(
        c,
        active,
        (),
        |days| {
            let (y, m, d) = civil_from_days(days.0);
            Int32(match func {
                ScalarFunc::ExtractYear => y,
                ScalarFunc::ExtractMonth => m as i32,
                ScalarFunc::ExtractDay => d as i32,
                _ => unreachable!(),
            })
        },
    ))
}

pub(super) fn checked_day(year: i32, month: u32, day: u32) -> Option<i32> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let days = i32::try_from(days_from_civil_wide(year, month, day)).ok()?;
    (civil_from_days(days) == (year, month, day)).then_some(days)
}

fn parse_unit(unit: &str) -> exn::Result<TemporalUnit, FunctionError> {
    TemporalUnit::parse(unit).ok_or_else(|| {
        FunctionError::invalid_sql(format!("Unsupported temporal unit '{unit}'")).into()
    })
}

// Only successful parses may be reused. Invalid units must still be
// reported lazily, after checking the selection and all argument validities.
fn constant_unit(unit: VectorView<'_, Utf8Type>) -> Option<TemporalUnit> {
    match unit {
        VectorView::Const { value: Some(s), .. } => TemporalUnit::parse(s),
        _ => None,
    }
}

fn unit_parser(
    units: VectorView<'_, Utf8Type>,
) -> impl Fn(&str) -> exn::Result<TemporalUnit, FunctionError> + use<> {
    let unit = constant_unit(units);
    move |s| unit.map_or_else(|| parse_unit(s), Ok)
}

fn date_overflow() -> FunctionError {
    FunctionError::overflow("Date or timestamp overflow")
}

pub(super) fn day_of(micros: i128) -> exn::Result<i32, FunctionError> {
    i32::try_from(micros.div_euclid(DAY)).map_err(|_| date_overflow().into())
}

fn calendar_parts(micros: i128) -> exn::Result<(i32, u32, u32), FunctionError> {
    Ok(civil_from_days(day_of(micros)?))
}

fn fixed_width(unit: TemporalUnit) -> Option<i128> {
    fixed_unit_micros(unit).map(i128::from)
}

fn month_width(unit: TemporalUnit) -> i128 {
    match unit {
        TemporalUnit::Month => 1,
        TemporalUnit::Quarter => 3,
        TemporalUnit::Year => 12,
        _ => unreachable!("only calendar months have variable width"),
    }
}

fn month_index(year: i32, month: u32) -> i128 {
    i128::from(year) * 12 + i128::from(month) - 1
}

fn month_date(months: i128, day: u32) -> exn::Result<i32, FunctionError> {
    let year = i32::try_from(months.div_euclid(12)).map_err(|_| date_overflow())?;
    let month = months.rem_euclid(12) as u32 + 1;
    let max_day = match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    };
    checked_day(year, month, day.min(max_day)).ok_or_else(|| date_overflow().into())
}

/// Adds an interval to a timestamp in microseconds, preserving calendar clamping.
pub fn date_add(unit: TemporalUnit, count: i64, micros: i128) -> exn::Result<i128, FunctionError> {
    let count = i128::from(count);
    if let Some(width) = fixed_width(unit) {
        return micros
            .checked_add(width * count)
            .ok_or_else(|| date_overflow().into());
    }
    let (year, month, day) = calendar_parts(micros)?;
    let days = month_date(month_index(year, month) + month_width(unit) * count, day)?;
    Ok(i128::from(days) * DAY + micros.rem_euclid(DAY))
}

fn boundary_index(unit: TemporalUnit, micros: i128) -> exn::Result<i128, FunctionError> {
    if unit == TemporalUnit::Week {
        return Ok((micros + MONDAY_OFFSET).div_euclid(WEEK));
    }
    if let Some(width) = fixed_width(unit) {
        return Ok(micros.div_euclid(width));
    }
    let (year, month, _) = calendar_parts(micros)?;
    Ok(month_index(year, month).div_euclid(month_width(unit)))
}

fn date_trunc(unit: TemporalUnit, micros: i128) -> exn::Result<i128, FunctionError> {
    let boundary = boundary_index(unit, micros)?;
    if unit == TemporalUnit::Week {
        return Ok(boundary * WEEK - MONDAY_OFFSET);
    }
    if let Some(width) = fixed_width(unit) {
        return Ok(boundary * width);
    }
    let days = month_date(boundary * month_width(unit), 1)?;
    Ok(i128::from(days) * DAY)
}

pub(super) fn timestamp(micros: i128) -> exn::Result<TimestampMicros, FunctionError> {
    i64::try_from(micros)
        .map(TimestampMicros)
        .map_err(|_| date_overflow().into())
}

pub(super) fn iso_weekday(days: i64) -> i64 {
    (days + 3).rem_euclid(7) + 1
}

pub(super) fn iso_year_start(year: i32) -> i64 {
    let jan4 = days_from_civil_wide(year, 1, 4);
    jan4 - iso_weekday(jan4) + 1
}

fn iso_week(days: i32) -> i64 {
    let year = civil_from_days(days).0;
    let days = i64::from(days);
    let start = if days < iso_year_start(year) {
        iso_year_start(year - 1)
    } else if days >= iso_year_start(year + 1) {
        iso_year_start(year + 1)
    } else {
        iso_year_start(year)
    };
    (days - start) / 7 + 1
}

fn date_part(
    part: &str,
    unit: Option<TemporalUnit>,
    micros: i128,
) -> exn::Result<Int64, FunctionError> {
    let date = day_of(micros)?;
    let (year, month, day) = civil_from_days(date);
    let time = micros.rem_euclid(DAY) as i64;
    let days = i64::from(date);
    let part = part.trim();
    let value = if unit.is_none() && part.eq_ignore_ascii_case("isodow") {
        iso_weekday(days)
    } else if unit.is_none()
        && ["dow", "dayofweek"]
            .iter()
            .any(|p| part.eq_ignore_ascii_case(p))
    {
        iso_weekday(days) % 7
    } else if unit.is_none()
        && ["doy", "dayofyear"]
            .iter()
            .any(|p| part.eq_ignore_ascii_case(p))
    {
        days - days_from_civil_wide(year, 1, 1) + 1
    } else {
        match unit.map_or_else(|| parse_unit(part), Ok)? {
            TemporalUnit::Year => i64::from(year),
            TemporalUnit::Quarter => i64::from((month - 1) / 3 + 1),
            TemporalUnit::Month => i64::from(month),
            TemporalUnit::Week => iso_week(date),
            TemporalUnit::Day => i64::from(day),
            TemporalUnit::Hour => time / 3_600_000_000,
            TemporalUnit::Minute => time / 60_000_000 % 60,
            TemporalUnit::Second => time / 1_000_000 % 60,
            TemporalUnit::Millisecond => time / 1_000 % 60_000,
            TemporalUnit::Microsecond => time % 60_000_000,
        }
    };
    Ok(Int64(value))
}

trait TemporalType: ConcreteType {
    fn micros(value: Self::DatumRef<'_>) -> i128;
}

impl TemporalType for Date32Type {
    fn micros(value: Date32) -> i128 {
        i128::from(value.0) * DAY
    }
}

impl TemporalType for TimestampMicrosType {
    fn micros(value: TimestampMicros) -> i128 {
        i128::from(value.0)
    }
}

fn typed<T: ConcreteType>(arg: &Vector) -> exn::Result<VectorView<'_, T>, FunctionError> {
    arg.view::<T>().ok_or_else(|| {
        FunctionError::type_mismatch(format!("Unexpected scalar input {}", arg.data_type())).into()
    })
}

macro_rules! with_temporal {
    ($arg:expr, $t:ident, $vec:ident, $body:block) => {
        match $arg.data_type() {
            DataType::Date32 => {
                type $t = Date32Type;
                let $vec = typed::<$t>($arg)?;
                $body
            }
            DataType::TimestampMicros => {
                type $t = TimestampMicrosType;
                let $vec = typed::<$t>($arg)?;
                $body
            }
            dt => exn::bail!(FunctionError::type_mismatch(format!(
                "Expected date or timestamp, got {dt}"
            ))),
        }
    };
}

fn null_input(args: &[&Vector], active: Option<&SelectivityVector>, len: usize) -> bool {
    len == 0
        || active.is_some_and(|s| s.active_count() == 0)
        || args.iter().any(|v| v.data_type() == DataType::Null)
}

pub(crate) fn eval_date_add(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    let parse = unit_parser(unit);
    let count = typed::<Int64Type>(args[1])?;
    with_temporal!(args[2], Input, values, {
        if *out == DataType::Date32 {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, Date32Type, _>(
                unit,
                count,
                values,
                active,
                (),
                |u, n, v| day_of(date_add(parse(u)?, n.0, Input::micros(v))?).map(Date32),
            )
        } else {
            vectorize_3_fallible::<Utf8Type, Int64Type, Input, TimestampMicrosType, _>(
                unit,
                count,
                values,
                active,
                (),
                |u, n, v| timestamp(date_add(parse(u)?, n.0, Input::micros(v))?),
            )
        }
    })
}

#[derive(Clone, Copy)]
enum BucketGrid {
    Fixed {
        origin: i128,
        stride: i128,
    },
    Calendar {
        base: i128,
        day: u32,
        time: i128,
        stride: i128,
    },
}

impl BucketGrid {
    fn new(
        unit: &str,
        count: i64,
        origin: Option<i128>,
        calendar: bool,
    ) -> exn::Result<Self, FunctionError> {
        if count <= 0 {
            exn::bail!(FunctionError::invalid_sql("Bucket width must be positive"));
        }
        let unit = parse_unit(unit)?;
        let count = i128::from(count);
        // Fixed widths start on Monday Jan 3, calendar widths on Jan 1.
        if let Some(width) = fixed_width(unit) {
            return Ok(Self::Fixed {
                origin: origin
                    .unwrap_or_else(|| i128::from(days_from_civil_wide(2000, 1, 3)) * DAY),
                stride: width * count,
            });
        }
        if !calendar {
            exn::bail!(FunctionError::invalid_sql(
                "DATE_BIN requires a fixed-width interval"
            ));
        }
        let origin = origin.unwrap_or_else(|| i128::from(days_from_civil_wide(2000, 1, 1)) * DAY);
        let (y, m, day) = calendar_parts(origin)?;
        Ok(Self::Calendar {
            base: month_index(y, m),
            day,
            time: origin.rem_euclid(DAY),
            stride: month_width(unit) * count,
        })
    }

    fn bucket(self, value: i128) -> exn::Result<i128, FunctionError> {
        match self {
            Self::Fixed { origin, stride } => {
                Ok(origin + (value - origin).div_euclid(stride) * stride)
            }
            Self::Calendar {
                base,
                day,
                time,
                stride,
            } => {
                let (y, m, _) = calendar_parts(value)?;
                let pos = base + (month_index(y, m) - base).div_euclid(stride) * stride;
                let at = |idx| -> exn::Result<i128, FunctionError> {
                    Ok(i128::from(month_date(idx, day)?) * DAY + time)
                };
                let edge = at(pos)?;
                if edge > value {
                    at(pos - stride)
                } else {
                    Ok(edge)
                }
            }
        }
    }
}

enum TemporalColumn<'a> {
    Date(VectorView<'a, Date32Type>),
    Timestamp(VectorView<'a, TimestampMicrosType>),
}

impl<'a> TemporalColumn<'a> {
    fn new(arg: &'a Vector) -> exn::Result<Self, FunctionError> {
        Ok(match arg.data_type() {
            DataType::Date32 => Self::Date(typed(arg)?),
            DataType::TimestampMicros => Self::Timestamp(typed(arg)?),
            _ => exn::bail!(FunctionError::type_mismatch("Expected date or timestamp")),
        })
    }

    fn micros(&self, row: usize) -> Option<i128> {
        match self {
            Self::Date(v) => v.get(row).map(Date32Type::micros),
            Self::Timestamp(v) => v.get(row).map(TimestampMicrosType::micros),
        }
    }
}

pub(crate) fn eval_bucket(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
    calendar: bool,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len)
        || args
            .iter()
            .any(|v| matches!(v, Vector::Constant(c) if c.value().is_null()))
    {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let units = typed::<Utf8Type>(args[0])?;
    let counts = typed::<Int64Type>(args[1])?;
    let input = TemporalColumn::new(args[2])?;
    let origins = args.get(3).map(|v| TemporalColumn::new(v)).transpose()?;
    let fixed = args
        .iter()
        .enumerate()
        .all(|(i, v)| i == 2 || matches!(v, Vector::Constant(_)));
    let mut cached = None;
    let mut evaluate = |row: usize| -> exn::Result<Option<i128>, FunctionError> {
        if active.is_some_and(|s| !s.is_selected(row)) {
            return Ok(None);
        }
        let Some(value) = input.micros(row) else {
            return Ok(None);
        };
        let grid = if let Some(grid) = cached {
            grid
        } else {
            let Some((unit, count)) = units.get(row).zip(counts.get(row)) else {
                return Ok(None);
            };
            let origin = match &origins {
                Some(v) => match v.micros(row) {
                    Some(x) => Some(x),
                    None => return Ok(None),
                },
                None => None,
            };
            let grid = BucketGrid::new(unit, count.0, origin, calendar)?;
            if fixed {
                cached = Some(grid);
            }
            grid
        };
        grid.bucket(value).map(Some)
    };
    if fixed && matches!(args[2], Vector::Constant(_)) {
        let row = active
            .and_then(SelectivityVector::bitmap)
            .and_then(|b| b.iter_set_bits().next())
            .unwrap_or(0);
        let Some(bucket) = evaluate(row)? else {
            return Ok(Vector::new_null(out.clone(), len));
        };
        let value = if *out == DataType::Date32 {
            ScalarValue::Date32(day_of(bucket)?)
        } else {
            ScalarValue::TimestampMicros(timestamp(bucket)?.0)
        };
        return Vector::new_constant(value, len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    macro_rules! collect {
        ($ty:ty, $convert:expr) => {{
            let mut builder = <$ty as ConcreteType>::Builder::with_capacity(len);
            for row in 0..len {
                builder.append_option(evaluate(row)?.map($convert).transpose()?);
            }
            Vector::Flat(builder.finish())
        }};
    }
    Ok(if *out == DataType::Date32 {
        collect!(Date32Type, |v| day_of(v).map(Date32))
    } else {
        collect!(TimestampMicrosType, timestamp)
    })
}

pub(crate) fn eval_date_trunc(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    let parse = unit_parser(unit);
    if args.len() == 3 {
        let tz_vec = typed::<Utf8Type>(args[2])?;
        let parse_tz = tz_parser(tz_vec);
        return with_temporal!(args[1], Input, values, {
            vectorize_3_fallible::<Utf8Type, Input, Utf8Type, TimestampMicrosType, _>(
                unit,
                values,
                tz_vec,
                active,
                (),
                |u, v, tz| {
                    let unit = parse(u)?;
                    let zone = parse_tz(tz)?;
                    date_trunc_in_tz(unit, Input::micros(v), &zone)
                },
            )
        });
    }
    with_temporal!(args[1], Input, values, {
        if *out == DataType::Date32 {
            vectorize_2_fallible::<Utf8Type, Input, Date32Type, _>(
                unit,
                values,
                active,
                (),
                |u, v| day_of(date_trunc(parse(u)?, Input::micros(v))?).map(Date32),
            )
        } else {
            vectorize_2_fallible::<Utf8Type, Input, TimestampMicrosType, _>(
                unit,
                values,
                active,
                (),
                |u, v| timestamp(date_trunc(parse(u)?, Input::micros(v))?),
            )
        }
    })
}

pub(crate) fn eval_date_diff(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let unit = typed::<Utf8Type>(args[0])?;
    let parse = unit_parser(unit);
    with_temporal!(args[1], Start, starts, {
        with_temporal!(args[2], End, ends, {
            vectorize_3_fallible::<Utf8Type, Start, End, Int64Type, _>(
                unit,
                starts,
                ends,
                active,
                (),
                |u, start, end| {
                    let unit = parse(u)?;
                    let delta = boundary_index(unit, End::micros(end))?
                        - boundary_index(unit, Start::micros(start))?;
                    Ok(Int64(i64::try_from(delta).map_err(|_| date_overflow())?))
                },
            )
        })
    })
}

pub(crate) fn eval_date_part(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let part = typed::<Utf8Type>(args[0])?;
    let unit = constant_unit(part);
    with_temporal!(args[1], Input, values, {
        vectorize_2_fallible::<Utf8Type, Input, Int64Type, _>(part, values, active, (), |p, v| {
            date_part(p, unit, Input::micros(v))
        })
    })
}

pub(crate) fn eval_epoch(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    with_temporal!(args[0], Input, values, {
        Ok(vectorize_1::<Input, Float64Type, _>(
            values,
            active,
            (),
            |v| Float64(Input::micros(v) as f64 / 1_000_000.0),
        ))
    })
}

pub(crate) fn eval_strftime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let fmt = typed::<Utf8Type>(args[1])?;
    let input = TemporalColumn::new(args[0])?;
    let mut scratch = String::new();
    if args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let Some((value, format)) = input.micros(0).zip(fmt.get(0)) else {
            return Ok(Vector::new_null(out.clone(), len));
        };
        self::format::format_into(value, format, &mut scratch)?;
        return Vector::new_constant(ScalarValue::Utf8(scratch), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }
    let mut output =
        StringViewBuilder::try_with_capacity(len).map_err(FunctionError::from_vector)?;
    for row in 0..len {
        if active.is_none_or(|s| s.is_selected(row))
            && let Some((value, format)) = input.micros(row).zip(fmt.get(row))
        {
            self::format::format_into(value, format, &mut scratch)?;
            output
                .try_append_str(&scratch)
                .map_err(FunctionError::from_vector)?;
        } else {
            output.append_null();
        }
    }
    Ok(Vector::Flat(output.finish()))
}

pub(crate) fn eval_strptime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    parse_timestamps(args, active, out, len, FormatStyle::Posix)
}

pub(crate) fn eval_date_parse(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    parse_timestamps(args, active, out, len, FormatStyle::DateParse)
}

fn parse_timestamps(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
    style: FormatStyle,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    let fmt = typed::<Utf8Type>(args[1])?;
    vectorize_2_fallible::<Utf8Type, Utf8Type, TimestampMicrosType, _>(
        text,
        fmt,
        active,
        (),
        |text, fmt| {
            self::format::parse(text, fmt, style).ok_or_else(|| {
                FunctionError::invalid_sql(match style {
                    FormatStyle::Posix => "STRPTIME could not parse input with the supplied format",
                    FormatStyle::DateParse => {
                        "DATE_PARSE could not parse input with the supplied format"
                    }
                })
                .into()
            })
        },
    )
}

fn float_unix_micros(seconds: f64) -> exn::Result<TimestampMicros, FunctionError> {
    let micros = (seconds * 1_000_000.0).round();
    const LIMIT: f64 = 9_223_372_036_854_775_808.0;
    if !(-LIMIT..LIMIT).contains(&micros) {
        exn::bail!(date_overflow());
    }
    Ok(TimestampMicros(micros as i64))
}

pub(crate) fn eval_from_unixtime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    macro_rules! convert {
        ($ty:ty, $convert:expr) => {{
            let values = typed::<$ty>(args[0])?;
            vectorize_1_fallible::<$ty, TimestampMicrosType, _>(values, active, (), $convert)
        }};
    }
    macro_rules! integer {
        ($ty:ty) => {
            convert!($ty, |value| timestamp(i128::from(value.0) * 1_000_000))
        };
    }
    match args[0].data_type() {
        DataType::Int8 => integer!(goose_vector::concrete::Int8Type),
        DataType::Int16 => integer!(goose_vector::concrete::Int16Type),
        DataType::Int32 => integer!(Int32Type),
        DataType::Int64 => integer!(Int64Type),
        DataType::UInt8 => integer!(goose_vector::concrete::UInt8Type),
        DataType::UInt16 => integer!(goose_vector::concrete::UInt16Type),
        DataType::UInt32 => integer!(goose_vector::concrete::UInt32Type),
        DataType::UInt64 => integer!(goose_vector::concrete::UInt64Type),
        DataType::Float32 => convert!(goose_vector::Float32Type, |value| float_unix_micros(
            f64::from(value.0)
        )),
        DataType::Float64 => convert!(Float64Type, |value| float_unix_micros(value.0)),
        DataType::Decimal(_, scale) => convert!(goose_vector::Decimal128Type, |value| {
            let micros =
                goose_ir::decimal::rescale(value.0, scale, 6).map_err(FunctionError::from_ir)?;
            timestamp(micros)
        }),
        _ => exn::bail!(FunctionError::type_mismatch(
            "FROM_UNIXTIME expects a numeric argument"
        )),
    }
}

pub(crate) fn eval_try_strptime(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    let fmt = typed::<Utf8Type>(args[1])?;
    Ok(vectorize_2_nullable::<
        Utf8Type,
        Utf8Type,
        TimestampMicrosType,
        _,
    >(text, fmt, active, (), |text, fmt| {
        self::format::parse(text?, fmt?, FormatStyle::Posix)
    }))
}

/// Parses an ISO date or timestamp literal in UTC.
pub fn parse_timestamp_literal(text: &str) -> Option<i64> {
    goose_ir::types::parse_iso_timestamp_micros(text).ok()
}

fn parse_fixed_offset(s: &str) -> Option<jiff::tz::Offset> {
    let rest = s
        .strip_prefix("UTC")
        .or_else(|| s.strip_prefix("utc"))
        .or_else(|| s.strip_prefix("GMT"))
        .or_else(|| s.strip_prefix("gmt"))
        .unwrap_or(s);
    let (sign, rest) = match rest.as_bytes().first()? {
        b'+' => (1_i32, &rest[1..]),
        b'-' => (-1_i32, &rest[1..]),
        _ => return None,
    };
    if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit() || b == b':') {
        return None;
    }
    let (hours, minutes, seconds) = if rest.contains(':') {
        let mut parts = rest.split(':');
        let h: i32 = parts.next()?.parse().ok()?;
        let m: i32 = parts.next()?.parse().ok()?;
        let sec: i32 = match parts.next() {
            Some(s) => s.parse().ok()?,
            None => 0,
        };
        if parts.next().is_some() {
            return None;
        }
        (h, m, sec)
    } else {
        match rest.len() {
            1 | 2 => (rest.parse::<i32>().ok()?, 0, 0),
            4 => (
                rest[..2].parse::<i32>().ok()?,
                rest[2..4].parse::<i32>().ok()?,
                0,
            ),
            6 => (
                rest[..2].parse::<i32>().ok()?,
                rest[2..4].parse::<i32>().ok()?,
                rest[4..6].parse::<i32>().ok()?,
            ),
            _ => return None,
        }
    };
    if !(0..=23).contains(&hours) || !(0..=59).contains(&minutes) || !(0..=59).contains(&seconds) {
        return None;
    }
    let total = sign * (hours * 3600 + minutes * 60 + seconds);
    jiff::tz::Offset::from_seconds(total).ok()
}

fn parse_time_zone(tz: &str) -> exn::Result<jiff::tz::TimeZone, FunctionError> {
    let s = tz.trim();
    if s.is_empty() {
        exn::bail!(FunctionError::invalid_sql("Empty time zone"));
    }
    if s.eq_ignore_ascii_case("UTC")
        || s.eq_ignore_ascii_case("GMT")
        || s.eq_ignore_ascii_case("Z")
        || s.eq_ignore_ascii_case("Etc/UTC")
    {
        return Ok(jiff::tz::TimeZone::UTC);
    }
    if let Ok(zone) =
        jiff::tz::TimeZone::get(s).or_else(|_| jiff::tz::TimeZoneDatabase::bundled().get(s))
    {
        return Ok(zone);
    }
    if let Some(offset) = parse_fixed_offset(s) {
        return Ok(jiff::tz::TimeZone::fixed(offset));
    }
    exn::bail!(FunctionError::invalid_sql(format!(
        "Unknown time zone '{tz}'"
    )))
}

fn tz_parser(
    zones: VectorView<'_, Utf8Type>,
) -> impl Fn(&str) -> exn::Result<jiff::tz::TimeZone, FunctionError> + use<> {
    let cached = match zones {
        VectorView::Const { value: Some(s), .. } => parse_time_zone(s).ok(),
        _ => None,
    };
    move |s| match &cached {
        Some(zone) => Ok(zone.clone()),
        None => parse_time_zone(s),
    }
}

fn micros_to_jiff_timestamp(micros: i128) -> exn::Result<jiff::Timestamp, FunctionError> {
    let us = i64::try_from(micros).map_err(|_| date_overflow())?;
    jiff::Timestamp::from_microsecond(us).map_err(|_| date_overflow().into())
}

fn micros_to_civil_datetime(micros: i128) -> exn::Result<jiff::civil::DateTime, FunctionError> {
    let days = day_of(micros)?;
    let (y, m, d) = civil_from_days(days);
    let time = micros.rem_euclid(DAY) as i64;
    let h = (time / 3_600_000_000) as i8;
    let min = ((time / 60_000_000) % 60) as i8;
    let sec = ((time / 1_000_000) % 60) as i8;
    let subsec_nanos = ((time % 1_000_000) * 1_000) as i32;
    let year = i16::try_from(y).map_err(|_| date_overflow())?;
    jiff::civil::DateTime::new(year, m as i8, d as i8, h, min, sec, subsec_nanos)
        .map_err(|_| date_overflow().into())
}

fn civil_datetime_to_micros(dt: jiff::civil::DateTime) -> i128 {
    let days = days_from_civil_wide(i32::from(dt.year()), dt.month() as u32, dt.day() as u32);
    let time = i128::from(dt.hour()) * 3_600_000_000
        + i128::from(dt.minute()) * 60_000_000
        + i128::from(dt.second()) * 1_000_000
        + i128::from(dt.subsec_nanosecond() / 1_000);
    i128::from(days) * DAY + time
}

fn convert_timezone_micros(
    src_tz: &jiff::tz::TimeZone,
    dst_tz: &jiff::tz::TimeZone,
    micros: i128,
) -> exn::Result<TimestampMicros, FunctionError> {
    if src_tz == dst_tz {
        return timestamp(micros);
    }
    let inst = if src_tz == &jiff::tz::TimeZone::UTC {
        micros_to_jiff_timestamp(micros)?
    } else {
        let wall = micros_to_civil_datetime(micros)?;
        src_tz
            .to_ambiguous_timestamp(wall)
            .compatible()
            .map_err(|_| date_overflow())?
    };
    if dst_tz == &jiff::tz::TimeZone::UTC {
        return timestamp(i128::from(inst.as_microsecond()));
    }
    let dst_wall = dst_tz.to_datetime(inst);
    timestamp(civil_datetime_to_micros(dst_wall))
}

fn date_trunc_in_tz(
    unit: TemporalUnit,
    micros: i128,
    tz: &jiff::tz::TimeZone,
) -> exn::Result<TimestampMicros, FunctionError> {
    if tz == &jiff::tz::TimeZone::UTC {
        return timestamp(date_trunc(unit, micros)?);
    }
    let inst = micros_to_jiff_timestamp(micros)?;
    let local_dt = tz.to_datetime(inst);
    let local_micros = civil_datetime_to_micros(local_dt);
    let truncated_local = date_trunc(unit, local_micros)?;
    let truncated_dt = micros_to_civil_datetime(truncated_local)?;
    let utc_inst = match unit {
        TemporalUnit::Hour
        | TemporalUnit::Minute
        | TemporalUnit::Second
        | TemporalUnit::Millisecond
        | TemporalUnit::Microsecond => tz
            .to_offset(inst)
            .to_timestamp(truncated_dt)
            .map_err(|_| date_overflow())?,
        TemporalUnit::Day
        | TemporalUnit::Week
        | TemporalUnit::Month
        | TemporalUnit::Quarter
        | TemporalUnit::Year => tz
            .to_ambiguous_timestamp(truncated_dt)
            .compatible()
            .map_err(|_| date_overflow())?,
    };
    timestamp(i128::from(utc_inst.as_microsecond()))
}

pub(crate) fn eval_convert_timezone(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    if args.len() == 2 {
        let dst = typed::<Utf8Type>(args[0])?;
        let parse_dst = tz_parser(dst);
        let utc = jiff::tz::TimeZone::UTC;
        with_temporal!(args[1], Input, values, {
            vectorize_2_fallible::<Utf8Type, Input, TimestampMicrosType, _>(
                dst,
                values,
                active,
                (),
                |dst_s, v| convert_timezone_micros(&utc, &parse_dst(dst_s)?, Input::micros(v)),
            )
        })
    } else {
        let src = typed::<Utf8Type>(args[0])?;
        let dst = typed::<Utf8Type>(args[1])?;
        let parse_src = tz_parser(src);
        let parse_dst = tz_parser(dst);
        with_temporal!(args[2], Input, values, {
            vectorize_3_fallible::<Utf8Type, Utf8Type, Input, TimestampMicrosType, _>(
                src,
                dst,
                values,
                active,
                (),
                |src_s, dst_s, v| {
                    convert_timezone_micros(
                        &parse_src(src_s)?,
                        &parse_dst(dst_s)?,
                        Input::micros(v),
                    )
                },
            )
        })
    }
}

pub(crate) fn eval_to_date(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let text = typed::<Utf8Type>(args[0])?;
    if args.len() == 1 {
        vectorize_1_fallible::<Utf8Type, Date32Type, _>(text, active, (), |s| {
            if let Ok(days) = goose_ir::parse_date32(s) {
                return Ok(Date32(days));
            }
            if let Ok(micros) = goose_ir::types::parse_iso_timestamp_micros(s) {
                return day_of(i128::from(micros)).map(Date32);
            }
            exn::bail!(FunctionError::invalid_sql(format!(
                "TO_DATE could not parse '{s}'"
            )))
        })
    } else {
        let fmt = typed::<Utf8Type>(args[1])?;
        vectorize_2_fallible::<Utf8Type, Utf8Type, Date32Type, _>(text, fmt, active, (), |s, f| {
            let ts = self::format::parse(s, f, FormatStyle::Posix).ok_or_else(|| {
                FunctionError::invalid_sql("TO_DATE could not parse input with the supplied format")
            })?;
            day_of(i128::from(ts.0)).map(Date32)
        })
    }
}

pub(crate) fn eval_to_timestamp(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    if args.len() == 2 {
        return eval_strptime(args, active, out, len);
    }
    match args[0].data_type() {
        DataType::Utf8 => {
            let text = typed::<Utf8Type>(args[0])?;
            vectorize_1_fallible::<Utf8Type, TimestampMicrosType, _>(text, active, (), |s| {
                if let Ok(micros) = goose_ir::types::parse_iso_timestamp_micros(s) {
                    return Ok(TimestampMicros(micros));
                }
                if let Ok(days) = goose_ir::parse_date32(s) {
                    return timestamp(i128::from(days) * DAY);
                }
                exn::bail!(FunctionError::invalid_sql(format!(
                    "TO_TIMESTAMP could not parse '{s}'"
                )))
            })
        }
        DataType::Date32 => {
            let dates = typed::<Date32Type>(args[0])?;
            vectorize_1_fallible::<Date32Type, TimestampMicrosType, _>(dates, active, (), |d| {
                timestamp(i128::from(d.0) * DAY)
            })
        }
        DataType::TimestampMicros => args[0]
            .clone()
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector),
        dt if dt.is_numeric() => eval_from_unixtime(args, active, out, len),
        dt => exn::bail!(FunctionError::type_mismatch(format!(
            "TO_TIMESTAMP expects a numeric, string, date, or timestamp argument, got {dt}"
        ))),
    }
}

pub(crate) fn eval_epoch_ms(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    match args[0].data_type() {
        DataType::Date32 => {
            let values = typed::<Date32Type>(args[0])?;
            Ok(vectorize_1::<Date32Type, Int64Type, _>(
                values,
                active,
                (),
                |d| Int64(i64::from(d.0) * 86_400_000),
            ))
        }
        DataType::TimestampMicros => {
            let values = typed::<TimestampMicrosType>(args[0])?;
            Ok(vectorize_1::<TimestampMicrosType, Int64Type, _>(
                values,
                active,
                (),
                |ts| Int64(ts.0.div_euclid(1_000)),
            ))
        }
        dt => exn::bail!(FunctionError::type_mismatch(format!(
            "EPOCH_MS expects a date or timestamp, got {dt}"
        ))),
    }
}

pub(crate) fn eval_make_date(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let years = typed::<Int64Type>(args[0])?;
    let months = typed::<Int64Type>(args[1])?;
    let days = typed::<Int64Type>(args[2])?;
    vectorize_3_fallible::<Int64Type, Int64Type, Int64Type, Date32Type, _>(
        years,
        months,
        days,
        active,
        (),
        |y, m, d| {
            let year = i32::try_from(y.0).map_err(|_| date_overflow())?;
            let month = u32::try_from(m.0)
                .ok()
                .filter(|v| (1..=12).contains(v))
                .ok_or_else(|| {
                    FunctionError::invalid_sql(format!("Invalid month {} in MAKE_DATE", m.0))
                })?;
            let day = u32::try_from(d.0)
                .ok()
                .filter(|v| (1..=31).contains(v))
                .ok_or_else(|| {
                    FunctionError::invalid_sql(format!("Invalid day {} in MAKE_DATE", d.0))
                })?;
            checked_day(year, month, day).map(Date32).ok_or_else(|| {
                FunctionError::invalid_sql(format!(
                    "Invalid date {:04}-{:02}-{:02} in MAKE_DATE",
                    year, month, day
                ))
                .into()
            })
        },
    )
}

pub(crate) fn eval_make_timestamp(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len)
        || args
            .iter()
            .any(|v| matches!(v, Vector::Constant(c) if c.value().is_null()))
    {
        return Ok(Vector::new_null(out.clone(), len));
    }
    let years = typed::<Int64Type>(args[0])?;
    let months = typed::<Int64Type>(args[1])?;
    let days = typed::<Int64Type>(args[2])?;
    let hours = typed::<Int64Type>(args[3])?;
    let minutes = typed::<Int64Type>(args[4])?;
    let seconds = typed::<Float64Type>(args[5])?;

    let build_one = |y: i64,
                     m: i64,
                     d: i64,
                     h: i64,
                     min: i64,
                     s: f64|
     -> exn::Result<TimestampMicros, FunctionError> {
        let year = i32::try_from(y).map_err(|_| date_overflow())?;
        let month = u32::try_from(m)
            .ok()
            .filter(|v| (1..=12).contains(v))
            .ok_or_else(|| {
                FunctionError::invalid_sql(format!("Invalid month {m} in MAKE_TIMESTAMP"))
            })?;
        let day = u32::try_from(d)
            .ok()
            .filter(|v| (1..=31).contains(v))
            .ok_or_else(|| {
                FunctionError::invalid_sql(format!("Invalid day {d} in MAKE_TIMESTAMP"))
            })?;
        let date_days = checked_day(year, month, day).ok_or_else(|| {
            FunctionError::invalid_sql(format!(
                "Invalid date {year:04}-{month:02}-{day:02} in MAKE_TIMESTAMP"
            ))
        })?;
        if !(0..=23).contains(&h) {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid hour {h} in MAKE_TIMESTAMP"
            )));
        }
        if !(0..=59).contains(&min) {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid minute {min} in MAKE_TIMESTAMP"
            )));
        }
        if !s.is_finite() || !(0.0..60.0).contains(&s) {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid second {s} in MAKE_TIMESTAMP"
            )));
        }
        let sec_micros = (s * 1_000_000.0).round() as i128;
        if sec_micros >= 60_000_000 {
            exn::bail!(FunctionError::invalid_sql(format!(
                "Invalid second {s} in MAKE_TIMESTAMP"
            )));
        }
        let total = i128::from(date_days) * DAY
            + i128::from(h) * 3_600_000_000
            + i128::from(min) * 60_000_000
            + sec_micros;
        timestamp(total)
    };

    if args.iter().all(|v| matches!(v, Vector::Constant(_))) {
        let Some(((((y, m), d), (h, min)), s)) = years
            .get(0)
            .zip(months.get(0))
            .zip(days.get(0))
            .zip(hours.get(0).zip(minutes.get(0)))
            .zip(seconds.get(0))
        else {
            return Ok(Vector::new_null(out.clone(), len));
        };
        let ts = build_one(y.0, m.0, d.0, h.0, min.0, s.0)?;
        return Vector::new_constant(ScalarValue::TimestampMicros(ts.0), len)
            .with_active_rows(active.and_then(SelectivityVector::bitmap))
            .map_err(FunctionError::from_vector);
    }

    let mut builder = <TimestampMicrosType as ConcreteType>::Builder::with_capacity(len);
    for row in 0..len {
        if active.is_some_and(|sel| !sel.is_selected(row)) {
            builder.append_null();
            continue;
        }
        let Some(((((y, m), d), (h, min)), s)) = years
            .get(row)
            .zip(months.get(row))
            .zip(days.get(row))
            .zip(hours.get(row).zip(minutes.get(row)))
            .zip(seconds.get(row))
        else {
            builder.append_null();
            continue;
        };
        builder.append(build_one(y.0, m.0, d.0, h.0, min.0, s.0)?);
    }
    Ok(Vector::Flat(builder.finish()))
}

fn last_day_of(days: i32, unit: &str) -> exn::Result<Date32, FunctionError> {
    let (year, month, _) = civil_from_days(days);
    let result = match TemporalUnit::parse(unit) {
        Some(TemporalUnit::Month) => month_date(month_index(year, month), 31)?,
        Some(TemporalUnit::Year) => checked_day(year, 12, 31).ok_or_else(date_overflow)?,
        Some(TemporalUnit::Quarter) => {
            let end_month = ((month - 1) / 3 + 1) * 3;
            month_date(month_index(year, end_month), 31)?
        }
        Some(TemporalUnit::Week) => {
            let d = i64::from(days);
            let sunday = d + (7 - iso_weekday(d));
            i32::try_from(sunday).map_err(|_| date_overflow())?
        }
        _ => exn::bail!(FunctionError::invalid_sql(format!(
            "Unsupported LAST_DAY unit '{unit}'"
        ))),
    };
    Ok(Date32(result))
}

pub(crate) fn eval_last_day(
    args: &[&Vector],
    active: Option<&SelectivityVector>,
    out: &DataType,
    len: usize,
) -> exn::Result<Vector, FunctionError> {
    if null_input(args, active, len) {
        return Ok(Vector::new_null(out.clone(), len));
    }
    if args.len() == 1 {
        with_temporal!(args[0], Input, values, {
            vectorize_1_fallible::<Input, Date32Type, _>(values, active, (), |v| {
                last_day_of(day_of(Input::micros(v))?, "month")
            })
        })
    } else {
        let unit = typed::<Utf8Type>(args[1])?;
        with_temporal!(args[0], Input, values, {
            vectorize_2_fallible::<Input, Utf8Type, Date32Type, _>(
                values,
                unit,
                active,
                (),
                |v, u| last_day_of(day_of(Input::micros(v))?, u),
            )
        })
    }
}
